use std::{
    fs::{File, OpenOptions},
    path::Path,
    sync::{Mutex, MutexGuard},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use acp_shared::StoredTerminalResponse;
use anyhow::{anyhow, Context, Result};
use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::error::GatewayError;

const MODE_PROMPT: &str = "prompt";
const MODE_STEER: &str = "steer";
const CONFIG_VERBOSITY: &str = "verbosity";

#[derive(Debug, Clone)]
pub(crate) struct SessionRecord {
    pub session_id: String,
    pub cwd: String,
    pub mcp_servers: Value,
    pub agent_session_id: Option<String>,
    pub lease_client_id: Option<String>,
    pub lease_expires_at_ms: Option<i64>,
    pub lease_generation: i64,
    pub mode_id: String,
    pub config_options: Value,
    pub closed_at_ms: Option<i64>,
}

#[derive(Debug, Clone)]
pub(crate) struct TurnRecord {
    pub request_id: String,
    pub session_id: String,
    pub status: String,
    pub response: Option<StoredTerminalResponse>,
}

#[derive(Debug)]
pub(crate) enum TurnCreateOutcome {
    Created,
    Existing(TurnRecord),
}

#[derive(Debug, Clone)]
pub(crate) struct SessionLease {
    pub session: SessionRecord,
    pub reclaimed: bool,
    pub previous_lease_generation: i64,
}

#[derive(Debug)]
struct LeaseEnforcement {
    session: SessionRecord,
    reclaimed: bool,
    previous_lease_generation: i64,
}

pub(crate) struct Store {
    _lock_file: File,
    connection: Mutex<Connection>,
    lease_ttl_ms: i64,
}

impl Store {
    pub(crate) fn open(path: &Path, lease_ttl: Duration) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        let lock_path = path.with_extension("lock");
        let lock_file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("failed to open {}", lock_path.display()))?;
        lock_file.try_lock_exclusive().with_context(|| {
            format!(
                "failed to acquire exclusive gateway lock {}; another acp-gateway process may already be using {}",
                lock_path.display(),
                path.display()
            )
        })?;
        let connection =
            Connection::open(path).with_context(|| format!("failed to open {}", path.display()))?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.pragma_update(None, "foreign_keys", "ON")?;

        let store = Self {
            _lock_file: lock_file,
            connection: Mutex::new(connection),
            lease_ttl_ms: duration_to_millis(lease_ttl)?,
        };
        store.init_schema()?;
        store.recover_incomplete_turns()?;
        store.recover_incomplete_sessions()?;
        Ok(store)
    }

    pub(crate) fn readiness_check(&self) -> Result<()> {
        let conn = self.lock_connection()?;
        conn.execute_batch("BEGIN IMMEDIATE; ROLLBACK;")
            .context("database is not writable")?;
        Ok(())
    }

    pub(crate) fn reserve_session(
        &self,
        requested_session_id: Option<&str>,
        cwd: &str,
        mcp_servers: &Value,
        client_id: &str,
        requested_mode: Option<&str>,
    ) -> Result<SessionRecord, GatewayError> {
        let mode_id = normalize_mode(requested_mode.unwrap_or(MODE_PROMPT))?;
        let session_id = requested_session_id
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let config_options = default_config_options();
        let now = now_ms();
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let existing = get_session_inner(&tx, &session_id)?;
        if existing.is_some() {
            return Err(GatewayError::InvalidParams(format!(
                "session {} already exists; use session/load",
                session_id
            )));
        }
        tx.execute(
            "INSERT INTO sessions (
                session_id,
                cwd,
                mcp_servers_json,
                agent_session_id,
                lease_client_id,
                lease_expires_at_ms,
                lease_generation,
                mode_id,
                config_options_json,
                closed_at_ms,
                created_at_ms,
                updated_at_ms
             ) VALUES (?1, ?2, ?3, NULL, ?4, ?5, 1, ?6, ?7, NULL, ?8, ?8)",
            params![
                session_id,
                cwd,
                serde_json::to_string(mcp_servers)?,
                client_id,
                now + self.lease_ttl_ms,
                mode_id,
                serde_json::to_string(&config_options)?,
                now,
            ],
        )?;
        tx.commit()?;
        get_session_inner(&conn, &session_id)?
            .ok_or_else(|| GatewayError::Internal(anyhow!("created session disappeared")))
    }

    pub(crate) fn bind_agent_session(
        &self,
        session_id: &str,
        agent_session_id: &str,
    ) -> Result<SessionRecord, GatewayError> {
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        tx.execute(
            "UPDATE sessions
             SET agent_session_id = ?2,
                 updated_at_ms = ?3
             WHERE session_id = ?1
               AND agent_session_id IS NULL",
            params![session_id, agent_session_id, now_ms()],
        )?;
        tx.commit()?;
        let session = get_session_inner(&conn, session_id)?
            .ok_or_else(|| GatewayError::SessionNotFound(session_id.to_string()))?;
        if session.agent_session_id.as_deref() != Some(agent_session_id) {
            return Err(GatewayError::Internal(anyhow!(
                "session {} was not bound to the expected agent session",
                session_id
            )));
        }
        Ok(session)
    }

    pub(crate) fn discard_pending_session(&self, session_id: &str) -> Result<(), GatewayError> {
        let conn = self.lock_connection()?;
        conn.execute(
            "DELETE FROM sessions
             WHERE session_id = ?1
               AND agent_session_id IS NULL",
            params![session_id],
        )?;
        Ok(())
    }

    pub(crate) fn load_session(
        &self,
        session_id: &str,
        client_id: &str,
        cwd: Option<&str>,
        mcp_servers: Option<&Value>,
    ) -> Result<SessionLease, GatewayError> {
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let lease = enforce_lease_inner(&tx, session_id, client_id, self.lease_ttl_ms)?;
        if cwd.is_some() || mcp_servers.is_some() {
            tx.execute(
                "UPDATE sessions
                 SET cwd = ?2,
                     mcp_servers_json = ?3,
                     updated_at_ms = ?4
                 WHERE session_id = ?1",
                params![
                    session_id,
                    cwd.unwrap_or(&lease.session.cwd),
                    serde_json::to_string(mcp_servers.unwrap_or(&lease.session.mcp_servers))?,
                    now_ms(),
                ],
            )?;
        }
        tx.commit()?;
        Ok(SessionLease {
            session: get_session_inner(&conn, session_id)?
                .ok_or_else(|| GatewayError::SessionNotFound(session_id.to_string()))?,
            reclaimed: lease.reclaimed,
            previous_lease_generation: lease.previous_lease_generation,
        })
    }

    pub(crate) fn ensure_writer(
        &self,
        session_id: &str,
        client_id: &str,
    ) -> Result<SessionLease, GatewayError> {
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let record = enforce_lease_inner(&tx, session_id, client_id, self.lease_ttl_ms)?;
        tx.commit()?;
        Ok(record.into())
    }

    pub(crate) fn close_session(
        &self,
        session_id: &str,
        client_id: &str,
    ) -> Result<(), GatewayError> {
        let now = now_ms();
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        enforce_lease_inner(&tx, session_id, client_id, self.lease_ttl_ms)?;
        tx.execute(
            "UPDATE sessions
             SET closed_at_ms = ?2,
                 lease_client_id = NULL,
                 lease_expires_at_ms = NULL,
                 updated_at_ms = ?2
             WHERE session_id = ?1",
            params![session_id, now],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn set_mode(
        &self,
        session_id: &str,
        client_id: &str,
        mode_id: &str,
    ) -> Result<SessionRecord, GatewayError> {
        let normalized = normalize_mode(mode_id)?;
        let now = now_ms();
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let lease = enforce_lease_inner(&tx, session_id, client_id, self.lease_ttl_ms)?;
        tx.execute(
            "UPDATE sessions SET mode_id = ?2, updated_at_ms = ?3 WHERE session_id = ?1",
            params![lease.session.session_id, normalized, now],
        )?;
        tx.commit()?;
        get_session_inner(&conn, session_id)?
            .ok_or_else(|| GatewayError::SessionNotFound(session_id.to_string()))
    }

    pub(crate) fn set_config_option(
        &self,
        session_id: &str,
        client_id: &str,
        key: &str,
        value: Value,
    ) -> Result<SessionRecord, GatewayError> {
        let value = normalize_config_value(key, value)?;
        let now = now_ms();
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let mut lease = enforce_lease_inner(&tx, session_id, client_id, self.lease_ttl_ms)?;
        let config_object = lease
            .session
            .config_options
            .as_object_mut()
            .ok_or_else(|| GatewayError::Internal(anyhow!("session config options are invalid")))?;
        config_object.insert(key.to_string(), value);
        tx.execute(
            "UPDATE sessions SET config_options_json = ?2, updated_at_ms = ?3 WHERE session_id = ?1",
            params![
                session_id,
                serde_json::to_string(&lease.session.config_options)?,
                now,
            ],
        )?;
        tx.commit()?;
        get_session_inner(&conn, session_id)?
            .ok_or_else(|| GatewayError::SessionNotFound(session_id.to_string()))
    }

    pub(crate) fn create_turn(
        &self,
        request_id: &str,
        session_id: &str,
        client_id: &str,
        lease_generation: i64,
        prompt: &Value,
    ) -> Result<TurnCreateOutcome, GatewayError> {
        let now = now_ms();
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        if let Some(existing) = get_turn_inner(&tx, request_id)? {
            if existing.session_id != session_id {
                return Err(GatewayError::RequestConflict {
                    request_id: request_id.to_string(),
                    session_id: existing.session_id,
                });
            }
            tx.commit()?;
            return Ok(TurnCreateOutcome::Existing(existing));
        }
        if let Some(active_request_id) = active_turn_inner(&tx, session_id)? {
            return Err(GatewayError::ActiveTurnConflict {
                session_id: session_id.to_string(),
                request_id: active_request_id,
            });
        }
        tx.execute(
            "INSERT INTO turns (
                request_id,
                session_id,
                client_id,
                lease_generation,
                status,
                prompt_json,
                response_is_error,
                response_payload_json,
                cancel_requested,
                started_at_ms,
                completed_at_ms
             ) VALUES (?1, ?2, ?3, ?4, 'in_progress', ?5, NULL, NULL, 0, ?6, NULL)",
            params![
                request_id,
                session_id,
                client_id,
                lease_generation,
                serde_json::to_string(prompt)?,
                now
            ],
        )?;
        tx.commit()?;
        Ok(TurnCreateOutcome::Created)
    }

    pub(crate) fn get_turn(&self, request_id: &str) -> Result<Option<TurnRecord>, GatewayError> {
        let conn = self.lock_connection()?;
        Ok(get_turn_inner(&conn, request_id)?)
    }

    pub(crate) fn mark_cancel_requested(&self, request_id: &str) -> Result<bool, GatewayError> {
        let conn = self.lock_connection()?;
        let updated = conn.execute(
            "UPDATE turns SET cancel_requested = 1 WHERE request_id = ?1 AND status = 'in_progress'",
            params![request_id],
        )?;
        Ok(updated > 0)
    }

    pub(crate) fn append_session_history_lines(
        &self,
        session_id: &str,
        lines: &[String],
    ) -> Result<(), GatewayError> {
        if lines.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let next_seq = next_sequence(&tx, "session_history_events", "session_id", session_id)?;
        let now = now_ms();
        for (offset, line) in lines.iter().enumerate() {
            tx.execute(
                "INSERT INTO session_history_events (session_id, seq, message_json, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4)",
                params![session_id, next_seq + offset as i64, line, now],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn append_turn_stream_line(
        &self,
        request_id: &str,
        session_id: &str,
        line: &str,
        also_history: bool,
        expected_lease_generation: i64,
    ) -> Result<i64, GatewayError> {
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        ensure_session_generation(&tx, session_id, expected_lease_generation)?;
        let seq = next_sequence(&tx, "turn_stream_events", "request_id", request_id)?;
        let now = now_ms();
        tx.execute(
            "INSERT INTO turn_stream_events (request_id, seq, message_json, created_at_ms)
             VALUES (?1, ?2, ?3, ?4)",
            params![request_id, seq, line, now],
        )?;
        if also_history {
            let history_seq =
                next_sequence(&tx, "session_history_events", "session_id", session_id)?;
            tx.execute(
                "INSERT INTO session_history_events (session_id, seq, message_json, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4)",
                params![session_id, history_seq, line, now],
            )?;
        }
        tx.commit()?;
        Ok(seq)
    }

    pub(crate) fn list_turn_stream_lines_page(
        &self,
        request_id: &str,
        after_seq: i64,
        limit: usize,
    ) -> Result<Vec<(i64, String)>, GatewayError> {
        let conn = self.lock_connection()?;
        let mut statement = conn.prepare(
            "SELECT seq, message_json
             FROM turn_stream_events
             WHERE request_id = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )?;
        let rows = statement.query_map(params![request_id, after_seq, limit as i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    pub(crate) fn visit_session_history_lines<F>(
        &self,
        session_id: &str,
        mut visit: F,
    ) -> Result<(), GatewayError>
    where
        F: FnMut(String) -> Result<(), GatewayError>,
    {
        let conn = self.lock_connection()?;
        let mut statement = conn.prepare(
            "SELECT message_json
             FROM session_history_events
             WHERE session_id = ?1
             ORDER BY seq ASC",
        )?;
        let rows = statement.query_map(params![session_id], |row| row.get::<_, String>(0))?;
        for row in rows {
            visit(row?)?;
        }
        Ok(())
    }

    pub(crate) fn finalize_turn(
        &self,
        request_id: &str,
        terminal: &StoredTerminalResponse,
    ) -> Result<(), GatewayError> {
        let mut conn = self.lock_connection()?;
        let tx = conn.transaction()?;
        let existing = get_turn_inner(&tx, request_id)?
            .ok_or_else(|| GatewayError::Internal(anyhow!("turn {} disappeared", request_id)))?;
        if existing.status != "in_progress" {
            tx.commit()?;
            return Ok(());
        }
        let status = terminal_status(terminal);
        tx.execute(
            "UPDATE turns
             SET status = ?2,
                 response_is_error = ?3,
                 response_payload_json = ?4,
                 completed_at_ms = ?5
             WHERE request_id = ?1",
            params![
                request_id,
                status,
                if terminal.is_error { 1 } else { 0 },
                serde_json::to_string(terminal)?,
                now_ms(),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn fail_stale_turns(
        &self,
        session_id: &str,
        lease_generation: i64,
    ) -> Result<(), GatewayError> {
        let terminal = StoredTerminalResponse::from_error(
            -32009,
            format!("writer lease for session {session_id} was reclaimed by another client"),
            None,
        );
        let conn = self.lock_connection()?;
        conn.execute(
            "UPDATE turns
             SET status = 'failed',
                 response_is_error = 1,
                 response_payload_json = ?1,
                 completed_at_ms = ?2
             WHERE session_id = ?3
               AND lease_generation = ?4
               AND status = 'in_progress'",
            params![
                serde_json::to_string(&terminal)?,
                now_ms(),
                session_id,
                lease_generation
            ],
        )?;
        Ok(())
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.lock_connection()?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS sessions (
              session_id TEXT PRIMARY KEY,
              cwd TEXT NOT NULL,
              mcp_servers_json TEXT NOT NULL,
              agent_session_id TEXT,
              lease_client_id TEXT,
              lease_expires_at_ms INTEGER,
              lease_generation INTEGER NOT NULL DEFAULT 1,
              mode_id TEXT NOT NULL,
              config_options_json TEXT NOT NULL,
              closed_at_ms INTEGER,
              created_at_ms INTEGER NOT NULL,
              updated_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS session_history_events (
              session_id TEXT NOT NULL,
              seq INTEGER NOT NULL,
              message_json TEXT NOT NULL,
              created_at_ms INTEGER NOT NULL,
              PRIMARY KEY(session_id, seq)
            );

            CREATE TABLE IF NOT EXISTS turns (
              request_id TEXT PRIMARY KEY,
              session_id TEXT NOT NULL,
              client_id TEXT NOT NULL,
              lease_generation INTEGER NOT NULL DEFAULT 1,
              status TEXT NOT NULL,
              prompt_json TEXT NOT NULL,
              response_is_error INTEGER,
              response_payload_json TEXT,
              cancel_requested INTEGER NOT NULL DEFAULT 0,
              started_at_ms INTEGER NOT NULL,
              completed_at_ms INTEGER
            );

            CREATE TABLE IF NOT EXISTS turn_stream_events (
              request_id TEXT NOT NULL,
              seq INTEGER NOT NULL,
              message_json TEXT NOT NULL,
              created_at_ms INTEGER NOT NULL,
              PRIMARY KEY(request_id, seq)
            );

            CREATE INDEX IF NOT EXISTS idx_turns_session_status
              ON turns(session_id, status);
            ",
        )?;
        ensure_column(&conn, "sessions", "agent_session_id", "TEXT")?;
        ensure_column(&conn, "sessions", "lease_expires_at_ms", "INTEGER")?;
        ensure_column(&conn, "sessions", "lease_generation", "INTEGER")?;
        ensure_column(&conn, "turns", "lease_generation", "INTEGER")?;
        conn.execute(
            "UPDATE sessions
             SET lease_expires_at_ms = CASE
                WHEN lease_client_id IS NULL THEN NULL
                WHEN lease_expires_at_ms IS NULL THEN updated_at_ms + ?1
                ELSE lease_expires_at_ms
             END",
            params![self.lease_ttl_ms],
        )?;
        conn.execute(
            "UPDATE sessions
             SET lease_generation = COALESCE(NULLIF(lease_generation, 0), 1)",
            [],
        )?;
        conn.execute(
            "UPDATE turns
             SET lease_generation = COALESCE(NULLIF(lease_generation, 0), 1)",
            [],
        )?;
        Ok(())
    }

    fn recover_incomplete_turns(&self) -> Result<()> {
        let terminal = StoredTerminalResponse::from_error(
            -32098,
            "gateway restarted before the turn completed",
            None,
        );
        let conn = self.lock_connection()?;
        conn.execute(
            "UPDATE turns
             SET status = 'failed',
                 response_is_error = 1,
                 response_payload_json = ?1,
                 completed_at_ms = ?2
             WHERE status = 'in_progress'",
            params![serde_json::to_string(&terminal)?, now_ms()],
        )?;
        Ok(())
    }

    fn recover_incomplete_sessions(&self) -> Result<()> {
        let conn = self.lock_connection()?;
        conn.execute("DELETE FROM sessions WHERE agent_session_id IS NULL", [])?;
        Ok(())
    }

    fn lock_connection(&self) -> Result<MutexGuard<'_, Connection>> {
        self.connection
            .lock()
            .map_err(|_| anyhow!("sqlite connection mutex poisoned"))
    }
}

impl SessionRecord {
    pub(crate) fn new_result(&self) -> Value {
        json!({
            "sessionId": self.session_id,
            "cwd": self.cwd,
            "modes": self.modes_value(),
            "configOptions": self.config_options_value(),
        })
    }

    pub(crate) fn load_result(&self) -> Value {
        json!({
            "cwd": self.cwd,
            "modes": self.modes_value(),
            "configOptions": self.config_options_value(),
        })
    }

    pub(crate) fn mode_result(&self) -> Value {
        json!({
            "modes": self.modes_value(),
        })
    }

    pub(crate) fn config_result(&self) -> Value {
        json!({
            "configOptions": self.config_options_value(),
        })
    }

    pub(crate) fn config_option_value(&self, config_id: &str) -> Option<Value> {
        match config_id {
            CONFIG_VERBOSITY => Some(session_config_option(
                CONFIG_VERBOSITY,
                "Verbosity",
                "Controls the verbosity of the mock gateway session.",
                self.config_options
                    .get(CONFIG_VERBOSITY)
                    .and_then(Value::as_str)
                    .unwrap_or("balanced"),
                &[
                    ("concise", "Concise"),
                    ("balanced", "Balanced"),
                    ("verbose", "Verbose"),
                ],
            )),
            _ => None,
        }
    }

    fn modes_value(&self) -> Value {
        json!({
            "currentModeId": self.mode_id,
            "availableModes": [
                {"id": MODE_PROMPT, "name": "Prompt"},
                {"id": MODE_STEER, "name": "Steer"}
            ]
        })
    }

    fn config_options_value(&self) -> Value {
        Value::Array(
            [self.config_option_value(CONFIG_VERBOSITY)]
                .into_iter()
                .flatten()
                .collect(),
        )
    }
}

impl From<LeaseEnforcement> for SessionLease {
    fn from(value: LeaseEnforcement) -> Self {
        Self {
            session: value.session,
            reclaimed: value.reclaimed,
            previous_lease_generation: value.previous_lease_generation,
        }
    }
}

fn default_config_options() -> Value {
    Value::Object(Map::from_iter([(
        CONFIG_VERBOSITY.to_string(),
        Value::String("balanced".to_string()),
    )]))
}

fn normalize_mode(mode_id: &str) -> Result<String, GatewayError> {
    match mode_id {
        MODE_PROMPT | MODE_STEER => Ok(mode_id.to_string()),
        _ => Err(GatewayError::InvalidMode(mode_id.to_string())),
    }
}

fn normalize_config_value(config_id: &str, value: Value) -> Result<Value, GatewayError> {
    match config_id {
        CONFIG_VERBOSITY => {
            let value = value.as_str().ok_or_else(|| {
                GatewayError::InvalidParams(
                    "verbosity config option expects a string value".to_string(),
                )
            })?;
            match value {
                "concise" | "balanced" | "verbose" => Ok(Value::String(value.to_string())),
                _ => Err(GatewayError::InvalidParams(format!(
                    "unsupported verbosity value {value}"
                ))),
            }
        }
        _ => Err(GatewayError::InvalidParams(format!(
            "unsupported config option {config_id}"
        ))),
    }
}

fn session_config_option(
    id: &str,
    name: &str,
    description: &str,
    current_value: &str,
    options: &[(&str, &str)],
) -> Value {
    json!({
        "type": "select",
        "id": id,
        "name": name,
        "description": description,
        "currentValue": current_value,
        "options": options.iter().map(|(value, name)| {
            json!({
                "value": value,
                "name": name,
            })
        }).collect::<Vec<_>>(),
    })
}

fn now_ms() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after unix epoch");
    duration.as_millis() as i64
}

fn get_session_inner(conn: &Connection, session_id: &str) -> Result<Option<SessionRecord>> {
    conn.query_row(
        "SELECT session_id, cwd, mcp_servers_json, agent_session_id, lease_client_id, lease_expires_at_ms, lease_generation, mode_id, config_options_json, closed_at_ms
         FROM sessions
         WHERE session_id = ?1",
        params![session_id],
        |row| {
            let mcp_servers_json: String = row.get(2)?;
            let config_options_json: String = row.get(8)?;
            Ok(SessionRecord {
                session_id: row.get(0)?,
                cwd: row.get(1)?,
                mcp_servers: serde_json::from_str(&mcp_servers_json).map_err(map_json_error)?,
                agent_session_id: row.get(3)?,
                lease_client_id: row.get(4)?,
                lease_expires_at_ms: row.get(5)?,
                lease_generation: row.get(6)?,
                mode_id: row.get(7)?,
                config_options: serde_json::from_str(&config_options_json).map_err(map_json_error)?,
                closed_at_ms: row.get(9)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

fn ensure_column(conn: &Connection, table: &str, column: &str, sql_type: &str) -> Result<()> {
    let mut statement = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let rows = statement.query_map([], |row| row.get::<_, String>(1))?;
    for row in rows {
        if row? == column {
            return Ok(());
        }
    }
    conn.execute(
        &format!("ALTER TABLE {table} ADD COLUMN {column} {sql_type}"),
        [],
    )?;
    Ok(())
}

fn enforce_lease_inner(
    tx: &Transaction<'_>,
    session_id: &str,
    client_id: &str,
    lease_ttl_ms: i64,
) -> Result<LeaseEnforcement, GatewayError> {
    let record = get_session_inner(tx, session_id)?
        .ok_or_else(|| GatewayError::SessionNotFound(session_id.to_string()))?;
    if record.closed_at_ms.is_some() {
        return Err(GatewayError::SessionClosed(session_id.to_string()));
    }
    let now = now_ms();
    let mut next_generation = record.lease_generation.max(1);
    let mut reclaimed = false;
    if let Some(owner) = &record.lease_client_id {
        let lease_expired = record
            .lease_expires_at_ms
            .is_none_or(|expires_at_ms| expires_at_ms <= now);
        if owner != client_id && !lease_expired {
            return Err(GatewayError::LeaseConflict {
                session_id: session_id.to_string(),
                owner_client_id: owner.clone(),
                attempted_client_id: client_id.to_string(),
            });
        }
        if owner != client_id {
            reclaimed = true;
            next_generation = next_generation
                .checked_add(1)
                .ok_or_else(|| GatewayError::Internal(anyhow!("lease generation overflowed")))?;
        }
    }
    tx.execute(
        "UPDATE sessions
         SET lease_client_id = ?2,
             lease_expires_at_ms = ?3,
             lease_generation = ?4,
             updated_at_ms = ?5
         WHERE session_id = ?1",
        params![
            session_id,
            client_id,
            lease_deadline_ms(now, lease_ttl_ms)?,
            next_generation,
            now
        ],
    )?;
    Ok(LeaseEnforcement {
        session: get_session_inner(tx, session_id)?
            .ok_or_else(|| GatewayError::SessionNotFound(session_id.to_string()))?,
        reclaimed,
        previous_lease_generation: record.lease_generation.max(1),
    })
}

fn get_turn_inner(conn: &Connection, request_id: &str) -> Result<Option<TurnRecord>> {
    conn.query_row(
        "SELECT request_id, session_id, client_id, status, response_payload_json
         FROM turns
         WHERE request_id = ?1",
        params![request_id],
        |row| {
            let stored_payload: Option<String> = row.get(4)?;
            let response = stored_payload
                .map(|value| {
                    serde_json::from_str::<StoredTerminalResponse>(&value).map_err(map_json_error)
                })
                .transpose()?;
            Ok(TurnRecord {
                request_id: row.get(0)?,
                session_id: row.get(1)?,
                status: row.get(3)?,
                response,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

fn active_turn_inner(conn: &Connection, session_id: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT request_id
         FROM turns
         WHERE session_id = ?1 AND status = 'in_progress'
         LIMIT 1",
        params![session_id],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(Into::into)
}

fn next_sequence(
    tx: &Transaction<'_>,
    table: &str,
    key_column: &str,
    key_value: &str,
) -> Result<i64> {
    let sql = format!("SELECT COALESCE(MAX(seq), 0) + 1 FROM {table} WHERE {key_column} = ?1");
    Ok(tx.query_row(&sql, params![key_value], |row| row.get::<_, i64>(0))?)
}

fn ensure_session_generation(
    tx: &Transaction<'_>,
    session_id: &str,
    expected_lease_generation: i64,
) -> Result<(), GatewayError> {
    let current_generation = tx.query_row(
        "SELECT lease_generation
         FROM sessions
         WHERE session_id = ?1",
        params![session_id],
        |row| row.get::<_, i64>(0),
    )?;
    if current_generation != expected_lease_generation {
        return Err(GatewayError::Internal(anyhow!(
            "writer lease for session {session_id} was fenced by generation change"
        )));
    }
    Ok(())
}

fn terminal_status(terminal: &StoredTerminalResponse) -> &'static str {
    if terminal.is_error {
        return "failed";
    }
    match terminal.payload.get("stopReason").and_then(Value::as_str) {
        Some("cancelled") => "cancelled",
        _ => "completed",
    }
}

fn map_json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
}

fn duration_to_millis(duration: Duration) -> Result<i64> {
    i64::try_from(duration.as_millis()).context("lease ttl is too large")
}

fn lease_deadline_ms(now: i64, lease_ttl_ms: i64) -> Result<i64, GatewayError> {
    now.checked_add(lease_ttl_ms).ok_or_else(|| {
        GatewayError::Internal(anyhow!("lease deadline overflowed i64 millisecond range"))
    })
}
