use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use acp_shared::StoredTerminalResponse;
use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{broadcast, mpsc, Mutex as AsyncMutex},
};
use tracing::{debug, warn};

use crate::{
    db::{SessionRecord, Store},
    error::GatewayError,
};

#[derive(Clone, Debug)]
pub(crate) struct AgentCommand {
    pub program: PathBuf,
    pub args: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) enum LiveTurnEvent {
    Stream { seq: i64, line: String },
    Terminal { terminal: StoredTerminalResponse },
}

pub(crate) struct LiveTurn {
    pub request_id: String,
    pub session_id: String,
    pub sender: broadcast::Sender<LiveTurnEvent>,
    cancel_tx: mpsc::UnboundedSender<()>,
}

struct LiveSession {
    agent_session_id: String,
    stdin: AsyncMutex<ChildStdin>,
    stdout: AsyncMutex<Lines<BufReader<ChildStdout>>>,
    child: AsyncMutex<Child>,
    active_turn: AsyncMutex<Option<Arc<LiveTurn>>>,
    idle_generation: AtomicU64,
}

struct SpawnedAgent {
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
}

struct SupervisorState {
    by_request: HashMap<String, Arc<LiveTurn>>,
    by_session: HashMap<String, Arc<LiveSession>>,
}

pub(crate) struct Supervisor {
    store: Arc<Store>,
    command: AgentCommand,
    idle_session_ttl: Duration,
    startup_timeout: Duration,
    control_timeout: Duration,
    state: Mutex<SupervisorState>,
}

impl Supervisor {
    pub(crate) fn new(
        store: Arc<Store>,
        command: AgentCommand,
        idle_session_ttl: Duration,
        startup_timeout: Duration,
        control_timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            command,
            idle_session_ttl,
            startup_timeout,
            control_timeout,
            state: Mutex::new(SupervisorState {
                by_request: HashMap::new(),
                by_session: HashMap::new(),
            }),
        })
    }

    pub(crate) async fn create_session(
        self: &Arc<Self>,
        gateway_session_id: &str,
        cwd: &str,
        mcp_servers: &Value,
    ) -> Result<String, GatewayError> {
        if let Some(existing) = self.get_live_session(gateway_session_id)? {
            return Ok(existing.agent_session_id.clone());
        }

        let mut spawned = spawn_agent(&self.command).await?;
        if let Err(error) = initialize_agent_with_timeout(&mut spawned, self.startup_timeout).await
        {
            terminate_spawned_agent(&mut spawned).await;
            return Err(GatewayError::Internal(error));
        }
        let agent_session_id = match create_agent_session_with_timeout(
            &mut spawned,
            cwd,
            mcp_servers,
            self.startup_timeout,
        )
        .await
        {
            Ok(agent_session_id) => agent_session_id,
            Err(error) => {
                terminate_spawned_agent(&mut spawned).await;
                return Err(GatewayError::Internal(error));
            }
        };
        let live_session = Arc::new(LiveSession {
            agent_session_id: agent_session_id.clone(),
            stdin: AsyncMutex::new(spawned.stdin),
            stdout: AsyncMutex::new(spawned.stdout),
            child: AsyncMutex::new(spawned.child),
            active_turn: AsyncMutex::new(None),
            idle_generation: AtomicU64::new(0),
        });

        let existing_agent_session_id = {
            let state = self
                .state
                .lock()
                .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
            state
                .by_session
                .get(gateway_session_id)
                .map(|existing| existing.agent_session_id.clone())
        };
        if let Some(existing_agent_session_id) = existing_agent_session_id {
            terminate_live_session(&live_session).await;
            return Ok(existing_agent_session_id);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
        state
            .by_session
            .insert(gateway_session_id.to_string(), Arc::clone(&live_session));
        drop(state);
        self.touch_live_session(gateway_session_id, &live_session);
        Ok(agent_session_id)
    }

    async fn ensure_live_session(
        self: &Arc<Self>,
        session: SessionRecord,
    ) -> Result<Arc<LiveSession>, GatewayError> {
        if let Some(existing) = self.get_live_session(&session.session_id)? {
            self.touch_live_session(&session.session_id, &existing);
            return Ok(existing);
        }

        let agent_session_id = session.agent_session_id.clone().ok_or_else(|| {
            GatewayError::Internal(anyhow!(
                "session {} is missing the supervised agent session id",
                session.session_id
            ))
        })?;

        let mut spawned = spawn_agent(&self.command).await?;
        if let Err(error) = initialize_agent_with_timeout(&mut spawned, self.startup_timeout).await
        {
            terminate_spawned_agent(&mut spawned).await;
            return Err(GatewayError::Internal(error));
        }
        if let Err(error) = load_agent_session_with_timeout(
            &mut spawned,
            &agent_session_id,
            &session.cwd,
            &session.mcp_servers,
            self.startup_timeout,
        )
        .await
        {
            terminate_spawned_agent(&mut spawned).await;
            return Err(GatewayError::Internal(error));
        }
        let live_session = Arc::new(LiveSession {
            agent_session_id,
            stdin: AsyncMutex::new(spawned.stdin),
            stdout: AsyncMutex::new(spawned.stdout),
            child: AsyncMutex::new(spawned.child),
            active_turn: AsyncMutex::new(None),
            idle_generation: AtomicU64::new(0),
        });

        let existing = {
            let state = self
                .state
                .lock()
                .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
            state.by_session.get(&session.session_id).cloned()
        };
        if let Some(existing) = existing {
            terminate_live_session(&live_session).await;
            return Ok(existing);
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
        state
            .by_session
            .insert(session.session_id.clone(), Arc::clone(&live_session));
        drop(state);
        self.touch_live_session(&session.session_id, &live_session);
        Ok(live_session)
    }

    pub(crate) async fn start_turn(
        self: &Arc<Self>,
        session: SessionRecord,
        request_id: String,
        prompt: Value,
    ) -> Result<Arc<LiveTurn>, GatewayError> {
        let live_session = self.ensure_live_session(session.clone()).await?;

        {
            let active_turn = live_session.active_turn.lock().await;
            if let Some(existing) = active_turn.as_ref() {
                return Err(GatewayError::ActiveTurnConflict {
                    session_id: session.session_id.clone(),
                    request_id: existing.request_id.clone(),
                });
            }
        }

        let (sender, _) = broadcast::channel(128);
        let (cancel_tx, cancel_rx) = mpsc::unbounded_channel();
        let live_turn = Arc::new(LiveTurn {
            request_id: request_id.clone(),
            session_id: session.session_id.clone(),
            sender,
            cancel_tx,
        });
        {
            let mut active_turn = live_session.active_turn.lock().await;
            *active_turn = Some(Arc::clone(&live_turn));
        }
        {
            let mut state = self
                .state
                .lock()
                .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
            state
                .by_request
                .insert(request_id.clone(), Arc::clone(&live_turn));
        }

        let supervisor = Arc::clone(self);
        let live_session_for_task = Arc::clone(&live_session);
        let live_turn_for_task = Arc::clone(&live_turn);
        tokio::spawn(async move {
            supervisor
                .run_turn(
                    session,
                    request_id,
                    prompt,
                    live_session_for_task,
                    live_turn_for_task,
                    cancel_rx,
                )
                .await;
        });

        Ok(live_turn)
    }

    pub(crate) fn get_turn(&self, request_id: &str) -> Option<Arc<LiveTurn>> {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.by_request.get(request_id).cloned())
    }

    pub(crate) async fn cancel_session(
        &self,
        session_id: &str,
    ) -> Result<Option<String>, GatewayError> {
        let live_session = self.get_live_session(session_id)?;
        let Some(live_session) = live_session else {
            return Ok(None);
        };
        let active_turn = live_session.active_turn.lock().await;
        let Some(turn) = active_turn.as_ref() else {
            return Ok(None);
        };
        let _ = turn.cancel_tx.send(());
        Ok(Some(turn.request_id.clone()))
    }

    pub(crate) async fn set_mode(
        self: &Arc<Self>,
        session: SessionRecord,
        mode_id: &str,
    ) -> Result<Vec<String>, GatewayError> {
        let live_session = self.ensure_live_session(session.clone()).await?;
        ensure_turn_idle(&live_session, &session.session_id).await?;
        let request_id = format!("set-mode:{mode_id}");
        let (_result, notifications) = forward_request_with_timeout(
            &live_session,
            &session.session_id,
            &request_id,
            json!({
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "session/set_mode",
                "params": {
                    "sessionId": live_session.agent_session_id,
                    "modeId": mode_id,
                }
            }),
            self.control_timeout,
        )
        .await
        .map_err(|error| {
            let supervisor = Arc::clone(self);
            let session_id = session.session_id.clone();
            tokio::spawn(async move {
                supervisor.remove_session(&session_id).await;
            });
            GatewayError::Internal(error)
        })?;
        Ok(notifications)
    }

    pub(crate) async fn set_config_option(
        self: &Arc<Self>,
        session: SessionRecord,
        config_id: &str,
        value: Value,
    ) -> Result<Vec<String>, GatewayError> {
        let live_session = self.ensure_live_session(session.clone()).await?;
        ensure_turn_idle(&live_session, &session.session_id).await?;
        let request_id = format!("set-config:{config_id}");
        let (_result, notifications) = forward_request_with_timeout(
            &live_session,
            &session.session_id,
            &request_id,
            json!({
                "jsonrpc": "2.0",
                "id": request_id,
                "method": "session/set_config_option",
                "params": {
                    "sessionId": live_session.agent_session_id,
                    "configId": config_id,
                    "value": value,
                }
            }),
            self.control_timeout,
        )
        .await
        .map_err(|error| {
            let supervisor = Arc::clone(self);
            let session_id = session.session_id.clone();
            tokio::spawn(async move {
                supervisor.remove_session(&session_id).await;
            });
            GatewayError::Internal(error)
        })?;
        Ok(notifications)
    }

    pub(crate) async fn close_session(
        self: &Arc<Self>,
        session: SessionRecord,
    ) -> Result<(), GatewayError> {
        if let Some(live_session) = self.get_live_session(&session.session_id)? {
            let _ = forward_request_with_timeout(
                &live_session,
                &session.session_id,
                "session-close",
                json!({
                    "jsonrpc": "2.0",
                    "id": "session-close",
                    "method": "session/close",
                    "params": {
                        "sessionId": live_session.agent_session_id,
                    }
                }),
                self.control_timeout,
            )
            .await;
            self.remove_session(&session.session_id).await;
        }
        Ok(())
    }

    pub(crate) async fn evict_session(&self, session_id: &str) {
        self.remove_session(session_id).await;
    }

    pub(crate) async fn shutdown_all(&self) {
        let sessions = match self.state.lock() {
            Ok(mut state) => {
                state.by_request.clear();
                state
                    .by_session
                    .drain()
                    .map(|(_, session)| session)
                    .collect::<Vec<_>>()
            }
            Err(_) => return,
        };
        for session in sessions {
            terminate_live_session(&session).await;
        }
    }

    async fn run_turn(
        self: Arc<Self>,
        session: SessionRecord,
        request_id: String,
        prompt: Value,
        live_session: Arc<LiveSession>,
        live_turn: Arc<LiveTurn>,
        mut cancel_rx: mpsc::UnboundedReceiver<()>,
    ) {
        let mut failed_session = false;
        let terminal = match run_turn_inner(
            Arc::clone(&self.store),
            &session,
            &request_id,
            prompt,
            &live_session,
            &live_turn.sender,
            &mut cancel_rx,
        )
        .await
        {
            Ok(terminal) => terminal,
            Err(error) => match persisted_terminal_response(&self.store, &request_id) {
                Ok(Some(terminal)) => {
                    warn!(
                        request_id,
                        error = %error,
                        "turn stopped after a terminal response was already persisted"
                    );
                    terminal
                }
                Ok(None) => {
                    warn!(request_id, error = %error, "turn failed");
                    failed_session = true;
                    StoredTerminalResponse::from_error(-32603, error.to_string(), None)
                }
                Err(store_error) => {
                    warn!(
                        request_id,
                        error = %error,
                        store_error = %store_error.message(),
                        "turn failed and persisted terminal lookup also failed"
                    );
                    failed_session = true;
                    StoredTerminalResponse::from_error(-32603, error.to_string(), None)
                }
            },
        };

        if let Err(error) = self.store.finalize_turn(&request_id, &terminal) {
            warn!(request_id, error = %error.message(), "failed to persist terminal response");
        }
        let _ = live_turn.sender.send(LiveTurnEvent::Terminal {
            terminal: terminal.clone(),
        });
        self.clear_turn(&session.session_id, &request_id, &live_session)
            .await;
        if failed_session {
            self.remove_session(&session.session_id).await;
        }
    }

    async fn clear_turn(
        self: &Arc<Self>,
        session_id: &str,
        request_id: &str,
        live_session: &Arc<LiveSession>,
    ) {
        if let Ok(mut state) = self.state.lock() {
            state.by_request.remove(request_id);
        }
        let mut active_turn = live_session.active_turn.lock().await;
        if active_turn
            .as_ref()
            .is_some_and(|turn| turn.request_id == request_id && turn.session_id == session_id)
        {
            *active_turn = None;
        }
        drop(active_turn);
        self.touch_live_session(session_id, live_session);
    }

    async fn remove_session(&self, session_id: &str) {
        let live_session = match self.state.lock() {
            Ok(mut state) => {
                let live_session = state.by_session.remove(session_id);
                if let Some(session) = live_session.as_ref() {
                    if let Ok(active_turn) = session.active_turn.try_lock() {
                        if let Some(turn) = active_turn.as_ref() {
                            state.by_request.remove(&turn.request_id);
                        }
                    }
                }
                live_session
            }
            Err(_) => None,
        };
        if let Some(live_session) = live_session {
            terminate_live_session(&live_session).await;
        }
    }

    fn get_live_session(&self, session_id: &str) -> Result<Option<Arc<LiveSession>>, GatewayError> {
        self.state
            .lock()
            .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))
            .map(|state| state.by_session.get(session_id).cloned())
    }

    fn touch_live_session(self: &Arc<Self>, session_id: &str, live_session: &Arc<LiveSession>) {
        if self.idle_session_ttl.is_zero() {
            return;
        }
        let generation = live_session.idle_generation.fetch_add(1, Ordering::Relaxed) + 1;
        let session_id = session_id.to_string();
        let live_session = Arc::clone(live_session);
        let supervisor = Arc::downgrade(self);
        let ttl = self.idle_session_ttl;
        tokio::spawn(async move {
            tokio::time::sleep(ttl).await;
            if let Some(supervisor) = supervisor.upgrade() {
                supervisor
                    .evict_idle_session(session_id, live_session, generation)
                    .await;
            }
        });
    }

    async fn evict_idle_session(
        &self,
        session_id: String,
        live_session: Arc<LiveSession>,
        generation: u64,
    ) {
        if live_session.idle_generation.load(Ordering::Relaxed) != generation {
            return;
        }
        if live_session.active_turn.lock().await.is_some() {
            return;
        }
        let removed = match self.state.lock() {
            Ok(mut state) => {
                let should_remove = state.by_session.get(&session_id).is_some_and(|current| {
                    Arc::ptr_eq(current, &live_session)
                        && current.idle_generation.load(Ordering::Relaxed) == generation
                });
                if should_remove {
                    state.by_session.remove(&session_id)
                } else {
                    None
                }
            }
            Err(_) => None,
        };
        if let Some(session) = removed {
            terminate_live_session(&session).await;
        }
    }
}

async fn run_turn_inner(
    store: Arc<Store>,
    session: &SessionRecord,
    request_id: &str,
    prompt: Value,
    live_session: &Arc<LiveSession>,
    sender: &broadcast::Sender<LiveTurnEvent>,
    cancel_rx: &mut mpsc::UnboundedReceiver<()>,
) -> Result<StoredTerminalResponse> {
    let rpc_id = format!("prompt:{request_id}");
    {
        let mut stdin = live_session.stdin.lock().await;
        write_json_line(
            &mut *stdin,
            &json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "method": "session/prompt",
                "params": {
                    "sessionId": live_session.agent_session_id,
                    "prompt": prompt,
                }
            }),
        )
        .await?;
    }

    let mut stdout = live_session.stdout.lock().await;
    let mut cancel_sent = false;
    loop {
        tokio::select! {
            maybe_cancel = cancel_rx.recv(), if !cancel_sent => {
                if maybe_cancel.is_some() {
                    cancel_sent = true;
                    let cancel_line = json!({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {
                            "sessionId": live_session.agent_session_id,
                        }
                    });
                    let mut stdin = live_session.stdin.lock().await;
                    if let Err(error) = write_json_line(&mut *stdin, &cancel_line).await {
                        warn!(request_id, error = %error, "failed to forward cancel; killing supervised agent");
                        terminate_live_session(live_session).await;
                    }
                }
            }
            next_line = stdout.next_line() => {
                let Some(line) = next_line.context("failed to read agent stdout")? else {
                    break Err(anyhow!("agent exited before terminal response"));
                };
                let mut message: Value = serde_json::from_str(&line)
                    .with_context(|| format!("invalid agent jsonrpc line: {line}"))?;
                if let Some(rewritten_line) = rewrite_session_update(&mut message, &session.session_id)? {
                    let seq = store.append_turn_stream_line(
                        request_id,
                        &session.session_id,
                        &rewritten_line,
                        true,
                        session.lease_generation,
                    )?;
                    let _ = sender.send(LiveTurnEvent::Stream {
                        seq,
                        line: rewritten_line,
                    });
                    continue;
                }
                if message.get("id").and_then(Value::as_str) != Some(rpc_id.as_str()) {
                    continue;
                }
                if let Some(error) = message.get("error") {
                    let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32603);
                    let message = error
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("agent returned an error");
                    break Ok(StoredTerminalResponse::from_error(code, message, error.get("data").cloned()));
                }
                break Ok(StoredTerminalResponse::from_result(
                    message.get("result").cloned().unwrap_or(Value::Null),
                ));
            }
        }
    }
}

fn persisted_terminal_response(
    store: &Store,
    request_id: &str,
) -> Result<Option<StoredTerminalResponse>, GatewayError> {
    Ok(store
        .get_turn(request_id)?
        .and_then(|turn| (turn.status != "in_progress").then_some(turn.response))
        .flatten())
}

async fn forward_request(
    live_session: &Arc<LiveSession>,
    gateway_session_id: &str,
    expected_id: &str,
    request: Value,
) -> Result<(Value, Vec<String>)> {
    {
        let mut stdin = live_session.stdin.lock().await;
        write_json_line(&mut *stdin, &request).await?;
    }
    let mut stdout = live_session.stdout.lock().await;
    read_expected_response(&mut stdout, expected_id, gateway_session_id).await
}

async fn forward_request_with_timeout(
    live_session: &Arc<LiveSession>,
    gateway_session_id: &str,
    expected_id: &str,
    request: Value,
    timeout: Duration,
) -> Result<(Value, Vec<String>)> {
    match tokio::time::timeout(
        timeout,
        forward_request(live_session, gateway_session_id, expected_id, request),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => {
            terminate_live_session(live_session).await;
            Err(anyhow!(
                "agent request {expected_id} timed out after {timeout:?}"
            ))
        }
    }
}

async fn spawn_agent(command: &AgentCommand) -> Result<SpawnedAgent> {
    let mut child = Command::new(&command.program);
    child
        .args(&command.args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = child
        .spawn()
        .with_context(|| format!("failed to spawn {}", command.program.display()))?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("agent stdin missing"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("agent stdout missing"))?;
    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => debug!(target: "acp-agent", line = %line, "agent stderr"),
                    Ok(None) => break,
                    Err(error) => {
                        debug!(target: "acp-agent", error = %error, "agent stderr read failed");
                        break;
                    }
                }
            }
        });
    }
    Ok(SpawnedAgent {
        child,
        stdin,
        stdout: BufReader::new(stdout).lines(),
    })
}

async fn initialize_agent(spawned: &mut SpawnedAgent) -> Result<()> {
    write_json_line(
        &mut spawned.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": "initialize",
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": {"name": "acp-gateway", "version": env!("CARGO_PKG_VERSION")},
                "clientCapabilities": {}
            }
        }),
    )
    .await?;
    read_expected_response(&mut spawned.stdout, "initialize", "initialize").await?;
    Ok(())
}

async fn initialize_agent_with_timeout(
    spawned: &mut SpawnedAgent,
    timeout: Duration,
) -> Result<()> {
    match tokio::time::timeout(timeout, initialize_agent(spawned)).await {
        Ok(result) => result,
        Err(_) => Err(anyhow!("agent initialize timed out after {timeout:?}")),
    }
}

async fn create_agent_session(
    spawned: &mut SpawnedAgent,
    cwd: &str,
    mcp_servers: &Value,
) -> Result<String> {
    write_json_line(
        &mut spawned.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": "session-new",
            "method": "session/new",
            "params": {
                "cwd": cwd,
                "mcpServers": mcp_servers,
            }
        }),
    )
    .await?;
    let (result, _) =
        read_expected_response(&mut spawned.stdout, "session-new", "session-new").await?;
    result
        .get("sessionId")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .ok_or_else(|| anyhow!("agent session/new did not return sessionId"))
}

async fn create_agent_session_with_timeout(
    spawned: &mut SpawnedAgent,
    cwd: &str,
    mcp_servers: &Value,
    timeout: Duration,
) -> Result<String> {
    match tokio::time::timeout(timeout, create_agent_session(spawned, cwd, mcp_servers)).await {
        Ok(result) => result,
        Err(_) => Err(anyhow!("agent session/new timed out after {timeout:?}")),
    }
}

async fn load_agent_session(
    spawned: &mut SpawnedAgent,
    agent_session_id: &str,
    cwd: &str,
    mcp_servers: &Value,
) -> Result<()> {
    write_json_line(
        &mut spawned.stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": "session-load",
            "method": "session/load",
            "params": {
                "sessionId": agent_session_id,
                "cwd": cwd,
                "mcpServers": mcp_servers,
            }
        }),
    )
    .await?;
    let _ =
        read_expected_response_ignoring_notifications(&mut spawned.stdout, "session-load").await?;
    Ok(())
}

async fn load_agent_session_with_timeout(
    spawned: &mut SpawnedAgent,
    agent_session_id: &str,
    cwd: &str,
    mcp_servers: &Value,
    timeout: Duration,
) -> Result<()> {
    match tokio::time::timeout(
        timeout,
        load_agent_session(spawned, agent_session_id, cwd, mcp_servers),
    )
    .await
    {
        Ok(result) => result,
        Err(_) => Err(anyhow!("agent session/load timed out after {timeout:?}")),
    }
}

async fn terminate_spawned_agent(spawned: &mut SpawnedAgent) {
    let _ = spawned.child.start_kill();
    let _ = spawned.child.wait().await;
}

async fn terminate_live_session(live_session: &Arc<LiveSession>) {
    let mut child = live_session.child.lock().await;
    let _ = child.start_kill();
    let _ = child.wait().await;
}

async fn ensure_turn_idle(
    live_session: &Arc<LiveSession>,
    session_id: &str,
) -> Result<(), GatewayError> {
    let active_turn = live_session.active_turn.lock().await;
    if let Some(turn) = active_turn.as_ref() {
        return Err(GatewayError::ActiveTurnConflict {
            session_id: session_id.to_string(),
            request_id: turn.request_id.clone(),
        });
    }
    Ok(())
}

async fn write_json_line<W>(writer: &mut W, value: &Value) -> Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    let line = serde_json::to_string(value)?;
    writer.write_all(line.as_bytes()).await?;
    writer.write_all(b"\n").await?;
    writer.flush().await?;
    Ok(())
}

async fn read_expected_response(
    lines: &mut Lines<BufReader<ChildStdout>>,
    expected_id: &str,
    gateway_session_id: &str,
) -> Result<(Value, Vec<String>)> {
    let mut notifications = Vec::new();
    loop {
        let Some(line) = lines.next_line().await? else {
            return Err(anyhow!("agent exited before response {expected_id}"));
        };
        let mut message: Value = serde_json::from_str(&line)?;
        if let Some(rewritten_line) = rewrite_session_update(&mut message, gateway_session_id)? {
            notifications.push(rewritten_line);
            continue;
        }
        if message.get("id").and_then(Value::as_str) != Some(expected_id) {
            continue;
        }
        if let Some(error) = message.get("error") {
            return Err(anyhow!("agent error on {expected_id}: {error}"));
        }
        return Ok((
            message.get("result").cloned().unwrap_or(Value::Null),
            notifications,
        ));
    }
}

async fn read_expected_response_ignoring_notifications(
    lines: &mut Lines<BufReader<ChildStdout>>,
    expected_id: &str,
) -> Result<Value> {
    loop {
        let Some(line) = lines.next_line().await? else {
            return Err(anyhow!("agent exited before response {expected_id}"));
        };
        let message: Value = serde_json::from_str(&line)?;
        if message.get("method").and_then(Value::as_str) == Some("session/update") {
            continue;
        }
        if message.get("id").and_then(Value::as_str) != Some(expected_id) {
            continue;
        }
        if let Some(error) = message.get("error") {
            return Err(anyhow!("agent error on {expected_id}: {error}"));
        }
        return Ok(message.get("result").cloned().unwrap_or(Value::Null));
    }
}

fn rewrite_session_update(message: &mut Value, gateway_session_id: &str) -> Result<Option<String>> {
    if message.get("method").and_then(Value::as_str) != Some("session/update") {
        return Ok(None);
    }
    if let Some(params) = message.get_mut("params").and_then(Value::as_object_mut) {
        params.insert(
            "sessionId".to_string(),
            Value::String(gateway_session_id.to_string()),
        );
    }
    Ok(Some(serde_json::to_string(message)?))
}
