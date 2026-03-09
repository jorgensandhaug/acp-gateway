use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use acp_shared::StoredTerminalResponse;
use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdout, Command},
    sync::{broadcast, mpsc},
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

struct SupervisorState {
    by_request: HashMap<String, Arc<LiveTurn>>,
    by_session: HashMap<String, String>,
}

pub(crate) struct Supervisor {
    store: Arc<Store>,
    command: AgentCommand,
    state: Mutex<SupervisorState>,
}

impl Supervisor {
    pub(crate) fn new(store: Arc<Store>, command: AgentCommand) -> Arc<Self> {
        Arc::new(Self {
            store,
            command,
            state: Mutex::new(SupervisorState {
                by_request: HashMap::new(),
                by_session: HashMap::new(),
            }),
        })
    }

    pub(crate) fn start_turn(
        self: &Arc<Self>,
        session: SessionRecord,
        request_id: String,
        prompt: Value,
    ) -> Result<Arc<LiveTurn>, GatewayError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
        if let Some(active_request_id) = state.by_session.get(&session.session_id) {
            return Err(GatewayError::ActiveTurnConflict {
                session_id: session.session_id.clone(),
                request_id: active_request_id.clone(),
            });
        }
        let (sender, _) = broadcast::channel(128);
        let (cancel_tx, cancel_rx) = mpsc::unbounded_channel();
        let live_turn = Arc::new(LiveTurn {
            request_id: request_id.clone(),
            session_id: session.session_id.clone(),
            sender,
            cancel_tx,
        });
        state.by_session.insert(session.session_id.clone(), request_id.clone());
        state.by_request.insert(request_id.clone(), live_turn.clone());
        drop(state);

        let supervisor = Arc::clone(self);
        let live_turn_for_task = live_turn.clone();
        tokio::spawn(async move {
            supervisor
                .run_turn(session, request_id, prompt, live_turn_for_task, cancel_rx)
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

    pub(crate) fn cancel_session(&self, session_id: &str) -> Result<Option<String>, GatewayError> {
        let state = self
            .state
            .lock()
            .map_err(|_| GatewayError::Internal(anyhow!("supervisor mutex poisoned")))?;
        let Some(request_id) = state.by_session.get(session_id).cloned() else {
            return Ok(None);
        };
        if let Some(turn) = state.by_request.get(&request_id) {
            let _ = turn.cancel_tx.send(());
        }
        Ok(Some(request_id))
    }

    async fn run_turn(
        self: Arc<Self>,
        session: SessionRecord,
        request_id: String,
        prompt: Value,
        live_turn: Arc<LiveTurn>,
        mut cancel_rx: mpsc::UnboundedReceiver<()>,
    ) {
        let terminal = match run_turn_inner(
            self.command.clone(),
            Arc::clone(&self.store),
            &session,
            &request_id,
            prompt,
            &live_turn.sender,
            &mut cancel_rx,
        )
        .await
        {
            Ok(terminal) => terminal,
            Err(error) => {
                warn!(request_id, error = %error, "turn failed");
                StoredTerminalResponse::from_error(-32603, error.to_string(), None)
            }
        };

        if let Err(error) = self.store.finalize_turn(&request_id, &terminal) {
            warn!(request_id, error = %error.message(), "failed to persist terminal response");
        }
        let _ = live_turn
            .sender
            .send(LiveTurnEvent::Terminal { terminal: terminal.clone() });
        self.remove_turn(&live_turn.session_id, &live_turn.request_id);
    }

    fn remove_turn(&self, session_id: &str, request_id: &str) {
        if let Ok(mut state) = self.state.lock() {
            state.by_request.remove(request_id);
            state.by_session.remove(session_id);
        }
    }
}

async fn run_turn_inner(
    command: AgentCommand,
    store: Arc<Store>,
    session: &SessionRecord,
    request_id: &str,
    prompt: Value,
    sender: &broadcast::Sender<LiveTurnEvent>,
    cancel_rx: &mut mpsc::UnboundedReceiver<()>,
) -> Result<StoredTerminalResponse> {
    let mut child = spawn_agent(&command)?;
    let mut stdin = child.stdin.take().ok_or_else(|| anyhow!("agent stdin missing"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("agent stdout missing"))?;
    if let Some(stderr) = child.stderr.take() {
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => debug!(target: "mock-agent", line = %line, "agent stderr"),
                    Ok(None) => break,
                    Err(error) => {
                        debug!(target: "mock-agent", error = %error, "agent stderr read failed");
                        break;
                    }
                }
            }
        });
    }

    let mut lines = BufReader::new(stdout).lines();
    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 0,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": {"name": "acp-gateway", "version": env!("CARGO_PKG_VERSION")},
                "clientCapabilities": {}
            }
        }),
    )
    .await?;
    read_expected_response(&mut lines, 0).await?;

    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
                "id": 1,
                "method": "session/new",
                "params": {
                "cwd": session.cwd.clone(),
                "mcpServers": session.mcp_servers.clone(),
            }
        }),
    )
    .await?;
    let new_result = read_expected_response(&mut lines, 1).await?;
    let inner_session_id = new_result
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("agent session/new did not return sessionId"))?
        .to_string();

    write_json_line(
        &mut stdin,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/prompt",
            "params": {
                "sessionId": inner_session_id,
                "prompt": prompt,
            }
        }),
    )
    .await?;

    let mut cancel_sent = false;
    let terminal = loop {
        tokio::select! {
            maybe_cancel = cancel_rx.recv(), if !cancel_sent => {
                if maybe_cancel.is_some() {
                    cancel_sent = true;
                    let cancel_line = json!({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": {
                            "sessionId": inner_session_id,
                        }
                    });
                    if let Err(error) = write_json_line(&mut stdin, &cancel_line).await {
                        warn!(request_id, error = %error, "failed to forward cancel; killing agent");
                        let _ = child.start_kill();
                    }
                }
            }
            next_line = lines.next_line() => {
                let Some(line) = next_line.context("failed to read agent stdout")? else {
                    break Err(anyhow!("agent exited before terminal response"));
                };
                let mut message: Value = serde_json::from_str(&line)
                    .with_context(|| format!("invalid agent jsonrpc line: {line}"))?;
                if message.get("method").and_then(Value::as_str) == Some("session/update") {
                    if let Some(params) = message.get_mut("params").and_then(Value::as_object_mut) {
                        params.insert(
                            "sessionId".to_string(),
                            Value::String(session.session_id.clone()),
                        );
                    }
                    let rewritten_line = serde_json::to_string(&message)?;
                    let seq = store.append_turn_stream_line(
                        request_id,
                        &session.session_id,
                        &rewritten_line,
                        true,
                    )?;
                    let _ = sender.send(LiveTurnEvent::Stream {
                        seq,
                        line: rewritten_line,
                    });
                    continue;
                }
                if message.get("id").and_then(Value::as_i64) == Some(2) {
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
    }?;

    let _ = child.start_kill();
    let _ = child.wait().await;
    Ok(terminal)
}

fn spawn_agent(command: &AgentCommand) -> Result<Child> {
    let mut child = Command::new(&command.program);
    child
        .args(&command.args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    child
        .spawn()
        .with_context(|| format!("failed to spawn {}", command.program.display()))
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
    expected_id: i64,
) -> Result<Value> {
    loop {
        let Some(line) = lines.next_line().await? else {
            return Err(anyhow!("agent exited before response {expected_id}"));
        };
        let message: Value = serde_json::from_str(&line)?;
        if message.get("id").and_then(Value::as_i64) != Some(expected_id) {
            continue;
        }
        if let Some(error) = message.get("error") {
            return Err(anyhow!("agent error on {expected_id}: {error}"));
        }
        return Ok(message.get("result").cloned().unwrap_or(Value::Null));
    }
}
