use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{anyhow, Result};
use clap::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::{watch, Mutex},
};
use uuid::Uuid;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long, default_value_os_t = default_state_dir())]
    state_dir: PathBuf,
    #[arg(long)]
    log_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MockSessionState {
    current_mode_id: String,
    config_options: HashMap<String, String>,
    history: Vec<Value>,
}

struct PromptTask {
    id: Value,
    state_dir: PathBuf,
    session_id: String,
    final_text: String,
    delay_ms: u64,
    session: MockSessionState,
}

impl Default for MockSessionState {
    fn default() -> Self {
        Self {
            current_mode_id: "prompt".to_string(),
            config_options: HashMap::from([("verbosity".to_string(), "balanced".to_string())]),
            history: Vec::new(),
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedState {
    sessions: HashMap<String, MockSessionState>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    fs::create_dir_all(&args.state_dir)?;
    append_log(
        args.log_path.as_deref(),
        json!({
            "event": "process_started",
            "pid": std::process::id(),
        }),
    )?;

    let stdout = Arc::new(Mutex::new(BufWriter::new(tokio::io::stdout())));
    let active_prompt = Arc::new(Mutex::new(None::<watch::Sender<bool>>));
    let mut lines = BufReader::new(tokio::io::stdin()).lines();

    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let message: Value = match serde_json::from_str(&line) {
            Ok(message) => message,
            Err(error) => {
                eprintln!("mock-acp-agent: invalid jsonrpc line: {error}");
                continue;
            }
        };
        let method = message
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        append_log(
            args.log_path.as_deref(),
            json!({
                "event": "method",
                "method": method,
                "pid": std::process::id(),
            }),
        )?;
        match message.get("method").and_then(Value::as_str) {
            Some("initialize") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("initialize missing id"))?;
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": 1,
                            "agentCapabilities": {
                                "loadSession": true
                            }
                        }
                    }),
                )
                .await?;
            }
            Some("session/new") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("session/new missing id"))?;
                let session_id = format!("mock-{}", Uuid::new_v4());
                let mut state = load_state(&args.state_dir)?;
                state
                    .sessions
                    .entry(session_id.clone())
                    .or_insert_with(MockSessionState::default);
                save_state(&args.state_dir, &state)?;
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "sessionId": session_id,
                        }
                    }),
                )
                .await?;
            }
            Some("session/load") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("session/load missing id"))?;
                let session_id = message
                    .get("params")
                    .and_then(|params| params.get("sessionId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/load missing sessionId"))?
                    .to_string();
                let state = load_state(&args.state_dir)?;
                let Some(session) = state.sessions.get(&session_id).cloned() else {
                    send_json(
                        &stdout,
                        &json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": "session_not_found",
                                "message": format!("session {session_id} not found"),
                                "data": { "reason": "session_not_found" }
                            }
                        }),
                    )
                    .await?;
                    continue;
                };
                for entry in &session.history {
                    send_json(&stdout, entry).await?;
                }
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "modes": {
                                "currentModeId": session.current_mode_id,
                                "availableModes": [
                                    {"id": "prompt", "name": "Prompt"},
                                    {"id": "steer", "name": "Steer"}
                                ]
                            },
                            "configOptions": session.config_options.iter().map(|(config_id, value)| {
                                json!({
                                    "type": "select",
                                    "id": config_id,
                                    "name": config_id,
                                    "currentValue": value,
                                    "options": [
                                        {"value": "concise", "name": "Concise"},
                                        {"value": "balanced", "name": "Balanced"},
                                        {"value": "verbose", "name": "Verbose"}
                                    ]
                                })
                            }).collect::<Vec<_>>(),
                        }
                    }),
                )
                .await?;
            }
            Some("session/set_mode") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("session/set_mode missing id"))?;
                let session_id = message
                    .get("params")
                    .and_then(|params| params.get("sessionId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/set_mode missing sessionId"))?
                    .to_string();
                let mode_id = message
                    .get("params")
                    .and_then(|params| params.get("modeId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/set_mode missing modeId"))?
                    .to_string();
                let mut state = load_state(&args.state_dir)?;
                let session = state
                    .sessions
                    .get_mut(&session_id)
                    .ok_or_else(|| anyhow!("unknown session {session_id}"))?;
                session.current_mode_id = mode_id.clone();
                let current_mode_id = session.current_mode_id.clone();
                let notification = json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "current_mode_update",
                            "currentModeId": mode_id,
                        }
                    }
                });
                session.history.push(notification.clone());
                save_state(&args.state_dir, &state)?;
                send_json(&stdout, &notification).await?;
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "modes": {
                                "currentModeId": current_mode_id,
                                "availableModes": [
                                    {"id": "prompt", "name": "Prompt"},
                                    {"id": "steer", "name": "Steer"}
                                ]
                            }
                        }
                    }),
                )
                .await?;
            }
            Some("session/set_config_option") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("session/set_config_option missing id"))?;
                let session_id = message
                    .get("params")
                    .and_then(|params| params.get("sessionId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/set_config_option missing sessionId"))?
                    .to_string();
                let config_id = message
                    .get("params")
                    .and_then(|params| params.get("configId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/set_config_option missing configId"))?
                    .to_string();
                let value = message
                    .get("params")
                    .and_then(|params| params.get("value"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/set_config_option missing string value"))?
                    .to_string();
                let mut state = load_state(&args.state_dir)?;
                let session = state
                    .sessions
                    .get_mut(&session_id)
                    .ok_or_else(|| anyhow!("unknown session {session_id}"))?;
                session
                    .config_options
                    .insert(config_id.clone(), value.clone());
                let notification = json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "config_option_update",
                            "configOptions": [
                                {
                                    "type": "select",
                                    "id": config_id,
                                    "name": config_id,
                                    "currentValue": value,
                                    "options": [
                                        {"value": "concise", "name": "Concise"},
                                        {"value": "balanced", "name": "Balanced"},
                                        {"value": "verbose", "name": "Verbose"}
                                    ]
                                }
                            ],
                        }
                    }
                });
                session.history.push(notification.clone());
                save_state(&args.state_dir, &state)?;
                send_json(&stdout, &notification).await?;
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "configOptions": [
                                {
                                    "type": "select",
                                    "id": config_id,
                                    "name": config_id,
                                    "currentValue": value,
                                    "options": [
                                        {"value": "concise", "name": "Concise"},
                                        {"value": "balanced", "name": "Balanced"},
                                        {"value": "verbose", "name": "Verbose"}
                                    ]
                                }
                            ]
                        }
                    }),
                )
                .await?;
            }
            Some("session/prompt") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("session/prompt missing id"))?;
                let session_id = message
                    .get("params")
                    .and_then(|params| params.get("sessionId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/prompt missing sessionId"))?
                    .to_string();
                let prompt_text = message
                    .get("params")
                    .and_then(|params| params.get("prompt"))
                    .map(extract_prompt_text)
                    .unwrap_or_default();
                let delay_ms = extract_delay_ms(&prompt_text).unwrap_or(100);
                let final_text = strip_markers(&prompt_text);

                let state = load_state(&args.state_dir)?;
                let session = state
                    .sessions
                    .get(&session_id)
                    .cloned()
                    .ok_or_else(|| anyhow!("unknown session {session_id}"))?;

                let mut guard = active_prompt.lock().await;
                if guard.is_some() {
                    send_json(
                        &stdout,
                        &json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32010,
                                "message": "mock agent only supports one active prompt"
                            }
                        }),
                    )
                    .await?;
                    continue;
                }
                let (cancel_tx, cancel_rx) = watch::channel(false);
                *guard = Some(cancel_tx);
                drop(guard);

                let stdout = Arc::clone(&stdout);
                let active_prompt = Arc::clone(&active_prompt);
                let state_dir = args.state_dir.clone();
                tokio::spawn(async move {
                    let result = run_prompt(
                        stdout,
                        active_prompt,
                        cancel_rx,
                        PromptTask {
                            id,
                            state_dir,
                            session_id,
                            final_text,
                            delay_ms,
                            session,
                        },
                    )
                    .await;
                    if let Err(error) = result {
                        eprintln!("mock-acp-agent prompt failed: {error}");
                    }
                });
            }
            Some("session/cancel") => {
                let guard = active_prompt.lock().await;
                if let Some(cancel_tx) = guard.as_ref() {
                    let _ = cancel_tx.send(true);
                }
            }
            Some("session/close") => {
                let id = message
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("session/close missing id"))?;
                let session_id = message
                    .get("params")
                    .and_then(|params| params.get("sessionId"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| anyhow!("session/close missing sessionId"))?
                    .to_string();
                let mut state = load_state(&args.state_dir)?;
                state.sessions.remove(&session_id);
                save_state(&args.state_dir, &state)?;
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": Value::Null,
                    }),
                )
                .await?;
            }
            Some(other) => {
                eprintln!("mock-acp-agent: unsupported method {other}");
            }
            None => {}
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_prompt(
    stdout: Arc<Mutex<BufWriter<tokio::io::Stdout>>>,
    active_prompt: Arc<Mutex<Option<watch::Sender<bool>>>>,
    mut cancel_rx: watch::Receiver<bool>,
    task: PromptTask,
) -> Result<()> {
    let PromptTask {
        id,
        state_dir,
        session_id,
        final_text,
        delay_ms,
        session,
    } = task;
    let verbosity = session
        .config_options
        .get("verbosity")
        .cloned()
        .unwrap_or_else(|| "balanced".to_string());
    let first_chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!("mock[{}|{}]: {}", session.current_mode_id, verbosity, final_text),
                }
            }
        }
    });
    append_history_entry(&state_dir, &session_id, first_chunk.clone())?;
    send_json(&stdout, &first_chunk).await?;

    let delay = tokio::time::sleep(Duration::from_millis(delay_ms));
    tokio::pin!(delay);
    tokio::select! {
        _ = &mut delay => {}
        _ = wait_for_cancel(&mut cancel_rx) => {
            send_json(
                &stdout,
                &json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "stopReason": "cancelled"
                    }
                }),
            ).await?;
            *active_prompt.lock().await = None;
            return Ok(());
        }
    }

    let second_chunk = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!(" done [{}]", final_text),
                }
            }
        }
    });
    append_history_entry(&state_dir, &session_id, second_chunk.clone())?;
    send_json(&stdout, &second_chunk).await?;

    if *cancel_rx.borrow() {
        send_json(
            &stdout,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "stopReason": "cancelled"
                }
            }),
        )
        .await?;
    } else {
        send_json(
            &stdout,
            &json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "stopReason": "end_turn"
                }
            }),
        )
        .await?;
    }
    *active_prompt.lock().await = None;
    Ok(())
}

async fn wait_for_cancel(cancel_rx: &mut watch::Receiver<bool>) {
    loop {
        if *cancel_rx.borrow() {
            return;
        }
        if cancel_rx.changed().await.is_err() {
            return;
        }
    }
}

async fn send_json(stdout: &Arc<Mutex<BufWriter<tokio::io::Stdout>>>, value: &Value) -> Result<()> {
    let mut guard = stdout.lock().await;
    let line = serde_json::to_string(value)?;
    guard.write_all(line.as_bytes()).await?;
    guard.write_all(b"\n").await?;
    guard.flush().await?;
    Ok(())
}

fn load_state(state_dir: &Path) -> Result<PersistedState> {
    let path = state_dir.join("sessions.json");
    if !path.exists() {
        return Ok(PersistedState::default());
    }
    Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
}

fn save_state(state_dir: &Path, state: &PersistedState) -> Result<()> {
    fs::create_dir_all(state_dir)?;
    let path = state_dir.join("sessions.json");
    fs::write(path, serde_json::to_vec_pretty(state)?)?;
    Ok(())
}

fn append_history_entry(state_dir: &Path, session_id: &str, entry: Value) -> Result<()> {
    let mut state = load_state(state_dir)?;
    let session = state
        .sessions
        .get_mut(session_id)
        .ok_or_else(|| anyhow!("unknown session {session_id}"))?;
    session.history.push(entry);
    save_state(state_dir, &state)
}

fn append_log(log_path: Option<&Path>, entry: Value) -> Result<()> {
    let Some(log_path) = log_path else {
        return Ok(());
    };
    if let Some(parent) = log_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut line = serde_json::to_string(&entry)?;
    line.push('\n');
    fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?
        .write_all(line.as_bytes())?;
    Ok(())
}

fn default_state_dir() -> PathBuf {
    if let Some(tmpdir) = std::env::var_os("TMPDIR") {
        return PathBuf::from(tmpdir).join("mock-acp-agent-state");
    }
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join(".mock-acp-agent-state")
}

fn extract_prompt_text(prompt: &Value) -> String {
    prompt
        .as_array()
        .into_iter()
        .flat_map(|items| items.iter())
        .filter_map(|item| item.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

fn extract_delay_ms(text: &str) -> Option<u64> {
    let marker = "[delay_ms=";
    let start = text.find(marker)?;
    let tail = &text[start + marker.len()..];
    let end = tail.find(']')?;
    tail[..end].parse().ok()
}

fn strip_markers(text: &str) -> String {
    let mut result = text.to_string();
    while let Some(start) = result.find("[delay_ms=") {
        let Some(rel_end) = result[start..].find(']') else {
            break;
        };
        let end = start + rel_end + 1;
        result.replace_range(start..end, "");
    }
    result.trim().to_string()
}
