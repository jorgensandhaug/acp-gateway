use std::{sync::Arc, time::Duration};

use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::{watch, Mutex},
};
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<()> {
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
                                "loadSession": false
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
                send_json(
                    &stdout,
                    &json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "sessionId": format!("mock-{}", Uuid::new_v4()),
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
                tokio::spawn(async move {
                    let result = run_prompt(stdout, active_prompt, cancel_rx, id, &session_id, &final_text, delay_ms).await;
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
            Some(other) => {
                eprintln!("mock-acp-agent: unsupported method {other}");
            }
            None => {}
        }
    }

    Ok(())
}

async fn run_prompt(
    stdout: Arc<Mutex<BufWriter<tokio::io::Stdout>>>,
    active_prompt: Arc<Mutex<Option<watch::Sender<bool>>>>,
    mut cancel_rx: watch::Receiver<bool>,
    id: Value,
    session_id: &str,
    final_text: &str,
    delay_ms: u64,
) -> Result<()> {
    send_json(
        &stdout,
        &json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {
                        "type": "text",
                        "text": format!("mock: {}", final_text),
                    }
                }
            }
        }),
    )
    .await?;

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

    send_json(
        &stdout,
        &json!({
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
        }),
    )
    .await?;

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

async fn send_json(
    stdout: &Arc<Mutex<BufWriter<tokio::io::Stdout>>>,
    value: &Value,
) -> Result<()> {
    let mut guard = stdout.lock().await;
    let line = serde_json::to_string(value)?;
    guard.write_all(line.as_bytes()).await?;
    guard.write_all(b"\n").await?;
    guard.flush().await?;
    Ok(())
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
    let value_start = start + marker.len();
    let end = text[value_start..].find(']')?;
    text[value_start..value_start + end].parse().ok()
}

fn strip_markers(text: &str) -> String {
    text.split_whitespace()
        .filter(|chunk| !chunk.starts_with("[delay_ms="))
        .collect::<Vec<_>>()
        .join(" ")
}
