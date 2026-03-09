use std::{
    convert::Infallible,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use acp_shared::{
    notification_line, parse_openclaw_meta, parse_request_line, response_line,
    response_line_with_meta, JsonRpcId,
};
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header::CONTENT_TYPE, HeaderMap, HeaderValue},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use bytes::Bytes as StreamBytes;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::{wrappers::ReceiverStream, StreamExt};
use tracing::warn;

use crate::{
    agent::{AgentCommand, LiveTurnEvent, Supervisor},
    db::{SessionRecord, Store, TurnCreateOutcome, TurnRecord},
    error::GatewayError,
};

#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub database_path: PathBuf,
    pub agent_command: PathBuf,
    pub agent_args: Vec<String>,
}

#[derive(Clone)]
struct AppState {
    store: Arc<Store>,
    supervisor: Arc<Supervisor>,
}

pub struct GatewayHandle {
    local_addr: SocketAddr,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: JoinHandle<std::io::Result<()>>,
}

#[derive(Deserialize)]
struct SessionNewParams {
    cwd: String,
    #[serde(default, rename = "sessionId")]
    session_id: Option<String>,
    #[serde(default = "default_empty_array")]
    #[serde(rename = "mcpServers")]
    mcp_servers: Value,
    #[serde(default)]
    mode: Option<String>,
}

#[derive(Deserialize)]
struct SessionLoadParams {
    #[serde(rename = "sessionId")]
    session_id: String,
}

#[derive(Deserialize)]
struct SessionPromptParams {
    #[serde(rename = "sessionId")]
    session_id: String,
    prompt: Value,
}

#[derive(Deserialize)]
struct SessionCancelParams {
    #[serde(rename = "sessionId")]
    session_id: String,
}

#[derive(Deserialize)]
struct SessionSetModeParams {
    #[serde(rename = "sessionId")]
    session_id: String,
    #[serde(rename = "modeId")]
    mode_id: String,
}

#[derive(Deserialize)]
struct SessionSetConfigParams {
    #[serde(rename = "sessionId")]
    session_id: String,
    #[serde(rename = "configId")]
    config_id: String,
    value: Value,
}

#[derive(Deserialize)]
struct SessionCloseParams {
    #[serde(rename = "sessionId")]
    session_id: String,
}

pub async fn spawn_gateway(listener: TcpListener, config: GatewayConfig) -> anyhow::Result<GatewayHandle> {
    let store = Arc::new(Store::open(&config.database_path)?);
    let supervisor = Supervisor::new(
        Arc::clone(&store),
        AgentCommand {
            program: config.agent_command,
            args: config.agent_args,
        },
    );
    let state = Arc::new(AppState { store, supervisor });
    let app = Router::new()
        .route("/health", get(health))
        .route("/acp", post(acp))
        .with_state(state);

    let local_addr = listener.local_addr()?;
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let join_handle = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    Ok(GatewayHandle {
        local_addr,
        shutdown_tx: Some(shutdown_tx),
        join_handle,
    })
}

impl GatewayHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        if let Some(shutdown_tx) = self.shutdown_tx.take() {
            let _ = shutdown_tx.send(());
        }
        match tokio::time::timeout(Duration::from_secs(2), &mut self.join_handle).await {
            Ok(result) => {
                result??;
                Ok(())
            }
            Err(_) => {
                self.join_handle.abort();
                Ok(())
            }
        }
    }

    pub async fn wait(self) -> anyhow::Result<()> {
        self.join_handle.await??;
        Ok(())
    }
}

async fn health() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

async fn acp(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
    let (tx, rx) = mpsc::channel::<String>(64);
    tokio::spawn(async move {
        process_body(state, body, tx).await;
    });

    let stream = ReceiverStream::new(rx).map(|line| Ok::<StreamBytes, Infallible>(StreamBytes::from(format!("{line}\n"))));
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-ndjson"));
    (headers, Body::from_stream(stream)).into_response()
}

async fn process_body(state: Arc<AppState>, body: Bytes, tx: mpsc::Sender<String>) {
    let body_text = match String::from_utf8(body.to_vec()) {
        Ok(text) => text,
        Err(error) => {
            let _ = tx
                .send(GatewayError::InvalidParams(format!(
                    "request body must be utf-8 ndjson: {error}"
                ))
                .to_jsonrpc_line(None))
                .await;
            return;
        }
    };

    for raw_line in body_text.lines() {
        if raw_line.trim().is_empty() {
            continue;
        }
        match parse_request_line(raw_line) {
            Ok(request) => {
                let request_id = request.id.clone();
                if let Err(error) = dispatch_request(Arc::clone(&state), request, &tx).await {
                    let _ = tx.send(error.to_jsonrpc_line(request_id)).await;
                }
            }
            Err(error) => {
                let _ = tx
                    .send(
                        GatewayError::InvalidParams(format!("invalid json-rpc line: {error}"))
                            .to_jsonrpc_line(None),
                    )
                    .await;
            }
        }
    }
}

async fn dispatch_request(
    state: Arc<AppState>,
    request: acp_shared::JsonRpcRequest,
    tx: &mpsc::Sender<String>,
) -> Result<(), GatewayError> {
    let request_id = request.id.clone();
    let meta = parse_openclaw_meta(&request.params);
    match request.method.as_str() {
        "initialize" => {
            if let Some(id) = request_id {
                let response_meta = meta
                    .draft_revision
                    .as_ref()
                    .map(|draft_revision| json!({ "openclawDraftRevision": draft_revision }));
                send_line(
                    tx,
                    response_line_with_meta(
                        id,
                        json!({
                            "protocolVersion": 1,
                            "agentCapabilities": {
                                "loadSession": true
                            }
                        }),
                        response_meta,
                    )
                    .map_err(GatewayError::from)?,
                )
                .await?;
            }
            Ok(())
        }
        "session/new" => {
            let params: SessionNewParams = parse_params(request.params)?;
            let requested_session_id = resolve_session_key(&meta, params.session_id.as_deref())?;
            let client_id = require_client_id(meta.client_id)?;
            let session = state
                .store
                .create_session(
                    requested_session_id.as_deref(),
                    &params.cwd,
                    &params.mcp_servers,
                    &client_id,
                    params.mode.as_deref(),
                )
                ?;
            if let Some(id) = request_id {
                send_line(tx, response_line(id, session.new_result()).map_err(GatewayError::from)?).await?;
            }
            Ok(())
        }
        "session/load" => {
            let params: SessionLoadParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let session = state
                .store
                .load_session(&params.session_id, &client_id)
                ?;
            let history = state
                .store
                .list_session_history_lines(&params.session_id)
                ?;
            for line in history {
                send_line(tx, line).await?;
            }
            if let Some(id) = request_id {
                send_line(tx, response_line(id, session.load_result()).map_err(GatewayError::from)?).await?;
            }
            Ok(())
        }
        "session/prompt" => {
            let params: SessionPromptParams = parse_params(request.params.clone())?;
            let client_id = require_client_id(meta.client_id)?;
            let openclaw_request_id = require_request_id(meta.request_id)?;
            let session = state
                .store
                .ensure_writer(&params.session_id, &client_id)
                ?;

            let outcome = state
                .store
                .create_turn(
                    &openclaw_request_id,
                    &params.session_id,
                    &client_id,
                    &params.prompt,
                )
                ?;

            match outcome {
                TurnCreateOutcome::Existing(turn) => {
                    replay_turn(state, &turn, request_id, tx).await?;
                    Ok(())
                }
                TurnCreateOutcome::Created => {
                    let history_lines = user_prompt_history(&params.session_id, &params.prompt)?;
                    state
                        .store
                        .append_session_history_lines(&params.session_id, &history_lines)
                        ?;
                    let live_turn = match state
                        .supervisor
                        .start_turn(session, openclaw_request_id.clone(), params.prompt.clone())
                    {
                        Ok(turn) => turn,
                        Err(error) => {
                            let terminal = acp_shared::StoredTerminalResponse::from_error(
                                error.code(),
                                error.message(),
                                error.data(),
                            );
                            if let Err(store_error) = state.store.finalize_turn(&openclaw_request_id, &terminal) {
                                warn!(request_id = %openclaw_request_id, error = %store_error.message(), "failed to persist startup error");
                            }
                            if let Some(id) = request_id {
                                send_line(tx, terminal.to_line(id).map_err(GatewayError::from)?).await?;
                            }
                            return Ok(());
                        }
                    };
                    replay_live_turn(state, &openclaw_request_id, request_id, live_turn, tx).await?;
                    Ok(())
                }
            }
        }
        "session/cancel" => {
            let params: SessionCancelParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            state
                .store
                .ensure_writer(&params.session_id, &client_id)
                ?;
            if let Some(active_request_id) = state
                .supervisor
                .cancel_session(&params.session_id)
                ?
            {
                state
                    .store
                    .mark_cancel_requested(&active_request_id)
                    ?;
            }
            if let Some(id) = request_id {
                send_line(tx, response_line(id, Value::Null).map_err(GatewayError::from)?).await?;
            }
            Ok(())
        }
        "session/set_mode" => {
            let params: SessionSetModeParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let session = state
                .store
                .set_mode(&params.session_id, &client_id, &params.mode_id)
                ?;
            let update_line = current_mode_update(&session)?;
            state
                .store
                .append_session_history_lines(&params.session_id, &[update_line.clone()])
                ?;
            send_line(tx, update_line).await?;
            if let Some(id) = request_id {
                send_line(tx, response_line(id, session.mode_result()).map_err(GatewayError::from)?).await?;
            }
            Ok(())
        }
        "session/set_config_option" => {
            let params: SessionSetConfigParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let session = state
                .store
                .set_config_option(&params.session_id, &client_id, &params.config_id, params.value)
                ?;
            let update_line = config_options_update(&session)?;
            state
                .store
                .append_session_history_lines(&params.session_id, &[update_line.clone()])
                ?;
            send_line(tx, update_line).await?;
            if let Some(id) = request_id {
                send_line(tx, response_line(id, session.config_result()).map_err(GatewayError::from)?).await?;
            }
            Ok(())
        }
        "session/close" => {
            let params: SessionCloseParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let _ = state.supervisor.cancel_session(&params.session_id);
            state
                .store
                .close_session(&params.session_id, &client_id)
                ?;
            if let Some(id) = request_id {
                send_line(tx, response_line(id, Value::Null).map_err(GatewayError::from)?).await?;
            }
            Ok(())
        }
        _ => {
            Err(GatewayError::InvalidParams(format!(
                "unsupported method {}",
                request.method
            )))
        }
    }
}

async fn replay_turn(
    state: Arc<AppState>,
    turn: &TurnRecord,
    rpc_id: Option<JsonRpcId>,
    tx: &mpsc::Sender<String>,
) -> Result<(), GatewayError> {
    if turn.status == "in_progress" {
        let live_turn = state
            .supervisor
            .get_turn(&turn.request_id)
            .ok_or_else(|| GatewayError::Internal(anyhow::anyhow!(
                "turn {} is marked in_progress but has no live process",
                turn.request_id
            )))?;
        replay_live_turn(state, &turn.request_id, rpc_id, live_turn, tx).await
    } else {
        let stream_lines = state
            .store
            .list_turn_stream_lines(&turn.request_id)
            ?;
        for (_, line) in stream_lines {
            send_line(tx, line).await?;
        }
        if let (Some(id), Some(terminal)) = (rpc_id, turn.response.clone()) {
            send_line(tx, terminal.to_line(id).map_err(GatewayError::from)?).await?;
        }
        Ok(())
    }
}

async fn replay_live_turn(
    state: Arc<AppState>,
    request_id: &str,
    rpc_id: Option<JsonRpcId>,
    live_turn: Arc<crate::agent::LiveTurn>,
    tx: &mpsc::Sender<String>,
) -> Result<(), GatewayError> {
    let mut receiver = live_turn.sender.subscribe();
    let stored_lines = state
        .store
        .list_turn_stream_lines(request_id)
        ?;
    let mut last_seq = 0_i64;
    for (seq, line) in stored_lines {
        last_seq = seq;
        send_line(tx, line).await?;
    }

    if let Some(turn) = state.store.get_turn(request_id)? {
        if turn.status != "in_progress" {
            if let (Some(id), Some(terminal)) = (rpc_id, turn.response) {
                send_line(tx, terminal.to_line(id).map_err(GatewayError::from)?).await?;
            }
            return Ok(());
        }
    }

    loop {
        match receiver.recv().await {
            Ok(LiveTurnEvent::Stream { seq, line }) => {
                if seq <= last_seq {
                    continue;
                }
                last_seq = seq;
                send_line(tx, line).await?;
            }
            Ok(LiveTurnEvent::Terminal { terminal }) => {
                if let Some(id) = rpc_id {
                    send_line(tx, terminal.to_line(id).map_err(GatewayError::from)?).await?;
                }
                return Ok(());
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                let refreshed = state.store.list_turn_stream_lines(request_id)?;
                for (seq, line) in refreshed {
                    if seq <= last_seq {
                        continue;
                    }
                    last_seq = seq;
                    send_line(tx, line).await?;
                }
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                let turn = state.store.get_turn(request_id)?.ok_or_else(|| {
                    GatewayError::Internal(anyhow::anyhow!(
                        "turn {} disappeared during replay",
                        request_id
                    ))
                })?;
                if let (Some(id), Some(terminal)) = (rpc_id, turn.response) {
                    send_line(tx, terminal.to_line(id).map_err(GatewayError::from)?).await?;
                    return Ok(());
                }
                return Err(GatewayError::Internal(anyhow::anyhow!(
                    "turn {} closed without terminal response",
                    request_id
                )));
            }
        }
    }
}

async fn send_line(tx: &mpsc::Sender<String>, line: String) -> Result<(), GatewayError> {
    tx.send(line)
        .await
        .map_err(|_| GatewayError::Internal(anyhow::anyhow!("response stream was dropped")))
}

fn parse_params<T: for<'de> Deserialize<'de>>(params: Value) -> Result<T, GatewayError> {
    serde_json::from_value(params)
        .map_err(|error| GatewayError::InvalidParams(format!("invalid params: {error}")))
}

fn require_client_id(client_id: Option<String>) -> Result<String, GatewayError> {
    client_id.ok_or_else(|| {
        GatewayError::InvalidParams("_meta.openclawClientId is required".to_string())
    })
}

fn require_request_id(request_id: Option<String>) -> Result<String, GatewayError> {
    request_id.ok_or_else(|| {
        GatewayError::InvalidParams("_meta.openclawRequestId is required".to_string())
    })
}

fn resolve_session_key(
    meta: &acp_shared::OpenClawMeta,
    params_session_id: Option<&str>,
) -> Result<Option<String>, GatewayError> {
    if let (Some(meta_session_id), Some(meta_session_key)) = (&meta.session_id, &meta.session_key) {
        if meta_session_id != meta_session_key {
            return Err(GatewayError::InvalidParams(
                "_meta.openclawSessionId and _meta.openclawSessionKey must match".to_string(),
            ));
        }
    }
    let requested = meta
        .session_key
        .clone()
        .or_else(|| meta.session_id.clone())
        .or_else(|| params_session_id.map(ToOwned::to_owned));
    Ok(requested)
}

fn user_prompt_history(session_id: &str, prompt: &Value) -> Result<Vec<String>, GatewayError> {
    let items = prompt.as_array().ok_or_else(|| {
        GatewayError::InvalidParams("session/prompt params.prompt must be an array".to_string())
    })?;
    let mut lines = Vec::with_capacity(items.len());
    for item in items {
        lines.push(
            notification_line(
                "session/update",
                json!({
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "user_message_chunk",
                        "content": item,
                    }
                }),
            )
            .map_err(GatewayError::from)?,
        );
    }
    Ok(lines)
}

fn current_mode_update(session: &SessionRecord) -> Result<String, GatewayError> {
    notification_line(
        "session/update",
        json!({
            "sessionId": session.session_id,
            "update": {
                "sessionUpdate": "current_mode_update",
                "currentModeId": session.mode_id,
            }
        }),
    )
    .map_err(GatewayError::from)
}

fn config_options_update(session: &SessionRecord) -> Result<String, GatewayError> {
    notification_line(
        "session/update",
        json!({
            "sessionId": session.session_id,
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": session.config_result()["configOptions"].clone(),
            }
        }),
    )
    .map_err(GatewayError::from)
}

fn default_empty_array() -> Value {
    Value::Array(Vec::new())
}
