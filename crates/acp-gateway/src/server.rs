use std::{
    convert::Infallible,
    env, fs,
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use acp_shared::{
    notification_line, parse_openclaw_meta, parse_request_value, response_line, JsonRpcId,
};
use anyhow::anyhow;
use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{
        header::{ALLOW, CACHE_CONTROL, CONTENT_TYPE},
        HeaderMap, HeaderValue, StatusCode,
    },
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
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    agent::{AgentCommand, LiveTurnEvent, Supervisor},
    db::{SessionLease, SessionRecord, Store, TurnCreateOutcome, TurnRecord},
    error::GatewayError,
};

const SUPPORTED_PROTOCOL_VERSION: u16 = 1;
pub const DEFAULT_IDLE_SESSION_TTL: Duration = Duration::from_secs(300);
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(900);
const REPLAY_PAGE_SIZE: usize = 256;

#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub database_path: PathBuf,
    pub agent_command: PathBuf,
    pub agent_args: Vec<String>,
    pub idle_session_ttl: Duration,
    pub lease_ttl: Duration,
    pub agent_startup_timeout: Duration,
    pub agent_control_timeout: Duration,
    pub graceful_shutdown_timeout: Duration,
    pub allow_unsafe_public_listen: bool,
}

#[derive(Clone)]
struct AppState {
    store: Arc<Store>,
    supervisor: Arc<Supervisor>,
    agent_command: PathBuf,
}

pub struct GatewayHandle {
    local_addr: SocketAddr,
    shutdown_timeout: Duration,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: JoinHandle<std::io::Result<()>>,
}

#[derive(Deserialize)]
struct InitializeParams {
    #[serde(rename = "protocolVersion")]
    protocol_version: u16,
}

#[derive(Deserialize)]
struct SessionNewParams {
    #[serde(default)]
    cwd: Option<String>,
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
    #[serde(default)]
    cwd: Option<String>,
    #[serde(rename = "mcpServers")]
    mcp_servers: Option<Value>,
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

enum RpcHttpResponse {
    Accepted,
    Json(Value),
    Sse(mpsc::Receiver<String>),
}

pub async fn spawn_gateway(
    listener: TcpListener,
    config: GatewayConfig,
) -> anyhow::Result<GatewayHandle> {
    validate_agent_command(&config.agent_command)?;
    let store = Arc::new(Store::open(&config.database_path, config.lease_ttl)?);
    let supervisor = Supervisor::new(
        Arc::clone(&store),
        AgentCommand {
            program: config.agent_command.clone(),
            args: config.agent_args,
        },
        config.idle_session_ttl,
        config.agent_startup_timeout,
        config.agent_control_timeout,
    );
    let state = Arc::new(AppState {
        store,
        supervisor,
        agent_command: config.agent_command,
    });
    let app = Router::new()
        .route("/livez", get(livez))
        .route("/readyz", get(readyz))
        .route("/health", get(readyz))
        .route("/acp", post(acp).get(acp_get))
        .with_state(Arc::clone(&state));

    let local_addr = listener.local_addr()?;
    validate_bound_listen(local_addr, config.allow_unsafe_public_listen)?;
    info!(listen = %local_addr, "gateway listener ready");
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let supervisor = Arc::clone(&state.supervisor);
    let join_handle = tokio::spawn(async move {
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        supervisor.shutdown_all().await;
        result
    });

    Ok(GatewayHandle {
        local_addr,
        shutdown_timeout: config.graceful_shutdown_timeout,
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
        match tokio::time::timeout(self.shutdown_timeout, &mut self.join_handle).await {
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

    pub async fn wait(&mut self) -> anyhow::Result<()> {
        (&mut self.join_handle).await??;
        Ok(())
    }
}

async fn livez() -> impl IntoResponse {
    Json(json!({
        "status": "alive",
        "authMode": "none",
        "networkExposure": "trusted-tailnet-only",
    }))
}

async fn readyz(State(state): State<Arc<AppState>>) -> Response {
    let mut checks = serde_json::Map::new();
    let mut ready = true;

    match state.store.readiness_check() {
        Ok(()) => {
            checks.insert("database".to_string(), json!({"status": "ok"}));
        }
        Err(error) => {
            ready = false;
            checks.insert(
                "database".to_string(),
                json!({"status": "failed", "error": error.to_string()}),
            );
        }
    }

    match validate_agent_command(&state.agent_command) {
        Ok(()) => {
            checks.insert("agentCommand".to_string(), json!({"status": "ok"}));
        }
        Err(error) => {
            ready = false;
            checks.insert(
                "agentCommand".to_string(),
                json!({"status": "failed", "error": error.message()}),
            );
        }
    }

    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    json_response(
        status,
        json!({
            "status": if ready { "ready" } else { "degraded" },
            "authMode": "none",
            "networkExposure": "trusted-tailnet-only",
            "checks": checks,
        }),
    )
}

async fn acp_get() -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(ALLOW, HeaderValue::from_static("POST"));
    (StatusCode::METHOD_NOT_ALLOWED, headers).into_response()
}

async fn acp(State(state): State<Arc<AppState>>, body: Bytes) -> Response {
    let request = match parse_http_request(&body) {
        Ok(request) => request,
        Err(error) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                jsonrpc_value(error.to_jsonrpc_line(None)),
            );
        }
    };

    let rpc_id = request.id.clone();
    match dispatch_request(Arc::clone(&state), request).await {
        Ok(response) => into_http_response(response),
        Err(error) => json_response(StatusCode::OK, jsonrpc_value(error.to_jsonrpc_line(rpc_id))),
    }
}

fn parse_http_request(body: &Bytes) -> Result<acp_shared::JsonRpcRequest, GatewayError> {
    let value: Value = serde_json::from_slice(body).map_err(|error| {
        GatewayError::InvalidParams(format!("invalid json-rpc payload: {error}"))
    })?;
    if value.is_array() {
        return Err(GatewayError::InvalidParams(
            "JSON-RPC batch requests are not supported on this endpoint".to_string(),
        ));
    }
    parse_request_value(value)
        .map_err(|error| GatewayError::InvalidParams(format!("invalid json-rpc request: {error}")))
}

fn into_http_response(response: RpcHttpResponse) -> Response {
    match response {
        RpcHttpResponse::Accepted => StatusCode::ACCEPTED.into_response(),
        RpcHttpResponse::Json(value) => json_response(StatusCode::OK, value),
        RpcHttpResponse::Sse(rx) => sse_response(rx),
    }
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    (status, headers, value.to_string()).into_response()
}

fn sse_response(rx: mpsc::Receiver<String>) -> Response {
    let stream = ReceiverStream::new(rx).map(|line| {
        Ok::<StreamBytes, Infallible>(StreamBytes::from(format!(
            "event: message\ndata: {line}\n\n"
        )))
    });
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    headers.insert(
        CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-transform"),
    );
    (headers, Body::from_stream(stream)).into_response()
}

fn jsonrpc_value(line: String) -> Value {
    serde_json::from_str(&line).unwrap_or_else(|_| {
        json!({
            "jsonrpc": "2.0",
            "id": Value::Null,
            "error": {
                "code": -32603,
                "message": "failed to serialize JSON-RPC response",
            }
        })
    })
}

async fn dispatch_request(
    state: Arc<AppState>,
    request: acp_shared::JsonRpcRequest,
) -> Result<RpcHttpResponse, GatewayError> {
    let request_id = request.id.clone();
    let meta = parse_openclaw_meta(&request.params);
    match request.method.as_str() {
        "initialize" => {
            validate_initialize_request(request.params)?;
            let Some(id) = request_id else {
                return Ok(RpcHttpResponse::Accepted);
            };
            Ok(RpcHttpResponse::Json(jsonrpc_value(
                response_line(
                    id,
                    json!({
                        "protocolVersion": SUPPORTED_PROTOCOL_VERSION,
                        "agentCapabilities": {
                            "loadSession": true
                        }
                    }),
                )
                .map_err(GatewayError::from)?,
            )))
        }
        "session/new" => {
            let params: SessionNewParams = parse_params(request.params)?;
            let requested_session_id = resolve_session_key(&meta, params.session_id.as_deref())?
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let client_id = require_client_id(meta.client_id)?;
            let cwd = resolve_session_cwd(params.cwd.as_deref())?;
            state.store.reserve_session(
                Some(&requested_session_id),
                &cwd,
                &params.mcp_servers,
                &client_id,
                params.mode.as_deref(),
            )?;
            let agent_session_id = match state
                .supervisor
                .create_session(&requested_session_id, &cwd, &params.mcp_servers)
                .await
            {
                Ok(agent_session_id) => agent_session_id,
                Err(error) => {
                    if let Err(cleanup_error) =
                        state.store.discard_pending_session(&requested_session_id)
                    {
                        warn!(
                            session_id = %requested_session_id,
                            error = %cleanup_error.message(),
                            "failed to clean up abandoned session reservation"
                        );
                    }
                    return Err(error);
                }
            };
            let session = match state
                .store
                .bind_agent_session(&requested_session_id, &agent_session_id)
            {
                Ok(session) => session,
                Err(error) => {
                    state.supervisor.evict_session(&requested_session_id).await;
                    if let Err(cleanup_error) =
                        state.store.discard_pending_session(&requested_session_id)
                    {
                        warn!(
                            session_id = %requested_session_id,
                            error = %cleanup_error.message(),
                            "failed to clean up unbound session reservation"
                        );
                    }
                    return Err(error);
                }
            };
            let Some(id) = request_id else {
                return Ok(RpcHttpResponse::Accepted);
            };
            Ok(RpcHttpResponse::Json(jsonrpc_value(
                response_line(id, session.new_result()).map_err(GatewayError::from)?,
            )))
        }
        "session/load" => {
            let params: SessionLoadParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let cwd = resolve_load_session_cwd(params.cwd.as_deref())?;
            let lease = state.store.load_session(
                &params.session_id,
                &client_id,
                cwd.as_deref(),
                params.mcp_servers.as_ref(),
            )?;
            handle_reclaimed_lease(&state, &lease).await?;
            let (tx, rx) = mpsc::channel(64);
            let store = Arc::clone(&state.store);
            let session_id = params.session_id.clone();
            let load_result = lease.session.load_result();
            tokio::task::spawn_blocking(move || {
                let send_result: Result<(), GatewayError> = (|| {
                    store.visit_session_history_lines(&session_id, |line| {
                        tx.blocking_send(line).map_err(|_| {
                            GatewayError::Internal(anyhow!("response stream was dropped"))
                        })
                    })?;
                    if let Some(id) = request_id {
                        tx.blocking_send(
                            response_line(id, load_result).map_err(GatewayError::from)?,
                        )
                        .map_err(|_| {
                            GatewayError::Internal(anyhow!("response stream was dropped"))
                        })?;
                    }
                    Ok(())
                })();
                if let Err(error) = send_result {
                    let _ = tx.blocking_send(error.to_jsonrpc_line(None));
                }
            });
            Ok(RpcHttpResponse::Sse(rx))
        }
        "session/prompt" => {
            let params: SessionPromptParams = parse_params(request.params.clone())?;
            let client_id = require_client_id(meta.client_id)?;
            let openclaw_request_id = require_request_id(meta.request_id)?;
            if let Some(existing_turn) = state.store.get_turn(&openclaw_request_id)? {
                if existing_turn.session_id != params.session_id {
                    return Err(GatewayError::RequestConflict {
                        request_id: openclaw_request_id,
                        session_id: existing_turn.session_id,
                    });
                }
                let (tx, rx) = mpsc::channel(64);
                let state_for_task = Arc::clone(&state);
                let rpc_id = request_id.clone();
                tokio::spawn(async move {
                    let result = replay_turn(state_for_task, &existing_turn, rpc_id, &tx).await;
                    if let Err(error) = result {
                        let _ = tx.send(error.to_jsonrpc_line(None)).await;
                    }
                });
                return Ok(RpcHttpResponse::Sse(rx));
            }
            let lease = state.store.ensure_writer(&params.session_id, &client_id)?;
            handle_reclaimed_lease(&state, &lease).await?;
            let session = lease.session;

            let outcome = state.store.create_turn(
                &openclaw_request_id,
                &params.session_id,
                &client_id,
                session.lease_generation,
                &params.prompt,
            )?;

            let (tx, rx) = mpsc::channel(64);
            let state_for_task = Arc::clone(&state);
            tokio::spawn(async move {
                let result: Result<(), GatewayError> = async {
                    match outcome {
                        TurnCreateOutcome::Existing(turn) => {
                            replay_turn(state_for_task, &turn, request_id, &tx).await
                        }
                        TurnCreateOutcome::Created => {
                            let history_lines =
                                user_prompt_history(&params.session_id, &params.prompt)?;
                            state_for_task
                                .store
                                .append_session_history_lines(&params.session_id, &history_lines)?;
                            match state_for_task
                                .supervisor
                                .start_turn(
                                    session,
                                    openclaw_request_id.clone(),
                                    params.prompt.clone(),
                                )
                                .await
                            {
                                Ok(turn) => {
                                    replay_live_turn(
                                        state_for_task,
                                        &openclaw_request_id,
                                        request_id,
                                        turn,
                                        &tx,
                                    )
                                    .await
                                }
                                Err(error) => {
                                    let terminal = acp_shared::StoredTerminalResponse::from_error(
                                        error.code(),
                                        error.message(),
                                        error.data(),
                                    );
                                    if let Err(store_error) = state_for_task
                                        .store
                                        .finalize_turn(&openclaw_request_id, &terminal)
                                    {
                                        warn!(
                                            request_id = %openclaw_request_id,
                                            error = %store_error.message(),
                                            "failed to persist startup error"
                                        );
                                    }
                                    if let Some(id) = request_id {
                                        send_line(
                                            &tx,
                                            terminal.to_line(id).map_err(GatewayError::from)?,
                                        )
                                        .await?;
                                    }
                                    Ok(())
                                }
                            }
                        }
                    }
                }
                .await;
                if let Err(error) = result {
                    let _ = tx.send(error.to_jsonrpc_line(None)).await;
                }
            });
            Ok(RpcHttpResponse::Sse(rx))
        }
        "session/cancel" => {
            let params: SessionCancelParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let lease = state.store.ensure_writer(&params.session_id, &client_id)?;
            handle_reclaimed_lease(&state, &lease).await?;
            if let Some(active_request_id) =
                state.supervisor.cancel_session(&params.session_id).await?
            {
                state.store.mark_cancel_requested(&active_request_id)?;
            }
            let Some(id) = request_id else {
                return Ok(RpcHttpResponse::Accepted);
            };
            Ok(RpcHttpResponse::Json(jsonrpc_value(
                response_line(id, Value::Null).map_err(GatewayError::from)?,
            )))
        }
        "session/set_mode" => {
            let params: SessionSetModeParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let lease = state.store.ensure_writer(&params.session_id, &client_id)?;
            handle_reclaimed_lease(&state, &lease).await?;
            let session = lease.session;
            let notifications = state
                .supervisor
                .set_mode(session.clone(), &params.mode_id)
                .await?;
            let session = state
                .store
                .set_mode(&params.session_id, &client_id, &params.mode_id)?;
            let history_lines = if notifications.is_empty() {
                vec![current_mode_update(&session)?]
            } else {
                notifications
            };
            state
                .store
                .append_session_history_lines(&params.session_id, &history_lines)?;
            let Some(id) = request_id else {
                return Ok(RpcHttpResponse::Accepted);
            };
            Ok(RpcHttpResponse::Json(jsonrpc_value(
                response_line(id, session.mode_result()).map_err(GatewayError::from)?,
            )))
        }
        "session/set_config_option" => {
            let params: SessionSetConfigParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let lease = state.store.ensure_writer(&params.session_id, &client_id)?;
            handle_reclaimed_lease(&state, &lease).await?;
            let session = lease.session;
            let notifications = state
                .supervisor
                .set_config_option(session.clone(), &params.config_id, params.value.clone())
                .await?;
            let session = state.store.set_config_option(
                &params.session_id,
                &client_id,
                &params.config_id,
                params.value,
            )?;
            let history_lines = if notifications.is_empty() {
                vec![config_options_update(&session)?]
            } else {
                notifications
            };
            state
                .store
                .append_session_history_lines(&params.session_id, &history_lines)?;
            let Some(id) = request_id else {
                return Ok(RpcHttpResponse::Accepted);
            };
            Ok(RpcHttpResponse::Json(jsonrpc_value(
                response_line(id, session.config_result()).map_err(GatewayError::from)?,
            )))
        }
        "session/close" => {
            let params: SessionCloseParams = parse_params(request.params)?;
            let client_id = require_client_id(meta.client_id)?;
            let lease = state.store.ensure_writer(&params.session_id, &client_id)?;
            handle_reclaimed_lease(&state, &lease).await?;
            let session = lease.session;
            let _ = state.supervisor.cancel_session(&params.session_id).await;
            state.supervisor.close_session(session).await?;
            state.store.close_session(&params.session_id, &client_id)?;
            let Some(id) = request_id else {
                return Ok(RpcHttpResponse::Accepted);
            };
            Ok(RpcHttpResponse::Json(jsonrpc_value(
                response_line(id, Value::Null).map_err(GatewayError::from)?,
            )))
        }
        _ => Err(GatewayError::InvalidParams(format!(
            "unsupported method {}",
            request.method
        ))),
    }
}

async fn handle_reclaimed_lease(
    state: &Arc<AppState>,
    lease: &SessionLease,
) -> Result<(), GatewayError> {
    if !lease.reclaimed {
        return Ok(());
    }
    state
        .store
        .fail_stale_turns(&lease.session.session_id, lease.previous_lease_generation)?;
    state
        .supervisor
        .evict_session(&lease.session.session_id)
        .await;
    Ok(())
}

async fn replay_turn(
    state: Arc<AppState>,
    turn: &TurnRecord,
    rpc_id: Option<JsonRpcId>,
    tx: &mpsc::Sender<String>,
) -> Result<(), GatewayError> {
    if turn.status == "in_progress" {
        let live_turn = state.supervisor.get_turn(&turn.request_id).ok_or_else(|| {
            GatewayError::Internal(anyhow::anyhow!(
                "turn {} is marked in_progress but has no live process",
                turn.request_id
            ))
        })?;
        replay_live_turn(state, &turn.request_id, rpc_id, live_turn, tx).await
    } else {
        replay_stored_turn_stream(&state.store, &turn.request_id, 0, tx).await?;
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
    let mut last_seq = 0_i64;
    last_seq = replay_stored_turn_stream(&state.store, request_id, last_seq, tx).await?;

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
                last_seq =
                    replay_stored_turn_stream(&state.store, request_id, last_seq, tx).await?;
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

async fn replay_stored_turn_stream(
    store: &Arc<Store>,
    request_id: &str,
    mut after_seq: i64,
    tx: &mpsc::Sender<String>,
) -> Result<i64, GatewayError> {
    loop {
        let page = store.list_turn_stream_lines_page(request_id, after_seq, REPLAY_PAGE_SIZE)?;
        if page.is_empty() {
            return Ok(after_seq);
        }
        for (seq, line) in page {
            after_seq = seq;
            send_line(tx, line).await?;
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

fn validate_initialize_request(params: Value) -> Result<(), GatewayError> {
    let params: InitializeParams = parse_params(params)?;
    if params.protocol_version != SUPPORTED_PROTOCOL_VERSION {
        return Err(GatewayError::InvalidParams(format!(
            "initialize protocolVersion must be {SUPPORTED_PROTOCOL_VERSION}"
        )));
    }
    Ok(())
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

fn resolve_session_cwd(raw_cwd: Option<&str>) -> Result<String, GatewayError> {
    let cwd = match raw_cwd.and_then(normalize_cwd) {
        Some(cwd) => cwd,
        None => resolve_home_dir().ok_or_else(|| {
            GatewayError::Internal(anyhow!(
                "could not resolve a fallback home directory for ACP sessions"
            ))
        })?,
    };
    validate_session_cwd(&cwd)?;
    Ok(cwd)
}

fn resolve_load_session_cwd(raw_cwd: Option<&str>) -> Result<Option<String>, GatewayError> {
    match raw_cwd.and_then(normalize_cwd) {
        Some(cwd) => {
            validate_session_cwd(&cwd)?;
            Ok(Some(cwd))
        }
        None => Ok(None),
    }
}

fn normalize_cwd(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.to_string())
}

fn resolve_home_dir() -> Option<String> {
    if let Some(home) = env::var_os("HOME")
        .and_then(|value| value.into_string().ok())
        .and_then(|value| normalize_cwd(&value))
    {
        return Some(home);
    }

    if let Some(home) = env::var_os("USERPROFILE")
        .and_then(|value| value.into_string().ok())
        .and_then(|value| normalize_cwd(&value))
    {
        return Some(home);
    }

    let home_drive = env::var_os("HOMEDRIVE")
        .and_then(|value| value.into_string().ok())
        .and_then(|value| normalize_cwd(&value));
    let home_path = env::var_os("HOMEPATH")
        .and_then(|value| value.into_string().ok())
        .and_then(|value| normalize_cwd(&value));
    match (home_drive, home_path) {
        (Some(home_drive), Some(home_path)) => Some(format!("{home_drive}{home_path}")),
        _ => None,
    }
}

fn validate_session_cwd(cwd: &str) -> Result<(), GatewayError> {
    let path = Path::new(cwd);
    if !path.is_absolute() {
        return Err(GatewayError::InvalidParams(format!(
            "working directory must be an absolute path on the gateway host: {cwd}"
        )));
    }
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => Err(GatewayError::InvalidParams(format!(
            "working directory is not a directory on the gateway host: {cwd}"
        ))),
        Err(error) if error.kind() == ErrorKind::NotFound => Err(GatewayError::InvalidParams(
            format!("working directory does not exist on the gateway host: {cwd}"),
        )),
        Err(error) if error.kind() == ErrorKind::PermissionDenied => {
            Err(GatewayError::InvalidParams(format!(
                "working directory is not accessible on the gateway host: {cwd}"
            )))
        }
        Err(error) => Err(GatewayError::Internal(anyhow!(
            "failed to validate working directory {cwd}: {error}"
        ))),
    }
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

fn validate_agent_command(path: &Path) -> Result<(), GatewayError> {
    let metadata = fs::metadata(path).map_err(|error| {
        GatewayError::Internal(anyhow!(
            "failed to inspect agent command {}: {error}",
            path.display()
        ))
    })?;
    if !metadata.is_file() {
        return Err(GatewayError::InvalidParams(format!(
            "agent command is not a file: {}",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        if metadata.permissions().mode() & 0o111 == 0 {
            return Err(GatewayError::InvalidParams(format!(
                "agent command is not executable: {}",
                path.display()
            )));
        }
    }
    Ok(())
}

fn validate_bound_listen(addr: SocketAddr, allow_unsafe: bool) -> anyhow::Result<()> {
    if allow_unsafe || is_private_listen(addr) {
        return Ok(());
    }
    anyhow::bail!(
        "refusing to serve {addr} without app-layer auth; bind to loopback, Tailnet, or another private interface"
    );
}

fn is_private_listen(addr: SocketAddr) -> bool {
    match addr.ip() {
        std::net::IpAddr::V4(ip) => {
            ip.is_loopback() || ip.is_private() || ip.is_link_local() || {
                let value = u32::from(ip);
                let start = u32::from(std::net::Ipv4Addr::new(100, 64, 0, 0));
                let end = u32::from(std::net::Ipv4Addr::new(100, 127, 255, 255));
                (start..=end).contains(&value)
            }
        }
        std::net::IpAddr::V6(ip) => {
            ip.is_loopback() || ip.is_unicast_link_local() || (ip.segments()[0] & 0xfe00) == 0xfc00
        }
    }
}
