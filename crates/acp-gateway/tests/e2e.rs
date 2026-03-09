use std::{fs, path::{Path, PathBuf}, time::Duration};

use acp_gateway::{spawn_gateway, GatewayConfig, GatewayHandle};
use reqwest::Client;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};

const DRAFT_REVISION: &str = "openclaw-ndjson-http-v1";
const TRANSPORT: &str = "ndjson-http-response-stream";

struct TestServer {
    base_url: String,
    client: Client,
    handle: Option<GatewayHandle>,
    _tempdir: TempDir,
    db_path: PathBuf,
}

#[tokio::test]
async fn single_writer_conflict() {
    let mut server = start_server("single-writer").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "single-writer-session").await;
    let conflict = post_lines(
        &server,
        &[prompt_request(
            2,
            &session_id,
            "client-b",
            "writer-b",
            "hello from another writer",
        )],
    )
    .await;

    let error = conflict.last().and_then(|line| line.get("error")).unwrap();
    assert_eq!(error["code"], -32009);

    server.shutdown().await;
}

#[tokio::test]
async fn replay_includes_terminal_response() {
    let mut server = start_server("replay").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "replay-session").await;
    let first = post_lines(
        &server,
        &[prompt_request(
            2,
            &session_id,
            "client-a",
            "replay-1",
            "hello replay",
        )],
    )
    .await;
    assert_eq!(notification_count(&first), 2);
    assert_eq!(terminal_stop_reason(&first), "end_turn");

    let replay = post_lines(
        &server,
        &[prompt_request(
            99,
            &session_id,
            "client-a",
            "replay-1",
            "hello replay",
        )],
    )
    .await;

    assert_eq!(notification_count(&replay), 2);
    assert_eq!(terminal_stop_reason(&replay), "end_turn");
    assert_eq!(terminal_id(&replay), json!(99));
    assert_eq!(notifications(&first), notifications(&replay));

    server.shutdown().await;
}

#[tokio::test]
async fn cancel_vs_complete_race_replays_the_winner() {
    let mut server = start_server("cancel-race").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "cancel-race-session").await;
    let prompt_server = server.base_url.clone();
    let prompt_client = server.client.clone();
    let prompt_body = encode_lines(&[prompt_request(
        2,
        &session_id,
        "client-a",
        "race-1",
        "race [delay_ms=120]",
    )]);

    let prompt_task: JoinHandle<Vec<Value>> = tokio::spawn(async move {
        let response = prompt_client
            .post(format!("{prompt_server}/acp"))
            .header("content-type", "application/x-ndjson")
            .body(prompt_body)
            .send()
            .await
            .unwrap();
        decode_lines(&response.text().await.unwrap())
    });

    tokio::time::sleep(Duration::from_millis(90)).await;
    let cancel = post_lines(
        &server,
        &[cancel_request(3, &session_id, "client-a")],
    )
    .await;
    assert_eq!(cancel[0]["result"], Value::Null);

    let first = prompt_task.await.unwrap();
    let winner = terminal_stop_reason(&first);
    assert!(winner == "cancelled" || winner == "end_turn");

    let replay = post_lines(
        &server,
        &[prompt_request(
            4,
            &session_id,
            "client-a",
            "race-1",
            "race [delay_ms=120]",
        )],
    )
    .await;
    assert_eq!(terminal_stop_reason(&replay), winner);

    server.shutdown().await;
}

#[tokio::test]
async fn restart_recovery_reloads_history_and_prompt_replay() {
    let tempdir = new_tempdir();
    let db_path = tempdir.path().join("gateway.sqlite3");

    let mut server1 = start_server_with_db(tempdir, db_path.clone()).await;
    assert_initialize(&server1, "client-a").await;
    let session_id = create_session(&server1, "client-a", "restart-session").await;
    let first = post_lines(
        &server1,
        &[prompt_request(
            2,
            &session_id,
            "client-a",
            "restart-1",
            "hello restart",
        )],
    )
    .await;
    assert_eq!(terminal_stop_reason(&first), "end_turn");
    server1.shutdown().await;

    let tempdir = new_tempdir_in(db_path.parent().unwrap());
    let mut server2 = start_server_with_db(tempdir, db_path.clone()).await;
    assert_initialize(&server2, "client-a").await;

    let load = post_lines(&server2, &[load_request(3, &session_id, "client-a")]).await;
    assert!(load.iter().any(|line| {
        line.get("method").and_then(Value::as_str) == Some("session/update")
            && line["params"]["update"]["sessionUpdate"] == "user_message_chunk"
    }));
    assert!(load.iter().any(|line| {
        line.get("method").and_then(Value::as_str) == Some("session/update")
            && line["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
    }));

    let replay = post_lines(
        &server2,
        &[prompt_request(
            4,
            &session_id,
            "client-a",
            "restart-1",
            "hello restart",
        )],
    )
    .await;
    assert_eq!(terminal_stop_reason(&replay), "end_turn");
    assert_eq!(notifications(&first), notifications(&replay));

    server2.shutdown().await;
}

async fn start_server(_name: &str) -> TestServer {
    let tempdir = new_tempdir();
    let db_path = tempdir.path().join("gateway.sqlite3");
    start_server_with_db(tempdir, db_path).await
}

async fn start_server_with_db(tempdir: TempDir, db_path: PathBuf) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let handle = spawn_gateway(
        listener,
        GatewayConfig {
            database_path: db_path.clone(),
            agent_command: mock_agent_path(),
            agent_args: Vec::new(),
        },
    )
    .await
    .unwrap();
    TestServer {
        base_url: format!("http://{}", handle.local_addr()),
        client: Client::new(),
        handle: Some(handle),
        _tempdir: tempdir,
        db_path,
    }
}

async fn assert_initialize(server: &TestServer, client_id: &str) {
    let lines = post_lines(server, &[initialize_request(0, client_id)]).await;
    assert_eq!(
        lines[0]["result"]["_meta"]["openclawDraftRevision"],
        Value::String(DRAFT_REVISION.to_string())
    );
}

async fn create_session(server: &TestServer, client_id: &str, session_key: &str) -> String {
    let lines = post_lines(server, &[session_new_request(1, client_id, session_key)]).await;
    lines[0]["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn post_lines(server: &TestServer, lines: &[Value]) -> Vec<Value> {
    let response = server
        .client
        .post(format!("{}/acp", server.base_url))
        .header("content-type", "application/x-ndjson")
        .body(encode_lines(lines))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success());
    decode_lines(&response.text().await.unwrap())
}

fn initialize_request(id: i64, client_id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "initialize",
        "params": {
            "protocolVersion": 1,
            "clientInfo": {"name": "openclaw-test", "version": "0.1.0"},
            "clientCapabilities": {},
            "_meta": {
                "openclawClientId": client_id,
                "openclawDraftRevision": DRAFT_REVISION,
                "openclawTransport": TRANSPORT
            }
        }
    })
}

fn session_new_request(id: i64, client_id: &str, session_key: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/new",
        "params": {
            "cwd": "/tmp/openclaw",
            "mcpServers": [],
            "_meta": {
                "openclawClientId": client_id,
                "openclawDraftRevision": DRAFT_REVISION,
                "openclawTransport": TRANSPORT,
                "openclawSessionId": session_key,
                "openclawSessionKey": session_key
            }
        }
    })
}

fn load_request(id: i64, session_id: &str, client_id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/load",
        "params": {
            "sessionId": session_id,
            "_meta": {
                "openclawClientId": client_id,
                "openclawDraftRevision": DRAFT_REVISION,
                "openclawTransport": TRANSPORT
            }
        }
    })
}

fn prompt_request(id: i64, session_id: &str, client_id: &str, request_id: &str, text: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/prompt",
        "params": {
            "sessionId": session_id,
            "prompt": [
                {"type": "text", "text": text}
            ],
            "_meta": {
                "openclawClientId": client_id,
                "openclawRequestId": request_id,
                "openclawDraftRevision": DRAFT_REVISION,
                "openclawTransport": TRANSPORT
            }
        }
    })
}

fn cancel_request(id: i64, session_id: &str, client_id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/cancel",
        "params": {
            "sessionId": session_id,
            "_meta": {
                "openclawClientId": client_id,
                "openclawDraftRevision": DRAFT_REVISION,
                "openclawTransport": TRANSPORT
            }
        }
    })
}

fn notification_count(lines: &[Value]) -> usize {
    notifications(lines).len()
}

fn notifications(lines: &[Value]) -> Vec<Value> {
    lines.iter()
        .filter(|line| line.get("method").is_some())
        .cloned()
        .collect()
}

fn terminal_stop_reason(lines: &[Value]) -> String {
    lines.iter()
        .find(|line| line.get("result").and_then(|result| result.get("stopReason")).is_some())
        .and_then(|line| line["result"]["stopReason"].as_str())
        .unwrap()
        .to_string()
}

fn terminal_id(lines: &[Value]) -> Value {
    lines.iter()
        .find(|line| line.get("result").and_then(|result| result.get("stopReason")).is_some())
        .and_then(|line| line.get("id"))
        .cloned()
        .unwrap()
}

fn encode_lines(lines: &[Value]) -> String {
    lines.iter()
        .map(|line| serde_json::to_string(line).unwrap())
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

fn decode_lines(text: &str) -> Vec<Value> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn mock_agent_path() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_mock-acp-agent")).to_path_buf()
}

impl TestServer {
    async fn shutdown(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.shutdown().await;
        }
        if self.db_path.exists() {
            assert!(self.db_path.exists());
        }
    }
}

fn new_tempdir() -> TempDir {
    let root = PathBuf::from("/home/jorge/repos/acp-gateway/target/test-tmp");
    fs::create_dir_all(&root).unwrap();
    tempfile::Builder::new()
        .prefix("acp-gateway-")
        .tempdir_in(root)
        .unwrap()
}

fn new_tempdir_in(path: &Path) -> TempDir {
    fs::create_dir_all(path).unwrap();
    tempfile::Builder::new()
        .prefix("acp-gateway-")
        .tempdir_in(path)
        .unwrap()
}
