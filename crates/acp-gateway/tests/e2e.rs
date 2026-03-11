use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use acp_gateway::{
    spawn_gateway, GatewayConfig, GatewayHandle, DEFAULT_IDLE_SESSION_TTL, DEFAULT_LEASE_TTL,
};
use reqwest::{Client, Response, StatusCode};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};

struct TestServer {
    base_url: String,
    client: Client,
    handle: Option<GatewayHandle>,
    _tempdir: TempDir,
    db_path: PathBuf,
    log_path: PathBuf,
}

#[tokio::test]
async fn streamable_http_uses_json_sse_and_accepted_notifications() {
    let mut server = start_server("transport").await;

    let livez = server
        .client
        .get(format!("{}/livez", server.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(livez.status(), 200);
    let readyz = server
        .client
        .get(format!("{}/readyz", server.base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(readyz.status(), 200);

    let initialize = post_request(&server, &initialize_request(0, "client-a"))
        .await
        .unwrap();
    assert_eq!(initialize.status(), 200);
    assert_content_type(&initialize, "application/json");

    let session_id = create_session(&server, "client-a", "transport-session").await;
    let prompt = post_request(
        &server,
        &prompt_request(2, &session_id, "client-a", "transport-1", "hello transport"),
    )
    .await
    .unwrap();
    assert_eq!(prompt.status(), 200);
    assert_content_type(&prompt, "text/event-stream");

    let cancel = post_request(&server, &cancel_notification(&session_id, "client-a"))
        .await
        .unwrap();
    assert_eq!(cancel.status(), 202);

    server.shutdown().await;
}

#[tokio::test]
async fn second_gateway_process_cannot_open_same_database() {
    let shared_root = new_tempdir();
    let db_path = shared_root.path().join("gateway.sqlite3");
    let state_dir_a = shared_root.path().join("mock-state-a");
    let state_dir_b = shared_root.path().join("mock-state-b");
    let log_path_a = shared_root.path().join("mock-a.log");
    let log_path_b = shared_root.path().join("mock-b.log");

    let mut server = start_server_with_paths(
        new_tempdir_in(shared_root.path()),
        db_path.clone(),
        state_dir_a,
        log_path_a,
    )
    .await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let result = spawn_gateway(
        listener,
        GatewayConfig {
            database_path: db_path,
            agent_command: mock_agent_path(),
            agent_args: vec![
                "--state-dir".to_string(),
                state_dir_b.to_string_lossy().into_owned(),
                "--log-path".to_string(),
                log_path_b.to_string_lossy().into_owned(),
            ],
            idle_session_ttl: Duration::from_secs(300),
            lease_ttl: Duration::from_secs(900),
            agent_startup_timeout: Duration::from_secs(15),
            agent_control_timeout: Duration::from_secs(15),
            graceful_shutdown_timeout: Duration::from_secs(10),
            allow_unsafe_public_listen: false,
        },
    )
    .await;

    assert!(result.is_err());
    assert!(result
        .err()
        .unwrap()
        .to_string()
        .contains("exclusive gateway lock"));

    server.shutdown().await;
}

#[tokio::test]
async fn single_writer_conflict() {
    let mut server = start_server("single-writer").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "single-writer-session").await;
    let conflict = post_messages(
        &server,
        &prompt_request(
            2,
            &session_id,
            "client-b",
            "writer-b",
            "hello from another writer",
        ),
    )
    .await;

    let error = conflict.last().and_then(|line| line.get("error")).unwrap();
    assert_eq!(error["code"], -32009);

    server.shutdown().await;
}

#[tokio::test]
async fn expired_writer_lease_is_reclaimed() {
    let mut server = start_server("expired-lease").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "expired-lease-session").await;
    expire_session_lease(&server.db_path, &session_id);

    let reclaimed = post_messages(
        &server,
        &prompt_request(
            2,
            &session_id,
            "client-b",
            "lease-b",
            "hello from reclaimed lease",
        ),
    )
    .await;
    assert_eq!(terminal_stop_reason(&reclaimed), "end_turn");

    let conflict = post_messages(
        &server,
        &prompt_request(
            3,
            &session_id,
            "client-a",
            "lease-a",
            "hello from stale writer",
        ),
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
    let first = post_messages(
        &server,
        &prompt_request(2, &session_id, "client-a", "replay-1", "hello replay"),
    )
    .await;
    assert_eq!(notification_count(&first), 2);
    assert_eq!(terminal_stop_reason(&first), "end_turn");

    let replay = post_messages(
        &server,
        &prompt_request(99, &session_id, "client-a", "replay-1", "hello replay"),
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
    let prompt_body = prompt_request(2, &session_id, "client-a", "race-1", "race [delay_ms=120]");

    let prompt_task: JoinHandle<Vec<Value>> = tokio::spawn(async move {
        let response = prompt_client
            .post(format!("{prompt_server}/acp"))
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&prompt_body).unwrap())
            .send()
            .await
            .unwrap();
        decode_response(response).await
    });

    tokio::time::sleep(Duration::from_millis(90)).await;
    let cancel = post_messages(&server, &cancel_request(3, &session_id, "client-a")).await;
    assert_eq!(cancel[0]["result"], Value::Null);

    let first = prompt_task.await.unwrap();
    let winner = terminal_stop_reason(&first);
    assert!(winner == "cancelled" || winner == "end_turn");

    let replay = post_messages(
        &server,
        &prompt_request(4, &session_id, "client-a", "race-1", "race [delay_ms=120]"),
    )
    .await;
    assert_eq!(terminal_stop_reason(&replay), winner);

    server.shutdown().await;
}

#[tokio::test]
async fn persistent_supervised_session_reuses_child_and_forwards_controls() {
    let mut server = start_server("persistent-session").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "persistent-session").await;
    let mode = post_messages(
        &server,
        &set_mode_request(2, &session_id, "client-a", "steer"),
    )
    .await;
    assert_eq!(mode[0]["result"]["modes"]["currentModeId"], "steer");

    let config = post_messages(
        &server,
        &set_config_request(3, &session_id, "client-a", "verbosity", "verbose"),
    )
    .await;
    assert_eq!(
        config[0]["result"]["configOptions"][0]["currentValue"],
        Value::String("verbose".to_string())
    );

    let first = post_messages(
        &server,
        &prompt_request(4, &session_id, "client-a", "persist-1", "hello once"),
    )
    .await;
    let second = post_messages(
        &server,
        &prompt_request(5, &session_id, "client-a", "persist-2", "hello twice"),
    )
    .await;

    let first_text = notifications(&first)
        .iter()
        .find_map(|line| line["params"]["update"]["content"]["text"].as_str())
        .unwrap()
        .to_string();
    let second_text = notifications(&second)
        .iter()
        .find_map(|line| line["params"]["update"]["content"]["text"].as_str())
        .unwrap()
        .to_string();

    assert!(first_text.contains("mock[steer|verbose]: hello once"));
    assert!(second_text.contains("mock[steer|verbose]: hello twice"));

    let logs = read_log_entries(&server.log_path);
    assert_eq!(count_method(&logs, "process_started"), 1);
    assert_eq!(count_method(&logs, "session/new"), 1);
    assert_eq!(count_method(&logs, "session/load"), 0);
    assert_eq!(count_method(&logs, "session/set_mode"), 1);
    assert_eq!(count_method(&logs, "session/set_config_option"), 1);
    assert_eq!(count_method(&logs, "session/prompt"), 2);

    server.shutdown().await;
}

#[tokio::test]
async fn idle_sessions_are_evicted_and_cold_loaded_on_resume() {
    let mut server = start_server_with_ttls(
        "idle-eviction",
        Duration::from_millis(100),
        DEFAULT_LEASE_TTL,
    )
    .await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "idle-eviction-session").await;
    let _ = post_messages(
        &server,
        &set_mode_request(2, &session_id, "client-a", "steer"),
    )
    .await;
    let _ = post_messages(
        &server,
        &set_config_request(3, &session_id, "client-a", "verbosity", "verbose"),
    )
    .await;
    let first = post_messages(
        &server,
        &prompt_request(4, &session_id, "client-a", "idle-1", "hello before idle"),
    )
    .await;
    assert_eq!(terminal_stop_reason(&first), "end_turn");

    tokio::time::sleep(Duration::from_millis(350)).await;

    let load = post_messages(&server, &load_request(5, &session_id, "client-a")).await;
    assert!(load.iter().any(|line| line.get("result").is_some()));

    let logs_after_load = read_log_entries(&server.log_path);
    assert_eq!(count_method(&logs_after_load, "process_started"), 1);
    assert_eq!(count_method(&logs_after_load, "session/load"), 0);

    let resumed = post_messages(
        &server,
        &prompt_request(6, &session_id, "client-a", "idle-2", "hello after idle"),
    )
    .await;
    let resumed_text = notifications(&resumed)
        .iter()
        .find_map(|line| line["params"]["update"]["content"]["text"].as_str())
        .unwrap()
        .to_string();
    assert!(resumed_text.contains("mock[steer|verbose]: hello after idle"));

    let logs = read_log_entries(&server.log_path);
    assert_eq!(count_method(&logs, "process_started"), 2);
    assert_eq!(count_method(&logs, "session/new"), 1);
    assert_eq!(count_method(&logs, "session/load"), 1);

    server.shutdown().await;
}

#[tokio::test]
async fn reclaimed_lease_fences_stale_active_turn() {
    let mut server = start_server("reclaimed-active-turn").await;
    assert_initialize(&server, "client-a").await;

    let session_id = create_session(&server, "client-a", "reclaimed-active-turn").await;
    let prompt_server = server.base_url.clone();
    let prompt_client = server.client.clone();
    let prompt_body = prompt_request(
        2,
        &session_id,
        "client-a",
        "reclaim-a",
        "long running [delay_ms=500]",
    );

    let prompt_task: JoinHandle<Vec<Value>> = tokio::spawn(async move {
        let response = prompt_client
            .post(format!("{prompt_server}/acp"))
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&prompt_body).unwrap())
            .send()
            .await
            .unwrap();
        decode_response(response).await
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    expire_session_lease(&server.db_path, &session_id);

    let reclaimed = post_messages(
        &server,
        &prompt_request(3, &session_id, "client-b", "reclaim-b", "after reclaim"),
    )
    .await;
    assert_eq!(terminal_stop_reason(&reclaimed), "end_turn");

    let original_live = prompt_task.await.unwrap();
    let live_error = terminal_error(&original_live);
    assert_eq!(live_error["code"], json!(-32009));
    assert!(live_error["message"]
        .as_str()
        .is_some_and(|message| message.contains("reclaimed")));

    let stored_terminal = stored_turn_response(&server.db_path, "reclaim-a");
    assert_eq!(stored_terminal["is_error"], json!(true));
    assert_eq!(stored_terminal["payload"], live_error);

    let original = post_messages(
        &server,
        &prompt_request(
            4,
            &session_id,
            "client-a",
            "reclaim-a",
            "long running [delay_ms=500]",
        ),
    )
    .await;
    let original_error = original
        .iter()
        .find_map(|line| line.get("error"))
        .expect("replayed stale turn should terminate with an error");
    assert_eq!(original_error, &stored_terminal["payload"]);

    server.shutdown().await;
}

#[tokio::test]
async fn stale_request_id_replays_fenced_terminal_after_reclaim() {
    let mut server = start_server("replay-stale-request-after-reclaim").await;
    assert_initialize(&server, "client-a").await;

    let session_id =
        create_session(&server, "client-a", "replay-stale-request-after-reclaim").await;
    let prompt_server = server.base_url.clone();
    let prompt_client = server.client.clone();
    let prompt_body = prompt_request(
        2,
        &session_id,
        "client-a",
        "stale-replay",
        "long running [delay_ms=500]",
    );

    let prompt_task: JoinHandle<Vec<Value>> = tokio::spawn(async move {
        let response = prompt_client
            .post(format!("{prompt_server}/acp"))
            .header("accept", "application/json, text/event-stream")
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&prompt_body).unwrap())
            .send()
            .await
            .unwrap();
        decode_response(response).await
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    expire_session_lease(&server.db_path, &session_id);

    let reclaimed = post_messages(
        &server,
        &prompt_request(3, &session_id, "client-b", "reclaim-b", "after reclaim"),
    )
    .await;
    assert_eq!(terminal_stop_reason(&reclaimed), "end_turn");

    let replay = post_messages(
        &server,
        &prompt_request(
            4,
            &session_id,
            "client-a",
            "stale-replay",
            "long running [delay_ms=500]",
        ),
    )
    .await;
    let replay_error = terminal_error(&replay);
    let stored_terminal = stored_turn_response(&server.db_path, "stale-replay");
    assert_eq!(stored_terminal["is_error"], json!(true));
    assert_eq!(replay_error, stored_terminal["payload"]);
    assert_eq!(replay_error["code"], json!(-32009));
    assert!(replay_error["message"]
        .as_str()
        .is_some_and(|message| message.contains("reclaimed")));
    assert_ne!(
        replay_error["message"],
        json!("writer lease for session ".to_string() + &session_id + " is held by another client")
    );

    let original_live = prompt_task.await.unwrap();
    assert_eq!(terminal_error(&original_live), stored_terminal["payload"]);
    server.shutdown().await;
}

#[tokio::test]
async fn duplicate_session_new_only_spawns_one_child() {
    let mut server = start_server("duplicate-session-new").await;
    assert_initialize(&server, "client-a").await;

    let request_a = session_new_request(1, "client-a", "duplicate-session-new");
    let request_b = session_new_request(2, "client-a", "duplicate-session-new");
    let (response_a, response_b) = tokio::join!(
        post_request(&server, &request_a),
        post_request(&server, &request_b)
    );
    let lines_a = decode_response(response_a.unwrap()).await;
    let lines_b = decode_response(response_b.unwrap()).await;

    let success_count = [&lines_a, &lines_b]
        .into_iter()
        .filter(|lines| lines.first().and_then(|line| line.get("result")).is_some())
        .count();
    let duplicate_error = [&lines_a, &lines_b]
        .into_iter()
        .filter_map(|lines| lines.first().and_then(|line| line.get("error")))
        .find(|error| {
            error["code"] == json!(-32602)
                && error["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("already exists"))
        });

    assert_eq!(success_count, 1);
    assert!(duplicate_error.is_some());

    let logs = read_log_entries(&server.log_path);
    assert_eq!(count_method(&logs, "process_started"), 1);
    assert_eq!(count_method(&logs, "session/new"), 1);

    server.shutdown().await;
}

#[tokio::test]
async fn restart_recovery_reloads_history_and_prompt_replay() {
    let shared_root = new_tempdir();
    let db_path = shared_root.path().join("gateway.sqlite3");
    let state_dir = shared_root.path().join("mock-state");
    let log_path = shared_root.path().join("mock.log");

    let mut server1 = start_server_with_paths(
        new_tempdir_in(shared_root.path()),
        db_path.clone(),
        state_dir.clone(),
        log_path.clone(),
    )
    .await;
    assert_initialize(&server1, "client-a").await;
    let session_id = create_session(&server1, "client-a", "restart-session").await;
    let _ = post_messages(
        &server1,
        &set_mode_request(2, &session_id, "client-a", "steer"),
    )
    .await;
    let _ = post_messages(
        &server1,
        &set_config_request(3, &session_id, "client-a", "verbosity", "verbose"),
    )
    .await;
    let first = post_messages(
        &server1,
        &prompt_request(4, &session_id, "client-a", "restart-1", "hello restart"),
    )
    .await;
    assert_eq!(terminal_stop_reason(&first), "end_turn");
    server1.shutdown().await;

    let mut server2 = start_server_with_paths(
        new_tempdir_in(shared_root.path()),
        db_path.clone(),
        state_dir.clone(),
        log_path.clone(),
    )
    .await;
    assert_initialize(&server2, "client-a").await;

    let load = post_messages(&server2, &load_request(5, &session_id, "client-a")).await;
    assert!(load.iter().any(|line| {
        line.get("method").and_then(Value::as_str) == Some("session/update")
            && line["params"]["update"]["sessionUpdate"] == "user_message_chunk"
    }));
    assert!(load.iter().any(|line| {
        line.get("method").and_then(Value::as_str) == Some("session/update")
            && line["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
    }));

    let replay = post_messages(
        &server2,
        &prompt_request(6, &session_id, "client-a", "restart-1", "hello restart"),
    )
    .await;
    assert_eq!(terminal_stop_reason(&replay), "end_turn");
    assert_eq!(notifications(&first), notifications(&replay));

    let resumed = post_messages(
        &server2,
        &prompt_request(7, &session_id, "client-a", "restart-2", "after restart"),
    )
    .await;
    let resumed_text = notifications(&resumed)
        .iter()
        .find_map(|line| line["params"]["update"]["content"]["text"].as_str())
        .unwrap()
        .to_string();
    assert!(resumed_text.contains("mock[steer|verbose]: after restart"));

    let logs = read_log_entries(&server2.log_path);
    assert_eq!(count_method(&logs, "process_started"), 2);
    assert_eq!(count_method(&logs, "session/new"), 1);
    assert_eq!(count_method(&logs, "session/load"), 1);

    server2.shutdown().await;
}

#[tokio::test]
async fn session_load_without_mcp_servers_preserves_existing_servers() {
    let mut server = start_server("load-preserves-mcp-servers").await;
    assert_initialize(&server, "client-a").await;

    let response = post_request(
        &server,
        &session_new_request_with_mcp_servers(
            1,
            "client-a",
            "load-preserves-mcp-servers",
            json!([{ "name": "server-a", "command": "demo" }]),
        ),
    )
    .await
    .unwrap();
    let created = decode_response(response).await;
    let session_id = created[0]["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string();

    let _ = post_messages(
        &server,
        &load_request_without_mcp_servers(2, &session_id, "client-a"),
    )
    .await;

    assert_eq!(
        stored_mcp_servers(&server.db_path, &session_id),
        json!([{ "name": "server-a", "command": "demo" }]),
    );

    server.shutdown().await;
}

#[tokio::test]
async fn initialize_rejects_unsupported_protocol_version() {
    let mut server = start_server("initialize-protocol-version").await;
    let mut request = initialize_request(0, "client-a");
    request["params"]["protocolVersion"] = json!(2);

    let response = post_request(&server, &request).await.unwrap();
    assert_jsonrpc_error(
        response,
        StatusCode::OK,
        json!(0),
        -32602,
        "initialize protocolVersion must be 1",
    )
    .await;

    server.shutdown().await;
}

#[tokio::test]
async fn malformed_json_returns_bad_request_jsonrpc_error() {
    let mut server = start_server("malformed-json").await;

    let response = post_raw_request(&server, b"{\"jsonrpc\":\"2.0\"".to_vec())
        .await
        .unwrap();
    assert_jsonrpc_error(
        response,
        StatusCode::BAD_REQUEST,
        Value::Null,
        -32602,
        "invalid json-rpc payload",
    )
    .await;

    server.shutdown().await;
}

#[tokio::test]
async fn batch_requests_return_bad_request_jsonrpc_error() {
    let mut server = start_server("batch-request").await;

    let response = post_raw_request(&server, serde_json::to_vec(&json!([])).unwrap())
        .await
        .unwrap();
    assert_jsonrpc_error(
        response,
        StatusCode::BAD_REQUEST,
        Value::Null,
        -32602,
        "batch requests are not supported",
    )
    .await;

    server.shutdown().await;
}

#[tokio::test]
async fn unsupported_jsonrpc_version_returns_bad_request_jsonrpc_error() {
    let mut server = start_server("bad-jsonrpc").await;

    let response = post_raw_request(
        &server,
        serde_json::to_vec(&json!({
            "jsonrpc": "1.0",
            "id": 9,
            "method": "initialize",
            "params": {
                "protocolVersion": 1
            }
        }))
        .unwrap(),
    )
    .await
    .unwrap();
    assert_jsonrpc_error(
        response,
        StatusCode::BAD_REQUEST,
        Value::Null,
        -32602,
        "unsupported jsonrpc version",
    )
    .await;

    server.shutdown().await;
}

#[tokio::test]
async fn session_new_requires_openclaw_client_id_meta() {
    let mut server = start_server("missing-client-id").await;
    let mut request = session_new_request(1, "client-a", "missing-client-id");
    request["params"]["_meta"]
        .as_object_mut()
        .unwrap()
        .remove("openclawClientId");

    let response = post_request(&server, &request).await.unwrap();
    assert_jsonrpc_error(
        response,
        StatusCode::OK,
        json!(1),
        -32602,
        "_meta.openclawClientId is required",
    )
    .await;

    server.shutdown().await;
}

#[tokio::test]
async fn session_new_without_cwd_uses_remote_home_directory() {
    let mut server = start_server("fallback-home").await;
    assert_initialize(&server, "client-a").await;

    let lines = post_messages(
        &server,
        &session_new_request_with_cwd(1, "client-a", "fallback-home", None),
    )
    .await;

    assert_eq!(
        lines[0]["result"]["cwd"],
        Value::String(expected_home_dir())
    );

    server.shutdown().await;
}

#[tokio::test]
async fn session_load_without_cwd_preserves_existing_session_directory() {
    let mut server = start_server("load-preserves-cwd").await;
    assert_initialize(&server, "client-a").await;

    let expected_cwd = expected_home_dir();
    let session_lines = post_messages(
        &server,
        &session_new_request_with_cwd(
            1,
            "client-a",
            "load-preserves-cwd",
            Some(expected_cwd.as_str()),
        ),
    )
    .await;
    let session_id = session_lines[0]["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let lines = post_messages(
        &server,
        &load_request_with_cwd(2, &session_id, "client-a", None),
    )
    .await;

    assert_eq!(
        lines.last().unwrap()["result"]["cwd"],
        Value::String(expected_cwd)
    );

    server.shutdown().await;
}

#[tokio::test]
async fn session_new_rejects_relative_cwd() {
    let mut server = start_server("relative-cwd").await;
    assert_initialize(&server, "client-a").await;

    let response = post_request(
        &server,
        &session_new_request_with_cwd(1, "client-a", "relative-cwd", Some("relative/path")),
    )
    .await
    .unwrap();

    assert_jsonrpc_error(
        response,
        StatusCode::OK,
        json!(1),
        -32602,
        "working directory must be an absolute path",
    )
    .await;
    assert_eq!(
        count_method(&read_log_entries(&server.log_path), "process_started"),
        0
    );

    server.shutdown().await;
}

#[tokio::test]
async fn session_new_rejects_missing_cwd_directory() {
    let mut server = start_server("missing-cwd").await;
    assert_initialize(&server, "client-a").await;

    let missing = format!("/tmp/acp-gateway-missing-{}", uuid::Uuid::new_v4());
    let response = post_request(
        &server,
        &session_new_request_with_cwd(1, "client-a", "missing-cwd", Some(&missing)),
    )
    .await
    .unwrap();

    assert_jsonrpc_error(
        response,
        StatusCode::OK,
        json!(1),
        -32602,
        "working directory does not exist",
    )
    .await;
    assert_eq!(
        count_method(&read_log_entries(&server.log_path), "process_started"),
        0
    );

    server.shutdown().await;
}

#[tokio::test]
async fn session_prompt_requires_openclaw_request_id_meta() {
    let mut server = start_server("missing-request-id").await;
    let mut request = prompt_request(2, "session-123", "client-a", "request-123", "hello");
    request["params"]["_meta"]
        .as_object_mut()
        .unwrap()
        .remove("openclawRequestId");

    let response = post_request(&server, &request).await.unwrap();
    assert_jsonrpc_error(
        response,
        StatusCode::OK,
        json!(2),
        -32602,
        "_meta.openclawRequestId is required",
    )
    .await;

    server.shutdown().await;
}

async fn start_server(_name: &str) -> TestServer {
    let tempdir = new_tempdir();
    let db_path = tempdir.path().join("gateway.sqlite3");
    let state_dir = tempdir.path().join("mock-state");
    let log_path = tempdir.path().join("mock.log");
    start_server_with_paths(tempdir, db_path, state_dir, log_path).await
}

async fn start_server_with_ttls(
    _name: &str,
    idle_session_ttl: Duration,
    lease_ttl: Duration,
) -> TestServer {
    let tempdir = new_tempdir();
    let db_path = tempdir.path().join("gateway.sqlite3");
    let state_dir = tempdir.path().join("mock-state");
    let log_path = tempdir.path().join("mock.log");
    start_server_with_paths_and_ttls(
        tempdir,
        db_path,
        state_dir,
        log_path,
        idle_session_ttl,
        lease_ttl,
    )
    .await
}

async fn start_server_with_paths(
    tempdir: TempDir,
    db_path: PathBuf,
    state_dir: PathBuf,
    log_path: PathBuf,
) -> TestServer {
    start_server_with_paths_and_ttls(
        tempdir,
        db_path,
        state_dir,
        log_path,
        DEFAULT_IDLE_SESSION_TTL,
        DEFAULT_LEASE_TTL,
    )
    .await
}

async fn start_server_with_paths_and_ttls(
    tempdir: TempDir,
    db_path: PathBuf,
    state_dir: PathBuf,
    log_path: PathBuf,
    idle_session_ttl: Duration,
    lease_ttl: Duration,
) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let handle = spawn_gateway(
        listener,
        GatewayConfig {
            database_path: db_path.clone(),
            agent_command: mock_agent_path(),
            agent_args: vec![
                "--state-dir".to_string(),
                state_dir.to_string_lossy().into_owned(),
                "--log-path".to_string(),
                log_path.to_string_lossy().into_owned(),
            ],
            idle_session_ttl,
            lease_ttl,
            agent_startup_timeout: Duration::from_secs(15),
            agent_control_timeout: Duration::from_secs(15),
            graceful_shutdown_timeout: Duration::from_secs(10),
            allow_unsafe_public_listen: false,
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
        log_path,
    }
}

async fn assert_initialize(server: &TestServer, client_id: &str) {
    let response = post_request(server, &initialize_request(0, client_id))
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_content_type(&response, "application/json");
    let lines = decode_response(response).await;
    assert_eq!(
        lines[0]["result"]["agentCapabilities"]["loadSession"],
        Value::Bool(true)
    );
}

async fn create_session(server: &TestServer, client_id: &str, session_key: &str) -> String {
    let lines = post_messages(server, &session_new_request(1, client_id, session_key)).await;
    lines[0]["result"]["sessionId"]
        .as_str()
        .unwrap()
        .to_string()
}

async fn post_request(server: &TestServer, body: &Value) -> reqwest::Result<Response> {
    post_raw_request(server, serde_json::to_vec(body).unwrap()).await
}

async fn post_raw_request(server: &TestServer, body: Vec<u8>) -> reqwest::Result<Response> {
    server
        .client
        .post(format!("{}/acp", server.base_url))
        .header("accept", "application/json, text/event-stream")
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
}

async fn post_messages(server: &TestServer, body: &Value) -> Vec<Value> {
    let response = post_request(server, body).await.unwrap();
    assert!(response.status().is_success());
    decode_response(response).await
}

async fn decode_response(response: Response) -> Vec<Value> {
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let body = response.text().await.unwrap();
    if content_type.contains("text/event-stream") {
        return decode_sse_messages(&body);
    }
    if body.trim().is_empty() {
        return Vec::new();
    }
    vec![serde_json::from_str(&body).unwrap()]
}

async fn assert_jsonrpc_error(
    response: Response,
    expected_status: StatusCode,
    expected_id: Value,
    expected_code: i64,
    expected_message_fragment: &str,
) {
    assert_eq!(response.status(), expected_status);
    assert_content_type(&response, "application/json");
    let lines = decode_response(response).await;
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["id"], expected_id);
    let error = lines[0].get("error").unwrap();
    assert_eq!(error["code"], json!(expected_code));
    let message = error["message"].as_str().unwrap();
    assert!(
        message.contains(expected_message_fragment),
        "expected `{expected_message_fragment}` in `{message}`"
    );
}

fn decode_sse_messages(body: &str) -> Vec<Value> {
    body.replace("\r\n", "\n")
        .split("\n\n")
        .filter_map(|event| {
            let data = event
                .lines()
                .filter_map(|line| line.strip_prefix("data: "))
                .collect::<Vec<_>>()
                .join("\n");
            if data.trim().is_empty() {
                return None;
            }
            Some(serde_json::from_str(&data).unwrap())
        })
        .collect()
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
                "openclawClientId": client_id
            }
        }
    })
}

fn session_new_request(id: i64, client_id: &str, session_key: &str) -> Value {
    let cwd = expected_home_dir();
    session_new_request_with_cwd(id, client_id, session_key, Some(&cwd))
}

fn session_new_request_with_mcp_servers(
    id: i64,
    client_id: &str,
    session_key: &str,
    mcp_servers: Value,
) -> Value {
    let cwd = expected_home_dir();
    let mut request = session_new_request_with_cwd(id, client_id, session_key, Some(&cwd));
    request["params"]["mcpServers"] = mcp_servers;
    request
}

fn session_new_request_with_cwd(
    id: i64,
    client_id: &str,
    session_key: &str,
    cwd: Option<&str>,
) -> Value {
    let mut params = json!({
        "mcpServers": [],
        "_meta": {
            "openclawClientId": client_id,
            "openclawSessionId": session_key,
            "openclawSessionKey": session_key
        }
    });
    if let Some(cwd) = cwd {
        params["cwd"] = Value::String(cwd.to_string());
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/new",
        "params": params
    })
}

fn load_request(id: i64, session_id: &str, client_id: &str) -> Value {
    let cwd = expected_home_dir();
    load_request_with_cwd(id, session_id, client_id, Some(&cwd))
}

fn load_request_without_mcp_servers(id: i64, session_id: &str, client_id: &str) -> Value {
    let mut request = load_request_with_cwd(id, session_id, client_id, Some(&expected_home_dir()));
    request["params"]
        .as_object_mut()
        .unwrap()
        .remove("mcpServers");
    request
}

fn load_request_with_cwd(id: i64, session_id: &str, client_id: &str, cwd: Option<&str>) -> Value {
    let mut params = json!({
        "sessionId": session_id,
        "mcpServers": [],
        "_meta": {
            "openclawClientId": client_id
        }
    });
    if let Some(cwd) = cwd {
        params["cwd"] = Value::String(cwd.to_string());
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/load",
        "params": params
    })
}

fn prompt_request(
    id: i64,
    session_id: &str,
    client_id: &str,
    request_id: &str,
    text: &str,
) -> Value {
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
                "openclawRequestId": request_id
            }
        }
    })
}

fn set_mode_request(id: i64, session_id: &str, client_id: &str, mode_id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/set_mode",
        "params": {
            "sessionId": session_id,
            "modeId": mode_id,
            "_meta": {
                "openclawClientId": client_id
            }
        }
    })
}

fn set_config_request(
    id: i64,
    session_id: &str,
    client_id: &str,
    config_id: &str,
    value: &str,
) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "session/set_config_option",
        "params": {
            "sessionId": session_id,
            "configId": config_id,
            "value": value,
            "_meta": {
                "openclawClientId": client_id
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
                "openclawClientId": client_id
            }
        }
    })
}

fn cancel_notification(session_id: &str, client_id: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/cancel",
        "params": {
            "sessionId": session_id,
            "_meta": {
                "openclawClientId": client_id
            }
        }
    })
}

fn notification_count(lines: &[Value]) -> usize {
    notifications(lines).len()
}

fn notifications(lines: &[Value]) -> Vec<Value> {
    lines
        .iter()
        .filter(|line| line.get("method").is_some())
        .cloned()
        .collect()
}

fn terminal_stop_reason(lines: &[Value]) -> String {
    lines
        .iter()
        .find(|line| {
            line.get("result")
                .and_then(|result| result.get("stopReason"))
                .is_some()
        })
        .and_then(|line| line["result"]["stopReason"].as_str())
        .unwrap()
        .to_string()
}

fn terminal_error(lines: &[Value]) -> Value {
    lines
        .iter()
        .find_map(|line| line.get("error").cloned())
        .expect("expected terminal error response")
}

fn terminal_id(lines: &[Value]) -> Value {
    lines
        .iter()
        .find(|line| {
            line.get("result")
                .and_then(|result| result.get("stopReason"))
                .is_some()
        })
        .and_then(|line| line.get("id"))
        .cloned()
        .unwrap()
}

fn mock_agent_path() -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_mock-acp-agent")).to_path_buf()
}

fn assert_content_type(response: &Response, expected: &str) {
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains(expected),
        "expected {expected} in {content_type}"
    );
}

fn read_log_entries(path: &Path) -> Vec<Value> {
    if !path.exists() {
        return Vec::new();
    }
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn count_method(entries: &[Value], method: &str) -> usize {
    if method == "process_started" {
        return entries
            .iter()
            .filter(|entry| entry.get("event").and_then(Value::as_str) == Some("process_started"))
            .count();
    }
    entries
        .iter()
        .filter(|entry| {
            entry.get("event").and_then(Value::as_str) == Some("method")
                && entry.get("method").and_then(Value::as_str) == Some(method)
        })
        .count()
}

fn expire_session_lease(db_path: &Path, session_id: &str) {
    let conn = Connection::open(db_path).unwrap();
    conn.execute(
        "UPDATE sessions
         SET lease_expires_at_ms = ?2
         WHERE session_id = ?1",
        params![session_id, now_ms() - 1],
    )
    .unwrap();
}

fn stored_mcp_servers(db_path: &Path, session_id: &str) -> Value {
    let conn = Connection::open(db_path).unwrap();
    let raw = conn
        .query_row(
            "SELECT mcp_servers_json FROM sessions WHERE session_id = ?1",
            params![session_id],
            |row| row.get::<_, String>(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn stored_turn_response(db_path: &Path, request_id: &str) -> Value {
    let conn = Connection::open(db_path).unwrap();
    let raw = conn
        .query_row(
            "SELECT response_payload_json FROM turns WHERE request_id = ?1",
            params![request_id],
            |row| row.get::<_, String>(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn expected_home_dir() -> String {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|value| value.to_string_lossy().to_string())
        .expect("test environment must expose HOME or USERPROFILE")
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
