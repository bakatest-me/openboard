//! `/v1/mcp`: agent-token auth, the HTTP side of MCP, and that an agent's edits reach the sync feed
//! under its token's name.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use openboard_server::tokens::{Kind, TokenStore};
use openboard_server::{AppState, router};
use serde_json::{Value, json};
use tower::ServiceExt;

struct Server {
    app: Router,
    dir: tempfile::TempDir,
}

struct Reply {
    status: StatusCode,
    session: Option<String>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|_| panic!("not JSON: {}", self.body))
    }
}

fn server() -> Server {
    let dir = tempfile::tempdir().unwrap();
    // Projects come from the devices (MCP has no tool to make one): seed one the way a first sync would.
    let seed = openboard_core::ProjectStore::open(dir.path().join("OpenBoard.sqlite").to_string_lossy().into_owned()).unwrap();
    seed.create_project("Ops".into()).unwrap();
    drop(seed);
    let app = router(AppState::open(dir.path()).unwrap());
    Server { app, dir }
}

impl Server {
    fn token(&self, name: &str, kind: Kind) -> String {
        TokenStore::new(self.dir.path()).add(name, kind).unwrap()
    }

    async fn send(&self, method: &str, uri: &str, token: Option<&str>, body: &str) -> Reply {
        let mut request = Request::builder().method(method).uri(uri).header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = self.app.clone().oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
        let status = response.status();
        let session = response.headers().get("mcp-session-id").map(|v| v.to_str().unwrap().to_string());
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        Reply { status, session, body: String::from_utf8(bytes.to_vec()).unwrap() }
    }

    async fn mcp(&self, token: &str, message: Value) -> Reply {
        self.send("POST", "/v1/mcp", Some(token), &message.to_string()).await
    }

    /// Calls a tool and returns its answer, failing the test on a tool error.
    async fn tool(&self, token: &str, name: &str, arguments: Value) -> Value {
        let reply = self.mcp(token, json!({ "jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": { "name": name, "arguments": arguments } })).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        let result = &reply.json()["result"];
        let text = result["content"][0]["text"].as_str().unwrap();
        assert_eq!(result["isError"], false, "{name} failed: {text}");
        serde_json::from_str(text).unwrap_or(Value::String(text.into()))
    }
}

fn initialize(client: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": { "name": client, "version": "1" } } })
}

#[tokio::test]
async fn only_agent_tokens_get_in() {
    let server = server();
    let agent = server.token("nightly-agent", Kind::Agent);
    let device = server.token("laptop", Kind::Device);
    let body = initialize("x").to_string();
    assert_eq!(server.send("POST", "/v1/mcp", None, &body).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(server.send("POST", "/v1/mcp", Some("obs_wrong"), &body).await.status, StatusCode::UNAUTHORIZED);
    assert_eq!(server.send("POST", "/v1/mcp", Some(&device), &body).await.status, StatusCode::FORBIDDEN);
    assert_eq!(server.send("POST", "/v1/mcp", Some(&agent), &body).await.status, StatusCode::OK);
    // And an agent token can't sync.
    assert_eq!(server.send("GET", "/v1/sync/pull", Some(&agent), "").await.status, StatusCode::FORBIDDEN);
    // A revoked token stops working at once.
    TokenStore::new(server.dir.path()).revoke("nightly-agent").unwrap();
    assert_eq!(server.send("POST", "/v1/mcp", Some(&agent), &body).await.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn speaks_streamable_http_with_json_answers() {
    let server = server();
    let agent = server.token("bot", Kind::Agent);

    let init = server.mcp(&agent, initialize("claude-code")).await;
    assert_eq!(init.status, StatusCode::OK);
    assert!(init.session.as_deref().is_some_and(|s| !s.is_empty()), "initialize hands out a session id");
    assert_eq!(init.json()["result"]["serverInfo"]["name"], "openboard");
    assert_eq!(init.json()["id"], 1);

    let note = server.mcp(&agent, json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })).await;
    assert_eq!((note.status, note.body.as_str()), (StatusCode::ACCEPTED, ""));

    // A session id sent back is echoed; leaving it out is fine too.
    let request = Request::builder()
        .method("POST")
        .uri("/v1/mcp")
        .header("authorization", format!("Bearer {agent}"))
        .header("mcp-session-id", "abc-1")
        .body(Body::from(json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }).to_string()))
        .unwrap();
    let response = server.app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["mcp-session-id"], "abc-1");

    let tools = server.mcp(&agent, json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list" })).await.json();
    let names: Vec<&str> = tools["result"]["tools"].as_array().unwrap().iter().map(|t| t["name"].as_str().unwrap()).collect();
    for wanted in ["list_projects", "create_task", "update_task", "claim_task", "release_task"] {
        assert!(names.contains(&wanted), "{wanted} missing from {names:?}");
    }

    // A batch gets an array with an answer per request, none for the notification.
    let batch = json!([
        { "jsonrpc": "2.0", "id": "a", "method": "ping" },
        { "jsonrpc": "2.0", "method": "notifications/initialized" },
        { "jsonrpc": "2.0", "id": "b", "method": "nope" }
    ]);
    let answers = server.mcp(&agent, batch).await.json();
    let answers = answers.as_array().unwrap();
    assert_eq!(answers.len(), 2);
    assert_eq!(answers[0]["id"], "a");
    assert_eq!(answers[1]["error"]["code"], -32601);

    // Bad input is a JSON-RPC error, not a crash.
    let bad = server.send("POST", "/v1/mcp", Some(&agent), "{not json").await;
    assert_eq!(bad.status, StatusCode::BAD_REQUEST);
    assert_eq!(bad.json()["error"]["code"], -32700);
    assert_eq!(server.send("POST", "/v1/mcp", Some(&agent), "[]").await.json()["error"]["code"], -32600);
    // A client's own response (to a server request we never make) is accepted and dropped.
    assert_eq!(server.mcp(&agent, json!({ "jsonrpc": "2.0", "id": 7, "result": {} })).await.status, StatusCode::ACCEPTED);
    // No SSE stream in this phase.
    assert_eq!(server.send("GET", "/v1/mcp", Some(&agent), "").await.status, StatusCode::METHOD_NOT_ALLOWED);
}

#[tokio::test]
async fn agent_edits_reach_the_sync_feed_under_the_token_name() {
    let server = server();
    let agent = server.token("nightly-agent", Kind::Agent);
    let device = server.token("laptop", Kind::Device);

    // The client calls itself claude-code; History must still say the token's name.
    server.mcp(&agent, initialize("claude-code")).await;
    let projects = server.tool(&agent, "list_projects", json!({})).await;
    let key = projects["projects"][0]["key"].as_str().or_else(|| projects[0]["key"].as_str()).map(String::from);
    let key = key.unwrap_or_else(|| panic!("no project key in {projects}"));

    let created = server.tool(&agent, "create_task", json!({ "project": key, "title": "Written while devices sleep" })).await;
    let id = created["id"].as_str().unwrap().to_string();
    server.tool(&agent, "update_task", json!({ "id": id, "title": "Edited by the agent", "priority": "high" })).await;
    server.tool(&agent, "update_task", json!({ "id": id, "status": "doing" })).await;
    let claim = server.tool(&agent, "claim_task", json!({ "id": id, "agent": "nightly-agent" })).await;
    let key_ = claim["claim"].as_str().expect("claim key").to_string();
    server.tool(&agent, "release_task", json!({ "id": id, "agent": "nightly-agent", "claim": key_ })).await;

    let pull = server.send("GET", "/v1/sync/pull?since=0&device=laptop", Some(&device), "").await;
    assert_eq!(pull.status, StatusCode::OK);
    let lines: Vec<Value> = pull.body.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    let mine: Vec<&Value> = lines.iter().filter(|l| l["entity_id"].as_str().is_some_and(|e| !e.is_empty())).filter(|l| l.to_string().contains("Edited by the agent") || l["field"] == "priority").collect();
    assert!(!mine.is_empty(), "the edit isn't in the feed: {}", pull.body);
    for line in &lines {
        assert_ne!(line["actor"], "claude-code", "client name leaked into the feed: {line}");
    }
    assert!(lines.iter().any(|l| l["actor"] == "nightly-agent" && l["field"] == "title" && l["new"] == "Edited by the agent"), "{}", pull.body);
    assert!(lines.iter().any(|l| l["actor"] == "nightly-agent" && l["field"] == "priority"), "{}", pull.body);
}
