use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use openboard_core::ProjectStore;
use openboard_server::tokens::{Kind, TokenStore};
use openboard_server::{AppState, router};
use serde_json::Value;
use tower::ServiceExt;

struct Server {
    app: Router,
    dir: tempfile::TempDir,
}

fn server() -> Server {
    let dir = tempfile::tempdir().unwrap();
    let app = router(AppState::open(dir.path()).unwrap());
    Server { app, dir }
}

impl Server {
    fn token(&self, name: &str, kind: Kind) -> String {
        TokenStore::new(self.dir.path()).add(name, kind).unwrap()
    }

    async fn call(&self, method: &str, uri: &str, token: Option<&str>, body: &str) -> (StatusCode, String) {
        let mut request = Request::builder().method(method).uri(uri);
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let response = self.app.clone().oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }
}

fn store(dir: &std::path::Path) -> std::sync::Arc<ProjectStore> {
    ProjectStore::open(dir.join("device.sqlite").to_string_lossy().into_owned()).unwrap()
}

fn jsonl(lines: &[Value]) -> String {
    lines.iter().map(|line| format!("{line}\n")).collect()
}

fn parse(text: &str) -> Vec<Value> {
    text.lines().map(|line| serde_json::from_str(line).unwrap()).collect()
}

fn task_titles(json: &str) -> Vec<String> {
    let export: Value = serde_json::from_str(json).unwrap();
    let mut titles: Vec<String> =
        export["tasks"].as_array().unwrap().iter().map(|task| task["title"].as_str().unwrap().to_string()).collect();
    titles.sort();
    titles
}

#[tokio::test]
async fn health_needs_no_token() {
    let server = server();
    let (status, body) = server.call("GET", "/v1/health", None, "").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("true"));
}

#[tokio::test]
async fn missing_and_unknown_tokens_are_refused() {
    let server = server();
    for uri in ["/v1/sync/base", "/v1/sync/pull", "/v1/mcp"] {
        assert_eq!(server.call("GET", uri, None, "").await.0, StatusCode::UNAUTHORIZED, "{uri} without a token");
        assert_eq!(server.call("GET", uri, Some("obs_nope"), "").await.0, StatusCode::UNAUTHORIZED, "{uri} with a bad token");
    }
}

#[tokio::test]
async fn tokens_are_limited_by_kind() {
    let server = server();
    let device = server.token("macbook", Kind::Device);
    let agent = server.token("claude", Kind::Agent);

    assert_eq!(server.call("GET", "/v1/sync/base", Some(&device), "").await.0, StatusCode::OK);
    assert_eq!(server.call("GET", "/v1/sync/pull", Some(&device), "").await.0, StatusCode::OK);
    assert_eq!(server.call("POST", "/v1/sync/push", Some(&device), "").await.0, StatusCode::OK);
    // An agent token can't sync, and a device token can't reach MCP.
    for uri in ["/v1/sync/base", "/v1/sync/pull"] {
        assert_eq!(server.call("GET", uri, Some(&agent), "").await.0, StatusCode::FORBIDDEN, "agent on {uri}");
    }
    assert_eq!(server.call("POST", "/v1/sync/push", Some(&agent), "").await.0, StatusCode::FORBIDDEN);
    assert_eq!(server.call("POST", "/v1/mcp", Some(&device), "{}").await.0, StatusCode::FORBIDDEN);
    // The agent token gets past auth to the MCP handler (what it answers is the handler's business).
    let status = server.call("POST", "/v1/mcp", Some(&agent), "{}").await.0;
    assert!(status != StatusCode::UNAUTHORIZED && status != StatusCode::FORBIDDEN, "agent on /v1/mcp: {status}");
}

#[tokio::test]
async fn revoked_tokens_stop_working_and_only_hashes_are_stored() {
    let server = server();
    let token = server.token("macbook", Kind::Device);
    assert_eq!(server.call("GET", "/v1/sync/base", Some(&token), "").await.0, StatusCode::OK);

    let file = std::fs::read_to_string(server.dir.path().join("tokens.json")).unwrap();
    assert!(!file.contains(&token), "the token itself must not be stored");
    assert!(file.contains(&openboard_server::tokens::hash(&token)));

    assert!(TokenStore::new(server.dir.path()).revoke("macbook").unwrap());
    assert_eq!(server.call("GET", "/v1/sync/base", Some(&token), "").await.0, StatusCode::UNAUTHORIZED);
}

#[test]
fn token_names_are_unique_and_checked() {
    let dir = tempfile::tempdir().unwrap();
    let tokens = TokenStore::new(dir.path());
    tokens.add("claude", Kind::Agent).unwrap();
    assert!(tokens.add("Claude", Kind::Device).is_err());
    assert!(tokens.add("", Kind::Agent).is_err());
    assert!(tokens.add("bad/name", Kind::Agent).is_err());
    assert!(!tokens.revoke("nobody").unwrap());
}

#[tokio::test]
async fn push_then_pull_round_trips_between_two_devices() {
    let server = server();
    let token_a = server.token("device-a", Kind::Device);
    let token_b = server.token("device-b", Kind::Device);
    let scratch = tempfile::tempdir().unwrap();
    let (dir_a, dir_b) = (scratch.path().join("a"), scratch.path().join("b"));
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();

    // Device A makes a board offline.
    let a = store(&dir_a);
    a.set_actor("me");
    let project = a.create_project("Home".into()).unwrap();
    let lane = a.lanes(project.id.clone()).unwrap().remove(0);
    a.create_task(lane.id.clone(), "Buy milk".into(), true).unwrap();
    a.create_task(lane.id.clone(), "Fix bike".into(), true).unwrap();
    let lines = a.changes_for(0, 1000, "", "").unwrap();
    assert!(!lines.is_empty());
    let device_a = lines[0]["device"].as_str().unwrap().to_string();

    // It wakes and pushes.
    let (status, body) = server.call("POST", "/v1/sync/push", Some(&token_a), &jsonl(&lines)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let summary: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(summary["applied"].as_u64().unwrap() as usize, lines.len(), "{summary}");
    assert_eq!(summary["refused"], 0);

    // Pushing the same lines again changes nothing.
    let (_, again) = server.call("POST", "/v1/sync/push", Some(&token_a), &jsonl(&lines)).await;
    let again: Value = serde_json::from_str(&again).unwrap();
    assert_eq!(again["applied"], 0);
    assert_eq!(again["skipped"].as_u64().unwrap() as usize, lines.len());

    // A doesn't get its own lines back; B gets all of them.
    let (_, own) = server.call("GET", &format!("/v1/sync/pull?since=0&device={device_a}"), Some(&token_a), "").await;
    assert!(own.trim().is_empty(), "device A was sent its own changes: {own}");
    let (status, pulled) = server.call("GET", "/v1/sync/pull?since=0&device=bbbbbbbbbbbbbbbb", Some(&token_b), "").await;
    assert_eq!(status, StatusCode::OK);
    let pulled = parse(&pulled);
    assert_eq!(pulled.len(), lines.len());
    assert!(pulled.iter().all(|line| line["device"] == device_a.as_str()), "lines keep their device");

    // B applies them and has the same board.
    let b = store(&dir_b);
    b.set_actor("me");
    let summary = b.apply_changes(&pulled).unwrap();
    assert_eq!(summary.refused, 0);
    assert_eq!(task_titles(&b.export_json().unwrap()), vec!["Buy milk", "Fix bike"]);

    // Pulling from the last seq has nothing new, and `limit` pages.
    let last = pulled.last().unwrap()["seq"].as_i64().unwrap();
    let (_, none) = server.call("GET", &format!("/v1/sync/pull?since={last}&device=bbbbbbbbbbbbbbbb"), Some(&token_b), "").await;
    assert!(none.trim().is_empty());
    let (_, page) = server.call("GET", "/v1/sync/pull?since=0&limit=2", Some(&token_b), "").await;
    assert_eq!(parse(&page).len(), 2);

    // The base carries the same board.
    let (status, base) = server.call("GET", "/v1/sync/base", Some(&token_b), "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(task_titles(&base), vec!["Buy milk", "Fix bike"]);
}

#[tokio::test]
async fn a_bad_line_is_refused_without_failing_the_batch() {
    let server = server();
    let token = server.token("device-a", Kind::Device);
    let (status, body) = server.call("POST", "/v1/sync/push", Some(&token), "this is not json\n{\"id\":\"\"}\n").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let summary: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(summary["refused"], 2, "{summary}");
}
