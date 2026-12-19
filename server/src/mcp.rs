//! `POST /v1/mcp`: MCP over streamable HTTP for agents, plain JSON answers (no SSE stream yet).
//!
//! The body is one JSON-RPC message or a batch of them; each goes to `openboard_core::agent::handle_mcp`.
//! Requests get a JSON answer (a batch gets an array); a body of only notifications or responses
//! gets 202 with no body. `GET` and `DELETE` on the path are 405, which tells a client there is no
//! server-to-client stream and sessions can't be ended (they hold nothing).
//!
//! Who did what: the auth middleware only lets agent tokens in, and every call runs with the
//! store's actor set to the token's name. `handle_mcp` sets the actor to the client's own
//! `clientInfo.name` on `initialize`, so the token's name is put back after each message, inside
//! the same lock, before anything else can write.

use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use openboard_core::agent::handle_mcp;
use serde_json::{Value, json};

use crate::AppState;
use crate::auth::AuthToken;

pub const SESSION_HEADER: &str = "mcp-session-id";

pub async fn handle(State(state): State<AppState>, caller: AuthToken, headers: HeaderMap, body: String) -> Response {
    let parsed: Value = match serde_json::from_str(&body) {
        Ok(value) => value,
        Err(error) => return rpc_error(StatusCode::BAD_REQUEST, -32700, &format!("Parse error: {error}")),
    };
    let (messages, batch) = match parsed {
        Value::Array(items) if items.is_empty() => return rpc_error(StatusCode::BAD_REQUEST, -32600, "Empty batch."),
        Value::Array(items) => (items, true),
        Value::Object(_) => (vec![parsed], false),
        _ => return rpc_error(StatusCode::BAD_REQUEST, -32600, "A message is a JSON object or an array of them."),
    };
    let initializing = messages.iter().any(|m| m.get("method").and_then(Value::as_str) == Some("initialize"));

    // `with_store` holds the server lock and has set the actor to the token's name; the store is
    // the same `Arc` `handle_mcp` needs, taken from the state because the closure only lends `&ProjectStore`.
    let store = state.store.clone();
    let actor = caller.name.clone();
    let answers: Vec<Value> = state
        .with_store::<_, (), _>(&caller.name, move |_| {
            Ok(messages
                .iter()
                // A client's response to a server request (we send none) has no method: drop it.
                .filter(|message| message.get("method").is_some())
                .filter_map(|message| {
                    let answer = handle_mcp(&store, message);
                    store.set_actor(actor.as_str());
                    answer
                })
                .collect())
        })
        .await
        .unwrap_or_default();

    if answers.is_empty() {
        return StatusCode::ACCEPTED.into_response();
    }
    let body = if batch { Value::Array(answers) } else { answers.into_iter().next().unwrap_or_default() };
    let mut response = (StatusCode::OK, axum::Json(body)).into_response();
    // Sessions hold no state here: hand one out on initialize so clients that expect it have it,
    // echo whatever a client sends back, and never refuse a request for lacking one.
    let session = if initializing { Some(new_session_id()) } else { headers.get(SESSION_HEADER).and_then(|v| v.to_str().ok()).map(String::from) };
    if let Some(value) = session.and_then(|s| HeaderValue::from_str(&s).ok()) {
        response.headers_mut().insert(SESSION_HEADER, value);
    }
    response
}

fn rpc_error(status: StatusCode, code: i64, message: &str) -> Response {
    let body = json!({ "jsonrpc": "2.0", "id": Value::Null, "error": { "code": code, "message": message } });
    (status, [(header::CONTENT_TYPE, "application/json")], body.to_string()).into_response()
}

/// Visible ASCII, unique per process run and hard to guess (it is not a credential: the bearer token is).
fn new_session_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut bytes = [0u8; 16];
    let _ = getrandom::fill(&mut bytes);
    let random: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    format!("{random}-{}", COUNTER.fetch_add(1, Ordering::Relaxed))
}
