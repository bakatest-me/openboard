//! `/v1/sync/*`: the device side of the server. Lines are the change lines of `openboard changes`.

use axum::Json;
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use openboard_core::CoreError;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::AppState;
use crate::auth::AuthToken;

const PULL_LIMIT: u32 = 500;

pub struct ApiError(StatusCode, String);

impl From<CoreError> for ApiError {
    fn from(error: CoreError) -> Self {
        match error {
            CoreError::InvalidInput { message } | CoreError::Import { message } => Self(StatusCode::BAD_REQUEST, message),
            CoreError::NotFound { .. } => Self(StatusCode::NOT_FOUND, error.to_string()),
            // Storage details stay in the server's log.
            CoreError::Storage { message } => {
                eprintln!("storage error: {message}");
                Self(StatusCode::INTERNAL_SERVER_ERROR, "The server couldn't read or write the board.".into())
            }
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

/// `POST /v1/sync/push`: JSONL change lines in, what became of them out. A line that isn't JSON
/// is passed on as text, so the store refuses it like any bad change instead of failing the batch.
pub async fn push(State(state): State<AppState>, caller: AuthToken, body: String) -> Result<Json<Value>, ApiError> {
    let lines: Vec<Value> = body
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap_or_else(|_| Value::String(line.to_string())))
        .collect();
    let summary = state.with_store(&caller.name, move |store| store.apply_changes(&lines)).await?;
    Ok(Json(serde_json::to_value(&summary).unwrap_or_default()))
}

#[derive(Deserialize)]
pub struct PullQuery {
    #[serde(default)]
    since: i64,
    #[serde(default)]
    device: String,
    limit: Option<u32>,
}

/// `GET /v1/sync/pull?since=SEQ&device=ID`: the server's feed after SEQ without the caller's own
/// lines, as JSONL (each line has its `seq`; the caller keeps the largest). At most `limit` lines
/// (500 by default); ask again from the last `seq` while a full batch comes back.
pub async fn pull(State(state): State<AppState>, caller: AuthToken, Query(query): Query<PullQuery>) -> Result<Response, ApiError> {
    let limit = query.limit.unwrap_or(PULL_LIMIT).clamp(1, 5000);
    let lines = state
        .with_store(&caller.name, move |store| store.changes_for(query.since.max(0), limit, &query.device, ""))
        .await?;
    let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
    Ok(([(header::CONTENT_TYPE, "application/x-ndjson")], body).into_response())
}

/// `GET /v1/sync/base`: the whole board in the export file format.
pub async fn base(State(state): State<AppState>, caller: AuthToken) -> Result<Response, ApiError> {
    let json = state.with_store(&caller.name, |store| store.export_json()).await?;
    Ok(([(header::CONTENT_TYPE, "application/json")], json).into_response())
}
