//! Bearer-token auth. `require` is a middleware for the protected routes: it checks the token and
//! that its kind may use the path (device: `/v1/sync/*`, agent: `/v1/mcp`), then leaves an
//! [`AuthToken`] on the request. Handlers take `AuthToken` as an argument to learn who is calling.

use axum::extract::{FromRequestParts, Request, State};
use axum::http::{StatusCode, header, request::Parts};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::AppState;
use crate::tokens::Kind;

/// Who is calling: the token's name (an agent's actor) and kind.
#[derive(Debug, Clone)]
pub struct AuthToken {
    pub name: String,
    pub kind: Kind,
}

impl<S: Send + Sync> FromRequestParts<S> for AuthToken {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        parts.extensions.get::<AuthToken>().cloned().ok_or_else(|| deny(StatusCode::UNAUTHORIZED, "Sign in with a bearer token."))
    }
}

fn deny(status: StatusCode, message: &str) -> Response {
    let mut response = (status, axum::Json(serde_json::json!({ "error": message }))).into_response();
    if status == StatusCode::UNAUTHORIZED {
        response.headers_mut().insert(header::WWW_AUTHENTICATE, "Bearer".parse().unwrap());
    }
    response
}

/// The kind of token a path needs; `None` for a path nothing serves.
fn required_kind(path: &str) -> Option<Kind> {
    if path == "/v1/sync" || path.starts_with("/v1/sync/") {
        Some(Kind::Device)
    } else if path == "/v1/mcp" || path.starts_with("/v1/mcp/") {
        Some(Kind::Agent)
    } else {
        None
    }
}

pub async fn require(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    let Some(needed) = required_kind(request.uri().path()) else {
        return deny(StatusCode::NOT_FOUND, "Not found.");
    };
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .unwrap_or_default();
    if token.is_empty() {
        return deny(StatusCode::UNAUTHORIZED, "Sign in with a bearer token.");
    }
    // Hashing and a small file read: cheap, and kept off the async threads anyway.
    let tokens = state.tokens.clone();
    let token = token.to_string();
    let found = tokio::task::spawn_blocking(move || tokens.find(&token)).await.ok().flatten();
    let Some(entry) = found else { return deny(StatusCode::UNAUTHORIZED, "This token isn't valid.") };
    if entry.kind != needed {
        return deny(StatusCode::FORBIDDEN, &format!("A {} token can't use this endpoint.", entry.kind.as_str()));
    }
    request.extensions_mut().insert(AuthToken { name: entry.name, kind: entry.kind });
    next.run(request).await
}
