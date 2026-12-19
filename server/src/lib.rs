//! OpenBoard server: the always-on copy of the board, for agents and for devices that sync.

pub mod auth;
pub mod mcp;
pub mod sync;
pub mod tokens;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::extract::DefaultBodyLimit;
use axum::routing::{get, post};
use axum::{Json, Router, middleware};
use openboard_core::ProjectStore;

use tokens::TokenStore;

/// Shared by every request. The store has one connection and one store-wide actor, so every call
/// goes through `with_store`: one lock, the actor set, the call, the lock released.
#[derive(Clone)]
pub struct AppState {
    store: Arc<ProjectStore>,
    lock: Arc<Mutex<()>>,
    pub tokens: TokenStore,
}

impl AppState {
    pub fn open(data_dir: &Path) -> Result<Self, String> {
        std::fs::create_dir_all(data_dir).map_err(|error| format!("Can't create {}: {error}", data_dir.display()))?;
        let file = data_dir.join("OpenBoard.sqlite");
        let store = ProjectStore::open(file.to_string_lossy().into_owned()).map_err(|error| error.to_string())?;
        Ok(Self { store, lock: Arc::new(Mutex::new(())), tokens: TokenStore::new(data_dir) })
    }

    /// Runs `work` on a blocking thread with the server-wide lock held and the store's actor set
    /// to `actor` (the caller's token name). The actor is cleared again before the lock is released.
    pub async fn with_store<T, E, F>(&self, actor: &str, work: F) -> Result<T, E>
    where
        F: FnOnce(&ProjectStore) -> Result<T, E> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        let (store, lock, actor) = (self.store.clone(), self.lock.clone(), actor.to_string());
        tokio::task::spawn_blocking(move || {
            // A panic in an earlier call poisons the lock but leaves nothing half done: go on.
            let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            store.set_actor(actor);
            let result = work(&store);
            store.set_actor("");
            result
        })
        .await
        .expect("store task panicked")
    }
}

pub fn data_dir() -> PathBuf {
    std::env::var_os("OPENBOARD_DATA").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/data"))
}

pub fn router(state: AppState) -> Router {
    let protected = Router::new()
        .route("/v1/sync/push", post(sync::push))
        .route("/v1/sync/pull", get(sync::pull))
        .route("/v1/sync/base", get(sync::base))
        // The agent work fills `mcp::handle` in; the route is here so it only has to edit mcp.rs.
        .route("/v1/mcp", post(mcp::handle))
        .layer(middleware::from_fn_with_state(state.clone(), auth::require));
    Router::new()
        .route("/v1/health", get(|| async { Json(serde_json::json!({ "ok": true })) }))
        .merge(protected)
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .with_state(state)
}
