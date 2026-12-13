//! store (plain HTTP): the `/v1/store/*` session-projection endpoints.

use super::AppState;
use crate::store::ManifestView;
use axum::{
    extract::{Path as AxPath, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};
use std::collections::HashMap;

// ---- store (plain HTTP) -----------------------------------------------------

pub(crate) async fn store_exists(
    State(state): State<AppState>,
    AxPath(id): AxPath<String>,
) -> Response {
    if state.store.exists(&id).await {
        Json(json!({"exists": true})).into_response()
    } else {
        // The `code: "missing"` signature is the positive absence evidence
        // the A-side probe keys on (RFC-0001 §8, the same rule `changes`
        // already carries): a 404 without it — an error page, a wrong
        // backend, a shape-drifting older server — is not proof of absence
        // and must not arm a deletion verdict.
        (
            StatusCode::NOT_FOUND,
            Json(json!({"exists": false, "code": "missing", "error": "not found"})),
        )
            .into_response()
    }
}

pub(crate) async fn store_messages(
    State(state): State<AppState>,
    AxPath(id): AxPath<String>,
) -> Response {
    match state.store.messages(&id).await {
        Ok(messages) => Json(json!({"ok": true, "messages": messages})).into_response(),
        Err(e) => (
            StatusCode::NOT_FOUND,
            Json(json!({"ok": false, "error": e.to_string()})),
        )
            .into_response(),
    }
}

#[derive(serde::Deserialize)]
pub(crate) struct ForkBody {
    #[serde(rename = "upTo")]
    up_to: String,
}

pub(crate) async fn store_fork(
    State(state): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(body): Json<ForkBody>,
) -> Response {
    match state.store.fork(&id, &body.up_to).await {
        Ok(out) => Json(json!({
            "ok": true,
            "sessionId": out.session_id,
            "pairs": out.pairs,
            "messages": out.messages,
        }))
        .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"ok": false, "error": e.to_string()})),
        )
            .into_response(),
    }
}

pub(crate) async fn store_delete(
    State(state): State<AppState>,
    AxPath(id): AxPath<String>,
) -> Response {
    let deleted = match state.store.delete(&id).await {
        Ok(deleted) => deleted,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"ok": false, "error": e.to_string()})),
            )
                .into_response()
        }
    };
    Json(json!({"ok": true, "deleted": deleted})).into_response()
}

/// RFC-0001-sync-protocol §12.1: the bulk presence channel. Exact wire shapes —
/// full `{version, generatedAt, sessions}`, delta `{version, added, removed}`,
/// current `{version, unchanged: true}`; an unknown/too-old/unparseable
/// `since` always falls back to full. Anything outside these shapes is a
/// protocol error the client must treat as Unknown — so this handler emits
/// exactly these keys, no more.
pub(crate) async fn store_manifest(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let since = query.get("since").and_then(|v| v.parse::<u64>().ok());
    match state.store.manifest(since) {
        ManifestView::Full { version, generated_at, sessions } => Json(json!({
            "version": version,
            "generatedAt": generated_at,
            "sessions": sessions,
        }))
        .into_response(),
        ManifestView::Delta { version, added, removed } => Json(json!({
            "version": version,
            "added": added,
            "removed": removed,
        }))
        .into_response(),
        ManifestView::Unchanged { version } => {
            Json(json!({"version": version, "unchanged": true})).into_response()
        }
    }
}

pub(crate) async fn store_list(State(state): State<AppState>) -> Response {
    match state.store.list().await {
        Ok(sessions) => Json(json!({"ok": true, "sessions": sessions})).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"ok": false, "error": e.to_string()})),
        )
            .into_response(),
    }
}

#[derive(serde::Deserialize)]
pub(crate) struct MergeBody {
    messages: Vec<Value>,
}

pub(crate) async fn store_merge(
    State(state): State<AppState>,
    AxPath(id): AxPath<String>,
    Json(body): Json<MergeBody>,
) -> Response {
    match state.store.merge(&id, &body.messages).await {
        Ok(out) => Json(json!({"ok": true, "added": out.added, "total": out.total}))
            .into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({"ok": false, "error": e.to_string()})),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Store;
    use std::sync::atomic::AtomicU64;
    use std::sync::Arc;

    fn test_state(root: &std::path::Path) -> AppState {
        AppState {
            active: Arc::new(crate::active::ActiveSessions::new()),
            store: Arc::new(Store::new(root.to_path_buf()).unwrap()),
            claude_cmd: vec!["true".into()],
            log_dir: root.join("logs"),
            token: None,
            seq: Arc::new(AtomicU64::new(0)),
        }
    }

    async fn body_json(response: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    // A session the store has never seen answers 404 carrying the
    // `code: "missing"` positive-absence signature — the only shape the
    // A-side probe accepts as proof a session is gone.
    #[tokio::test]
    async fn store_exists_404_carries_missing_code() {
        let root = std::env::temp_dir().join(format!("zp-exists-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("projects/proj-a")).unwrap();
        let response = store_exists(State(test_state(&root)), AxPath("no-such".to_string())).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = body_json(response).await;
        assert_eq!(body["exists"], json!(false));
        assert_eq!(body["code"], json!("missing"));
        std::fs::remove_dir_all(&root).ok();
    }

    // A present session answers 200 `{"exists": true}` — unchanged by the
    // missing-code addition.
    #[tokio::test]
    async fn store_exists_200_shape_unchanged() {
        let root = std::env::temp_dir().join(format!("zp-exists-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("projects/proj-a")).unwrap();
        std::fs::write(
            root.join("projects/proj-a/sess-1.jsonl"),
            "{\"type\":\"user\",\"uuid\":\"u1\"}\n",
        )
        .unwrap();
        let response = store_exists(State(test_state(&root)), AxPath("sess-1".to_string())).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body_json(response).await["exists"], json!(true));
        std::fs::remove_dir_all(&root).ok();
    }
}
