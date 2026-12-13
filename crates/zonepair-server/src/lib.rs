//! stub-server's library half: the ws-line-v1 listener, session-store
//! projection and claude child spawn (machine B).

use anyhow::{bail, Context, Result};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

pub mod active;
pub mod claudeproc;
pub mod gc;
pub mod http;
pub mod store;

use active::ActiveSessions;
use gc::GcConfig;
use store::Store;

/// Run the listener with fully resolved options (flag > env > built-in
/// default is the binary's job).
pub async fn run(
    listen: String,
    token: Option<String>,
    store: Option<String>,
    claude: String,
    log_dir: Option<PathBuf>,
    gc: GcConfig,
) -> Result<()> {
    let store = PathBuf::from(store.unwrap_or_else(|| {
        // std::env::home_dir (see stub-client's mirror_default note).
        let home = std::env::home_dir()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        format!("{home}/.claude")
    }));
    let log_dir = log_dir.unwrap_or_else(|| std::env::current_dir().unwrap().join("stub-logs"));
    std::fs::create_dir_all(&log_dir)?;
    let claude_cmd: Vec<String> = claude.split_whitespace().map(String::from).collect();
    if claude_cmd.is_empty() {
        bail!("--claude resolved to an empty command");
    }

    let session_store = Arc::new(
        Store::new(store.clone())
            .with_context(|| format!("scanning store root {}", store.display()))?,
    );

    // RFC-0004-b-endpoints §12.3 freshness: the manifest only learns about files
    // claude writes directly (no server write path) through the periodic
    // rebuild. 60s is the RFC's lower cadence; each pass is one strict scan
    // diffed into the index, so a quiet store costs an empty diff.
    {
        let store = Arc::clone(&session_store);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            interval.tick().await; // skip the immediate tick — startup already scanned
            loop {
                interval.tick().await;
                if let Err(e) = store.rebuild().await {
                    // A strict scan failure must never feed a partial tree
                    // into the index — log and retry next tick.
                    eprintln!("store: periodic manifest rebuild failed (index unchanged): {e:#}");
                }
            }
        });
    }

    let active = Arc::new(ActiveSessions::new());

    // RFC-0004-b-endpoints §12.4: the daily idle-session GC. Enabled is a pure
    // deployment switch — `GC_ENABLED=false` spawns no task at all. The pass
    // runs inside `spawn_blocking`: the first run against a long-lived store
    // deletes thousands of sessions and must never sit on a runtime worker.
    if gc.enabled {
        let store = Arc::clone(&session_store);
        let active = Arc::clone(&active);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(gc.interval);
            interval.tick().await; // skip the immediate tick — startup already scanned
            loop {
                interval.tick().await;
                let store = Arc::clone(&store);
                let active = Arc::clone(&active);
                let idle = gc.idle;
                let outcome = tokio::task::spawn_blocking(move || store.gc(idle, &active)).await;
                match outcome {
                    Ok(Ok(report)) => eprintln!(
                        "store: gc pass deleted={} skipped_active={} skipped_unresolved={} errors={}",
                        report.deleted, report.skipped_active, report.skipped_unresolved, report.errors
                    ),
                    Ok(Err(e)) => eprintln!("store: gc pass failed (retrying next tick): {e:#}"),
                    Err(e) => eprintln!("store: gc pass panicked/cancelled (retrying next tick): {e}"),
                }
            }
        });
    }

    let state = http::AppState {
        store: session_store,
        claude_cmd: claude_cmd.clone(),
        log_dir: log_dir.clone(),
        token,
        seq: Arc::new(AtomicU64::new(0)),
        active,
    };

    eprintln!(
        "stub-server http/ws listening on {listen} store={} claude={:?} logs={}",
        store.display(),
        claude_cmd,
        log_dir.display()
    );
    http::serve(state, listen)
        .await
        .context("http/ws listener")
}
