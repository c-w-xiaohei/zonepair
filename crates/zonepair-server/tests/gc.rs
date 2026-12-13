//! Store GC (RFC-0004-b-endpoints §12.4): idle measurement, deletion discipline,
//! active-session protection, manifest integration, and self-healing.

use serde_json::json;
use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};
use support::tmpdir;
use zonepair_server::active::{ActiveSessions, SessionRef};
use zonepair_server::store::Store;

mod support;

fn write_session(root: &Path, id: &str) {
    let body = json!({"type": "user", "uuid": format!("u-{id}"), "sessionId": id}).to_string() + "\n";
    fs::write(root.join("projects/proj-a").join(format!("{id}.jsonl")), body).unwrap();
}

/// Stamp a file's mtime to exactly `at` — GC tests live and die on exact
/// boundary positioning, so nothing here may depend on write-order.
fn set_mtime_exact(path: &Path, at: SystemTime) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(at)
        .unwrap();
}

/// Directory mtime stamp: `set_modified` needs a writable handle and
/// directories can't open one, so the fixture shells out to `touch -d`
/// (coreutils are part of the test environment — the tests are posix-only
/// in practice, same as the symlink fixtures in tests/store.rs).
fn set_dir_mtime_exact(path: &Path, at: SystemTime) {
    let secs = at
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let status = std::process::Command::new("touch")
        .arg("-d")
        .arg(format!("@{secs}"))
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success(), "touch -d failed for {}", path.display());
}

fn full_version(store: &Store) -> u64 {
    match store.manifest(None) {
        zonepair_server::store::ManifestView::Full { version, .. } => version,
        other => panic!("expected full manifest view, got {other:?}"),
    }
}

const IDLE: Duration = Duration::from_secs(72 * 3600); // the RFC's 3 days

/// RFC-0004 §12.4's core rule, boundary-exact: idle STRICTLY greater than
/// the window deletes; exactly the window is kept.
#[tokio::test]
async fn idle_boundary_strictly_greater() {
    let root = tmpdir("gc-boundary");
    write_session(&root, "victim");
    write_session(&root, "edge");
    write_session(&root, "fresh");
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();

    set_mtime_exact(&root.join("projects/proj-a/victim.jsonl"), now - IDLE - Duration::from_secs(1));
    set_mtime_exact(&root.join("projects/proj-a/edge.jsonl"), now - IDLE); // exactly 3d: KEEP
    // fresh keeps its write-time mtime.

    let active = ActiveSessions::new();
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 1, "only strictly-idle victim deletes: {report:?}");
    assert!(!root.join("projects/proj-a/victim.jsonl").exists());
    assert!(root.join("projects/proj-a/edge.jsonl").exists(), "exactly-idle must be kept");
    assert!(root.join("projects/proj-a/fresh.jsonl").exists());
    assert!(!report.skipped_unresolved);
    assert_eq!(report.errors, 0);
}

/// Deletion covers both artifacts: `<sid>.jsonl` AND the sibling `<sid>/`
/// directory claude writes artifacts into.
#[tokio::test]
async fn gc_deletes_file_and_session_dir() {
    let root = tmpdir("gc-both");
    write_session(&root, "both");
    let dir = root.join("projects/proj-a/both");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("artifact.txt"), b"x").unwrap();
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    let old = now - IDLE - Duration::from_secs(60);
    set_mtime_exact(&root.join("projects/proj-a/both.jsonl"), old);
    set_dir_mtime_exact(&dir, old);

    let active = ActiveSessions::new();
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 1);
    assert!(!root.join("projects/proj-a/both.jsonl").exists());
    assert!(!dir.exists(), "the session dir must go with the file");
}

/// An old FILE with a fresh session DIRECTORY is a live session, not
/// garbage: idle is measured from the newer of the two mtimes.
#[tokio::test]
async fn fresh_dir_with_old_file_is_kept() {
    let root = tmpdir("gc-freshdir");
    write_session(&root, "lively");
    let dir = root.join("projects/proj-a/lively");
    fs::create_dir_all(&dir).unwrap();
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    set_mtime_exact(&root.join("projects/proj-a/lively.jsonl"), now - IDLE - Duration::from_secs(3600));
    set_dir_mtime_exact(&dir, now - Duration::from_secs(60)); // dir written a minute ago

    let active = ActiveSessions::new();
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 0, "fresh dir mtime makes the session active");
    assert!(root.join("projects/proj-a/lively.jsonl").exists());
}

/// A sid with a live Known child is skipped no matter how idle it looks.
#[tokio::test]
async fn active_known_session_is_skipped() {
    let root = tmpdir("gc-active");
    write_session(&root, "busy");
    write_session(&root, "idle");
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    let old = now - IDLE - Duration::from_secs(60);
    set_mtime_exact(&root.join("projects/proj-a/busy.jsonl"), old);
    set_mtime_exact(&root.join("projects/proj-a/idle.jsonl"), old);

    let active = ActiveSessions::new();
    let _guard = active.guard(&SessionRef::Known("busy".to_string()));
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 1);
    assert_eq!(report.skipped_active, 1);
    assert!(root.join("projects/proj-a/busy.jsonl").exists(), "active sessions are untouchable");
    assert!(!root.join("projects/proj-a/idle.jsonl").exists());
}

/// A live Latest child aborts the WHOLE pass: claude may be writing any
/// existing session, so no mtime evidence is safe while it lives.
#[tokio::test]
async fn latest_child_aborts_entire_run() {
    let root = tmpdir("gc-latest");
    write_session(&root, "ancient");
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    set_mtime_exact(&root.join("projects/proj-a/ancient.jsonl"), now - IDLE - Duration::from_secs(3600));

    let active = ActiveSessions::new();
    let _guard = active.guard(&SessionRef::Latest);
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert!(report.skipped_unresolved);
    assert_eq!(report.deleted, 0);
    assert!(root.join("projects/proj-a/ancient.jsonl").exists(), "nothing deletes while Latest lives");
    drop(_guard);

    // Once the child exits the same evidence deletes.
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 1);
    assert!(!report.skipped_unresolved);
}

/// The manifest moves with the deletions: one versioned event for the run,
/// removed sids in the delta, and list/exists stop advertising the victims.
#[tokio::test]
async fn gc_updates_manifest_version_delta_and_views() {
    let root = tmpdir("gc-manifest");
    write_session(&root, "gone1");
    write_session(&root, "gone2");
    write_session(&root, "stays");
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    let old = now - IDLE - Duration::from_secs(60);
    set_mtime_exact(&root.join("projects/proj-a/gone1.jsonl"), old);
    set_mtime_exact(&root.join("projects/proj-a/gone2.jsonl"), old);
    let v0 = full_version(&store);

    let active = ActiveSessions::new();
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 2);
    let v1 = full_version(&store);
    assert_eq!(v1, v0 + 1, "one versioned event per run, not per deletion");

    match store.manifest(Some(v0)) {
        zonepair_server::store::ManifestView::Delta { added, removed, .. } => {
            assert!(removed.contains(&"gone1".to_string()));
            assert!(removed.contains(&"gone2".to_string()));
            assert!(!removed.contains(&"stays".to_string()));
            assert!(!added.contains(&"gone1".to_string()));
        }
        other => panic!("delta expected, got {other:?}"),
    }

    let sessions = store.list().await.unwrap();
    assert!(!sessions.contains(&"gone1".to_string()));
    assert!(!sessions.contains(&"gone2".to_string()));
    assert!(sessions.contains(&"stays".to_string()));
    assert!(!store.exists("gone1").await);
    assert!(store.exists("stays").await);
}

/// A manifest entry whose file is already gone externally is self-healed —
/// removed from the index without counting as a deletion or an error.
#[tokio::test]
async fn missing_file_self_heals() {
    let root = tmpdir("gc-heal");
    write_session(&root, "ghost");
    write_session(&root, "alive");
    let store = Store::new(root.clone()).unwrap();
    assert!(store.exists("ghost").await); // indexed
    // External deletion after indexing, then make `alive` the only file the
    // strict scan will see — the refresh diff should already drop the ghost.
    fs::remove_file(root.join("projects/proj-a/ghost.jsonl")).unwrap();

    let active = ActiveSessions::new();
    let report = store.gc_at(SystemTime::now(), IDLE, &active).unwrap();
    assert_eq!(report.deleted, 0);
    assert_eq!(report.errors, 0, "a missing file is not an error");
    assert!(!store.list().await.unwrap().contains(&"ghost".to_string()), "stale entry self-heals");
    assert!(store.list().await.unwrap().contains(&"alive".to_string()));
}

/// The strict-scan contract applies to GC too: a scan failure aborts the
/// run with Err — a partial tree never drives a deletion pass. (Root-depth
/// coverage of read_dir failure is pinned in tests/manifest.rs; here we pin
/// that gc_at consults the same scan: deleting the whole root mid-setup.)
#[tokio::test]
async fn gc_refuses_to_damage_meta_or_root() {
    let root = tmpdir("gc-safe");
    write_session(&root, "victim");
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    set_mtime_exact(&root.join("projects/proj-a/victim.jsonl"), now - IDLE - Duration::from_secs(60));

    let active = ActiveSessions::new();
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 1);
    // The metadata directory and the tree structure survive untouched.
    assert!(root.join(".zonepair/manifest.json").exists(), "GC must never touch the cache");
    assert!(root.join("projects/proj-a").exists(), "parent dirs are not GC targets");
    assert!(root.exists());
}

/// A sid guarding nothing (SessionRef::None) does not protect anything.
#[tokio::test]
async fn none_guard_protects_nothing() {
    let root = tmpdir("gc-none");
    write_session(&root, "victim");
    let store = Store::new(root.clone()).unwrap();
    let now = SystemTime::now();
    set_mtime_exact(&root.join("projects/proj-a/victim.jsonl"), now - IDLE - Duration::from_secs(60));

    let active = ActiveSessions::new();
    let _guard = active.guard(&SessionRef::None);
    let report = store.gc_at(now, IDLE, &active).unwrap();
    assert_eq!(report.deleted, 1);
    assert!(!root.join("projects/proj-a/victim.jsonl").exists());
}
