//! RFC-0004 §12 manifest index: strict scan, O(1) locate, manifest endpoint
//! shapes (full/delta/unchanged), write-path version/delta updates, and the
//! `.zonepair/manifest.json` rebuildable-cache persistence.

use serde_json::{json, Value};
use std::fs;
use std::path::Path;
use std::time::Duration;
use support::{get, post, serve, store_at, tmpdir};
use zonepair_server::store::Store;

mod support;

fn write_session(root: &Path, id: &str, count: usize) {
    let mut body = String::new();
    for i in 0..count {
        let line = json!({
            "type": "user",
            "uuid": format!("u-{id}-{i}"),
            "sessionId": id,
            "parentUuid": null,
        });
        body.push_str(&line.to_string());
        body.push('\n');
    }
    fs::write(root.join("projects/proj-a").join(format!("{id}.jsonl")), body).unwrap();
}

// ---- strict scan -------------------------------------------------------------

/// §12.2: `scan` returns Result; a `read_dir` failure must fail the scan —
/// never produce a partial list. The root itself being unreadable is the
/// deterministic case.
#[tokio::test]
async fn store_new_fails_when_root_is_unreadable() {
    let missing = std::env::temp_dir().join(format!("zp-no-such-root-{}", uuid::Uuid::new_v4()));
    let result = Store::new(missing.clone());
    assert!(result.is_err(), "scanning a nonexistent root must fail, not yield an empty manifest");
    // Subdirectory strictness shares this exact path (read_dir Err → scan
    // Err → construction Err, differing only in depth); a chmod-based
    // fixture would pin it directly, but the suite runs as root on the
    // build machine and root ignores mode bits.
}

// ---- startup scan builds the index -------------------------------------------

#[tokio::test]
async fn startup_scan_builds_index_and_list_reads_manifest() {
    let root = tmpdir("m-startup");
    write_session(&root, "s-beta", 1);
    write_session(&root, "s-alpha", 1);
    let store = Store::new(root.clone()).unwrap();
    // list comes from the manifest, sorted.
    let sessions = store.list().await.unwrap();
    assert_eq!(sessions, vec!["s-alpha".to_string(), "s-beta".to_string()]);
    assert!(store.exists("s-alpha").await);
}

// ---- freshness: miss rescan + hit fstat verify --------------------------------

/// §12.3: claude writes session files directly, outside any server write
/// path. An `exists` miss rescans, discovers the file, indexes it, and from
/// then on every locate consumer (messages/fork/delete/merge) sees it.
#[tokio::test]
async fn external_create_is_discovered_and_indexed() {
    let (root, store) = store_at("m-ext");
    assert!(!store.exists("ext").await);
    write_session(&root, "ext", 2);

    assert!(store.exists("ext").await, "miss must rescan instead of answering stale false");
    // The discovery joins the index: list reflects it without a full scan.
    assert!(store.list().await.unwrap().contains(&"ext".to_string()));
    // locate consumers all work on the discovered file.
    assert_eq!(store.messages("ext").await.unwrap().len(), 2);
    let out = store.fork("ext", "u-ext-1").await.unwrap();
    assert!(store.exists(&out.session_id).await);
    let merged = store.merge("ext", &[json!({"uuid": "u-ext-new", "sessionId": "ext"})]).await.unwrap();
    assert_eq!(merged.added, 1);
    assert!(store.delete("ext").await.unwrap());
    assert!(!store.exists("ext").await);
}

/// §12.3: an `exists` hit re-fstats; a file deleted externally underneath a
/// manifest hit must not keep answering true.
#[tokio::test]
async fn external_delete_is_not_hidden_by_the_manifest() {
    let (root, store) = store_at("m-extdel");
    write_session(&root, "gone", 1);
    assert!(store.exists("gone").await); // discovers + indexes
    fs::remove_file(root.join("projects/proj-a/gone.jsonl")).unwrap();
    assert!(!store.exists("gone").await, "hit re-verifies; a vanished file answers false");
}

/// §12.2: duplicate `<sid>.jsonl` resolution (newest mtime wins) and the
/// temp-name filter are preserved in the index — even when discovery happens
/// through a post-startup rescan rather than the startup scan.
#[tokio::test]
async fn index_preserves_duplicate_newest_mtime_and_temp_filter() {
    let (root, store) = store_at("m-dup");
    let a = root.join("projects/proj-a");
    fs::write(a.join("dup.jsonl"), b"{\"uuid\":\"u-old\"}\n").unwrap();
    let newer_dir = root.join("projects/proj-b");
    fs::create_dir_all(&newer_dir).unwrap();
    fs::write(newer_dir.join("dup.jsonl"), b"{\"uuid\":\"u-new\"}\n").unwrap();
    // Force the mtime ordering: proj-a's copy is older.
    let old = std::time::SystemTime::now() - Duration::from_secs(3600);
    fs::OpenOptions::new().write(true).open(a.join("dup.jsonl")).unwrap().set_modified(old).unwrap();

    // A file shaped like staging residue but ending in `.jsonl` —
    // `x.tmp.<digits>.<digits>.jsonl` — is the one case the temp-name filter
    // is load-bearing for: it must never index as sid `x.tmp.1.2`.
    fs::write(a.join("resid.tmp.1.2.jsonl"), b"junk\n").unwrap();

    let messages = store.messages("dup").await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["uuid"], json!("u-new"), "newest-mtime winner is proj-b's copy");

    assert!(!store.exists("resid.tmp.1.2").await, "temp-shaped residue must never answer as a session");
    let sessions = store.list().await.unwrap();
    assert!(!sessions.iter().any(|s| s.contains("resid")));
}

/// §12.3: the periodic rebuild diffs the tree into the manifest as one
/// versioned event — external adds and removes both surface, while an
/// unchanged tree leaves the version untouched.
#[tokio::test]
async fn rebuild_diffs_external_changes_into_the_manifest() {
    let (root, store) = store_at("m-rebuild-diff");
    let v0 = full_version(&store);

    // Nothing changed: rebuild is a no-op, no phantom version bump.
    store.rebuild().await.unwrap();
    assert_eq!(full_version(&store), v0);

    // External add + external remove in one pass = one event.
    write_session(&root, "came", 1);
    write_session(&root, "went", 1);
    store.rebuild().await.unwrap();
    assert!(store.list().await.unwrap().contains(&"came".to_string()));
    let v1 = full_version(&store);
    fs::remove_file(root.join("projects/proj-a/went.jsonl")).unwrap();
    store.rebuild().await.unwrap();
    assert!(!store.list().await.unwrap().contains(&"went".to_string()));
    let v2 = full_version(&store);
    assert!(v2 > v1);

    // The since-v0 delta reads: came added, went added-then-removed (nets
    // out entirely — a client at v0 ends with exactly `came` more).
    match store.manifest(Some(v0)) {
        zonepair_server::store::ManifestView::Delta { added, removed, .. } => {
            assert!(added.contains(&"came".to_string()));
            assert!(!added.contains(&"went".to_string()));
            assert!(!removed.contains(&"went".to_string()));
        }
        other => panic!("got {other:?}"),
    }
}

// ---- stale-entry re-pointing and dropping (review fix 1) ------------------------

/// Two same-sid copies exist; the indexed winner is deleted externally. The
/// next locate/exists must re-point the index at the surviving older copy —
/// membership-neutral, no version bump — rather than reporting the session
/// missing or serving the dead path.
#[tokio::test]
async fn deleted_winner_repoints_to_surviving_copy() {
    let (root, store) = store_at("m-repoint");
    let newer_dir = root.join("projects/proj-b");
    fs::create_dir_all(&newer_dir).unwrap();
    fs::write(root.join("projects/proj-a/surv.jsonl"), b"{\"uuid\":\"u-old\"}\n").unwrap();
    let live = newer_dir.join("surv.jsonl");
    fs::write(&live, b"{\"uuid\":\"u-new\"}\n").unwrap();
    // Pin the mtime ordering — the two writes land in the same second on
    // coarse-mtime filesystems, which would make the winner arbitrary.
    fs::OpenOptions::new()
        .write(true)
        .open(root.join("projects/proj-a/surv.jsonl"))
        .unwrap()
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
    // proj-b is the newer copy → winner.
    let winner_messages = store.messages("surv").await.unwrap();
    assert_eq!(winner_messages[0]["uuid"], json!("u-new"));
    let v_before = full_version(&store);

    fs::remove_file(&live).unwrap();

    // locate re-points at the survivor: same membership, no version bump.
    let messages = store.messages("surv").await.unwrap();
    assert_eq!(messages[0]["uuid"], json!("u-old"), "surviving older copy must serve");
    assert!(store.exists("surv").await);
    assert_eq!(full_version(&store), v_before, "re-pointing is membership-neutral");
    assert!(store.list().await.unwrap().contains(&"surv".to_string()));
}

/// The indexed file is deleted and the scan finds no copy anywhere: the
/// stale entry drops as a VERSIONED removal (list stops advertising it).
/// Recreating the file re-adds it through the miss-rescan — the cache flap
/// is the honest consequence of the tree being truth.
#[tokio::test]
async fn vanished_file_drops_as_versioned_removal_then_recovers() {
    let (root, store) = store_at("m-drop");
    write_session(&root, "flap", 1);
    assert!(store.exists("flap").await); // indexed
    let v_indexed = full_version(&store);

    fs::remove_file(root.join("projects/proj-a/flap.jsonl")).unwrap();
    assert!(!store.exists("flap").await);
    assert!(!store.list().await.unwrap().contains(&"flap".to_string()), "dropped entries leave list");
    let v_dropped = full_version(&store);
    assert!(v_dropped > v_indexed, "the drop is a versioned removal");

    // Recreate externally: the miss-rescan discovers and re-adds.
    write_session(&root, "flap", 1);
    assert!(store.exists("flap").await);
    assert!(full_version(&store) > v_dropped, "the rediscovery is a versioned add");

    // The since-v_indexed delta nets to nothing: present then, present now.
    match store.manifest(Some(v_indexed)) {
        zonepair_server::store::ManifestView::Delta { added, removed, .. } => {
            assert!(!added.contains(&"flap".to_string()), "no net change: {added:?}");
            assert!(!removed.contains(&"flap".to_string()), "no net change: {removed:?}");
        }
        other => panic!("window should still cover v_indexed: {other:?}"),
    }
}

/// A write path targeting a stale entry must not write the dead indexed
/// path: merge lands its fresh file, the index re-points at it, and the
/// content is readable through the store.
#[tokio::test]
async fn write_path_after_stale_deletion_lands_and_reads() {
    let (root, store) = store_at("m-writestale");
    write_session(&root, "ws", 1);
    assert!(store.exists("ws").await); // indexed at proj-a
    fs::remove_file(root.join("projects/proj-a/ws.jsonl")).unwrap();

    // resolve drops the stale entry; merge then creates fresh in projects/lab.
    let out = store.merge("ws", &[json!({"uuid": "u-ws-1", "sessionId": "ws"})]).await.unwrap();
    assert_eq!(out.added, 1);
    assert!(root.join("projects/lab/ws.jsonl").exists());
    let messages = store.messages("ws").await.unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["uuid"], json!("u-ws-1"));
}

// ---- retention window partial pruning (review fix 5) ----------------------------

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

/// A partially pruned window: events aged beyond retention drop out, and the
/// delta coverage boundary is exactly `oldest.version - 1` — at/after it the
/// client gets a delta, before it a full snapshot. Never a partial window.
#[tokio::test]
async fn partially_pruned_window_bounds_delta_coverage() {
    let root = tmpdir("m-partial");
    let store = Store::new_with_delta_retention(root, Duration::from_secs(100)).unwrap();
    let now = unix_now();
    // v+1 is already outside the window, v+2 inside it.
    store.record_at_for_test(vec!["old".to_string()], vec![], now - 200);
    store.record_at_for_test(vec![], vec!["old".to_string()], now - 50);
    let oldest = match store.manifest(None) {
        zonepair_server::store::ManifestView::Full { version, .. } => version,
        other => panic!("{other:?}"),
    };
    // oldest retained event is the second one (the first pruned on entry).
    let boundary = oldest - 1;

    // since == boundary: covered — answers a delta mentioning only the
    // surviving event's removal of "old".
    match store.manifest(Some(boundary)) {
        zonepair_server::store::ManifestView::Delta { added, removed, .. } => {
            assert!(removed.contains(&"old".to_string()), "delta covers from oldest: {removed:?}");
            assert!(!added.contains(&"old".to_string()), "the pruned add never surfaces");
        }
        other => panic!("since at the coverage boundary must be a delta, got {other:?}"),
    }
    // since < boundary: the window no longer reaches back far enough → full.
    match store.manifest(Some(boundary - 1)) {
        zonepair_server::store::ManifestView::Full { .. } => {}
        other => panic!("before the window must fall back to full, got {other:?}"),
    }
}

// ---- write-path manifest updates ----------------------------------------------

fn full_version(store: &Store) -> u64 {
    match store.manifest(None) {
        zonepair_server::store::ManifestView::Full { version, .. } => version,
        other => panic!("expected a full manifest view, got {other:?}"),
    }
}

/// §12.1/§12.2: server writes (merge-create, fork, delete, publish) update
/// the manifest under the write lock — version increments per mutation and
/// the delta window answers `since` exactly.
#[tokio::test]
async fn write_paths_bump_version_and_record_delta() {
    let (root, store) = store_at("m-wp");
    write_session(&root, "seed", 2);
    assert!(store.exists("seed").await); // discover + index (itself a versioned add)

    let v0 = full_version(&store);

    // merge into a fresh session = add.
    store.merge("merged-in", &[json!({"uuid": "u-m", "sessionId": "merged-in"})]).await.unwrap();
    let v1 = full_version(&store);
    assert!(v1 > v0, "merge-create bumps the version");

    // fork = add.
    let fork = store.fork("seed", "u-seed-1").await.unwrap();
    let v2 = full_version(&store);
    assert!(v2 > v1);

    // merge into an EXISTING session changes no membership: no version bump.
    store.merge("merged-in", &[json!({"uuid": "u-m2", "sessionId": "merged-in"})]).await.unwrap();
    assert_eq!(full_version(&store), v2, "content-only merge must not bump the version");

    // delete = remove.
    assert!(store.delete("merged-in").await.unwrap());
    let v3 = full_version(&store);
    assert!(v3 > v2);

    // publish_create = add.
    assert!(store.publish_create(&root.join("projects/lab"), "pub", b"{\"uuid\":\"u-p\"}\n").unwrap());
    let v4 = full_version(&store);
    assert!(v4 > v3);

    // Delta since v0 covers everything after it.
    match store.manifest(Some(v0)) {
        zonepair_server::store::ManifestView::Delta { version, added, removed } => {
            assert_eq!(version, v4);
            // merged-in was added AND removed inside the window: it nets
            // out of both sets — a client at v0 never had it and does not
            // have it now, which is all the delta may claim.
            assert!(!added.contains(&"merged-in".to_string()));
            assert!(!removed.contains(&"merged-in".to_string()));
            assert!(added.contains(&fork.session_id));
            assert!(added.contains(&"pub".to_string()));
        }
        other => panic!("since=v0 inside the window must answer a delta, got {other:?}"),
    }

    // since == current → unchanged.
    match store.manifest(Some(v4)) {
        zonepair_server::store::ManifestView::Unchanged { version } => assert_eq!(version, v4),
        other => panic!("current version must answer unchanged, got {other:?}"),
    }

    // unknown / too-new version → full fallback.
    match store.manifest(Some(v4 + 1000)) {
        zonepair_server::store::ManifestView::Full { sessions, .. } => {
            assert!(sessions.contains(&"pub".to_string()));
        }
        other => panic!("unknown since must fall back to full, got {other:?}"),
    }
}

/// A sid added and removed inside the window nets out of the delta's added
/// set; the delta is the membership diff, not the op log.
#[tokio::test]
async fn delta_aggregation_nets_add_then_remove() {
    let (_root, store) = store_at("m-net");
    let v0 = full_version(&store);
    store.merge("flash", &[json!({"uuid": "u-f", "sessionId": "flash"})]).await.unwrap();
    store.delete("flash").await.unwrap();
    match store.manifest(Some(v0)) {
        zonepair_server::store::ManifestView::Delta { added, removed, .. } => {
            assert!(!added.contains(&"flash".to_string()), "added-then-removed nets out of added");
            assert!(!removed.contains(&"flash".to_string()), "and out of removed — no net change");
        }
        other => panic!("got {other:?}"),
    }
}

/// §12.3: the delta log is bounded; once the window no longer covers `since`,
/// the answer is a full snapshot — never a partial delta.
#[tokio::test]
async fn expired_delta_window_falls_back_to_full() {
    let _root = tmpdir("m-retain");
    let store = Store::new_with_delta_retention(
        _root.clone(),
        Duration::from_secs(0), // everything expires immediately
    )
    .unwrap();
    let v0 = full_version(&store);
    store.merge("x", &[json!({"uuid": "u-x", "sessionId": "x"})]).await.unwrap();
    match store.manifest(Some(v0)) {
        zonepair_server::store::ManifestView::Full { .. } => {}
        other => panic!("expired window must answer full, got {other:?}"),
    }
}

// ---- persistence ---------------------------------------------------------------

/// §12.2/§12.3: the manifest persists under `.zonepair/manifest.json` as a
/// rebuildable cache — the directory tree stays the truth.
#[tokio::test]
async fn manifest_persists_under_dot_zonepair_and_reloads() {
    let root = tmpdir("m-persist");
    write_session(&root, "stay", 1);
    let v1 = {
        let store = Store::new(root.clone()).unwrap();
        assert!(root.join(".zonepair/manifest.json").exists(), "startup writes the cache");
        full_version(&store)
    };
    // Reopen with an unchanged tree: version continuity means the delta
    // window survives a restart — clients are not forced into full resyncs.
    let store = Store::new(root.clone()).unwrap();
    assert_eq!(full_version(&store), v1, "unchanged tree reloads at the same version");

    // The tree is truth: an external add lands in the rebuilt manifest even
    // though no server write path ran.
    write_session(&root, "external", 1);
    let store = Store::new(root.clone()).unwrap();
    let sessions = store.list().await.unwrap();
    assert!(sessions.contains(&"external".to_string()));
    assert!(full_version(&store) > v1, "the startup diff is a versioned delta");
}

/// The cache is exactly that — delete it and the store rebuilds from the
/// tree without error.
#[tokio::test]
async fn deleted_manifest_cache_rebuilds_from_the_tree() {
    let root = tmpdir("m-rebuild");
    write_session(&root, "tree-truth", 1);
    {
        let _store = Store::new(root.clone()).unwrap();
    }
    fs::remove_file(root.join(".zonepair/manifest.json")).unwrap();
    let store = Store::new(root.clone()).unwrap();
    assert!(store.list().await.unwrap().contains(&"tree-truth".to_string()));
}

// ---- HTTP endpoint -------------------------------------------------------------

fn publish_body(sid: &str, content: &[u8]) -> Vec<u8> {
    use base64::Engine;
    use sha2::Digest;
    let digest = format!("{:x}", sha2::Sha256::digest(content));
    json!({
        "sessionId": sid,
        "content": base64::engine::general_purpose::STANDARD.encode(content),
        "contentSha256": digest,
    })
    .to_string()
    .into_bytes()
}

/// RFC-0001 §12.1: the exact wire shapes — full carries version/generatedAt/
/// sessions, delta carries version/added/removed, unchanged is the bare flag;
/// everything else is protocol error territory.
#[tokio::test]
async fn manifest_endpoint_full_delta_unchanged_shapes() {
    let root = tmpdir("m-http");
    write_session(&root, "wire-a", 1);
    let server = serve(&root, None).await;

    // No `since` → full. Exact shape: three keys, string elements, sorted.
    let resp = get(&server, "/v1/store/manifest").await;
    assert_eq!(resp.status, 200);
    let body = resp.json();
    let obj = body.as_object().unwrap();
    assert_eq!(obj.len(), 3, "full shape is exactly version/generatedAt/sessions: {body}");
    assert!(body["version"].is_u64());
    let generated = body["generatedAt"].as_str().unwrap();
    assert!(generated.contains('T') && generated.ends_with('Z'), "RFC3339: {generated}");
    let sessions = body["sessions"].as_array().unwrap();
    assert!(sessions.iter().all(Value::is_string));
    assert_eq!(sessions, &vec![json!("wire-a")]);
    let v1 = body["version"].as_u64().unwrap();

    // A publish write lands in the delta.
    let resp = post(&server, "/v1/store/sessions/wire-b/publish", publish_body("wire-b", b"{\"uuid\":\"u1\"}\n")).await;
    assert_eq!(resp.status, 200, "publish: {}", String::from_utf8_lossy(&resp.body));

    let resp = get(&server, &format!("/v1/store/manifest?since={v1}")).await;
    let body = resp.json();
    let obj = body.as_object().unwrap();
    assert_eq!(obj.len(), 3, "delta shape is exactly version/added/removed: {body}");
    assert_eq!(body["added"], json!(["wire-b"]));
    assert_eq!(body["removed"], json!([]));
    assert!(body["version"].as_u64().unwrap() > v1);
    let v2 = body["version"].as_u64().unwrap();

    // since == current → unchanged, exact two-key shape.
    let resp = get(&server, &format!("/v1/store/manifest?since={v2}")).await;
    let body = resp.json();
    assert_eq!(body.as_object().unwrap().len(), 2);
    assert_eq!(body["unchanged"], json!(true));
    assert_eq!(body["version"], json!(v2));

    // Unknown/too-new since → full fallback; garbage since → full fallback.
    for since in [&(v2 + 500).to_string(), "not-a-number"] {
        let resp = get(&server, &format!("/v1/store/manifest?since={since}")).await;
        let body = resp.json();
        assert!(body["sessions"].is_array(), "since={since} must fall back to full: {body}");
        assert!(body.get("added").is_none() && body.get("unchanged").is_none());
    }

    // A delete lands as a removal in the delta.
    let resp = request_delete(&server, "wire-b").await;
    assert_eq!(resp.status, 200);
    let resp = get(&server, &format!("/v1/store/manifest?since={v2}")).await;
    let body = resp.json();
    assert_eq!(body["added"], json!([]));
    assert_eq!(body["removed"], json!(["wire-b"]));
}

async fn request_delete(server: &support::Server, sid: &str) -> support::RawResponse {
    support::request(server, "DELETE", &format!("/v1/store/sessions/{sid}"), &[], server.token()).await
}
