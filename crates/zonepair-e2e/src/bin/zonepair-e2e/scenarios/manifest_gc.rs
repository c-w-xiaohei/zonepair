use crate::fixtures::*;
use crate::mirror::files::*;
use crate::mirror::journal::*;
use crate::mirror::waits::*;
use crate::mirror::{spawn_daemon_up, MirrorHome};
use std::time::{Duration, Instant};
use zonepair_client::{api, transport};

// ---- T-820..T-823 — manifest contract, B GC, A cleanup, pull-404 --------------
//
// The RFC-0001 §12 amendment end to end: the typed manifest round trips
// (T-820), B's GC deletes an idle session and A's boot reconcile purges the
// mirror through the manifest snapshot (T-821), a live daemon's pull hitting
// B 404 purges immediately without a restart (T-822), and a live stdio child
// shields its session from GC through the real `/v1/stdio` wiring (T-823).

/// Read a stdio stream until the server closes it — the observable proof
/// the claude child exited (EOF → mock's stdin loop ends → child reaped →
/// the ActiveSessions guard drops). Fails loudly if the child outlives
/// `timeout`, because every GC assertion after it assumes the exit.
async fn drain_stdio(stream: &mut transport::Stdio, timeout: Duration) {
    let drain = async {
        loop {
            match stream.next_line().await {
                Ok(Some(_)) => {}
                _ => break,
            }
        }
    };
    if tokio::time::timeout(timeout, drain).await.is_err() {
        fail("stdio child did not exit after EOF");
    }
}

/// Async sibling of `wait_for` for the `store_exists` probe — the manifest
/// miss rescans the tree, so `Absent` here is the real deletion, not a
/// stale cache answer.
async fn wait_probe_absent(base: &transport::Base, sid: &str, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if matches!(api::store_exists(base, None, sid).await, Ok(api::StoreProbe::Absent)) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    fail(&format!("{sid} still present on B after {timeout:?}"));
}

/// T-820: the typed manifest contract against a real server — full, delta,
/// unchanged, and a too-new `since` falling back to full. The malformed-`since`
/// wire row stays in the server tests; the typed API cannot construct it.
pub(crate) async fn t820_manifest_contract() {
    let server = spawn_server().await;
    let sid = "t820";

    // Full on an untouched store: exact shape, versioned, a string set.
    let v0 = match api::store_manifest(&server.base, None, None).await.unwrap() {
        api::ManifestReply::Full {
            version,
            generated_at,
            sessions,
        } => {
            assert!(version.is_some(), "full must carry a version");
            assert!(generated_at.is_some(), "full must carry generatedAt");
            assert!(!sessions.iter().any(|s| s == sid), "fresh store must not list {sid}");
            version.unwrap()
        }
        other => fail(&format!("initial manifest must be Full, got {other:?}")),
    };

    // A merge bumps the version and reports the new sid as added.
    api::store_merge(&server.base, None, sid, &session_lines(sid, 2, None))
        .await
        .unwrap();
    let v1 = match api::store_manifest(&server.base, None, Some(v0)).await.unwrap() {
        api::ManifestReply::Delta {
            version,
            added,
            removed,
        } => {
            assert!(added.iter().any(|s| s == sid), "delta added must carry {sid}: {added:?}");
            assert!(!removed.iter().any(|s| s == sid), "delta removed must not carry {sid}");
            assert!(version > v0, "delta version must advance past {v0}");
            version
        }
        other => fail(&format!("since=v0 after merge must be Delta, got {other:?}")),
    };

    // `since` at the current version: nothing moved.
    match api::store_manifest(&server.base, None, Some(v1)).await.unwrap() {
        api::ManifestReply::Unchanged { version } => {
            assert_eq!(version, v1, "unchanged echoes the current version");
        }
        other => fail(&format!("since=current must be Unchanged, got {other:?}")),
    }

    // A `since` beyond anything the server has ever seen is unknown to the
    // delta window — full fallback, never a silent empty delta.
    match api::store_manifest(&server.base, None, Some(v1 + 999)).await.unwrap() {
        api::ManifestReply::Full { sessions, .. } => {
            assert!(sessions.iter().any(|s| s == sid), "too-new full must list {sid}");
        }
        other => fail(&format!("since=too-new must fall back to Full, got {other:?}")),
    }

    // The delete lands in the delta as a removal.
    assert!(api::store_delete(&server.base, None, sid).await.unwrap());
    match api::store_manifest(&server.base, None, Some(v1)).await.unwrap() {
        api::ManifestReply::Delta { removed, .. } => {
            assert!(removed.iter().any(|s| s == sid), "delta removed must carry {sid}");
        }
        other => fail(&format!("since=v-before-delete after delete must be Delta, got {other:?}")),
    }
    assert_eq!(
        api::store_exists(&server.base, None, sid).await.unwrap(),
        api::StoreProbe::Absent
    );
}

/// T-821: B's GC deletes an idle session; a restarted daemon's boot step 8
/// fetches the manifest snapshot and the reconcile purges the B-absent pull
/// mirror — file first, then the record.
///
/// The pull must land before the first collection, but `--gc-idle 0s` makes
/// the file collectable at the very next tick. The ordering is made
/// deterministic instead of racy: a bare `--resume` stdio child registers as
/// `Latest` in ActiveSessions, and a pass with an unresolved active child
/// evaluates nothing — GC is frozen for exactly the setup window, then
/// released by closing the child.
pub(crate) async fn t821_b_gc_then_a_boot_cleanup() {
    let server = spawn_server_with(&["--gc-idle", "0s", "--gc-interval", "1s"]).await;
    let home = MirrorHome::new();
    let sid = "t821-gc";

    // Freeze GC: bare `--resume` counts as `Latest` — claude may target any
    // session, so no pass may delete anything while this child lives. The
    // mock never writes without input, so nothing else enters the store.
    let mut guard = stdio_for(&server.base, &["--resume"]).await;

    api::store_merge(&server.base, None, sid, &session_lines(sid, 2, None))
        .await
        .unwrap();
    let want = store_bytes(&server, sid).unwrap_or_else(|| fail("merged file missing on B"));
    let mut d1 = spawn_daemon_up(&home, &server, &[]);
    write_pull_intent(&home, sid);
    wait_mirror_bytes("gc-sid pulled before collection", &home, sid, &want, Duration::from_secs(20));
    wait_state(
        "pull committed",
        &home,
        Duration::from_secs(10),
        |st| st.sessions.get(sid).is_some_and(|r| r.pull.is_some()),
    );
    // Kill BEFORE the collection: a live daemon would purge through its own
    // pull path and the boot test would test nothing.
    d1.kill();
    wait_lock_free(&home, Duration::from_secs(10));

    // Release the freeze — the child exits, the guard drops, and the next
    // tick collects the now-unprotected idle file.
    guard.send_eof().await.unwrap();
    drain_stdio(&mut guard, Duration::from_secs(10)).await;
    wait_probe_absent(&server.base, sid, Duration::from_secs(10)).await;

    // Restart: boot step 8's manifest snapshot no longer carries the sid,
    // so the reconcile's row 18 purges the mirror — file first, then record.
    let mut d2 = spawn_daemon_up(&home, &server, &[]);
    wait_for(
        "boot manifest purge removed the mirror file",
        Duration::from_secs(30),
        || mirror_file(&home, sid).is_none(),
    );
    wait_state(
        "boot manifest purge removed the record",
        &home,
        Duration::from_secs(10),
        |st| st.sessions.get(sid).is_none(),
    );

    // Stays gone — no resurrection from the journal or a later pass.
    std::thread::sleep(Duration::from_millis(800));
    assert!(mirror_file(&home, sid).is_none(), "purged mirror file must stay gone");
    d2.kill();
}

/// T-822: pull-404 immediate purge with the daemon LIVE — delete on B, then
/// enqueue a fresh pull intent; the executor's `Missing` answer is per-sid
/// Absent evidence and purges file-first without any restart. This is the
/// §12.2 split, not the daily cleanup.
pub(crate) async fn t822_pull_404_immediate_purge() {
    let server = spawn_server().await;
    let home = MirrorHome::new();
    let sid = "t822";
    api::store_merge(&server.base, None, sid, &session_lines(sid, 2, None))
        .await
        .unwrap();
    let want = store_bytes(&server, sid).unwrap_or_else(|| fail("merged file missing on B"));

    let mut daemon = spawn_daemon_up(&home, &server, &[]);
    write_pull_intent(&home, sid);
    wait_mirror_bytes("pulled", &home, sid, &want, Duration::from_secs(20));
    wait_state(
        "pull committed",
        &home,
        Duration::from_secs(10),
        |st| st.sessions.get(sid).is_some_and(|r| r.pull.is_some()),
    );

    assert!(api::store_delete(&server.base, None, sid).await.unwrap());
    // The new intent is the executor run that observes the 404 — no daemon
    // restart involved, so a purge here is the live pull path.
    write_pull_intent(&home, sid);
    wait_for(
        "pull-404 purge removed the mirror file",
        Duration::from_secs(10),
        || mirror_file(&home, sid).is_none(),
    );
    wait_state(
        "pull-404 purge removed the record",
        &home,
        Duration::from_secs(10),
        |st| st.sessions.get(sid).is_none(),
    );

    assert_eq!(
        api::store_exists(&server.base, None, sid).await.unwrap(),
        api::StoreProbe::Absent
    );
    std::thread::sleep(Duration::from_millis(800)); // observation window
    assert!(mirror_file(&home, sid).is_none(), "no file resurrection");
    daemon.kill();
}

/// T-823: a live `--session-id` stdio child shields its session from GC
/// through the real `/v1/stdio` registration — two full intervals pass with
/// the file present; after EOF the child exits, the guard drops, and the
/// next tick deletes it. The mock writes nothing without input, so the file
/// mtime never refreshes: active-set protection is the only thing keeping it.
pub(crate) async fn t823_live_stdio_survives_gc() {
    let server = spawn_server_with(&["--gc-idle", "0s", "--gc-interval", "1s"]).await;
    let sid = "t823-live";
    api::store_merge(&server.base, None, sid, &session_lines(sid, 1, None))
        .await
        .unwrap();

    let mut stream = open_session(&server.base, sid).await;
    // Poll continuously across two-plus intervals — a single end-of-window
    // check could miss a transient delete-and-recreate; nothing recreates
    // here, so continuous presence is the exact protection proof.
    let deadline = Instant::now() + Duration::from_millis(2500);
    while Instant::now() < deadline {
        assert_eq!(
            api::store_exists(&server.base, None, sid).await.unwrap(),
            api::StoreProbe::Present,
            "GC collected a session with a live stdio child"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // EOF → the mock's stdin loop ends → the child exits → the ActiveSessions
    // guard drops → the next tick collects the unprotected file.
    stream.send_eof().await.unwrap();
    drain_stdio(&mut stream, Duration::from_secs(10)).await;
    wait_probe_absent(&server.base, sid, Duration::from_secs(15)).await;
}
