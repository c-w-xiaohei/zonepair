//! Session-store projection on the server side (machine B).
//!
//! Format assumption (documented in the README): the store is a directory tree
//! of `<sessionID>.jsonl` files, each line a JSON object with at least
//! `uuid`, `sessionId`, optional `parentUuid`, plus arbitrary payload fields
//! (`type`, `message`, ...). Fork semantics mirror the Claude Agent SDK:
//! copy the prefix up to and including `upTo`, assign a fresh session id and
//! fresh uuids to every copied line, and rewrite the parentUuid chain.
//!
//! Production note: for a real deployment the fork should be performed by the
//! Agent SDK itself on machine B rather than by this re-implementation; the
//! RPC surface exists so machine A never needs filesystem access to B.
//!
//! RFC-0004-b-endpoints revision: at the file level the store is a byte projection, not
//! JSON. Read paths (`exists`/`messages`/`list`, plus the changes-pipeline
//! primitives) take no lock and work on one open-fd snapshot; write paths
//! (`merge`/`fork`/`delete`, and publish's check-and-create) hold one global
//! mutex and never write a live path in place — every content write is a
//! same-directory temp file + fsync + atomic rename + dir fsync, so a
//! concurrent reader's pinned fd only ever observes the old file or the new
//! file, never a torn mix.

use anyhow::{bail, Context, Result};
use parking_lot::Mutex;
use zonepair_proto::cursor::prefix_hash;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::{FileExt, MetadataExt};
#[cfg(windows)]
use std::os::windows::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

/// `(ino, size, mtime_ns, ctime_ns)` from platform metadata. Unix maps the
/// stat tuple directly; Windows substitutes `file_index` for `ino`, derives
/// both timestamps from the FILETIME pair (creation stands in for ctime —
/// NTFS has no inode-change clock), and reports file identity at the same
/// granularity the fingerprint slot needs.
#[cfg(unix)]
fn file_stat(m: &std::fs::Metadata) -> (u64, u64, i64, i64) {
    (
        m.ino(),
        m.size(),
        m.mtime() * 1_000_000_000 + m.mtime_nsec(),
        m.ctime() * 1_000_000_000 + m.ctime_nsec(),
    )
}

#[cfg(windows)]
fn file_stat(m: &std::fs::Metadata) -> (u64, u64, i64, i64) {
    // FILETIME counts 100-ns ticks since 1601-01-01.
    const EPOCH_TICKS: i64 = 116_444_736_000_000_000;
    let to_ns = |t: u64| (t as i64 - EPOCH_TICKS) * 100;
    (
        // Stable std exposes no inode on windows (file_index is unstable),
        // so identity narrows to (size, mtime, ctime) — a write still moves
        // last_write_time, which is what the snapshot actually detects.
        0,
        m.file_size(),
        to_ns(m.last_write_time()),
        to_ns(m.creation_time()),
    )
}

/// Positional read: `pread` on unix, `seek_read` on windows.
#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], pos: u64) -> io::Result<usize> {
    file.read_at(buf, pos)
}

#[cfg(windows)]
fn read_at(file: &File, buf: &mut [u8], pos: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt as _;
    file.seek_read(buf, pos)
}
use std::sync::atomic::{AtomicU64, Ordering};
use uuid::Uuid;

/// Tail-window size for the `stable_boundary` backscan (RFC-0004-b-endpoints §5).
const BOUNDARY_WINDOW: u64 = 64 * 1024;

/// Fingerprint-cache capacity in sessions (RFC-0004-b-endpoints §6.2).
const FP_CACHE_CAP: usize = 256;

/// Chunk size for `pread` loops.
const PREAD_CHUNK: usize = 64 * 1024;

/// Delta-log retention (RFC-0004-b-endpoints §12.1/§12.3): a `since` older
/// than this window falls back to a full snapshot.
const DELTA_RETENTION: std::time::Duration = std::time::Duration::from_secs(30 * 24 * 3600);

/// Server-owned metadata directory under the store root. The scan skips it
/// so the manifest cache can never index itself (RFC-0004-b-endpoints §12.3).
const META_DIR: &str = ".zonepair";

/// One versioned membership change in the manifest delta log.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct DeltaEvent {
    /// The manifest version this event produced.
    version: u64,
    /// Unix seconds when the event was recorded.
    at: i64,
    added: Vec<String>,
    removed: Vec<String>,
}

/// Persisted shape of `<root>/.zonepair/manifest.json`. The file is a pure
/// cache — the directory tree is the truth and a missing/corrupt file simply
/// means the next startup rebuilds from one full scan (RFC-0004-b-endpoints §12.3).
/// Its role is delta continuity: the version counter and the retained window
/// survive a restart, so converged clients are not forced into full resyncs.
#[derive(serde::Serialize, serde::Deserialize)]
struct ManifestDisk {
    version: u64,
    /// Unix seconds.
    generated_at: i64,
    /// sid → winning path, persisted for debuggability; the startup scan
    /// always re-derives it from the tree.
    sessions: HashMap<String, PathBuf>,
    delta: Vec<DeltaEvent>,
}

/// RFC-0004-b-endpoints §12.2: the single sid→path index every locate consumer
/// reads. `sessions` holds the newest-mtime winner per session id; `version`
/// increments once per membership change; `delta` is the bounded (30-day)
/// added/removed log the manifest endpoint diffs against.
struct Manifest {
    sessions: HashMap<String, PathBuf>,
    version: u64,
    /// Unix seconds of the last scan/mutation.
    generated_at: i64,
    delta: VecDeque<DeltaEvent>,
    retention: std::time::Duration,
}

impl Manifest {
    fn empty(retention: std::time::Duration) -> Self {
        Self {
            sessions: HashMap::new(),
            version: 0,
            generated_at: now_unix(),
            delta: VecDeque::new(),
            retention,
        }
    }

    /// Drop delta events older than the retention window. `since` values
    /// inside a pruned gap lose coverage and fall back to full (§12.1).
    fn prune(&mut self) {
        let cutoff = now_unix() - self.retention.as_secs() as i64;
        while let Some(front) = self.delta.front() {
            if front.at <= cutoff {
                self.delta.pop_front();
            } else {
                break;
            }
        }
    }

    /// One versioned mutation: version++, delta append, prune. Callers hold
    /// the write lock for write-path mutations; discovery inserts (external
    /// files found by a freshness rescan) serialize on the manifest mutex
    /// alone — a lost race against a concurrent delete is converged by the
    /// next scan/rebuild, never by guessing here.
    fn record(&mut self, added: Vec<String>, removed: Vec<String>) {
        if added.is_empty() && removed.is_empty() {
            return;
        }
        self.version += 1;
        self.generated_at = now_unix();
        self.delta.push_back(DeltaEvent {
            version: self.version,
            at: now_unix(),
            added,
            removed,
        });
        self.prune();
    }
}

/// What `Store::manifest` answers for a `since` (RFC-0001-sync-protocol §12.1).
/// The wire shapes are exact: full is `version`/`generatedAt`/`sessions`,
/// delta is `version`/`added`/`removed`, unchanged is `version`/`unchanged`.
#[derive(Debug)]
pub enum ManifestView {
    Full {
        version: u64,
        /// RFC3339 UTC, second precision.
        generated_at: String,
        sessions: Vec<String>,
    },
    Delta {
        version: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
    Unchanged {
        version: u64,
    },
}

pub struct Store {
    root: PathBuf,
    /// Global write lock (merge/fork/delete, and publish's check-and-create).
    /// `parking_lot` rather than `tokio::sync::Mutex`: every critical section
    /// is synchronous filesystem work with no `.await` inside, and a panic
    /// mid-write must not poison the write path forever (RFC-0004-b-endpoints §11).
    lock: Mutex<()>,
    /// Per-session fingerprint slots (RFC-0004-b-endpoints §6.2). The map mutex is only
    /// ever held for lookup/insert — never across file IO, so one slow
    /// recompute cannot stall every other session's cache path (§6.3).
    fp: Mutex<FpCache>,
    /// The sid→path manifest index (RFC-0004-b-endpoints §12.2). Never held across
    /// file IO: lookups copy the path out and the mutation critical sections
    /// are pure memory plus one atomic cache persist.
    manifest: Mutex<Manifest>,
}

pub struct ForkOut {
    pub session_id: String,
    /// (old uuid, new uuid) in prefix order.
    pub pairs: Vec<(String, String)>,
    pub messages: Vec<Value>,
}

pub struct MergeOut {
    pub added: usize,
    pub total: usize,
}

/// Outcome of one GC pass (RFC-0004-b-endpoints §12.4). `errors` counts per-session
/// IO failures — counted, never fatal; `skipped_unresolved` means a live
/// `Latest` child aborted the whole pass before anything was evaluated.
#[derive(Debug)]
pub struct GcReport {
    pub deleted: usize,
    pub skipped_active: usize,
    pub skipped_unresolved: bool,
    pub errors: usize,
}

/// `fstat` snapshot of an open session file (RFC-0004-b-endpoints §7.2).
///
/// `(ino, size, mtime_ns, ctime_ns)` doubles as the fingerprint-slot
/// revalidation tuple (§6.2): any byte write moves `ctime_ns`, which `utimes`
/// cannot forge. `(size, mtime_ns)` alone is the §4.1 before-response
/// recheck pair the changes handler compares against its request-open value.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StatSnap {
    pub ino: u64,
    pub size: u64,
    /// st_mtime in nanoseconds since the epoch (sec*1e9 + nsec).
    pub mtime_ns: i64,
    /// st_ctime in nanoseconds since the epoch.
    pub ctime_ns: i64,
}

/// Outcome of a ranged `pread` (RFC-0004-b-endpoints §7.6).
///
/// `Short` means the requested span ran past the file's real end — the only
/// way that happens on a pinned fd is an in-place truncation, so the caller
/// must treat it exactly like an fstat-recheck mismatch: discard the whole
/// round and retry from `locate` (§4.1). `available` is reported rather than
/// discarded so the caller can log/measure; it is never a usable payload.
#[doc(hidden)]
#[derive(Debug)]
pub enum ReadSpan {
    Full(Vec<u8>),
    Short { available: Vec<u8> },
}

/// One remembered `(offset, hash)` plus the fstat tuple that produced it.
/// "Single slot" per RFC-0004-b-endpoints §6.2: only the most recent nextCursor pair is
/// kept — the wire's steady state (`off == slot.offset`) hits O(1), and a
/// rare off-slot cursor just pays one from-scratch recompute.
struct FpSlot {
    ino: u64,
    size: u64,
    mtime_ns: i64,
    ctime_ns: i64,
    /// Byte count the last minted nextCursor covered (the boundary then).
    offset: u64,
    /// Fingerprint of `[0, offset)` — final value, not continuable state.
    hash: [u8; 16],
    /// LRU clock.
    tick: u64,
}

/// `Mutex<LruMap<sid → Slot>>` from RFC-0004-b-endpoints §6.2, hand-rolled over a
/// HashMap + monotonically increasing tick (no `lru` crate per tech-spec
/// §5's third-party freeze). Eviction is an O(cap) min-tick scan on insert
/// only; cap is 256 sessions.
#[derive(Default)]
struct FpCache {
    map: HashMap<String, FpSlot>,
    tick: u64,
}

impl FpCache {
    /// A hit asserts "this fstat tuple still describes the file instance the
    /// slot was computed from" — wrong belief costs one recompute at most,
    /// never a wrong verdict (§6.4). A stale slot is dropped on sight.
    /// Hits refresh the tick — the cache is LRU (§6.2), not FIFO.
    fn lookup(&mut self, sid: &str, st: &StatSnap) -> Option<(u64, [u8; 16])> {
        match self.map.get_mut(sid) {
            Some(slot)
                if slot.ino == st.ino
                    && slot.size == st.size
                    && slot.mtime_ns == st.mtime_ns
                    && slot.ctime_ns == st.ctime_ns =>
            {
                self.tick += 1;
                slot.tick = self.tick;
                Some((slot.offset, slot.hash))
            }
            Some(_) => {
                self.map.remove(sid);
                None
            }
            None => None,
        }
    }

    fn store(&mut self, sid: &str, st: &StatSnap, offset: u64, hash: [u8; 16]) {
        self.tick += 1;
        let tick = self.tick;
        if !self.map.contains_key(sid) && self.map.len() >= FP_CACHE_CAP {
            if let Some(oldest) = self
                .map
                .iter()
                .min_by_key(|(_, slot)| slot.tick)
                .map(|(key, _)| key.clone())
            {
                self.map.remove(&oldest);
            }
        }
        self.map.insert(
            sid.to_string(),
            FpSlot {
                ino: st.ino,
                size: st.size,
                mtime_ns: st.mtime_ns,
                ctime_ns: st.ctime_ns,
                offset,
                hash,
                tick,
            },
        );
    }
}

impl Store {
    /// Build the store and its manifest from one full strict scan
    /// (RFC-0004-b-endpoints §12.3 startup). An unreadable directory anywhere in the
    /// tree fails construction — a partial scan must never become a manifest.
    /// The persisted cache is then diffed against the scan: unchanged trees
    /// keep their version and delta window, changed trees record the diff as
    /// one versioned event.
    pub fn new(root: PathBuf) -> Result<Self> {
        Self::new_with_delta_retention(root, DELTA_RETENTION)
    }

    /// Constructor with a configurable delta-retention window — exists so the
    /// retention fallback is testable without waiting 30 days. Production
    /// uses `Store::new` (RFC-0004-b-endpoints §12.3's 30 days).
    #[doc(hidden)]
    pub fn new_with_delta_retention(
        root: PathBuf,
        retention: std::time::Duration,
    ) -> Result<Self> {
        // Fail-fast by design: a missing or unreadable store root is a
        // startup configuration error (the production container mounts it).
        // Serving an empty store would silently write sessions into the
        // wrong filesystem — refusing to start is the only honest answer.
        let scanned = scan_tree(&root, None)?;
        let disk = load_manifest(&root);
        let mut manifest = Manifest::empty(retention);
        let had_cache = disk.is_some();
        // The cached membership the startup scan is diffed against — a
        // reloaded cache keeps its version when the tree is unchanged and
        // records exactly one diff event otherwise.
        let cached: HashSet<String> = disk
            .as_ref()
            .map(|d| d.sessions.keys().cloned().collect())
            .unwrap_or_default();
        if let Some(disk) = disk {
            manifest.version = disk.version;
            manifest.generated_at = disk.generated_at;
            manifest.delta = disk.delta.into_iter().collect();
        }
        manifest.sessions = scanned;

        // A first boot has no cache: the initial population is version 1
        // without a delta event — there is no client a pre-start window
        // could meaningfully serve.
        let current: HashSet<String> = manifest.sessions.keys().cloned().collect();
        if had_cache {
            let added: Vec<String> = current.difference(&cached).cloned().collect();
            let removed: Vec<String> = cached.difference(&current).cloned().collect();
            if !added.is_empty() || !removed.is_empty() {
                manifest.record(added, removed);
            }
        } else {
            manifest.version = manifest.version.max(1);
        }
        manifest.prune();

        let store = Self {
            root,
            lock: Mutex::new(()),
            fp: Mutex::new(FpCache::default()),
            manifest: Mutex::new(manifest),
        };
        store.persist_manifest();
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Path-traversal defence (RFC-0004-b-endpoints §4.2): a session id must be a bare
    /// file stem — empty, `/`, `..` or NUL are refused outright before any
    /// id reaches a `dir.join()` call.
    fn validate_sid(session: &str) -> Result<()> {
        if session.is_empty()
            || session.contains('/')
            || session.contains("..")
            || session.contains('\0')
        {
            bail!("invalid session id {session:?}");
        }
        Ok(())
    }

    /// RFC-0004-b-endpoints §12.2: resolve a session id to its path through the
    /// manifest — O(1) on a hit. A hit whose file vanished externally (the
    /// §12.3 freshness case) falls through to one targeted strict rescan, so
    /// claude's direct writes — which bypass every server write path — are
    /// discovered instead of answered stale. The rescan's outcome is written
    /// back honestly: a winner at a DIFFERENT path re-points the entry
    /// (membership-neutral, no version bump — same cache-refresh arm as
    /// `rebuild`); no winner at all drops the stale entry as a versioned
    /// removal, since the file verifiably does not exist anywhere in the
    /// tree right now. A sid that reappears later is discovered by the next
    /// miss-rescan and re-added — the cache model permits the flap.
    fn resolve(&self, session: &str) -> Result<Option<PathBuf>> {
        Self::validate_sid(session)?;
        let indexed = self.manifest.lock().sessions.get(session).cloned();
        if let Some(path) = &indexed {
            if fs::metadata(path).is_ok() {
                return Ok(Some(path.clone()));
            }
        }
        let winner = scan_tree(&self.root, Some(session))?.remove(session);
        match (indexed, winner) {
            (_, Some(path)) => {
                let mut manifest = self.manifest.lock();
                match manifest.sessions.get(session) {
                    // Fresh discovery: a versioned add.
                    None => {
                        manifest.sessions.insert(session.to_string(), path.clone());
                        manifest.record(vec![session.to_string()], Vec::new());
                        drop(manifest);
                        self.persist_manifest();
                    }
                    // Re-pointing a stale entry at the surviving/relocated
                    // winner: membership never changed, so no version bump —
                    // but the corrected path is persisted for debuggability.
                    Some(indexed_path) if *indexed_path != path => {
                        manifest.sessions.insert(session.to_string(), path.clone());
                        drop(manifest);
                        self.persist_manifest();
                    }
                    Some(_) => {}
                }
                Ok(Some(path))
            }
            // The indexed file is gone AND the strict scan found no copy of
            // this sid anywhere: presence itself is gone, so the entry drops
            // as a versioned removal — `list` must not keep advertising a
            // session the tree does not have.
            (Some(stale), None) => {
                self.manifest_remove_if_stale(session, &stale);
                Ok(None)
            }
            (None, None) => Ok(None),
        }
    }

    /// Test-only hook: record a delta event with a controlled timestamp so
    /// the retention window's partial-pruning behavior is exercisable
    /// without waiting. Membership effects are bypassed — this drives the
    /// version/delta machinery only.
    #[doc(hidden)]
    pub fn record_at_for_test(&self, added: Vec<String>, removed: Vec<String>, at: i64) {
        let mut manifest = self.manifest.lock();
        manifest.version += 1;
        let version = manifest.version;
        manifest.delta.push_back(DeltaEvent {
            version,
            at,
            added,
            removed,
        });
        manifest.prune();
    }

    /// RFC-0004-b-endpoints §12.3 periodic rebuild: one strict scan diffed into the
    /// manifest as a single versioned event. The diff apply runs under the
    /// write lock so no server write can interleave with it; entries the
    /// scan missed are re-verified by metadata AT APPLY TIME before being
    /// removed, so a write that landed between scan and apply is never
    /// evicted by stale scan state. An external writer racing inside that
    /// window can still lose an entry — the next scan re-adds it, which is
    /// the convergence the manifest is allowed to lean on (it is a cache;
    /// the tree is truth).
    ///
    /// Content-only rewrites and winner-path changes are not membership
    /// events: the path is refreshed silently, the version untouched.
    /// RFC-0004-b-endpoints §12.4, with `now` injected so the strictly-greater
    /// idle boundary is testable. See `gc` for the semantics.
    #[doc(hidden)]
    pub fn gc_at(
        &self,
        now: std::time::SystemTime,
        idle: std::time::Duration,
        active: &crate::active::ActiveSessions,
    ) -> Result<GcReport> {
        // One strict scan refreshes the index first — a `read_dir` failure
        // aborts the whole run with Err, because a partial tree must never
        // drive a deletion pass.
        let scanned = scan_tree(&self.root, None)?;
        self.apply_scan_diff(scanned);

        // Any live `Latest` child can be writing an existing idle session we
        // cannot name, so no mtime evidence is safe: abort the entire pass.
        if active.has_unresolved() {
            return Ok(GcReport {
                deleted: 0,
                skipped_active: 0,
                skipped_unresolved: true,
                errors: 0,
            });
        }

        let candidates: Vec<(String, PathBuf)> = self
            .manifest
            .lock()
            .sessions
            .iter()
            .map(|(sid, path)| (sid.clone(), path.clone()))
            .collect();

        let mut report = GcReport {
            deleted: 0,
            skipped_active: 0,
            skipped_unresolved: false,
            errors: 0,
        };
        // Every sid this run wants out of the manifest — deletions and
        // stale-entry self-heals alike — consolidated into ONE versioned
        // event at the end.
        let mut gone_sids: Vec<String> = Vec::new();

        for (sid, path) in candidates {
            if active.contains(&sid) {
                report.skipped_active += 1;
                continue;
            }
            // Cheap pre-check outside the lock; the authoritative re-check
            // happens inside it. A candidate that fails the pre-check never
            // costs the lock at all.
            match idle_exceeds(&path, now, idle) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(GcIdleError::Missing) => {
                    // The manifest entry points at a file the tree no longer
                    // has: self-heal — nothing to delete, but the stale
                    // entry must go.
                    gone_sids.push(sid);
                    continue;
                }
                Err(GcIdleError::Io) => {
                    report.errors += 1;
                    continue;
                }
            }

            // Per-candidate write lock — never across the loop. The first
            // run against a long-lived store deletes thousands of sessions;
            // holding the lock for the whole pass would freeze every turn
            // for minutes. Each candidate pays the re-stat inside the lock
            // so a concurrent publish/merge/claude-append between the
            // pre-check and here re-evaluates freshness on current evidence.
            enum Outcome {
                Deleted,
                Kept,
                Missing,
                Error,
            }
            let outcome = {
                let _guard = self.lock.lock();
                if active.contains(&sid) {
                    Outcome::Kept
                } else {
                    // The entry may have been re-pointed since the candidate
                    // snapshot; re-resolve through the index.
                    let current = self.manifest.lock().sessions.get(&sid).cloned();
                    match current {
                        None => Outcome::Missing,
                        Some(path) => match idle_exceeds(&path, now, idle) {
                            Ok(false) => Outcome::Kept,
                            Err(GcIdleError::Missing) => Outcome::Missing,
                            Err(GcIdleError::Io) => Outcome::Error,
                            Ok(true) => {
                                // File first, then the sibling <sid>/ dir —
                                // the crash window leaves at most a dir
                                // residue, which the next pass re-evaluates.
                                // A file already gone counts as deleted: the
                                // goal state (no file) is reached either way.
                                let file_gone = match fs::remove_file(&path) {
                                    Ok(()) => true,
                                    Err(e) if e.kind() == io::ErrorKind::NotFound => true,
                                    Err(_) => false,
                                };
                                if !file_gone {
                                    Outcome::Error
                                } else {
                                    let dir = path.with_file_name(&sid);
                                    if dir.is_dir() && fs::remove_dir_all(&dir).is_err() {
                                        report.errors += 1;
                                    }
                                    Outcome::Deleted
                                }
                            }
                        },
                    }
                }
            };
            match outcome {
                Outcome::Deleted => {
                    report.deleted += 1;
                    gone_sids.push(sid);
                }
                Outcome::Missing => {
                    // Vanished underneath us: same self-heal as the
                    // pre-check path.
                    gone_sids.push(sid);
                }
                Outcome::Error => report.errors += 1,
                Outcome::Kept => {}
            }
        }

        // Consolidated manifest update under the write lock: ONE versioned
        // event for the run. Each sid is re-verified absent at apply time —
        // a concurrent publish/merge/claude write that recreated the file
        // between our delete and now means presence, and presence always
        // trumps the deletion record (the tree is truth).
        if !gone_sids.is_empty() {
            let _guard = self.lock.lock();
            let mut removed: Vec<String> = Vec::new();
            {
                let mut manifest = self.manifest.lock();
                for sid in gone_sids {
                    let Some(indexed) = manifest.sessions.get(&sid).cloned() else {
                        continue; // already out — nothing to record
                    };
                    if fs::metadata(&indexed).is_ok() {
                        continue; // file is back; presence wins
                    }
                    manifest.sessions.remove(&sid);
                    removed.push(sid);
                }
                if !removed.is_empty() {
                    manifest.record(Vec::new(), removed);
                }
            }
            self.persist_manifest();
        }
        Ok(report)
    }

    /// RFC-0004-b-endpoints §12.4 daily GC: delete every session idle strictly
    /// longer than `idle` — idle measured as `now - max(<sid>.jsonl mtime,
    /// <sid>/ dir mtime)` — skipping sessions a live claude child can touch
    /// and aborting wholesale while any `Latest` child lives. Errors are
    /// counted, never fatal; the tree is truth and the manifest is healed
    /// along the way.
    pub fn gc(
        &self,
        idle: std::time::Duration,
        active: &crate::active::ActiveSessions,
    ) -> Result<GcReport> {
        self.gc_at(std::time::SystemTime::now(), idle, active)
    }

    /// The scan-diff half of `rebuild`, shared with the GC's refresh pass:
    /// caller supplies the strict scan result, the diff applies under the
    /// write lock, apply-time absence re-verification included. Synchronous
    /// because everything inside is blocking filesystem work already.
    fn apply_scan_diff(&self, scanned: HashMap<String, PathBuf>) {
        let _guard = self.lock.lock();
        let mut added: Vec<String> = Vec::new();
        let mut removed: Vec<String> = Vec::new();
        {
            let mut manifest = self.manifest.lock();
            for (sid, path) in &scanned {
                match manifest.sessions.get(sid) {
                    None => {
                        manifest.sessions.insert(sid.clone(), path.clone());
                        added.push(sid.clone());
                    }
                    Some(existing) if existing != path => {
                        manifest.sessions.insert(sid.clone(), path.clone());
                    }
                    Some(_) => {}
                }
            }
            let stale: Vec<String> = manifest
                .sessions
                .keys()
                .filter(|sid| !scanned.contains_key(*sid))
                .cloned()
                .collect();
            for sid in stale {
                // Re-verify at apply time: a file that exists NOW — however
                // it got there — is not removable evidence.
                let gone = manifest
                    .sessions
                    .get(&sid)
                    .is_some_and(|path| fs::metadata(path).is_err());
                if gone {
                    manifest.sessions.remove(&sid);
                    removed.push(sid);
                }
            }
            if !added.is_empty() || !removed.is_empty() {
                manifest.record(added, removed);
            }
        }
        self.persist_manifest();
    }

    #[doc(hidden)]
    pub async fn rebuild(&self) -> Result<()> {
        let scanned = scan_tree(&self.root, None)?;
        self.apply_scan_diff(scanned);
        Ok(())
    }

    /// The manifest answer for a `since` version (RFC-0001-sync-protocol §12.1).
    /// `None`/unparseable-at-the-edge is handled by the caller passing None —
    /// an unknown or too-old `since` always falls back to a full snapshot,
    /// never a partial delta.
    #[doc(hidden)]
    pub fn manifest(&self, since: Option<u64>) -> ManifestView {
        let mut manifest = self.manifest.lock();
        manifest.prune();
        let version = manifest.version;
        match since {
            Some(s) if s == version => ManifestView::Unchanged { version },
            Some(s) if s < version && delta_covers(&manifest, s) => {
                // Aggregate the window as a membership diff relative to
                // `since`. Per sid, the FIRST op inside the window tells
                // the state at `since` (an add means the client did not
                // have it, a remove means it did), and the LAST op tells
                // the state now. The sid belongs in the delta exactly when
                // the two ends differ: add→remove or remove→add is no net
                // change for that client.
                #[derive(Clone, Copy, PartialEq)]
                enum Op {
                    Add,
                    Remove,
                }
                let mut first: HashMap<&str, Op> = HashMap::new();
                let mut last: HashMap<&str, Op> = HashMap::new();
                for event in manifest.delta.iter().filter(|e| e.version > s) {
                    for sid in &event.added {
                        first.entry(sid.as_str()).or_insert(Op::Add);
                        last.insert(sid.as_str(), Op::Add);
                    }
                    for sid in &event.removed {
                        first.entry(sid.as_str()).or_insert(Op::Remove);
                        last.insert(sid.as_str(), Op::Remove);
                    }
                }
                let mut added: Vec<String> = Vec::new();
                let mut removed: Vec<String> = Vec::new();
                for (sid, first_op) in &first {
                    match (first_op, last[sid]) {
                        // absent at `since` (first op was the add), present
                        // now → the client must learn it as added.
                        (Op::Add, Op::Add) => added.push((*sid).to_string()),
                        // present at `since`, absent now → removed.
                        (Op::Remove, Op::Remove) => removed.push((*sid).to_string()),
                        // add→remove or remove→add: the two ends match, no
                        // net change for this client.
                        _ => {}
                    }
                }
                added.sort();
                removed.sort();
                ManifestView::Delta { version, added, removed }
            }
            _ => {
                let mut sessions: Vec<String> = manifest.sessions.keys().cloned().collect();
                sessions.sort();
                ManifestView::Full {
                    version,
                    generated_at: rfc3339_utc(manifest.generated_at),
                    sessions,
                }
            }
        }
    }

    /// Persist the manifest under `<root>/.zonepair/manifest.json` with the
    /// same temp+rename+dir-fsync discipline as session writes
    /// (RFC-0004-b-endpoints §12.3). Best-effort: the file is a rebuildable cache,
    /// so a persist failure (read-only root) is a warn, never a write-path
    /// error — the directory tree remains the truth either way.
    fn persist_manifest(&self) {
        let manifest = self.manifest.lock();
        let disk = ManifestDisk {
            version: manifest.version,
            generated_at: manifest.generated_at,
            sessions: manifest.sessions.clone(),
            delta: manifest.delta.iter().cloned().collect(),
        };
        drop(manifest);
        let result = (|| -> Result<()> {
            let dir = self.root.join(META_DIR);
            fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
            let target = dir.join("manifest.json");
            let tmp = dir.join(tmp_name("manifest.json"));
            let result = (|| -> Result<()> {
                let body = serde_json::to_vec(&disk).context("serializing manifest")?;
                write_tmp(&tmp, &body)?;
                fs::rename(&tmp, &target)
                    .with_context(|| format!("renaming {}", tmp.display()))?;
                fsync_dir(&dir)
            })();
            if result.is_err() {
                let _ = fs::remove_file(&tmp);
            }
            result
        })();
        if let Err(e) = result {
            eprintln!("store: manifest cache persist failed (rebuildable, continuing): {e:#}");
        }
    }

    /// Record a write-path add. Must be called from inside the write lock —
    /// every caller is one of merge/fork/delete/publish_create. A same-sid
    /// same-path rewrite is membership-neutral and changes nothing; a sid
    /// already indexed at a DIFFERENT path is re-pointed (the write just
    /// proved where the file actually lives — e.g. merge creating a fresh
    /// copy after the indexed winner was deleted externally), still without
    /// a version bump, since membership never changed.
    fn manifest_add(&self, sid: &str, path: PathBuf) {
        let mut manifest = self.manifest.lock();
        match manifest.sessions.get(sid) {
            Some(existing) if *existing == path => return,
            Some(_) => {
                manifest.sessions.insert(sid.to_string(), path);
                drop(manifest);
                self.persist_manifest();
                return;
            }
            None => {}
        }
        manifest.sessions.insert(sid.to_string(), path);
        manifest.record(vec![sid.to_string()], Vec::new());
        drop(manifest);
        self.persist_manifest();
    }

    /// Drop an entry only when the index still points at the exact stale
    /// path this caller observed — a concurrent write-path add or discovery
    /// that already re-pointed/re-created the sid must not be clobbered by
    /// an older scan's verdict. Otherwise identical to `manifest_remove`.
    fn manifest_remove_if_stale(&self, sid: &str, stale_path: &Path) {
        let mut manifest = self.manifest.lock();
        match manifest.sessions.get(sid) {
            Some(current) if current == stale_path => {}
            _ => return, // re-pointed or already removed — nothing to drop
        }
        manifest.sessions.remove(sid);
        manifest.record(Vec::new(), vec![sid.to_string()]);
        drop(manifest);
        self.persist_manifest();
    }

    /// Record a write-path removal — same write-lock discipline as
    /// `manifest_add`. Removing a sid the index never had is a no-op (no
    /// phantom version bump).
    fn manifest_remove(&self, sid: &str) {
        let mut manifest = self.manifest.lock();
        if manifest.sessions.remove(sid).is_none() {
            return;
        }
        manifest.record(Vec::new(), vec![sid.to_string()]);
        drop(manifest);
        self.persist_manifest();
    }

    fn read_lines(path: &Path) -> Result<Vec<Value>> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading {}", path.display()))?;
        Self::parse_lines(&raw)
    }

    fn parse_lines(raw: &str) -> Result<Vec<Value>> {
        raw.lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).context("store line is not JSON"))
            .collect()
    }

    /// RFC-0004-b-endpoints §8.1: never truncate the live file — write a same-directory
    /// `*.tmp.<pid>.<seq>` file, fsync it, atomically rename over the target,
    /// then fsync the directory. Atomic rename is what makes lock-free reads
    /// sound: a reader's open fd can only ever see the old file or the new
    /// file. Declared side effect: merge/fork now swap inodes, which only
    /// shows up in the cache slot's revalidation fields (§6.2).
    fn write_lines(path: &Path, lines: &[Value]) -> Result<()> {
        let mut out = String::new();
        for line in lines {
            out.push_str(&line.to_string());
            out.push('\n');
        }
        let dir = path.parent().unwrap_or_else(|| Path::new("."));
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("store path has no utf-8 file name")?;
        let tmp = dir.join(tmp_name(name));
        let result = (|| -> Result<()> {
            write_tmp(&tmp, out.as_bytes())?;
            fs::rename(&tmp, path)
                .with_context(|| format!("renaming {}", tmp.display()))?;
            fsync_dir(dir)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result
    }

    // ---- read path: lock-free, fd-pinned (RFC-0004-b-endpoints §4–§7) ------------------

    /// RFC-0004-b-endpoints §12.3 freshness: a manifest hit re-verifies the file
    /// (a vanished file falls through to the rescan), a miss pays one
    /// targeted strict rescan so externally created sessions are discovered
    /// rather than answered stale-false. A hit whose open fails answers
    /// presence from one metadata re-check of the same path — the file
    /// either exists or it doesn't, and an open-level error (permissions,
    /// fd exhaustion) is not evidence of absence. Scan/resolve failures
    /// stay false — the boolean contract has no error channel (§4.2).
    pub async fn exists(&self, session: &str) -> bool {
        match self.resolve(session) {
            Ok(Some(path)) => match File::open(&path) {
                Ok(_) => true,
                Err(_) => fs::metadata(&path).is_ok(),
            },
            Ok(None) => false,
            Err(_) => false,
        }
    }

    /// Lock-free full read pinned on one open fd: a concurrent atomic rename
    /// can only place the locate before or after the swap — the bytes read
    /// are always a complete old or complete new file.
    pub async fn messages(&self, session: &str) -> Result<Vec<Value>> {
        let Some(file) = self.locate(session)? else {
            bail!("session {session} not found under {}", self.root.display())
        };
        let bytes = pread_collect(&file, 0, u64::MAX)?;
        let raw = String::from_utf8(bytes).context("store file is not UTF-8")?;
        Self::parse_lines(&raw)
    }

    /// RFC-0004-b-endpoints §12.2: the manifest's session ids, sorted — no scan on
    /// the request path. External creates surface here once any freshness
    /// rescan or write path has indexed them; the periodic rebuild (a later
    /// GC task) converges the rest.
    pub async fn list(&self) -> Result<Vec<String>> {
        let mut out: Vec<String> = self.manifest.lock().sessions.keys().cloned().collect();
        out.sort();
        Ok(out)
    }

    // ---- changes-pipeline primitives (RFC-0004-b-endpoints §7) ------------------------
    //
    // These are #[doc(hidden)] internals: the only public surface of the sync
    // protocol is the pair of HTTP endpoints — callers learn `changes` and
    // `publish`, not locate/fingerprint mechanics. They are `pub` only so the
    // integration tests in tests/store.rs and the T-04 sync handler can reach
    // them.

    /// RFC-0004-b-endpoints §4.2: resolve a session id to an OPEN FILE, not a path —
    /// pinning locate, fstat and reads on one file snapshot so a concurrent
    /// atomic rename can only be observed before or after the open, never
    /// torn. `Ok(None)` is a clean miss (including losing the open race to a
    /// delete/rename); an id with `/`, `..` or empty is refused outright.
    #[doc(hidden)]
    pub fn locate(&self, session: &str) -> Result<Option<File>> {
        let Some(path) = self.resolve(session)? else {
            return Ok(None);
        };
        match File::open(&path) {
            Ok(file) => Ok(Some(file)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("opening {}", path.display())),
        }
    }

    /// RFC-0004-b-endpoints §7.2: file identity of the pinned snapshot — see StatSnap.
    #[doc(hidden)]
    pub fn fstat(file: &File) -> Result<StatSnap> {
        let m = file.metadata().context("fstat session file")?;
        let (ino, size, mtime_ns, ctime_ns) = file_stat(&m);
        Ok(StatSnap {
            ino,
            size,
            mtime_ns,
            ctime_ns,
        })
    }

    /// RFC-0004-b-endpoints §5: offset just past the last `\n` in the file. A
    /// `\n`-terminated file yields `size`; an unterminated tail is excluded
    /// (a half-written line never crosses the boundary); a file with no `\n`
    /// or an empty file yields 0. Scans the last 64KiB window first and
    /// pages back toward the head on a miss. `\r\n` endings need no special
    /// case — only the `\n` byte is searched.
    ///
    /// The RFC's incremental-rescan clause (only scan `[S, size')` when a
    /// size-S scan found no newline) is a cost clause for pathological
    /// newline-less growth, not correctness; the fingerprint slot already
    /// makes the steady-state case O(1), so this implementation always
    /// backscans.
    #[doc(hidden)]
    pub fn stable_boundary(file: &File, size: u64) -> Result<u64> {
        let mut end = size;
        while end > 0 {
            let start = end.saturating_sub(BOUNDARY_WINDOW);
            let window = pread_collect(file, start, end - start)?;
            if let Some(i) = window.iter().rposition(|&b| b == b'\n') {
                return Ok(start + i as u64 + 1);
            }
            end = start;
        }
        Ok(0)
    }

    /// RFC-0004-b-endpoints §7.6: `pread` `[offset, boundary)` on the pinned fd. `Short`
    /// is the distinguishable truncation signal — see ReadSpan.
    #[doc(hidden)]
    pub fn read_range(file: &File, offset: u64, boundary: u64) -> Result<ReadSpan> {
        debug_assert!(boundary >= offset);
        let buf = pread_collect(file, offset, boundary.saturating_sub(offset))?;
        if buf.len() as u64 == boundary.saturating_sub(offset) {
            Ok(ReadSpan::Full(buf))
        } else {
            Ok(ReadSpan::Short { available: buf })
        }
    }

    /// RFC-0004-b-endpoints §6.3 verify path: fingerprint of `[0, offset)` on the pinned
    /// fd. A slot hit whose `(ino,size,mtime_ns,ctime_ns)` tuple still
    /// verifies *and* `offset == slot.offset` answers O(1) with zero reads —
    /// that is the steady-state `unchanged` poll. Every other case
    /// recomputes from byte 0; the slot is never written here (only cursor
    /// generation updates it).
    ///
    /// The verdict never depends on the cache: on a miss this is always the
    /// hash of bytes actually read, so a mid-computation truncation can only
    /// yield a *mismatch* (→ reset), never a false match.
    #[doc(hidden)]
    pub fn prefix_hash(
        &self,
        session: &str,
        file: &File,
        st: &StatSnap,
        offset: u64,
    ) -> Result<[u8; 16]> {
        {
            let mut cache = self.fp.lock();
            if let Some((slot_off, slot_hash)) = cache.lookup(session, st) {
                if slot_off == offset {
                    return Ok(slot_hash);
                }
            }
        }
        let bytes = pread_collect(file, 0, offset)?;
        Ok(prefix_hash(&bytes))
    }

    /// RFC-0004-b-endpoints §6.3 generate path: fingerprint of `[0, offset)` for a
    /// nextCursor being minted. Recomputes unconditionally and seals the
    /// session's single slot so the next poll's `off == slot.offset` check
    /// stays O(1).
    #[doc(hidden)]
    pub fn seal_prefix(
        &self,
        session: &str,
        file: &File,
        st: &StatSnap,
        offset: u64,
    ) -> Result<[u8; 16]> {
        let bytes = pread_collect(file, 0, offset)?;
        let hash = prefix_hash(&bytes);
        self.fp.lock().store(session, st, offset, hash);
        Ok(hash)
    }

    /// RFC-0004-b-endpoints §5 cost clause ① + §6.3: a verified slot means the file
    /// bytes did not change, so the stable boundary may be reused as
    /// `slot.offset` without rescanning the tail — the true steady-state
    /// `unchanged` cost.
    #[doc(hidden)]
    pub fn cached_cursor(&self, session: &str, st: &StatSnap) -> Option<(u64, [u8; 16])> {
        self.fp.lock().lookup(session, st)
    }

    /// RFC-0004-b-endpoints §9.1 (the primitive T-04's publish handler will call):
    /// durably create `<dir>/<sid>.jsonl` with `content`, refusing to
    /// clobber. A same-directory temp file is written and fsynced first,
    /// then hard-linked to the target name — a bare rename would silently
    /// overwrite an external creator (claude self-creating a session, an
    /// operator dropping a file) that landed inside the fsync window. On
    /// `EEXIST` the temp is unlinked and `Ok(false)` returns so the caller
    /// falls through to the §9.2 sha comparison instead. Success finishes
    /// with a directory fsync; leftover `*.tmp.<pid>.<seq>` names are pure
    /// garbage that `locate`'s exact match never sees.
    #[doc(hidden)]
    pub fn create_exclusive(&self, dir: &Path, session: &str, content: &[u8]) -> Result<bool> {
        Self::validate_sid(session)?;
        fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let name = format!("{session}.jsonl");
        let tmp = dir.join(tmp_name(&name));
        let target = dir.join(&name);
        let result = (|| -> Result<bool> {
            write_tmp(&tmp, content)?;
            match fs::hard_link(&tmp, &target) {
                Ok(()) => {
                    fsync_dir(dir)?;
                    Ok(true)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => Ok(false),
                Err(e) => Err(e).with_context(|| format!("linking {}", target.display())),
            }
        })();
        let _ = fs::remove_file(&tmp);
        // §12.3: a created file joins the manifest. `create_exclusive` is
        // only ever called under the write lock (publish_create), so the
        // index update is serialized with every other write-path mutation.
        if matches!(result, Ok(true)) {
            self.manifest_add(session, target);
        }
        result
    }

    /// RFC-0004-b-endpoints §9.3 (the lock-scoped half of T-04's publish handler):
    /// "check existence → write" runs inside the same global write lock as
    /// merge/fork/delete, so a concurrent write's rename can never land
    /// between the existence check and the no-clobber create. Returns
    /// `Ok(true)` when the file was created with `content`, `Ok(false)`
    /// whenever a file exists — either it was already there on entry, or an
    /// out-of-lock external creator (claude self-creating a session, an
    /// operator dropping a file) won the link window inside §9.1's
    /// `create_exclusive`. `Ok(false)` is the caller's cue to fall back to
    /// the §9.2 sha comparison, which resolves already vs conflict.
    #[doc(hidden)]
    pub fn publish_create(&self, dir: &Path, session: &str, content: &[u8]) -> Result<bool> {
        let _guard = self.lock.lock();
        if self.locate(session)?.is_some() {
            return Ok(false);
        }
        self.create_exclusive(dir, session, content)
    }

    // ---- write path: one global mutex, atomic renames ----------------------

    pub async fn fork(&self, session: &str, up_to: &str) -> Result<ForkOut> {
        Self::validate_sid(session)?;
        let _guard = self.lock.lock();
        let source = self
            .resolve(session)?
            .with_context(|| format!("session {session} not found under {}", self.root.display()))?;
        let lines = Self::read_lines(&source)?;

        let cut = lines
            .iter()
            .position(|l| l.get("uuid").and_then(Value::as_str) == Some(up_to))
            .with_context(|| format!("message {up_to} not found in session {session}"))?;

        let new_id = Uuid::new_v4().to_string();
        let mut pairs = Vec::with_capacity(cut + 1);
        let mut messages = Vec::with_capacity(cut + 1);
        let mut prev_new: Option<String> = None;
        let mut staged: Vec<Value> = Vec::with_capacity(cut + 1);
        for line in &lines[..=cut] {
            // Real stores interleave uuid-less bookkeeping lines
            // (queue-operation, last-prompt, ...). Forks copy the transcript
            // only; claude regenerates bookkeeping itself.
            let Some(old) = line.get("uuid").and_then(Value::as_str) else {
                continue;
            };
            let mut obj = line.clone();
            let old = old.to_string();
            let new = Uuid::new_v4().to_string();
            obj["sessionId"] = json!(new_id);
            obj["uuid"] = json!(new);
            match &prev_new {
                Some(parent) => obj["parentUuid"] = json!(parent),
                // First copied line keeps its original parent (usually null):
                // the fork is a fresh chain root, not a continuation.
                None => {}
            }
            prev_new = Some(new.clone());
            pairs.push((old, new));
            messages.push(obj.clone());
            staged.push(obj);
        }

        let dest = source.with_file_name(format!("{new_id}.jsonl"));
        Self::write_lines(&dest, &staged)?;
        self.manifest_add(&new_id, dest);
        Ok(ForkOut { session_id: new_id, pairs, messages })
    }

    pub async fn delete(&self, session: &str) -> Result<bool> {
        Self::validate_sid(session)?;
        let _guard = self.lock.lock();
        match self.resolve(session)? {
            Some(path) => {
                // File first, manifest after (§12.4's crash ordering,
                // applied here to the write path): a crash mid-window leaves
                // a stale hit that `exists` re-verifies away and the next
                // rebuild converges. A file already gone externally counts
                // as deleted — the membership change is what the delta
                // records either way. A remove_file error for any other
                // reason leaves both file and index untouched.
                let gone = match std::fs::remove_file(&path) {
                    Ok(()) => true,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => true,
                    Err(_) => false,
                };
                if gone {
                    self.manifest_remove(session);
                }
                Ok(gone)
            }
            None => Ok(false),
        }
    }

    /// Append-only union by uuid, the sync primitive behind the A-side store
    /// mirror (ADR-0004): base order = the existing file, then incoming lines
    /// whose uuid is new, in incoming order. Incoming uuid-less lines are
    /// dropped — bookkeeping lines are regenerated by claude and carry no
    /// cross-machine identity. Both sides only ever append, so the union is
    /// order-stable for the fork/resume prefix checks the Agent SDK makes.
    pub async fn merge(&self, session: &str, incoming: &[Value]) -> Result<MergeOut> {
        Self::validate_sid(session)?;
        let _guard = self.lock.lock();
        let (path, is_new) = match self.resolve(session)? {
            Some(path) => (path, false),
            None => {
                let dir = self.root.join("projects").join("lab");
                std::fs::create_dir_all(&dir)
                    .with_context(|| format!("creating {}", dir.display()))?;
                (dir.join(format!("{session}.jsonl")), true)
            }
        };
        let mut lines = if path.exists() { Self::read_lines(&path)? } else { Vec::new() };
        let mut seen: std::collections::HashSet<String> = lines
            .iter()
            .filter_map(|l| l.get("uuid").and_then(Value::as_str).map(str::to_string))
            .collect();
        let mut added = 0usize;
        for line in incoming {
            let Some(uuid) = line.get("uuid").and_then(Value::as_str) else {
                continue;
            };
            if seen.insert(uuid.to_string()) {
                let mut obj = line.clone();
                obj["sessionId"] = json!(session);
                lines.push(obj);
                added += 1;
            }
        }
        Self::write_lines(&path, &lines)?;
        // A merge into a fresh path is a membership add; merging into an
        // existing file rewrites content but changes no membership, so the
        // version stays put (§12.1's delta tracks presence, not content).
        if is_new {
            self.manifest_add(session, path);
        }
        Ok(MergeOut { added, total: lines.len() })
    }
}

/// Why an idle measurement cannot be taken: the file is gone (self-heal
/// material) vs metadata IO failed (counted error).
enum GcIdleError {
    Missing,
    Io,
}

/// RFC-0004-b-endpoints §12.4 idle verdict for one candidate: strictly greater
/// than the window deletes, exactly the window keeps. Idle is measured from
/// the NEWER of the session file's mtime and the sibling `<sid>/`
/// directory's mtime — claude writes non-transcript artifacts into that
/// directory while a session is live, so an old file with a fresh directory
/// is an active session, not garbage. A future mtime counts as fresh
/// (negative idle never exceeds); an unreadable directory mtime degrades to
/// the file's evidence rather than failing the measurement.
fn idle_exceeds(
    path: &Path,
    now: std::time::SystemTime,
    window: std::time::Duration,
) -> Result<bool, GcIdleError> {
    let file_mtime = match fs::metadata(path).and_then(|m| m.modified()) {
        Ok(mtime) => mtime,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(GcIdleError::Missing),
        Err(_) => return Err(GcIdleError::Io),
    };
    let mut newest = file_mtime;
    let sid_dir = path.with_file_name(
        path.file_stem()
            .map(|s| s.to_os_string())
            .unwrap_or_default(),
    );
    if let Some(dir_mtime) = fs::metadata(&sid_dir)
        .ok()
        .filter(|m| m.is_dir())
        .and_then(|m| m.modified().ok())
    {
        if dir_mtime > newest {
            newest = dir_mtime;
        }
    }
    // duration_since errs on a future mtime — future counts as fresh.
    match now.duration_since(newest) {
        Ok(idle) => Ok(idle > window),
        Err(_) => Ok(false),
    }
}

/// Unix seconds now, for delta timestamps and the persisted cache.
fn now_unix() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// RFC3339 UTC rendering of a unix-seconds timestamp, second precision
/// (`2026-12-13T08:00:00Z`). Hand-rolled civil-from-days because the crate
/// dependency freeze (tech-spec §5) rules out chrono for one formatter.
fn rfc3339_utc(unix: i64) -> String {
    let days = unix.div_euclid(86_400);
    let secs = unix.rem_euclid(86_400);
    // Howard Hinnant's civil_from_days: days since 1970-01-01 → y/m/d.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

/// Is every version in `(since, current]` retained in the delta log? Only
/// then may the endpoint answer a delta; anything else is a full snapshot
/// (RFC-0001-sync-protocol §12.1's no-partial-window rule).
fn delta_covers(manifest: &Manifest, since: u64) -> bool {
    match manifest.delta.front() {
        Some(oldest) => oldest.version <= since + 1,
        None => false,
    }
}

/// Read `<root>/.zonepair/manifest.json` if it exists and parses. A missing
/// or corrupt cache is not an error — the tree is the truth and the scan
/// just rebuilt it; only delta continuity is lost (RFC-0004-b-endpoints §12.3).
fn load_manifest(root: &Path) -> Option<ManifestDisk> {
    let path = root.join(META_DIR).join("manifest.json");
    let bytes = fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Strict whole-tree scan for session files (RFC-0004-b-endpoints §12.2): every
/// `read_dir` failure — the root or any subdirectory — fails the scan, so a
/// partial tree can never pose as a complete one. With `target: Some(sid)`
/// the result is filtered to that one session (the freshness-rescan use);
/// the walk is identical either way.
///
/// Membership rules mirror the pre-index `scan`/`list` pair: only regular
/// files named `<sid>.jsonl` (symlinks never answer, symlinked directories
/// are never descended), `*.tmp.*`/`*.zp*` staging residue filtered, the
/// server-owned `.zonepair` metadata directory skipped entirely, and
/// duplicate same-sid files resolve to the newest-mtime winner with
/// lexicographic path order as the tie-break (a hit whose metadata fails
/// mid-scan, e.g. deleted under us, sorts last).
fn scan_tree(root: &Path, target: Option<&str>) -> Result<HashMap<String, PathBuf>> {
    let mut by_sid: HashMap<String, Vec<PathBuf>> = HashMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let entries = fs::read_dir(&dir)
            .with_context(|| format!("reading directory {}", dir.display()))?;
        for entry in entries {
            let entry = entry.with_context(|| format!("reading an entry of {}", dir.display()))?;
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                if entry.file_name() == META_DIR {
                    continue;
                }
                stack.push(entry.path());
                continue;
            }
            if !ft.is_file() {
                continue; // symlinks and oddities are not sessions
            }
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if !name.ends_with(".jsonl") || is_temp_name(name) {
                continue;
            }
            let sid = &name[..name.len() - ".jsonl".len()];
            if let Some(target) = target {
                if sid != target {
                    continue;
                }
            }
            by_sid.entry(sid.to_string()).or_default().push(entry.path());
        }
    }
    let mut out = HashMap::new();
    for (sid, mut hits) in by_sid {
        hits.sort();
        if hits.len() > 1 {
            // Newest mtime wins; lexicographic path order is the tie-break
            // and a hit whose metadata fails (deleted mid-scan) sorts last.
            let mtime = |p: &PathBuf| fs::metadata(p).and_then(|m| m.modified()).ok();
            hits.sort_by(|a, b| mtime(b).cmp(&mtime(a)).then_with(|| a.cmp(b)));
            eprintln!(
                "store: duplicate {sid}.jsonl hits; using newest-mtime winner {}",
                hits[0].display()
            );
        }
        out.insert(sid, hits.into_iter().next().expect("non-empty hit list"));
    }
    Ok(out)
}

/// Temp names live in the target's own directory (rename/link stay on one
/// filesystem) and always match the `*.tmp.*` skip glob so `locate` never
/// sees them and `list` filters them (RFC-0004-b-endpoints §8.1/§4.2). A per-process
/// counter keeps concurrent merges of the same target distinct.
fn tmp_name(file_name: &str) -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    format!(
        "{file_name}.tmp.{}.{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

/// Write `content` to a fresh temp path and fsync it — the "data hits disk
/// before the rename" half of crash-consistent writes.
fn write_tmp(path: &Path, content: &[u8]) -> Result<()> {
    let mut file =
        File::create(path).with_context(|| format!("creating {}", path.display()))?;
    file.write_all(content)
        .with_context(|| format!("writing {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("fsyncing {}", path.display()))?;
    Ok(())
}

/// fsync the directory so the rename/link itself is durable (without this a
/// crash can resurrect the old name even though the new file's data landed).
fn fsync_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .with_context(|| format!("fsyncing dir {}", dir.display()))
}

/// Residue glob used by `list` (locate skips these for free via its
/// exact-name match). Matches only the two staging shapes this codebase can
/// actually produce — `*.tmp.<pid>.<seq>` (store writes) and `*.zp<pid>`
/// (mirror-side staging residue that can be copied in) — not the bare
/// substrings: a session id containing ".zp" or ".tmp." (`a.zp1.jsonl`) is
/// a legal name and must stay visible (review M4).
fn is_temp_name(name: &str) -> bool {
    // `*.tmp.<digits>.<digits>` — tmp_name() emits `<file>.tmp.<pid>.<seq>`.
    if let Some(tail) = name.rsplit(".tmp.").next() {
        let mut parts = tail.split('.');
        if matches!(parts.next(), Some(p) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
            && matches!(parts.next(), Some(p) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        {
            return true;
        }
    }
    // `*.zp<digits>` — `.zp` followed by a numeric tail only.
    if let Some(tail) = name.rsplit(".zp").next() {
        if !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit()) {
            return true;
        }
    }
    false
}

/// Loop `pread` until `want` bytes are gathered or the file yields EOF.
/// Unlike `read_exact_at`, a short answer reports how much was actually
/// there — exactly the in-place-truncation signal the read primitives need.
fn pread_collect(file: &File, offset: u64, want: u64) -> Result<Vec<u8>> {
    let end = offset.saturating_add(want);
    let mut buf = Vec::with_capacity((end - offset).min(1 << 20) as usize);
    let mut pos = offset;
    let mut chunk = [0u8; PREAD_CHUNK];
    while pos < end {
        let take = ((end - pos) as usize).min(PREAD_CHUNK);
        let n = read_at(file, &mut chunk[..take], pos).context("pread session file")?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        pos += n as u64;
    }
    Ok(buf)
}
