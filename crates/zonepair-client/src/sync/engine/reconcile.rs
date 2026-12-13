//! The reconciliation executor (RFC-0003-zonepaird §9.2): one pass over
//! `mirror × state.sessions`, tombstone filter first, then the §6.1 joint
//! decision table — `classify()` is re-run for every session every round
//! and its verdict is NEVER persisted ("the field combination IS the
//! classification"; the disk holds field facts only, no "classification
//! result" column).
//!
//! What a pass does per verdict:
//!
//! | Action | Disposition |
//! |---|---|
//! | Steady | `pull∧file∧full` additionally runs the §7.2 length predicate |
//! | Hold | nothing |
//! | WritingHold{orphan:false} | ensure a `task(writing)` row exists (row 22 / E7) |
//! | WritingHold{orphan:true} | orphan register: `task(writing)` permanent hold |
//! | Publish | hand work to the pool (`ReconcileReport.work`) |
//! | TerminateWithTombstone | `bury()` + commit (E7 disappearance edge) |
//! | Tombstone | `bury()` + commit |
//! | SuppressAndDelete | re-delete the file that should be gone |
//! | Suspend | suspended sids report out — NO healing pull: every §6.1 |
//! |   | suspend row is human-facing (15 non-shell, 17 file-gone, 18 B- |
//! |   | lost all say suspend-for-human/no-rebuild). Pull-path degraded |
//! |   | convergence flows through the Steady arm's §7.2 length predicate |
//! | HydrateReset / FirstPull | `Work::Pull{force_reset}` — worker zero-cursor |
//! | BackfillRegistered | `registered{kind:"b-owned"}` + commit |
//! | Reap | collect the zombie sid; ONE batch delete commit at pass end |
//! |   | (row 27 — no execution surface, so RFC-0003 §9.2's one-record- |
//! |   | wide crash window does not forbid the batch) |
//!
//! The scan set is `projects/**/<sid>.jsonl`, `*.zp*` temp residue
//! excluded — scanned ONCE per pass (§5.1), serving both the E7 union
//! and every unbound sid's path resolution. File evidence is two-tier
//! (§5.2): `exists`/`len` by stat for every sid, content reads only for
//! the three verdict inputs that consume them. B evidence is gathered
//! in bounded-parallel lanes (§5.3) between the serial snapshot and the
//! serial classify/execute phases — classification stays a pure function
//! of snapshots, concurrency only reorders evidence collection. State IO
//! goes through the `SessionStore` seam so a pass can
//! commit one record at a time under whatever lock discipline the caller
//! keeps (`State` directly, or the pool's `Arc<Shared>`); B presence comes
//! in through the `BEevidence` seam (RFC-0001-sync-protocol §12 /
//! RFC-0003-zonepaird §13.2): one bulk snapshot answers Present/Absent
//! for every sid in O(1), `Snapshot(None)` answers Unknown everywhere —
//! the per-sid probe is retired with the 60s sweep.
//!
//! Tombstone commits need `deleted.fileId` — `tombstone_file_id()` is also
//! exported for the journal consumer's `note-remote-delete` probe: the
//! fingerprint of content present AT delete time, `None` when the file is
//! absent, `stub`, or `unloaded` (§3.3 — a sentinel fingerprint must never
//! reach the tombstone).

use anyhow::Result;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::sync::state_machine::{
    self, Action, BProbe, FileProbe, LengthSource, LengthVerdict, Verdict,
};
use crate::sync::persist::fs::{fsync_dir, scan_session_files};
use crate::sync::persist::state::{self, SessionRecord, Task};
#[cfg(test)]
use crate::sync::persist::state::State;
use crate::sync::persist::time::now_rfc3339;
use super::shared::{SessionStore, Shared};

/// Where this pass runs in the daemon's lifecycle: the §7.2 length
/// predicate splits by caller — startup trusts a torn tail (truncate),
/// steady distrusts any mismatch (degrade + whole re-pull).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PassKind {
    /// §9.1 step 8 — crash recovery: `len > bytes` truncates own residue.
    Startup,
    /// The daily manifest cleanup / manual `reconcile(all)`: any
    /// mismatch degrades.
    Steady,
}

impl PassKind {
    fn length_source(self) -> LengthSource {
        match self {
            Self::Startup => LengthSource::Startup,
            Self::Steady => LengthSource::Steady,
        }
    }
}

/// Test seam: production passes `&mut Arc<Shared>` (shared.rs); `State`
/// implements the trait so `run` can be driven in unit tests without a
/// `Shared` on disk.
#[cfg(test)]
impl SessionStore for State {
    fn sids(&self) -> std::collections::BTreeSet<String> {
        self.sessions.keys().cloned().collect()
    }
    fn get(&self, sid: &str) -> Option<SessionRecord> {
        self.sessions.get(sid).cloned()
    }
    fn mutate_commit(
        &mut self,
        sync_dir: &Path,
        sid: &str,
        f: &mut dyn FnMut(&mut SessionRecord),
    ) -> Result<()> {
        f(self.sessions.entry(sid.to_string()).or_default());
        state::commit(sync_dir, self)
    }
}

/// The row-27 batch deletion seam — `SessionStore` plus the one operation
/// the reap verdict needs that per-record mutation cannot express:
/// removing entries wholesale. The whole pass's reap set is deleted in
/// ONE commit, the batching licence row 27 earns by having no execution
/// surface (RFC-0003 §9.2's one-record-wide crash window guards
/// *destructive execution* — file deletion, truncation; erasing a zombie
/// record is the entire action, so a crash mid-batch is merely "fewer
/// zombies reaped this round", and the survivors classify identically
/// next pass).
///
/// Lives in this module rather than `shared.rs` because it is reconcile's
/// private execution detail: nothing else may delete session records.
pub trait SessionReap: SessionStore {
    /// Delete the given sids' records in one commit; returns the sids
    /// actually removed. Implementations MUST re-validate each victim's
    /// reapable shape inside the same lock hold as the removal:
    /// `reapable_shape(r) = zombie_shape(r) || registered_reap_shape(r)
    /// || death_shape(r)` — a record that picked up real fields between
    /// the verdict and the commit (a concurrent journal drain landing a
    /// register or task intent, a mid-pass tombstone) is none of the
    /// three death shapes anymore, and deleting it would silently drop
    /// resurrected intent or user intent. `death_shape` is the file-
    /// absent Purge victim's shape: those victims share this batch
    /// commit because their file is already gone — nothing touches the
    /// execution surface, so the batching licence covers them exactly as
    /// it covers row 27 zombies and row 20 void expectations.
    ///
    /// Honest limit of the guard: a fresh *pull* intent does NOT trip
    /// it — `merge_pull_pending` only rewrites `pull_pending` itself, so
    /// the record still satisfies every conjunct and is deleted with the
    /// new intent inside. That loss is accepted, not overlooked: the
    /// shape requires B answering 404 within the same pass that traffic
    /// attests a live session, a contradiction inside RFC's single-A
    /// model (spec §3.2.2) — it can only arise from out-of-model writes
    /// (a second machine A′ sharing the store), which RFC-0002 §6.3's
    /// revival-channel note already classifies as needing a mechanism of
    /// their own.
    fn reap_commit(&mut self, sync_dir: &Path, sids: &[String]) -> Result<Vec<String>>;

    /// Delete ONE purge victim's record in one commit — the third step
    /// of Purge's file-first sequence (remove file → dir fsync → this).
    /// Returns `true` when the record was actually removed. The lock
    /// hold MUST re-validate `death_shape` (`pull` present, `deleted`
    /// absent, `task` absent): a mid-pass tombstone or task row is user
    /// intent that outranks the death verdict — the victim is spared
    /// (`false`) and re-classifies next round. A fresh `pullPending`
    /// does not spare: under B-confirmed absence that intent's object no
    /// longer exists, and traffic re-lands it through the resurrection
    /// channel by design.
    fn purge_commit(&mut self, sync_dir: &Path, sid: &str) -> Result<bool>;
}

/// The outcome of one file-first purge attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PurgeOutcome {
    /// File removed (or already absent) and the record committed away.
    Purged,
    /// The record's in-lock re-validation spared it — a mid-pass
    /// tombstone or task row is user intent outranking the death
    /// verdict. The file is already gone either way.
    Spared,
    /// The file itself refused to die: the record MUST NOT be deleted
    /// (that would orphan live bytes into the fork/orphan rows). The
    /// caller retries next round — reconcile skips the victim, the pull
    /// executor books a retry. Carries the IO error for the caller's log.
    FileError(String),
}

/// Row 18's file-first purge sequence, shared between the reconcile
/// pass and the pull executor's immediate-Purge arm
/// (RFC-0001-sync-protocol §12.2 — one sequence, never duplicated):
/// remove the file, fsync the directory, then commit the record away —
/// file first, record last, NEVER the reverse (record-first would
/// leave an unbound corpse file the fork/orphan rows re-judge —
/// divergent; file-first crash residue re-classifies to the same
/// verdict next round — convergent). A file absent or externally
/// deleted mid-sequence is ENOENT-tolerated. `purge_commit` re-validates
/// `death_shape` inside the commit lock: a mid-flight tombstone or task
/// row spares the victim.
pub fn purge_one_file_first<S: SessionReap>(
    store: &mut S,
    sync_dir: &Path,
    sid: &str,
    path: &Path,
) -> Result<PurgeOutcome> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Ok(PurgeOutcome::FileError(e.to_string())),
    }
    if let Some(dir) = path.parent() {
        let _ = fsync_dir(dir);
    }
    Ok(if store.purge_commit(sync_dir, sid)? {
        PurgeOutcome::Purged
    } else {
        PurgeOutcome::Spared
    })
}

/// The in-lock re-validation shared by `reap_commit` implementations:
/// any of the three death shapes licenses the deletion.
fn reapable_shape(r: &SessionRecord) -> bool {
    state_machine::zombie_shape(r)
        || state_machine::registered_reap_shape(r)
        || state_machine::death_shape(r)
}

/// Production seam: the batch delete goes through `Shared::commit_state` —
/// the HEAD commit funnel (one lock hold mutate + `state::commit`), the
/// same transaction discipline every other writer uses. The deletion is
/// atomic against all readers because it happens inside the funnel's
/// single mutation closure.
impl SessionReap for Arc<Shared> {
    fn reap_commit(&mut self, _sync_dir: &Path, sids: &[String]) -> Result<Vec<String>> {
        let mut removed = Vec::new();
        self.commit_state(|st| {
            for sid in sids {
                // Stale-snapshot guard, same discipline as the tombstone
                // and backfill arms: the verdict's snapshot predates this
                // lock acquisition, and traffic landing mid-pass is the
                // resurrection channel working as designed — never delete
                // a record that stopped being a death shape.
                if st.sessions.get(sid).is_some_and(reapable_shape) {
                    st.sessions.remove(sid);
                    removed.push(sid.clone());
                }
            }
        })?;
        // Every commit signals its sids (engine/mod.rs): a waiter parked
        // on a reaped zombie sees its `pullPending` debt disappear with
        // the record — waking it is exactly as true here as for any
        // mutation commit, and the watch cache costs nothing when nobody
        // listens.
        for sid in &removed {
            self.notify.signal(sid);
        }
        Ok(removed)
    }

    fn purge_commit(&mut self, _sync_dir: &Path, sid: &str) -> Result<bool> {
        let mut removed = false;
        self.commit_state(|st| {
            if st.sessions.get(sid).is_some_and(state_machine::death_shape) {
                st.sessions.remove(sid);
                removed = true;
            }
        })?;
        if removed {
            self.notify.signal(sid);
        }
        Ok(removed)
    }
}

/// Test seam: same logic against the bare table.
#[cfg(test)]
impl SessionReap for State {
    fn reap_commit(&mut self, sync_dir: &Path, sids: &[String]) -> Result<Vec<String>> {
        let mut removed = Vec::new();
        for sid in sids {
            if self.sessions.get(sid).is_some_and(reapable_shape) {
                self.sessions.remove(sid);
                removed.push(sid.clone());
            }
        }
        state::commit(sync_dir, self)?;
        Ok(removed)
    }

    fn purge_commit(&mut self, sync_dir: &Path, sid: &str) -> Result<bool> {
        let removed = if self.sessions.get(sid).is_some_and(state_machine::death_shape) {
            self.sessions.remove(sid);
            true
        } else {
            false
        };
        state::commit(sync_dir, self)?;
        Ok(removed)
    }
}

/// Work a verdict produced for the pool. Reconcile itself never talks to B
/// beyond the probe: pulls and publishes are queued here and executed by
/// the worker layer under its retry/budget rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Work {
    /// `task{validated}` — re-enter the publish executor (rows 3/6).
    Publish { sid: String },
    /// A pull the pool runs: `force_reset` sends the zero cursor so B's
    /// own `reset` verdict overwrites the local bytes (length-mismatch
    /// recovery, hydrate crash window, first-pull overwrite).
    Pull { sid: String, force_reset: bool },
}

/// What one pass changed — also the report tests assert on.
#[derive(Clone, Debug, Default)]
pub struct ReconcileReport {
    /// sids whose verdict suspended them this round (the caller maps them
    /// into its runtime suspension overlay — nothing is persisted).
    pub suspended: Vec<String>,
    /// sids previously suspended whose verdict is clean again.
    pub unsuspended: Vec<String>,
    /// Pool work queued by the pass.
    pub work: Vec<Work>,
    /// sids whose records were committed to `state.json` this pass.
    pub committed: Vec<String>,
    /// sids row 27/20 reaped this pass — records DELETED wholesale in one
    /// batch commit at pass end (not tombstoned, never resurrected as
    /// rows: traffic or a fresh register rebuilds the shape from
    /// scratch). Distinct from `committed`: nothing was mutated, the
    /// entries are gone.
    pub reaped: Vec<String>,
    /// sids Purge deleted this pass — file (when present) AND record
    /// gone, per-record file-first commits for file-present victims,
    /// the shared batch commit for file-absent ones.
    pub purged: Vec<String>,
    /// Non-fatal notes worth a log line (length-truncate, re-deleted files,
    /// suspensions).
    pub notes: Vec<String>,
    /// sid → `Verdict` for every session scanned — diagnostics only
    /// (`ensure_published` re-derives its own probe; nothing persisted).
    pub verdicts: Vec<(String, Verdict)>,
}

/// `deleted.fileId` for a tombstone commit or the `note-remote-delete`
/// read-in probe (§3.3): the content fingerprint of the file AT delete
/// time; `None` whenever content fingerprints cannot apply — file absent,
/// `materialized != full`, or the file is a generated stub shell (the
/// sentinel is not session content; recording it would seal a sid that is
/// meant to hydrate back).
pub fn tombstone_file_id(
    rec: Option<&SessionRecord>,
    file: &FileProbe,
) -> Option<String> {
    if !file.exists {
        return None;
    }
    if !rec.is_none_or(|r| r.materialization().is_full()) {
        return None;
    }
    if file.is_stub_shell {
        return None;
    }
    file.fingerprint.clone()
}

/// Probe one session file on disk — the FULL content probe: every byte
/// read, every content field filled. `file_rel` is the record's `task.file`
/// or `pull.file` mirror-relative path when present — the record binds the
/// landing spot (§3.3, "same-name ambiguity"); otherwise the `projects/**` first-hit
/// scan. Read errors NEVER degrade to `absent()` — an unreadable file
/// marked `unreadable` and the caller skips the sid this round, because
/// the absence edges it would fire are destructive (a transient EACCES
/// during a sweep could tombstone a live publish task).
///
/// `reconcile::run` does NOT ride this function: a pass's evidence needs
/// content only for the shapes its consumers demand, so it probes through
/// `stat_probe` + conditional content upgrade instead. This full probe
/// stays for the one-off consumers (wait re-derivation, transport, pool
/// read-ins) where the read pays for exactly one verdict.
pub fn probe_session_file(
    mirror: &Path,
    file_rel: Option<&str>,
    sid: &str,
) -> (FileProbe, Option<PathBuf>) {
    let path = file_rel
        .map(|r| mirror.join(r))
        .or_else(|| session_file(mirror, sid));
    match path {
        Some(p) if p.is_file() => match std::fs::read(&p) {
            Ok(bytes) => (FileProbe::from_bytes(&bytes), Some(p)),
            Err(_) => {
                let mut probe = FileProbe::absent();
                probe.exists = true;
                probe.unreadable = true;
                (probe, Some(p))
            }
        },
        _ => (FileProbe::absent(), path),
    }
}

/// The pass-local probe builder: resolve a candidate path WITHOUT reading
/// content. `exists`/`len` come from metadata (stat); the readability
/// check opens the file and drops the handle — it pays one syscall, not
/// the bytes, and it must happen here rather than inside the content
/// upgrade: a sid whose content never gets read would otherwise never
/// learn the file is unreadable, and the old full-read probe taught the
/// whole pass to skip it (every absence edge it would feed is
/// destructive). An open failure is `unreadable` exactly as a read
/// failure is.
fn stat_probe(path: Option<PathBuf>) -> (FileProbe, Option<PathBuf>) {
    match path {
        Some(p) => match std::fs::metadata(&p) {
            Ok(m) if m.is_file() => {
                if std::fs::File::open(&p).is_err() {
                    let mut probe = FileProbe::absent();
                    probe.exists = true;
                    probe.unreadable = true;
                    (probe, Some(p))
                } else {
                    let probe = FileProbe {
                        exists: true,
                        len: m.len(),
                        ..FileProbe::absent()
                    };
                    (probe, Some(p))
                }
            }
            _ => (FileProbe::absent(), Some(p)),
        },
        None => (FileProbe::absent(), None),
    }
}

/// §5.2's content-read prerequisites — `true` only for the three verdict
/// inputs that can actually consume content evidence. Steady passes
/// pay zero content reads for the 99% shape (pull ∧ full ∧ file): their
/// length predicate wants `len`, not bytes.
///
/// 1. **tombstone `fileId` comparison** (tombstone filter, row 0): only a
///    record tombstoned with a non-null `fileId` compares fingerprints —
///    a null `fileId` seals the sid unconditionally and reads nothing.
/// 2. **the fork judgment** (`file.forked_from`): row 22's predicate is
///    `file ∧ forkedFrom ∧ no pull/task/registered/publishedAt` — and it
///    does NOT exclude `pullPending`, `deleted` or `materialized`. That
///    negative conjunct set is therefore the exact prerequisite: any
///    record free of those four fields can hit row 22 on fork evidence
///    (a zombie with a dropped fork file classifies WritingHold, a
///    mismatched-instance tombstone likewise), so the bytes must be read
///    whenever they exist. Row 24's `no_record_fields` shapes are a
///    strict subset of the same conjunct — the union collapses into
///    row 22's condition alone.
/// 3. **rows 12/15 stub-shell recognition** (`file.is_stub_shell`): only
///    `materialized == stub` ever consults the shell marker.
///
/// `unreadable` probes are excluded up front: their content cannot be
/// taken, and the pass skips the sid before classify regardless.
fn needs_content(rec: Option<&SessionRecord>, probe: &FileProbe) -> bool {
    if !probe.exists || probe.unreadable {
        return false;
    }
    // 1. the tombstone fileId comparison.
    if rec
        .and_then(|r| r.deleted.as_ref())
        .is_some_and(|d| d.file_id.is_some())
    {
        return true;
    }
    // 3. rows 12/15's stub-shell recognition.
    if rec.is_some_and(|r| r.materialized == Some(state::Materialized::Stub)) {
        return true;
    }
    // 2. the fork judgment — exactly row 22's negative conjunct set;
    //    `rec` absent satisfies all of it (the empty-record defaults).
    //    One exclusion sharpens it: a SEALED tombstone (fileId null)
    //    hits the row-0 filter unconditionally — the table never runs,
    //    so even a fork-shaped file under it has no consumer. (A
    //    fileId-bound tombstone reads through arm 1 regardless.)
    match rec {
        None => true,
        Some(r) => {
            let sealed = r
                .deleted
                .as_ref()
                .is_some_and(|d| d.file_id.is_none());
            !sealed
                && r.pull.is_none()
                && r.task.is_none()
                && r.registered.is_none()
                && r.published_at.is_none()
        }
    }
}

/// Upgrade a stat probe with content evidence: read the file, fill the
/// content fields. `len` comes from the bytes read (not the earlier
/// stat): for content-consuming verdicts the probe must stay the same
/// coherent byte-view the old full-read probe produced. A mid-pass read
/// failure races the stat-phase readability check — the evidence cannot
/// be taken, so the probe goes `unreadable` and the sid is skipped, the
/// exact verdict the old upfront-read probe reached (stat `len` would be
/// a torn half-evidence, and absence edges fed by it are destructive).
fn read_content(probe: &mut FileProbe, path: &Path) {
    match std::fs::read(path) {
        Ok(bytes) => {
            let full = FileProbe::from_bytes(&bytes);
            probe.len = full.len;
            probe.fingerprint = full.fingerprint;
            probe.forked_from = full.forked_from;
            probe.is_stub_shell = full.is_stub_shell;
            probe.unreadable = false;
        }
        Err(_) => {
            probe.fingerprint = None;
            probe.forked_from = false;
            probe.is_stub_shell = false;
            probe.unreadable = true;
        }
    }
}

/// B presence evidence for one pass (RFC-0001-sync-protocol §12 /
/// RFC-0003-zonepaird §13.2): the bulk manifest snapshot replaces the
/// retired per-sid probe. `Snapshot(Some(set))` answers `Present` for
/// every sid in the set and `Absent` for every sid outside it — the
/// server-side scan's positive answer, so death verdicts may run on it.
/// `Snapshot(None)` answers `Unknown` for every sid: no evidence was
/// gathered this pass (endpoint missing, reply non-positive), and every
/// B-dependent row skips the round exactly as an unanswered probe used
/// to — no deletion verdict ever runs on a guess.
pub enum BEevidence<'a> {
    Snapshot(Option<&'a HashSet<String>>),
}

impl BEevidence<'_> {
    /// The per-sid answer the classification table consumes. `BProbe`
    /// stays the row-context type — only its SOURCE changed.
    pub fn answer(&self, sid: &str) -> BProbe {
        match self {
            Self::Snapshot(Some(set)) => {
                if set.contains(sid) {
                    BProbe::Present
                } else {
                    BProbe::Absent
                }
            }
            Self::Snapshot(None) => BProbe::Unknown,
        }
    }
}

/// First `<sid>.jsonl` hit anywhere under `projects/**` (arbitrary depth —
/// same search rule as the SDK's find). The scan itself is
/// `fs::scan_session_files`.
pub fn session_file(mirror: &Path, sid: &str) -> Option<PathBuf> {
    let mut hits = scan_session_files(mirror)
        .into_iter()
        .filter(|(s, _)| s == sid)
        .map(|(_, p)| p)
        .collect::<Vec<_>>();
    hits.sort();
    hits.into_iter().next()
}

/// The phase-one snapshot: one sid's cloned record, file evidence, and
/// the path it was taken at — everything classification consumes. The
/// record clone is deliberately the same `store.get` snapshot the old
/// serial pass classified: stale-snapshot guards inside the mutation
/// arms re-validate at commit time exactly as before.
struct Snapshot {
    rec: Option<SessionRecord>,
    probe: FileProbe,
    path: Option<PathBuf>,
}

/// Run one reconciliation pass, two phases (spec §5.1–§5.2; §5.3's
/// per-sid probe fan-out is retired with the sweep — RFC-0003 §13.2):
///
/// ```text
/// phase 1 (serial, cheap):  clone each record, resolve its file path
///                           through ONE mirror scan, stat the file,
///                           read content ONLY for the verdict inputs
///                           that consume it (§5.2).
/// phase 2 (serial):         per-sid classify + verdict execution.
///                           B presence comes from the bulk snapshot —
///                           O(1) per sid, no IO inside the pass.
/// ```
///
/// `store` supplies the record table and takes one commit per mutation —
/// no cross-session batching: the crash window must never widen beyond
/// the record being settled. The single licensed exception is row 27's
/// reap batch: pure record deletion with no execution surface, committed
/// once at pass end (RFC-0002 §6.3).
///
/// `evidence` answers "does B still hold this session" per sid; verdicts
/// that need it and get `BProbe::Unknown` skip the round (§6 preamble) —
/// this function never guesses. `previously_suspended` lets the
/// caller (the pool's runtime overlay) report which sids recovered.
///
/// `cleanup_only` is the daily-convergence mode (RFC-0002-a-state §11.2 /
/// RFC-0003-zonepaird §13.3): the pass executes ONLY the death rows
/// 11/18/20/27 (Purge/Reap) — publish/pull/task work, suspensions,
/// orphan registration, first-pull backfill, tombstone execution and
/// every other action is skipped wholesale. One cleanup-only specific:
/// a no-record local file whose sid is absent from the snapshot is
/// DELETED when it carries neither `forkedFrom` nor a task (a pending
/// fork file is kept). The mass-absent guard does not exist anymore —
/// the snapshot's positive criterion is the sole safety boundary, so
/// death verdicts run unarmed by design.
pub fn run<S: SessionReap>(
    mirror: &Path,
    sync_dir: &Path,
    store: &mut S,
    kind: PassKind,
    evidence: &BEevidence,
    previously_suspended: &dyn Fn(&str) -> bool,
    cleanup_only: bool,
) -> Result<ReconcileReport> {
    let mut report = ReconcileReport::default();
    // Row 27/20's batch set plus file-absent Purge victims: all three
    // shapes are pure record deletion (no execution surface — the file
    // is already gone), so they share ONE commit at pass end (the
    // batching licence: a crash mid-pass leaves survivors classifying
    // identically next round).
    let mut reap_sids: Vec<String> = Vec::new();
    let mut purge_batch_sids: Vec<String> = Vec::new();
    // The session set is mirror ∪ records: E7's appearance edge supplies
    // sids the record table has never seen; disappearance is covered by
    // records whose file is gone.
    //
    // §5.1 — the scan happens ONCE: `scan_session_files` already walks the
    // whole tree for the E7 union, and its first-hit-per-sid ordering is
    // byte-for-byte the resolution `session_file()` used to re-derive per
    // sid (a full tree scan each, O(M×F) across the pass). The map keeps
    // borrowed references: the scan vector outlives both phases.
    let scan = scan_session_files(mirror);
    let scan_map: HashMap<&str, &PathBuf> = scan
        .iter()
        .map(|(sid, p)| (sid.as_str(), p))
        .collect();
    let mut sids = store.sids();
    for (sid, _) in &scan {
        sids.insert(sid.clone());
    }

    // ── phase 1: serial snapshot collection ─────────────────────────
    let mut snapshots: BTreeMap<String, Snapshot> = BTreeMap::new();
    for sid in &sids {
        let rec = store.get(sid);
        let file_rel = rec
            .as_ref()
            .and_then(|r| r.task.as_ref().map(|t| t.file.as_str()))
            .or_else(|| {
                rec.as_ref()
                    .and_then(|r| r.pull.as_ref().map(|p| p.file.as_str()))
            });
        let path = file_rel
            .map(|r| mirror.join(r))
            .or_else(|| scan_map.get(sid.as_str()).map(|p| (*p).clone()));
        let (mut probe, path) = stat_probe(path);
        // §5.2's laziness: content only for its three consumers. The
        // unreadable case never upgrades — it cannot be read, and the
        // pass skips it downstream exactly as the old full-read probe's
        // failure did.
        if needs_content(rec.as_ref(), &probe) {
            if let Some(p) = path.as_ref() {
                read_content(&mut probe, p);
            }
        }
        snapshots.insert(
            sid.clone(),
            Snapshot {
                rec,
                probe,
                path,
            },
        );
    }

    // ── phase 3: serial classify + execution (verbatim pre-D4 logic) ─
    for (sid, snap) in snapshots {
        let Snapshot { rec, probe, path } = snap;
        if probe.unreadable {
            // Same discipline as `BProbe::Unknown`: this round cannot
            // classify an unreadable file — every absence edge it would
            // feed is destructive. Skip, never guess.
            report
                .notes
                .push(format!("{sid}: file unreadable — skipped this round"));
            continue;
        }
        // The bulk snapshot answers per sid in O(1): `Snapshot(None)`
        // yields `Unknown` everywhere and every B-dependent row skips
        // the round — the fail-closed direction, unchanged from the
        // probe era.
        let b = evidence.answer(&sid);
        let verdict = state_machine::classify(rec.as_ref(), &probe, b);
        report.verdicts.push((sid.clone(), verdict));

        // ── cleanup-only mode (RFC-0002-a-state §11.2) ──────────────
        // The daily pass is a DEATH pass: rows 11/18 (Purge) and 20/27
        // (Reap) execute below exactly as in a full pass; every other
        // action is skipped wholesale — no publish/pull/task work, no
        // orphan registration, no tombstone execution, no suspension
        // bookkeeping. Two shapes deserve explicit mention:
        //
        // - `task{validated}` + file (row 3) and every other task row
        //   never purge by row construction (rows 11/18 require `pull`,
        //   and `death_shape` re-validates `task` absent) — the RFC's
        //   "task+file is never purged on B-absent" is structural here,
        //   and skipping the action layer leaves the row untouched.
        // - row 24's no-record-fields file: the full pass registers it
        //   as an orphan; the cleanup pass instead DELETES the file when
        //   the sid is absent from the manifest and the file carries no
        //   `forkedFrom` (row 22's fork candidates — pending forks — are
        //   kept). A tombstoned record never reaches here: row 0
        //   suppresses it first and tombstones are kept by design.
        if cleanup_only {
            if verdict.row == 24 && probe.exists {
                if let Some(p) = path.as_ref() {
                    match std::fs::remove_file(p) {
                        Ok(()) => {
                            if let Some(dir) = p.parent() {
                                let _ = fsync_dir(dir);
                            }
                            report.purged.push(sid.clone());
                            report.notes.push(format!(
                                "{sid}: cleanup: deleted no-record file absent on B ({})",
                                p.display()
                            ));
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => report.notes.push(format!(
                            "{sid}: cleanup: no-record file removal failed: {e}"
                        )),
                    }
                }
            }
            if !matches!(verdict.action, Action::Purge | Action::Reap) {
                continue;
            }
        }

        match verdict.action {
            Action::Steady => {
                // Row 5's implementation obligation (RFC-0002 §6.1's own
                // text: reconcile "cleans the task row afterward"): a
                // `task{published}` shadow row with `pull` present is
                // deleted in one commit, everything else preserved.
                // Without this the row is a first-match terminal that
                // permanently shadows rows 11/18 — the death verdicts
                // would never reach a genuinely published session. The
                // `pull`-absent shape is NOT cleaned: publish commits
                // mint `pull`/`publishedAt`/phase in one transaction, so
                // that shape is field corruption by construction and
                // belongs to the row 9/25 family, not this arm.
                let cleanup_published_task = rec.as_ref().is_some_and(|r| {
                    r.pull.is_some()
                        && r.task.as_ref().is_some_and(|t| {
                            t.phase == state::Phase::Published
                        })
                });
                if cleanup_published_task {
                    store.mutate_commit(sync_dir, &sid, &mut |rec| {
                        // Stale-snapshot guard: re-verify both conjuncts
                        // inside the commit — a mid-pass tombstone or a
                        // task regression must not lose its row.
                        if rec.pull.is_some()
                            && rec.task.as_ref().is_some_and(|t| {
                                t.phase == state::Phase::Published
                            })
                        {
                            rec.task = None;
                        }
                    })?;
                    report.committed.push(sid.clone());
                }
                // Row 16's steady pull session additionally takes the §7.2
                // length predicate: `pull.cursor` byte count is the anchor.
                if let Some(pull) = rec.as_ref().and_then(|r| r.pull.clone()) {
                    if let (true, Ok(cur)) = (probe.exists, state::parse_cursor(&pull.cursor)) {
                        match state_machine::length_verdict(
                            kind.length_source(),
                            probe.len,
                            cur.offset,
                        ) {
                            LengthVerdict::Clean => {}
                            LengthVerdict::Truncate { to } => {
                                // Startup only: our own torn tail. Truncate,
                                // fsync the file, then resume incrementally.
                                if let Some(p) = path.as_ref() {
                                    let f =
                                        std::fs::OpenOptions::new().write(true).open(p)?;
                                    f.set_len(to)?;
                                    f.sync_all()?;
                                }
                                report.notes.push(format!(
                                    "{sid}: startup truncate to {to} (torn tail)"
                                ));
                                report.work.push(Work::Pull {
                                    sid: sid.clone(),
                                    force_reset: false,
                                });
                            }
                            LengthVerdict::Degraded => {
                                // Steady mismatch / startup short-read:
                                // local bytes cannot prove the prefix —
                                // the whole re-pull converges.
                                report.notes.push(format!(
                                    "{sid}: length mismatch → degraded → whole re-pull"
                                ));
                                report.work.push(Work::Pull {
                                    sid: sid.clone(),
                                    force_reset: true,
                                });
                                report.suspended.push(sid.clone());
                            }
                        }
                    }
                }
            }
            Action::Hold => {}
            Action::WritingHold { orphan } => {
                // Rows 2/19(B404)/22/24: the writing slot exists or must be
                // created. `orphan` marks the permanent-hold registration
                // (§4.2); an already-writing record is left alone.
                let needs_task = rec.as_ref().is_none_or(|r| r.task.is_none());
                if needs_task {
                    let file_rel = path
                        .as_ref()
                        .and_then(|p| p.strip_prefix(mirror).ok())
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_else(|| format!("projects/lab/{sid}.jsonl"));
                    let orphan_flag = orphan;
                    store.mutate_commit(sync_dir, &sid, &mut |rec| {
                        // Stale-snapshot guard: a tombstone may have
                        // committed between `store.get` and here (a
                        // concurrent drain). Never mint a task row on a
                        // buried record — the tombstone outranks this.
                        if rec.deleted.is_some() {
                            return;
                        }
                        let now = now_rfc3339();
                        rec.task = Some(Task {
                            file: file_rel.clone(),
                            phase: state::Phase::Writing,
                            first_seen: now.clone(),
                            enqueued_at: now,
                            last_error: if orphan_flag {
                                Some("orphan: no spawn evidence".into())
                            } else {
                                None
                            },
                        });
                    })?;
                    report.committed.push(sid.clone());
                }
            }
            Action::Publish => report.work.push(Work::Publish { sid: sid.clone() }),
            // The RFC table's `task ∧ pull` row (n=6) never fires under
            // first-match order — rows 1–5 already classify every `task`
            // shape, so it emits nothing. A published task row is
            // therefore a persistent terminal fact (`publishedAt`/`pull`
            // are authoritative, and `ensure_published` treats the row
            // as terminal), not the "pre-cleanup window" the RFC table's
            // `reconcile clears the task row` tail describes.
            Action::TerminateWithTombstone | Action::Tombstone => {
                // E7 disappearance / published-then-deleted: `fileId` is
                // None because the file is absent by definition here.
                // Already-tombstoned records take the residue-only arm —
                // a second bury must NEVER recompute `fileId` (the
                // instance binding) or `publishedAtDelete` (the folded
                // publish fact) from the cleared snapshot.
                store.mutate_commit(sync_dir, &sid, &mut |rec| {
                    if rec.deleted.is_some() {
                        rec.pull = None;
                        rec.pull_pending = None;
                        rec.task = None;
                        rec.published_at = None;
                        rec.registered = None;
                        rec.materialized = None;
                    } else {
                        rec.bury(now_rfc3339(), None);
                    }
                })?;
                report.committed.push(sid.clone());
            }
            Action::SuppressAndDelete => {
                // The file should be gone but exists: re-delete. The
                // tombstone commit happened at intent read-in — this pass
                // is the §9.2 backstop between commit and actual deletion.
                if let Some(p) = path.as_ref().filter(|_| probe.exists) {
                    match std::fs::remove_file(p) {
                        Ok(()) => {
                            if let Some(dir) = p.parent() {
                                let _ = fsync_dir(dir);
                            }
                            report.notes.push(format!(
                                "{sid}: re-deleted tombstoned file {}",
                                p.display()
                            ));
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => report
                            .notes
                            .push(format!("{sid}: tombstone re-delete failed: {e}")),
                    }
                }
            }
            Action::Suspend(reason) => {
                // Every suspend verdict is human-facing — the RFC rows
                // say so explicitly: 15 (stub∧non-shell) holds the suspect
                // file for review, 17 (pull∧no file∧full) is "never
                // rebuild someone else's delete as a loss", 18 (pull∧B404)
                // is "no automatic re-publish, no local delete".
                // Queueing a forced re-pull here would self-heal row 15's
                // crash/tamper evidence and silently undo the accepted
                // evict --drop crash-window misjudgment (row 17), exactly
                // what the suspend exists to prevent. Pull-path degraded
                // sessions (no persistent slot) are NOT this arm — their
                // convergence is the Steady arm's §7.2 length predicate
                // and the HydrateReset/FirstPull rows.
                report.suspended.push(sid.clone());
                report.notes.push(format!(
                    "{sid}: suspended ({reason:?}) row {}",
                    verdict.row
                ));
            }
            Action::HydrateReset | Action::FirstPull { .. } => {
                report.work.push(Work::Pull {
                    sid: sid.clone(),
                    force_reset: true,
                })
            }
            Action::BackfillRegistered => {
                let can_register = rec.as_ref().is_none_or(|r| {
                    r.registered.is_none() && r.pull.is_none() && r.deleted.is_none()
                });
                if can_register {
                    store.mutate_commit(sync_dir, &sid, &mut |rec| {
                        // Same stale-snapshot guard: never revive fields
                        // onto a record that was tombstoned mid-pass.
                        if rec.deleted.is_some() {
                            return;
                        }
                        rec.registered = Some(state::Registered {
                            kind: "b-owned".into(),
                            at: now_rfc3339(),
                        });
                    })?;
                    report.committed.push(sid.clone());
                }
            }
            Action::Reap => {
                // Rows 27/20: collect only — the deletions land in ONE
                // batch commit after the pass (see `reap_sids`). No
                // per-sid work of any kind: the record carries nothing
                // but the zombie intent or the void expectation, there
                // is no file to touch and nothing to re-queue —
                // re-queuing its pull would resurrect the shape the
                // verdict just condemned, which is exactly the
                // traffic-driven resurrection channel and must only
                // ever be driven by actual traffic.
                reap_sids.push(sid.clone());
            }
            Action::Purge => {
                // Rows 11/18: B confirmed death — file first, record
                // last, NEVER the reverse (record-first would leave an
                // unbound corpse file the fork/orphan rows re-judge —
                // divergent; file-first crash residue re-classifies to
                // this same verdict next pass — convergent). The batch
                // license splits on the pass snapshot's file evidence:
                // file-present victims pay the full per-record sequence
                // (crash window stays one record wide); file-absent
                // victims are pure record deletion and share the reap
                // batch. A file deleted externally mid-pass is covered
                // by remove_file's ENOENT tolerance — the snapshot's
                // staleness cannot widen the window.
                if probe.exists {
                    if let Some(p) = path.as_ref() {
                        match purge_one_file_first(store, sync_dir, &sid, p)? {
                            PurgeOutcome::Purged => report.purged.push(sid.clone()),
                            PurgeOutcome::Spared => {
                                // death_shape re-validation spared it: a
                                // mid-pass tombstone or task row outranks
                                // the death verdict. The file is already
                                // gone — organic rows re-judge the
                                // residue next pass.
                                report.notes.push(format!(
                                    "{sid}: purge: record spared by in-lock re-validation (mid-pass user intent)"
                                ));
                            }
                            PurgeOutcome::FileError(e) => {
                                // The file refused to die: deleting the
                                // record now would orphan live bytes into
                                // the fork/orphan rows. Skip the victim
                                // this round — it re-classifies next pass.
                                report.notes.push(format!(
                                    "{sid}: purge: file removal failed ({e}) — victim skipped this round"
                                ));
                                continue;
                            }
                        }
                    } else {
                        // File evidence says present but no path resolved
                        // — impossible in practice; treat as batch-shape.
                        purge_batch_sids.push(sid.clone());
                    }
                } else {
                    purge_batch_sids.push(sid.clone());
                }
            }
        }
        // `pullPending` presence is a pull task owed — report it so the
        // pool enqueues without journal involvement (the §9.1-7 replay
        // path, T-634). A sid the pass just condemned to death (Reap or
        // Purge) is excluded: its pending dies with the record.
        // `deleted` joins the guard as defense-in-depth: bury clears
        // the pending in the same transaction, so a tombstoned record
        // carrying one is production-unreachable — but with the state
        // scan gone this requeue is the pending's only revive channel,
        // and it must never resurrect work for the buried.
        if store
            .get(&sid)
            .is_some_and(|r| r.pull_pending.is_some() && r.deleted.is_none())
            && !report.suspended.contains(&sid)
            && !matches!(verdict.action, Action::Reap | Action::Purge)
        {
            report.work.push(Work::Pull {
                sid: sid.clone(),
                force_reset: false,
            });
        }
        if !report.suspended.contains(&sid) && previously_suspended(&sid) {
            report.unsuspended.push(sid.clone());
        }
    }
    // Batch commit: one transaction carries the whole pass's pure-record
    // deletions — row 27/20 reap victims AND file-absent purge victims,
    // which are the same execution-free shape (their file is already
    // gone). `reap_commit` re-validates each victim's death shape inside
    // the commit lock — a record that attracted real fields mid-pass
    // (traffic resurrection racing the pass, a mid-drain tombstone) is
    // spared rather than trusted away on a stale snapshot. Sids that
    // survive the re-check simply classify again next pass; they are
    // not errors.
    let batch: Vec<String> = reap_sids
        .iter()
        .chain(purge_batch_sids.iter())
        .cloned()
        .collect();
    if !batch.is_empty() {
        let removed = store.reap_commit(sync_dir, &batch)?;
        if !removed.is_empty() {
            // The count is the operationally meaningful number (a boot
            // pass on a zombie-infested mirror reaps thousands — joining
            // them into one line is noise, not evidence); per-sid detail
            // already lives in `report.verdicts`/`report.reaped`.
            report
                .notes
                .push(format!("reaped {} death-shape record(s)", removed.len()));
        }
        // Partition the report back along the collection sets: a sid is
        // `purged` only if this pass collected it as a file-absent purge
        // victim (row 20/27 victims are never in that set — the shapes
        // are mutually exclusive by predicate).
        let batch_set: std::collections::HashSet<&String> = purge_batch_sids.iter().collect();
        for sid in &removed {
            if batch_set.contains(sid) {
                report.purged.push(sid.clone());
            }
        }
        report.reaped = removed
            .iter()
            .filter(|sid| !batch_set.contains(*sid))
            .cloned()
            .collect();
    }
    Ok(report)
}

// ----------------------------------------------------------------- tests ---

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::persist::fs::testkit::{pull_rec, tmp};
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    fn setup(name: &str) -> (PathBuf, PathBuf) {
        let mirror = tmp("reconcile", name);
        let sync = state::ensure_sync_dir(&mirror).unwrap();
        (mirror, sync)
    }

    fn write_session(mirror: &Path, sid: &str, bytes: &[u8]) -> PathBuf {
        let dir = mirror.join("projects/lab");
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(format!("{sid}.jsonl"));
        std::fs::write(&p, bytes).unwrap();
        p
    }

    // `pull_rec` comes from `fs::testkit` — (sid, cursor) order.

    fn never_suspended(_: &str) -> bool {
        false
    }

    /// `Snapshot(None)` — no evidence: every B-dependent row sees Unknown.
    fn ev_none() -> BEevidence<'static> {
        BEevidence::Snapshot(None)
    }

    /// Evidence over a concrete presence set.
    fn ev(set: &HashSet<String>) -> BEevidence<'_> {
        BEevidence::Snapshot(Some(set))
    }

    /// Evidence over the empty presence set — every sid Absent.
    fn ev_emptyset() -> BEevidence<'static> {
        static EMPTY: std::sync::OnceLock<HashSet<String>> = std::sync::OnceLock::new();
        BEevidence::Snapshot(Some(EMPTY.get_or_init(HashSet::new)))
    }

    /// A presence set containing exactly the given sids.
    fn present_set(sids: &[&str]) -> HashSet<String> {
        sids.iter().map(|s| s.to_string()).collect()
    }

    // T-654/E7 appearance: a fork file with `forkedFrom` and no record gets
    // a task(writing) row committed — never published.
    #[test]
    fn t654_appeared_fork_registers_writing() {
        let (mirror, sync) = setup("t654a");
        write_session(&mirror, "s2", b"{\"forkedFrom\":{\"sessionId\":\"s1\"}}\n");
        let mut st = State::empty_v3();
        let report =
            run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
                .unwrap();
        let rec = &st.sessions["s2"];
        assert_eq!(rec.task.as_ref().unwrap().phase, state::Phase::Writing);
        assert!(!report.work.iter().any(|w| matches!(w, Work::Publish { .. })));
        assert!(report.committed.contains(&"s2".to_string()));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // T-654/E7 disappearance: task row whose file vanished → terminate +
    // tombstone in one commit.
    #[test]
    fn t654_disappeared_task_tombstones() {
        let (mirror, sync) = setup("t654b");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s2".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/s2.jsonl".into(),
                    phase: state::Phase::Validated,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        let report =
            run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
                .unwrap();
        let rec = &st.sessions["s2"];
        assert!(rec.deleted.is_some(), "task+no file → tombstone");
        assert!(rec.task.is_none() && rec.published_at.is_none());
        assert_eq!(rec.deleted.as_ref().unwrap().file_id, None);
        assert!(report.suspended.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // T-635 rule order: tombstone committed, file still present → the
    // pass re-deletes it instead of judging "B lost it".
    #[test]
    fn t635_tombstone_filter_runs_first_and_redeletes() {
        let (mirror, sync) = setup("t635");
        let bytes = b"{\"x\":1}\n";
        let file = write_session(&mirror, "s7", bytes);
        let mut st = State::empty_v3();
        let mut rec = pull_rec("s7", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        rec.bury("t", Some(state::file_id_of(bytes)));
        st.sessions.insert("s7".into(), rec);
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        assert!(!file.exists(), "re-delete is the reconcile backstop");
        assert!(
            report.notes.iter().any(|n| n.contains("re-deleted")),
            "notes: {:?}",
            report.notes
        );
        // The suspended set must NOT contain s7: tombstone hit, not B-loss.
        assert!(!report.suspended.contains(&"s7".to_string()));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // T-634 in-flight recovery surface: `task{validated}` re-enters the
    // worker; `pullPending` re-enqueues as pull work; `writing` holds.
    #[test]
    fn t634_inflight_recovery_requeues() {
        let (mirror, sync) = setup("t634");
        write_session(&mirror, "pub", b"{\"forkedFrom\":{\"sessionId\":\"x\"}}\n");
        write_session(&mirror, "w", b"{\"forkedFrom\":{\"sessionId\":\"x\"}}\n");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "pub".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/pub.jsonl".into(),
                    phase: state::Phase::Validated,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        st.sessions.insert(
            "pp".into(),
            SessionRecord {
                pull_pending: Some(state::PullPending {
                    target: "latest".into(),
                    enqueued_at: "t".into(),
                    record: None,
                }),
                ..Default::default()
            },
        );
        st.sessions.insert(
            "w".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/w.jsonl".into(),
                    phase: state::Phase::Writing,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        let report =
            run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
                .unwrap();
        assert!(report.work.contains(&Work::Publish { sid: "pub".into() }));
        assert!(report.work.contains(&Work::Pull {
            sid: "pp".into(),
            force_reset: false
        }));
        // writing: still holds — no publish work for it.
        assert!(!report
            .work
            .iter()
            .any(|w| matches!(w, Work::Publish { sid } if sid == "w")));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // §7.2 partition inside the pass: startup `len > bytes` truncates to
    // the cursor and enqueues a normal pull; steady any-mismatch queues a
    // forced whole re-pull and suspends.
    #[test]
    fn length_predicate_partitions_by_pass_kind() {
        let (mirror, sync) = setup("lenpart");
        // Cursor covers 7 bytes; file has 12 — startup truncates.
        let file = write_session(&mirror, "s1", b"{'a':1}\nEXTR");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s1".into(),
            pull_rec("s1", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Startup,
            &ev_none(),
            &never_suspended, false,
        )
        .unwrap();
        assert_eq!(
            std::fs::metadata(&file).unwrap().len(),
            7,
            "truncated to cursor bytes"
        );
        assert!(report.work.contains(&Work::Pull {
            sid: "s1".into(),
            force_reset: false
        }));
        assert!(report.suspended.is_empty());

        // Same shape at steady state → degrade + forced re-pull. The
        // startup pass truncated the file on disk — regrow it so the
        // steady pass sees the same 12-vs-7 mismatch.
        write_session(&mirror, "s1", b"{'a':1}\nEXTR");
        let mut st2 = State::empty_v3();
        st2.sessions.insert(
            "s1".into(),
            pull_rec("s1", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let report = run(
            &mirror,
            &sync,
            &mut st2,
            PassKind::Steady,
            &ev_none(),
            &never_suspended, false,
        )
        .unwrap();
        assert!(report.suspended.contains(&"s1".to_string()));
        assert!(report.work.contains(&Work::Pull {
            sid: "s1".into(),
            force_reset: true
        }));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Suspend verdicts never queue healing pulls: row 15 (stub ∧
    // non-shell) and row 17 (pull ∧ no file ∧ full, B still holding) are
    // human-facing evidence holds — no rebuild, no re-push, no local
    // delete. (Rows 11/18 no longer suspend at all: B-confirmed absence
    // is a death verdict now, covered by the purge tests.)
    #[test]
    fn suspend_verdicts_never_queue_healing_pulls() {
        let (mirror, sync) = setup("susp-norepull");
        let file = write_session(&mirror, "s9", b"{\"a\":1}\n");
        // Row 15 evidence shape: stub record + non-shell file.
        write_session(&mirror, "s15", b"{\"real\":1}\n");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s9".into(),
            // Cursor covers exactly the 8 bytes on disk — clean length
            // match, or the §7.2 predicate would degrade the control.
            pull_rec("s9", "zpc1.8.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        st.sessions.insert(
            "s15".into(),
            SessionRecord {
                materialized: Some(state::Materialized::Stub),
                ..pull_rec("s15", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            },
        );
        st.sessions.insert(
            "s17".into(),
            pull_rec("s17", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        // B answers PRESENT: the two human-facing suspensions are "local
        // loss while B still holds" (row 17) and "tampered/corrupt shell"
        // (row 15). s9 (pull ∧ file ∧ full ∧ Present) is steady row 16 —
        // the control.
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev(&present_set(&["s9", "s15", "s17"])),
            &never_suspended, false,
        )
        .unwrap();
        for sid in ["s15", "s17"] {
            assert!(report.suspended.contains(&sid.to_string()), "{sid} suspended");
            assert!(
                !report.work.iter().any(|w| matches!(w, Work::Pull { sid: s, .. } if s == sid)),
                "{sid} must not get a healing pull — suspend evidence is held"
            );
        }
        assert!(!report.suspended.contains(&"s9".to_string()), "s9 is steady row 16");
        assert!(file.exists(), "reconcile never deletes on a local-loss suspend");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Orphans: hand-dropped non-fork file with B 404 → task(writing) +
    // permanent hold (§4.2); registered ∧ file ∧ B 404 → same orphan row.
    #[test]
    fn orphan_rows_register_writing_permanent_hold() {
        let (mirror, sync) = setup("orph");
        write_session(&mirror, "orph", b"{\"a\":1}\n");
        write_session(&mirror, "regd", b"{\"a\":1}\n");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "regd".into(),
            SessionRecord {
                registered: Some(state::Registered {
                    kind: "b-owned".into(),
                    at: "t".into(),
                }),
                ..Default::default()
            },
        );
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        for sid in ["orph", "regd"] {
            let t = st.sessions[sid].task.as_ref().unwrap();
            assert_eq!(t.phase, state::Phase::Writing, "{sid}");
            assert_eq!(
                t.last_error.as_deref(),
                Some("orphan: no spawn evidence"),
                "{sid}"
            );
        }
        assert!(report.committed.contains(&"orph".to_string()));
        assert!(report.committed.contains(&"regd".to_string()));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // No record + B has the session → backfill `registered` (row 23): the
    // sid universe is mirror ∪ records, so this needs a record-less sid —
    // plant a pullPending-only record? No: pullPending IS a record field,
    // row 23 requires `no record`. A sid reachable only via journal read-in
    // is covered; here drive it through a scan-hit sid whose record is
    // truly absent... row 23's `rec.is_none()` needs the sid in the union
    // from state — an all-empty record (present key, no fields) is
    // `rec.is_some` not None, so the honest driver is a state entry? No —
    // row 23 says `no record`: the sid comes from the MIRROR scan? It has
    // no file then.
    // The reachable construction: sid in records with only pullPending →
    // that's `no_record_fields()==false`. Row 23 is for sids discovered
    // through B-side state the local table lacks — via scan: impossible
    // (scan needs a file). Direct `store.get` returning None happens when
    // the sid enters the union via... it can't with this union. Row 23's
    // trigger is `rec.is_none()` inside an iterated sid — only reachable
    // if the store yields the sid without a record: our SessionStore
    // always yields a record for its keys, but scan adds sids WITHOUT
    // records — which then have a file (scan found it) → row 22/24, not
    // 23. Row 23 is still exercised in classify's unit tests; here cover
    // BackfillRegistered via a store double below instead.
    #[test]
    fn backfill_registered_via_store_double() {
        struct FakeStore(std::collections::BTreeSet<String>);
        impl SessionStore for FakeStore {
            fn sids(&self) -> std::collections::BTreeSet<String> {
                self.0.clone()
            }
            fn get(&self, _: &str) -> Option<SessionRecord> {
                None
            }
            fn mutate_commit(
                &mut self,
                _: &Path,
                _: &str,
                _: &mut dyn FnMut(&mut SessionRecord),
            ) -> Result<()> {
                Ok(())
            }
        }
        impl SessionReap for FakeStore {
            fn reap_commit(&mut self, _: &Path, _: &[String]) -> Result<Vec<String>> {
                Ok(Vec::new())
            }
            fn purge_commit(&mut self, _: &Path, _: &str) -> Result<bool> {
                Ok(false)
            }
        }
        let (mirror, sync) = setup("backfill");
        let mut store = FakeStore(["bonly".to_string()].into_iter().collect());
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &ev(&present_set(&["bonly"])),
            &never_suspended, false,
        )
        .unwrap();
        assert!(report
            .verdicts
            .iter()
            .any(|(s, v)| s == "bonly" && v.row == 23));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // published ∧ file gone ∧ full → tombstone {publishedAtDelete:true}.
    #[test]
    fn published_deleted_lands_tombstone() {
        let (mirror, sync) = setup("pubdel");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s1".into(),
            SessionRecord {
                pull: Some(state::Pull {
                    cursor: "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                    file: "projects/lab/s1.jsonl".into(),
                }),
                published_at: Some("t".into()),
                ..Default::default()
            },
        );
        run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
            .unwrap();
        let d = st.sessions["s1"].deleted.as_ref().unwrap();
        assert!(d.published_at_delete);
        assert_eq!(d.file_id, None);
        assert!(st.sessions["s1"].pull.is_none());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // R2-I3: a file that exists but cannot be read is `unreadable`, not
    // absent — the pass SKIPS the sid instead of letting absence edges
    // (tombstone / terminate / suspend) fire on a transient IO failure.
    #[test]
    fn unreadable_file_skips_the_sid() {
        let (mirror, sync) = setup("unreadable");
        let file = write_session(&mirror, "s1", b"{\"a\":1}\n");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).unwrap();
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s1".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/s1.jsonl".into(),
                    phase: state::Phase::Validated,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        let (probe, _) = probe_session_file(&mirror, Some("projects/lab/s1.jsonl"), "s1");
        let report = run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
            .unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        if probe.unreadable {
            // The destructive check: no tombstone, no task change.
            assert!(st.sessions["s1"].deleted.is_none(), "unreadable must not tombstone");
            assert!(st.sessions["s1"].task.is_some());
            assert!(report.notes.iter().any(|n| n.contains("unreadable")));
        } else {
            // Environment could not produce an unreadable file (e.g.
            // running as root) — the probe must still answer the old way.
            assert!(probe.exists);
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // `materialized` exemption (§6): pull ∧ unloaded ∧ no file is the
    // normal pruned state — steady, no suspension, no tombstone.
    #[test]
    fn pruned_unloaded_is_steady() {
        let (mirror, sync) = setup("pruned");
        let mut st = State::empty_v3();
        let mut rec = pull_rec("s5", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        rec.materialized = Some(state::Materialized::Unloaded);
        st.sessions.insert("s5".into(), rec);
        let report =
            run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
                .unwrap();
        assert!(report.suspended.is_empty());
        assert!(report.work.is_empty());
        assert!(st.sessions["s5"].deleted.is_none());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // `tombstone_file_id`: absent/stub/unloaded → None; present+full+real
    // content → the fingerprint; sentinel shell → None even under full.
    #[test]
    fn tombstone_file_id_binds_instance_or_null() {
        let (mirror, _sync) = setup("fid");
        let bytes = b"{\"a\":1}\n";
        write_session(&mirror, "s", bytes);
        let probe = FileProbe::from_bytes(bytes);
        let full = pull_rec("s", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(
            tombstone_file_id(Some(&full), &probe).as_deref(),
            Some(state::file_id_of(bytes).as_str())
        );
        // File absent → None (sealed).
        assert_eq!(
            tombstone_file_id(Some(&full), &FileProbe::absent()),
            None
        );
        // Unloaded record → None even though a file exists.
        let mut u = full.clone();
        u.materialized = Some(state::Materialized::Unloaded);
        assert_eq!(tombstone_file_id(Some(&u), &probe), None);
        // Stub shell under a full record → still None (sentinel ≠ content).
        let shell = FileProbe::from_bytes(b"{\"type\":\"zonepair-stub\"}\n");
        assert_eq!(tombstone_file_id(Some(&full), &shell), None);
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- row 27: the zombie reap execution seam ---------------------------

    fn zombie_rec() -> SessionRecord {
        SessionRecord {
            pull_pending: Some(state::PullPending {
                target: "latest".into(),
                enqueued_at: "t".into(),
                record: None,
            }),
            ..Default::default()
        }
    }



    /// A `SessionStore`/`SessionReap` double counting physical commits —
    /// the batch-licence assertion's measuring instrument.
    struct CountingStore {
        state: State,
        commits: usize,
    }

    impl CountingStore {
        fn new(state: State) -> Self {
            Self { state, commits: 0 }
        }
    }

    impl SessionStore for CountingStore {
        fn sids(&self) -> std::collections::BTreeSet<String> {
            self.state.sessions.keys().cloned().collect()
        }
        fn get(&self, sid: &str) -> Option<SessionRecord> {
            self.state.sessions.get(sid).cloned()
        }
        fn mutate_commit(
            &mut self,
            _: &Path,
            sid: &str,
            f: &mut dyn FnMut(&mut SessionRecord),
        ) -> Result<()> {
            f(self.state.sessions.entry(sid.to_string()).or_default());
            self.commits += 1;
            Ok(())
        }
    }

    impl SessionReap for CountingStore {
        fn reap_commit(&mut self, _: &Path, sids: &[String]) -> Result<Vec<String>> {
            let mut removed = Vec::new();
            for sid in sids {
                if self.state.sessions.get(sid).is_some_and(reapable_shape) {
                    self.state.sessions.remove(sid);
                    removed.push(sid.clone());
                }
            }
            self.commits += 1;
            Ok(removed)
        }

        fn purge_commit(&mut self, _: &Path, sid: &str) -> Result<bool> {
            let removed = if self.state.sessions.get(sid).is_some_and(state_machine::death_shape) {
                self.state.sessions.remove(sid);
                true
            } else {
                false
            };
            self.commits += 1;
            Ok(removed)
        }
    }

    // B-Absent + pullPending-only zombies: every one of them is deleted,
    // and the whole pass pays exactly ONE commit — the batching licence
    // is real, not one fsync per zombie.
    #[test]
    fn reap_deletes_zombies_in_one_batch_commit() {
        let (mirror, sync) = setup("reapbatch");
        let mut st = State::empty_v3();
        for n in 1..=5 {
            st.sessions.insert(format!("z{n}"), zombie_rec());
        }
        // A control: a real pull session sharing the pass — it must not
        // be touched (and contributes no commit of its own). It answers
        // Present, so its verdict is steady/suspend, never a death row.
        st.sessions.insert(
            "real".into(),
            pull_rec("real", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let mut store = CountingStore::new(st);
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &ev(&present_set(&["real"])),
            &never_suspended, false,
        )
        .unwrap();
        for n in 1..=5 {
            let sid = format!("z{n}");
            assert!(
                !store.state.sessions.contains_key(&sid),
                "{sid} must be deleted, not tombstoned"
            );
            assert!(report.reaped.contains(&sid), "{sid} in report.reaped");
        }
        assert_eq!(
            store.commits, 1,
            "five zombies, one batch commit — not five"
        );
        assert!(store.state.sessions.contains_key("real"));
        assert!(!report.reaped.contains(&"real".to_string()));
        // Reaped sids owe no work of any kind: re-queuing their pull
        // would resurrect the zombie the verdict just condemned.
        for n in 1..=5 {
            let sid = format!("z{n}");
            assert!(
                !report.work.iter().any(
                    |w| matches!(w, Work::Pull { sid: s, .. } | Work::Publish { sid: s } if s == &sid)
                ),
                "{sid} must not be re-queued"
            );
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Row 27's hard boundary vs row 20's verdict: `registered` +
    // pullPending is NEVER reapable AS A ZOMBIE (row 27's predicate
    // demands `registered` absent) — but row 20 reaps the shape in its
    // own right: under B-confirmed absence the registered expectation is
    // void, pending or not. The batch-commit licence covers it: the
    // shape carries no file by predicate.
    #[test]
    fn registered_pending_reaps_via_row20_never_row27() {
        let (mirror, sync) = setup("reapbound");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "legit".into(),
            SessionRecord {
                registered: Some(state::Registered {
                    kind: "b-owned".into(),
                    at: "t".into(),
                }),
                ..zombie_rec()
            },
        );
        let mut store = CountingStore::new(st);
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        assert!(!store.state.sessions.contains_key("legit"));
        assert_eq!(store.commits, 1, "row-20 victims share the one batch commit");
        assert!(report.reaped.contains(&"legit".to_string()));
        let v = report
            .verdicts
            .iter()
            .find(|(s, _)| s == "legit")
            .map(|(_, v)| *v)
            .unwrap();
        assert_eq!((v.row, v.action), (20, Action::Reap));
        // The pending dies with the record: no requeue resurrection.
        assert!(
            !report.work.iter().any(|w| matches!(w, Work::Pull { sid, .. } if sid == "legit")),
            "a reaped victim owes no work"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // BProbe::Unknown never reaps: the zombie survives unanswered rounds
    // indefinitely, and its pending keeps re-queuing — reap is only ever
    // the consequence of B positively answering 404.
    #[test]
    fn unknown_probe_skips_reap_round() {
        let (mirror, sync) = setup("reapunk");
        let mut st = State::empty_v3();
        st.sessions.insert("z".into(), zombie_rec());
        let mut store = CountingStore::new(st);
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &ev_none(),
            &never_suspended, false,
        )
        .unwrap();
        assert!(store.state.sessions.contains_key("z"));
        assert!(report.reaped.is_empty());
        assert_eq!(store.commits, 0, "no verdict, no commit");
        assert!(report.work.contains(&Work::Pull {
            sid: "z".into(),
            force_reset: false
        }));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The mid-pass resurrection guard: a record that picked up a task
    // row between verdict and batch commit is none of the three death
    // shapes anymore — `reap_commit`'s in-lock re-validation must spare
    // it. Drives the State seam directly (the race itself cannot be
    // scripted into one synchronous pass). (A register intent landing
    // mid-pass does NOT spare the zombie shape anymore: `registered` +
    // pullPending is row 20's reapable shape — the void expectation is
    // exactly what the batch now covers.)
    #[test]
    fn reap_commit_spares_resurrected_records() {
        let (mirror, sync) = setup("reapguard");
        let mut st = State::empty_v3();
        st.sessions.insert("z".into(), zombie_rec());
        // "Traffic lands mid-pass": a task row fills the slot — the
        // record is no longer any death shape.
        st.sessions.get_mut("z").unwrap().task = Some(Task {
            file: "projects/lab/z.jsonl".into(),
            phase: state::Phase::Writing,
            first_seen: "t".into(),
            enqueued_at: "t".into(),
            last_error: None,
        });
        let removed = st.reap_commit(&sync, &["z".to_string()]).unwrap();
        assert!(removed.is_empty(), "resurrected record must be spared");
        assert!(st.sessions.contains_key("z"));
        // …while a still-zombie victim in the same batch dies normally.
        st.sessions.insert("z2".into(), zombie_rec());
        let removed = st
            .reap_commit(&sync, &["z".to_string(), "z2".to_string()])
            .unwrap();
        assert_eq!(removed, vec!["z2".to_string()]);
        assert!(st.sessions.contains_key("z"));
        assert!(!st.sessions.contains_key("z2"));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // `sync --wait`'s debt judgment across the reap boundary: the zombie
    // blocks settle while it lives (its `pullPending` is in debt), and
    // the reaped sid is simply absent — nothing counts it anymore. This
    // is the RFC amendment's explicit wait note made executable.
    #[test]
    fn reaped_sid_counts_as_no_debt_for_sync_wait() {
        let mut st = State::empty_v3();
        st.sessions.insert("z".into(), zombie_rec());
        assert!(
            !crate::sync::state_machine::sync_settled(&st, true),
            "a living zombie's pullPending is in debt"
        );
        let (mirror, sync) = setup("reapwait");
        st.reap_commit(&sync, &["z".to_string()]).unwrap();
        assert!(
            crate::sync::state_machine::sync_settled(&st, true),
            "after reap the sid is gone — structurally no debt"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- resurrection channels (spec §3.2's honest semantics, end to end) --

    // Channel 1 — traffic resurrection: a reaped sid whose session sees
    // traffic again rebuilds through the ordinary pull path, back to
    // exactly the pre-reap shape and beyond. Drive: reap the zombie through
    // a REAL pass on the production store (`Arc<Shared>` — exercises the
    // funnel implementation, not just the test seam), feed a fresh pull
    // intent through the journal read-in, then run the pull executor
    // against a scripted B: the file lands and `pull` is built.
    #[tokio::test]
    async fn traffic_resurrection_rebuilds_after_reap() {
        use crate::sync::engine::pool::TaskOutcome;
        use crate::sync::engine::testkit::{
            ctx_with, finish_server, http_json, http_octets, serve_script,
            setup as shared_setup, Scripted,
        };
        use crate::sync::persist::journal::{self, Intent};
        use serde_json::json;

        // B answers the zero-cursor first pull with a `reset` carrying
        // one line (8 bytes — the cursor attests exactly that), then
        // `unchanged` — which must arrive as JSON: octet-stream cannot
        // carry a body-free verdict (RFC-0001 §6.2).
        let cursor1 = "zpc1.8.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let script = vec![
            vec![Scripted::Reply(http_octets("reset", cursor1, b"{\"a\":1}\n"))],
            vec![Scripted::Reply(http_json(
                200,
                &json!({"ok": true, "state": "unchanged", "nextCursor": cursor1}).to_string(),
            ))],
        ];
        let (base, seen, server) = serve_script(script).await;
        let (mirror, shared) = shared_setup("reap-traffic");
        let sid = "zs";

        // Seed the zombie directly, then prove the production reap seam
        // (Arc<Shared> → commit_state funnel) deletes it.
        shared
            .commit_state(|st| {
                st.sessions.insert(sid.into(), zombie_rec());
            })
            .unwrap();
        let mut store = shared.clone();
        let report = run(
            &shared.mirror,
            &shared.sync_dir,
            &mut store,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        assert_eq!(report.reaped, vec![sid.to_string()]);
        assert!(shared.with_state(|st| !st.sessions.contains_key(sid)));

        // Traffic: a new pull intent arrives and is consumed through the
        // real journal path — the record resurrects as the exact
        // pre-reap shape (pullPending-only).
        journal::append(
            &shared.journal_dir,
            &Intent::Pull {
                sid: sid.into(),
                target: "latest".into(),
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        let mut st = State::empty_v3();
        let consumed = journal::consume_ordered(
            &shared.journal_dir,
            &shared.sync_dir,
            &mut st,
            |_: &State, _| None,
        )
        .unwrap();
        assert_eq!(consumed.len(), 1);
        assert!(st.sessions[sid].pull_pending.is_some());
        assert!(st.sessions[sid].pull.is_none());
        // Land the consumed table into Shared the way the pool's drain
        // does, then let the executor run.
        shared
            .commit_state(|dst| {
                dst.sessions.insert(sid.into(), st.sessions[sid].clone());
            })
            .unwrap();

        let ctx = ctx_with(&base, &shared);
        let outcome = crate::sync::engine::pull::run_pull(&ctx, sid, false).await;
        assert!(
            matches!(outcome, TaskOutcome::Done),
            "resurrected pull must run to done: {outcome:?}"
        );
        shared.with_state(|st| {
            let rec = &st.sessions[sid];
            assert!(rec.pull.is_some(), "pull evidence rebuilt from zero cursor");
            assert!(rec.pull_pending.is_none(), "latest satisfied by unchanged");
        });
        assert!(
            mirror.join("projects/lab/zs.jsonl").is_file(),
            "the file is pulled to disk — strictly stronger than the zombie shape"
        );
        finish_server(server, &seen).await;
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Channel 2 — register resurrection: a `--session-id` reusing the
    // reaped sid lands `registered` (the apply fills blank slots, needing
    // no prior fields), and the next pass hits row 21 — RFC's first-pull
    // path takes over exactly as if the reap never happened.
    #[test]
    fn register_resurrection_hits_first_pull_row21() {
        use crate::sync::engine::testkit::setup as shared_setup;
        use crate::sync::persist::journal::{self, Intent};

        let (mirror, shared) = shared_setup("reap-reg");
        let sid = "zr";
        shared
            .commit_state(|st| {
                st.sessions.insert(sid.into(), zombie_rec());
            })
            .unwrap();
        let mut store = shared.clone();
        let report = run(
            &shared.mirror,
            &shared.sync_dir,
            &mut store,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        assert_eq!(report.reaped, vec![sid.to_string()]);

        journal::append(
            &shared.journal_dir,
            &Intent::Register {
                sid: sid.into(),
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        let mut st = State::empty_v3();
        journal::consume_ordered(&shared.journal_dir, &shared.sync_dir, &mut st, |_: &State, _| None)
            .unwrap();
        assert!(
            st.sessions[sid].registered.is_some(),
            "register fills the blank record — no pullPending needed"
        );
        shared
            .commit_state(|dst| {
                dst.sessions.insert(sid.into(), st.sessions[sid].clone());
            })
            .unwrap();

        // B now has data: row 21 fires — FirstPull work, strictly the
        // RFC first-pull channel.
        let mut store = shared.clone();
        let report = run(
            &shared.mirror,
            &shared.sync_dir,
            &mut store,
            PassKind::Steady,
            &ev(&present_set(&["zr"])),
            &never_suspended, false,
        )
        .unwrap();
        assert!(report
            .verdicts
            .iter()
            .any(|(s, v)| s == sid && v.row == 21));
        assert!(report.work.contains(&Work::Pull {
            sid: sid.into(),
            force_reset: true
        }));
        assert!(report.reaped.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The dead-shape pin (spec §3.2.2's honest declaration, made
    // executable): after reap, B flipping to Present WITHOUT any traffic
    // does NOT resurrect anything locally — the sid enters neither the
    // scan set nor the record table, so row 23's backfill cannot fire
    // for it. A-side has no B-enumeration channel; that is the declared
    // semantic, and this test exists to stop anyone from believing an
    // automatic discovery path exists.
    #[test]
    fn dead_shape_has_no_automatic_recovery() {
        let (mirror, sync) = setup("reap-dead");
        let mut st = State::empty_v3();
        st.sessions.insert("zd".into(), zombie_rec());
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        assert_eq!(report.reaped, vec!["zd".to_string()]);

        // B now produces the session out-of-band; no traffic passes
        // through A. Run the pass with B Present:
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev(&present_set(&["zd"])),
            &never_suspended, false,
        )
        .unwrap();
        assert!(
            !st.sessions.contains_key("zd"),
            "no record resurrects — A never learns the sid exists"
        );
        assert!(
            !report.verdicts.iter().any(|(s, _)| s == "zd"),
            "the sid is not even scanned — row 23 cannot reach it"
        );
        assert!(report.work.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- §5.1 scan once: the shared-scan resolution ------------------------

    // Two unbound sids (no record binding their path) both resolve their
    // files through the pass's single scan — before §5.1 each one paid a
    // full tree walk of its own. The scan carries no counting seam (and
    // adding one to production code for a test would invert the seam
    // discipline), so the pin is behavioral: the scan's first-hit ordering
    // IS the resolution — both sids classify on their own files and the
    // committed task rows carry exactly the scan-resolved paths.
    #[test]
    fn unbound_sids_resolve_through_the_shared_scan() {
        let (mirror, sync) = setup("scanonce");
        write_session(&mirror, "ua", b"{\"a\":1}\n");
        write_session(&mirror, "ub", b"{\"forkedFrom\":{\"sessionId\":\"x\"}}\n");
        let mut st = State::empty_v3();
        // The probe closure is incidental here — a probe count is not the
        // scan's cost; the point of the test is resolution correctness.
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        // Both scan-discovered sids classified — ua is a non-fork orphan
        // (row 24), ub a fork candidate (row 22). Both needed the scan to
        // locate their files; neither had a record binding.
        let row_of = |sid: &str| {
            report
                .verdicts
                .iter()
                .find(|(s, _)| s == sid)
                .map(|(_, v)| v.row)
        };
        assert_eq!(row_of("ua"), Some(24), "non-fork scan hit → orphan row");
        assert_eq!(row_of("ub"), Some(22), "fork scan hit → row 22");
        // And the task rows the verdicts committed carry the scan-resolved
        // paths — proof the resolution landed on the right files.
        assert_eq!(
            st.sessions["ua"].task.as_ref().unwrap().file,
            "projects/lab/ua.jsonl"
        );
        assert_eq!(
            st.sessions["ub"].task.as_ref().unwrap().file,
            "projects/lab/ub.jsonl"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- §5.2 lazy content: the needs-content predicate, table-driven ------

    #[test]
    fn needs_content_table_driven() {
        // Helpers: a probe for an existing file vs an absent one.
        let exists = || {
            let mut p = FileProbe::absent();
            p.exists = true;
            p.len = 10;
            p
        };
        let absent = FileProbe::absent();
        let pull_only = || pull_rec("s", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

        // No file: nothing is ever read.
        assert!(!needs_content(None, &absent));
        // The steady 99% shape — pull ∧ full ∧ file: NO content read.
        assert!(!needs_content(Some(&pull_only()), &exists()));
        // …even when the pull record's file is a fork-shaped file: fork
        // evidence has no consumer on pull records (rows 22/24 demand
        // fieldless records).
        // Tombstone with a non-null fileId: fingerprint compared → read.
        let mut tomb = pull_only();
        tomb.bury("t", Some("sha256:00000000000000000000000000000000".into()));
        assert!(needs_content(Some(&tomb), &exists()));
        // Tombstone with fileId null: sealed unconditionally → NO read.
        let mut sealed = pull_only();
        sealed.bury("t", None);
        assert!(!needs_content(Some(&sealed), &exists()));
        // No record: rows 22/24's fork judgment applies → read.
        assert!(needs_content(None, &exists()));
        // All-empty record: same judgment → read.
        assert!(needs_content(Some(&SessionRecord::default()), &exists()));
        // Zombie (`pullPending` only): row 22's conjuncts do NOT exclude
        // it — a zombie over a dropped fork file hits row 22 on fork
        // evidence, so the bytes ARE read even though the row-27 reap
        // itself never consults content. Zero-semantic-change wins over
        // read minimality.
        assert!(needs_content(Some(&zombie_rec()), &exists()));
        // materialized=stub: rows 12/15's shell recognition → read.
        let mut stub = pull_only();
        stub.materialized = Some(state::Materialized::Stub);
        assert!(needs_content(Some(&stub), &exists()));
        // materialized=unloaded: no shell consumer → NO read.
        let mut unloaded = pull_only();
        unloaded.materialized = Some(state::Materialized::Unloaded);
        assert!(!needs_content(Some(&unloaded), &exists()));
        // A task-carrying record: rows 1–5 read no content → NO read.
        let mut tasked = SessionRecord::default();
        tasked.task = Some(Task {
            file: "projects/lab/s.jsonl".into(),
            phase: state::Phase::Validated,
            first_seen: "t".into(),
            enqueued_at: "t".into(),
            last_error: None,
        });
        assert!(!needs_content(Some(&tasked), &exists()));
    }

    // -- what laziness can and cannot prove behaviorally ------------------
    //
    // The property "a steady pull pass never reads file content" has NO
    // behavioral signature this test suite can pin, and the honest
    // coverage is structural: `needs_content_table_driven` pins the
    // predicate row by row, `content_consumers_still_read_bytes` pins
    // that real consumers DO read through the same wiring, and the two
    // tests below pin the observable behaviors of the shapes involved.
    // Why no stronger pin exists:
    //
    // 1. Verdicts cannot discriminate. For a pull-full record no row of
    //    the §6.1 table consumes content evidence (`forked_from` needs
    //    `no pull` — row 22; `is_stub_shell` needs `materialized=stub` —
    //    rows 12/15; `fingerprint` needs a fileId-bound tombstone — row
    //    0). Reading the bytes or not produces the identical verdict, so
    //    laziness is invisible in verdict space BY DESIGN — it is a cost
    //    property, not a correctness property.
    // 2. Failure modes cannot discriminate either. `stat_probe`'s
    //    open-and-drop check catches an unreadable file BEFORE the
    //    content upgrade would run, so under any implementation — lazy
    //    or eager — a chmod-000 file yields the identical outcome: the
    //    sid is skipped. The chmod probe the old test used is therefore
    //    vacuous for the property it named (and it was also broken: it
    //    probed readability AFTER restoring permissions, making its
    //    `!readable` branch dead code and the row-16 assertion fire on
    //    a skip path that never emits a verdict).
    // 3. The remaining signatures are forbidden or flaky: byte counters
    //    in production violate the seam discipline, `/proc/self/io` is
    //    process-wide (parallel tests corrupt it), `strace` is not
    //    portable, and wall-clock timing is flake-prone.
    //
    // What CAN be pinned behaviorally, and is, below: row 16's content
    // independence (readable environment, unconditional) and the
    // unreadable-skip discipline for the pull shape (where the §7.2
    // length predicate makes skipping matter most — a guessed length
    // would truncate or re-pull real bytes).

    // Row 16 classifies on record fields + stat evidence alone: a steady
    // pull whose cursor exactly covers the file is Steady with no work
    // queued, even when the file's CONTENT is fork-shaped — proof that
    // no row of the classification consumed content evidence for this
    // shape. (Content may still physically be read under a future
    // regression of `needs_content` — invisible here by design, see the
    // header above — but it can never change this verdict.)
    #[test]
    fn steady_pull_clean_match_row16_is_content_independent() {
        let (mirror, sync) = setup("row16");
        // Fork-shaped bytes: if ANY row consumed fork evidence for a
        // pull record the verdict would leave row 16. The cursor offset
        // equals the byte length so §7.2 is a clean match.
        let bytes = b"{\"forkedFrom\":{\"sessionId\":\"x\"}}\n";
        write_session(&mirror, "s1", bytes);
        let cursor = format!("zpc1.{}.{}", bytes.len(), "0".repeat(32));
        let mut st = State::empty_v3();
        st.sessions.insert("s1".into(), pull_rec("s1", &cursor));
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_none(),
            &never_suspended, false,
        )
        .unwrap();
        let row = report
            .verdicts
            .iter()
            .find(|(s, _)| s == "s1")
            .map(|(_, v)| v.row);
        assert_eq!(row, Some(16), "pull-full + file → row 16: {report:?}");
        assert!(
            !report.work.iter().any(|w| matches!(w, Work::Pull { sid, .. } if sid == "s1")),
            "clean length match queues no re-pull: {:?}",
            report.work
        );
        assert!(
            report.suspended.is_empty(),
            "nothing suspends: {:?}",
            report.suspended
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The unreadable-skip discipline for the pull shape — the variant
    // `unreadable_file_skips_the_sid` (task shape) does not cover: a
    // permission-unreadable file under a pull record must produce NO
    // verdict, NO suspension and above all NO length-predicate work —
    // the §7.2 length judgment consumes stat `len`, and acting on it
    // here (truncate, forced re-pull) would be exactly the destructive
    // guess the skip exists to prevent. Where the environment cannot
    // make the file unreadable (root — chmod is a no-op), the same
    // pass must still classify normally, proving the skip machinery
    // does not over-fire on readable files. The readability probe runs
    // BEFORE the permission restore: probing afterwards is meaningless
    // (the old test's dead `!readable` branch — it read as always-true
    // and steered CI onto the wrong assertion).
    #[test]
    fn unreadable_pull_file_skips_without_length_work() {
        let (mirror, sync) = setup("lazy");
        let file = write_session(&mirror, "s1", b"1234567");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s1".into(),
            pull_rec("s1", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).unwrap();
        let readable = std::fs::File::open(&file).is_ok();
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_none(),
            &never_suspended, false,
        )
        .unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
        if !readable {
            // The stat-phase open-check caught it: skipped, never guessed.
            assert!(
                !report.verdicts.iter().any(|(s, _)| s == "s1"),
                "an unreadable file emits no verdict: {:?}",
                report.verdicts
            );
            assert!(
                !report.work.iter().any(|w| matches!(w, Work::Pull { sid, .. } if sid == "s1")),
                "no length-predicate re-pull on an unreadable file: {:?}",
                report.work
            );
            assert!(
                report.suspended.is_empty(),
                "a transient IO failure is not a suspension: {:?}",
                report.suspended
            );
            assert!(
                report.notes.iter().any(|n| n.contains("unreadable")),
                "the skip is logged: {:?}",
                report.notes
            );
            assert!(
                st.sessions["s1"].pull.is_some() && st.sessions["s1"].deleted.is_none(),
                "the record is untouched — no tombstone, no mutation"
            );
        } else {
            // Root (or a permission-less fs): unreadable is unreachable —
            // assert the environment-probe neutral form instead: the sid
            // still classifies row 16, proving the skip never fires on a
            // file that CAN be opened. Content-independence itself is
            // pinned unconditionally by the row16 test above.
            let row = report
                .verdicts
                .iter()
                .find(|(s, _)| s == "s1")
                .map(|(_, v)| v.row);
            assert_eq!(row, Some(16), "readable file classifies normally");
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The inverse pin: content-consuming shapes still READ — a tombstone
    // `fileId` match must still suppress-and-delete (the byte comparison
    // actually happened), and a scan-discovered fork file still hits row
    // 22 (forkedFrom evidence actually read).
    #[test]
    fn content_consumers_still_read_bytes() {
        let (mirror, sync) = setup("eager");
        let bytes = b"{\"x\":1}\n";
        let file = write_session(&mirror, "s7", bytes);
        let mut st = State::empty_v3();
        let mut rec = pull_rec("s7", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        rec.bury("t", Some(state::file_id_of(bytes)));
        st.sessions.insert("s7".into(), rec);
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_emptyset(),
            &never_suspended, false,
        )
        .unwrap();
        assert!(
            report
                .verdicts
                .iter()
                .any(|(s, v)| s == "s7" && v.row == 0),
            "fingerprint comparison ran — row 0 suppress"
        );
        assert!(!file.exists(), "the instance-hit file is re-deleted");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- §12/§13.2 evidence seam: the bulk snapshot ----------------------

    // Answer binding is positional and trivially exact: a presence set
    // answers Present for its members and Absent for everything else —
    // no per-sid channel exists to crosswire. Zombies reap on absence,
    // registered sids first-pull on presence, in one pass.
    #[test]
    fn snapshot_answers_bind_by_membership() {
        let (mirror, sync) = setup("evbind");
        let mut st = State::empty_v3();
        for n in 0..4 {
            st.sessions.insert(format!("z{n}"), zombie_rec());
            st.sessions.insert(
                format!("r{n}"),
                SessionRecord {
                    registered: Some(state::Registered {
                        kind: "b-owned".into(),
                        at: "t".into(),
                    }),
                    ..Default::default()
                },
            );
        }
        let mut store = CountingStore::new(st);
        let set = present_set(&["r0", "r1", "r2", "r3"]);
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &ev(&set),
            &never_suspended, false,
        )
        .unwrap();
        for n in 0..4 {
            assert!(
                report.reaped.contains(&format!("z{n}")),
                "z{n} reaped — not in the presence set"
            );
            let sid = format!("r{n}");
            assert!(
                report
                    .verdicts
                    .iter()
                    .any(|(s, v)| s == &sid && v.row == 21),
                "{sid} first-pull row 21 — in the presence set"
            );
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // `Snapshot(None)` answers Unknown for every sid: no death verdicts,
    // no first pulls — the pass is inert on the B axis exactly as an
    // unanswered probe round used to be.
    #[test]
    fn snapshot_none_never_answers_death() {
        let (mirror, sync) = setup("evnone");
        let mut st = State::empty_v3();
        st.sessions.insert("z".into(), zombie_rec());
        st.sessions.insert(
            "p".into(),
            pull_rec("p", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev_none(),
            &never_suspended, false,
        )
        .unwrap();
        assert!(report.reaped.is_empty() && report.purged.is_empty());
        assert!(st.sessions.contains_key("z"));
        assert!(st.sessions.contains_key("p"));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- Purge execution: rows 11/18 (B-confirmed death) -----------------

    fn published_pull_rec(sid: &str) -> SessionRecord {
        SessionRecord {
            published_at: Some("t".into()),
            ..pull_rec(sid, "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        }
    }

    // The file-first sequence: a file-present victim loses its FILE first
    // and its record with the commit — after the pass both are gone.
    // Rows 11 (publishedAt ∧ file) and 18 (pull ∧ no publishedAt) share
    // the arm.
    #[test]
    fn purge_file_present_deletes_file_then_record() {
        let (mirror, sync) = setup("purge-file");
        let f11 = write_session(&mirror, "p11", b"{\"a\":1}\n");
        let f18 = write_session(&mirror, "p18", b"{\"a\":1}\n");
        let mut st = State::empty_v3();
        st.sessions.insert("p11".into(), published_pull_rec("p11"));
        st.sessions.insert(
            "p18".into(),
            pull_rec("p18", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, false,
        )
        .unwrap();
        for (sid, f, row) in [("p11", &f11, 11u8), ("p18", &f18, 18u8)] {
            assert!(!f.exists(), "{sid}: the mirror file dies first");
            assert!(
                !st.sessions.contains_key(sid),
                "{sid}: the record dies with the commit — hard delete, no tombstone"
            );
            assert!(report.purged.contains(&sid.to_string()));
            let v = report
                .verdicts
                .iter()
                .find(|(s, _)| s == sid)
                .map(|(_, v)| *v)
                .unwrap();
            assert_eq!((v.row, v.action), (row, Action::Purge));
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // ENOENT tolerance: a victim whose file vanished between snapshot
    // and execution (external rm — simulated here by the file-absent
    // batch path) still loses its record. The exact mid-sequence race
    // cannot be scripted into one synchronous pass, so this pins the
    // two reachable shapes separately: file-absent victim purges via
    // the batch.
    #[test]
    fn purge_file_absent_victims_share_one_batch_commit() {
        let (mirror, sync) = setup("purge-batch");
        let mut st = State::empty_v3();
        for n in 1..=4 {
            st.sessions.insert(
                format!("pa{n}"),
                pull_rec(&format!("pa{n}"), "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            );
        }
        let mut store = CountingStore::new(st);
        let report = run(
            &mirror, &sync, &mut store, PassKind::Steady, &ev_emptyset(), &never_suspended, false,
        )
        .unwrap();
        for n in 1..=4 {
            let sid = format!("pa{n}");
            assert!(!store.state.sessions.contains_key(&sid), "{sid} purged");
            assert!(
                report.purged.contains(&sid),
                "{sid} reports as purged (file-absent batch victim)"
            );
        }
        assert_eq!(
            store.commits, 1,
            "four file-absent purge victims share ONE batch commit"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- mass-absence executes unarmed (guard retired, RFC-0003 §13.2) ---

    fn absent_pull_state(n: usize) -> State {
        let mut st = State::empty_v3();
        for i in 0..n {
            st.sessions.insert(
                format!("d{i}"),
                pull_rec(&format!("d{i}"), "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            );
        }
        st
    }

    // The guard is gone: a 10-of-10 absence sweep is exactly what the
    // daily cleanup exists to execute (the B GC purges the bulk of an
    // idle mirror in one shot). Death verdicts run unconditionally —
    // the manifest positive criterion upstream is the sole safety
    // boundary, so every victim's file AND record die in the same pass.
    #[test]
    fn mass_absence_executes_without_any_guard() {
        let (mirror, sync) = setup("massabsent");
        write_session(&mirror, "d0", b"{\"a\":1}\n");
        let mut st = absent_pull_state(10);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, false,
        )
        .unwrap();
        assert_eq!(report.purged.len(), 10, "every victim purged — no guard withholds");
        for i in 0..10 {
            assert!(!st.sessions.contains_key(&format!("d{i}")));
        }
        assert!(
            !mirror.join("projects/lab/d0.jsonl").exists(),
            "the file dies with the record"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- cleanup-only mode (RFC-0002-a-state §11.2) ----------------------

    // The daily pass executes ONLY rows 11/18/20/27: death verdicts land
    // while every other action is skipped — no publish work for a
    // validated task, no pull work for a pending, no orphan registration
    // for a scan hit, no tombstone execution, no first-pull backfill.
    #[test]
    fn cleanup_only_executes_death_rows_and_skips_the_rest() {
        let (mirror, sync) = setup("cleanup");
        // Death shapes: a pull victim (row 18) and a zombie (row 27).
        write_session(&mirror, "v", b"{\"a\":1}\n");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "v".into(),
            pull_rec("v", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        st.sessions.insert("z".into(), zombie_rec());
        // Work shapes that a full pass would act on:
        st.sessions.insert(
            "pub".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/pub.jsonl".into(),
                    phase: state::Phase::Validated,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        write_session(&mirror, "pub", b"{\"forkedFrom\":{\"sessionId\":\"x\"}}\n");
        st.sessions.insert(
            "pp".into(),
            SessionRecord {
                pull_pending: Some(state::PullPending {
                    target: "latest".into(),
                    enqueued_at: "t".into(),
                    record: None,
                }),
                pull: Some(state::Pull {
                    cursor: "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                    file: "projects/lab/pp.jsonl".into(),
                }),
                ..Default::default()
            },
        );
        write_session(&mirror, "pp", b"1234567");
        // A registered expectation whose B product never appeared — row
        // 20 IS a death row: it reaps in cleanup mode.
        st.sessions.insert(
            "reg".into(),
            SessionRecord {
                registered: Some(state::Registered {
                    kind: "b-owned".into(),
                    at: "t".into(),
                }),
                ..Default::default()
            },
        );
        // `pp` is still present on B (its pull mirror is live); the
        // rest are absent — exactly the deaths the daily pass executes.
        let set = present_set(&["pp"]);
        let report = run(
            &mirror,
            &sync,
            &mut st,
            PassKind::Steady,
            &ev(&set),
            &never_suspended,
            true,
        )
        .unwrap();
        // Death rows executed: the pull victim purged (file + record),
        // the zombie and the void registered expectation reaped.
        assert!(report.purged.contains(&"v".to_string()), "row 18 purge executes");
        assert!(!mirror.join("projects/lab/v.jsonl").exists());
        assert!(!st.sessions.contains_key("v"));
        assert!(report.reaped.contains(&"z".to_string()), "row 27 reap executes");
        assert!(report.reaped.contains(&"reg".to_string()), "row 20 reap executes");
        assert!(!st.sessions.contains_key("z"));
        assert!(!st.sessions.contains_key("reg"));
        // Everything else skipped: no publish work, no pull work, no
        // orphan task row minted — and the task record is UNTOUCHED
        // (task+file is never purged on B-absent).
        assert!(report.work.is_empty(), "cleanup-only produces no work: {:?}", report.work);
        assert!(st.sessions["pub"].task.is_some(), "the validated task survives untouched");
        assert!(st.sessions["pub"].deleted.is_none());
        assert!(
            mirror.join("projects/lab/pub.jsonl").exists(),
            "the task file is never touched"
        );
        assert!(st.sessions["pp"].pull.is_some(), "the pull+pending record survives this round");
        assert!(report.suspended.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // task{validated} + file is never purged on B-absent — the RFC's
    // explicit publish-intent protection, structural through death_shape
    // (task absent is a conjunct) even if a row did fire.
    #[test]
    fn cleanup_only_never_purges_task_records() {
        let (mirror, sync) = setup("cleanup-task");
        write_session(&mirror, "t", b"{\"a\":1}\n");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "t".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/t.jsonl".into(),
                    phase: state::Phase::Validated,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                // Even a pull riding along cannot make it purgeable:
                // rows 1–5 shadow rows 11/18 entirely.
                ..pull_rec("t", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            },
        );
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, true,
        )
        .unwrap();
        assert!(report.purged.is_empty() && report.reaped.is_empty());
        assert!(st.sessions["t"].task.is_some());
        assert!(st.sessions["t"].pull.is_some());
        assert!(mirror.join("projects/lab/t.jsonl").exists());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // No-record local files: absent from the manifest + no forkedFrom +
    // no task → the cleanup pass DELETES the file. A fork-shaped file
    // (pending fork) is kept; a sid still present on B is kept.
    #[test]
    fn cleanup_only_no_record_file_rules() {
        let (mirror, sync) = setup("cleanup-files");
        let orphan = write_session(&mirror, "orp", b"{\"a\":1}\n");
        let fork = write_session(&mirror, "frk", b"{\"forkedFrom\":{\"sessionId\":\"x\"}}\n");
        let alive = write_session(&mirror, "alv", b"{\"a\":1}\n");
        let mut st = State::empty_v3();
        // Only `alv` survives on B.
        let set = present_set(&["alv"]);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev(&set), &never_suspended, true,
        )
        .unwrap();
        assert!(!orphan.exists(), "non-fork no-record file absent on B is deleted");
        assert!(fork.exists(), "pending fork file is kept");
        assert!(alive.exists(), "B-present file is kept");
        assert!(report.purged.contains(&"orp".to_string()));
        assert!(!report.purged.contains(&"frk".to_string()));
        // …and a full (non-cleanup) pass keeps ALL of them — the file
        // deletion is cleanup-only behavior; the full pass orphans the
        // non-fork file instead.
        let mut st2 = State::empty_v3();
        let report2 = run(
            &mirror, &sync, &mut st2, PassKind::Steady, &ev(&set), &never_suspended, false,
        )
        .unwrap();
        assert!(fork.exists() && alive.exists());
        assert!(
            report2.purged.is_empty(),
            "a full pass never deletes no-record files: {:?}",
            report2.purged
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Tombstones survive the cleanup pass: a `deleted` record is never
    // purged (rows 11/18/20/27 all exclude it by shape), and row 0's
    // re-delete does not run in cleanup mode — the tombstone itself is
    // durable evidence the daily pass must not touch.
    #[test]
    fn cleanup_only_keeps_tombstones() {
        let (mirror, sync) = setup("cleanup-tomb");
        let bytes = b"{\"x\":1}\n";
        write_session(&mirror, "tb", bytes);
        let mut st = State::empty_v3();
        let mut rec = pull_rec("tb", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        rec.bury("t", Some(state::file_id_of(bytes)));
        st.sessions.insert("tb".into(), rec);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, true,
        )
        .unwrap();
        assert!(st.sessions["tb"].deleted.is_some(), "tombstone record kept");
        assert!(report.purged.is_empty() && report.reaped.is_empty());
        assert!(
            mirror.join("projects/lab/tb.jsonl").exists(),
            "cleanup never executes row 0's re-delete — the file survives the daily pass"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- crash-window self-healing (E1) ----------------------------------

    // Mid-sequence crash residue: the file is already gone (step ①
    // completed), the record survived (step ③ never ran). Next pass under
    // B-Absent: row 17 lets it through, row 10 lets it through — row 18
    // re-judges Purge and the batch completes the deletion. The published
    // shape is the BLOCKING-1 form: it must NOT tombstone.
    #[test]
    fn purge_crash_residue_converges_next_pass() {
        let (mirror, sync) = setup("purge-heal");
        let mut st = State::empty_v3();
        // Non-published residue: pull ∧ no file ∧ full.
        st.sessions.insert(
            "h1".into(),
            pull_rec("h1", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        // Published residue (the BLOCKING-1 shape): pull ∧ publishedAt ∧
        // no file ∧ full.
        st.sessions.insert("h2".into(), published_pull_rec("h2"));
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, false,
        )
        .unwrap();
        for sid in ["h1", "h2"] {
            assert!(
                !st.sessions.contains_key(sid),
                "{sid}: the residue purges — convergent, never suspended or sealed"
            );
            let v = report
                .verdicts
                .iter()
                .find(|(s, _)| s == sid)
                .map(|(_, v)| *v)
                .unwrap();
            assert_eq!(
                (v.row, v.action),
                (18, Action::Purge),
                "{sid}: rows 10/17 must let B-absent residue through to row 18"
            );
        }
        // Control: the SAME published shape with B answering PRESENT is
        // the organic deletion row 10 exists for — tombstone, zero
        // regression.
        let (mirror, sync) = setup("purge-heal-ctl");
        let mut st = State::empty_v3();
        st.sessions.insert("h2".into(), published_pull_rec("h2"));
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady,
            &ev(&present_set(&["h2"])), &never_suspended, false,
        )
        .unwrap();
        assert!(
            st.sessions["h2"].deleted.is_some(),
            "organic post-publish deletion still tombstones under B-Present"
        );
        assert!(report.purged.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- row 5 task{published} cleanup -----------------------------------

    // The RFC row text's implementation obligation: task{published} ∧
    // pull → the task row is deleted in one commit, every other field
    // preserved. Without it row 5 shadows rows 11/18 forever.
    #[test]
    fn row5_published_task_row_is_cleaned() {
        let (mirror, sync) = setup("row5clean");
        write_session(&mirror, "s", b"1234567");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "s".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/s.jsonl".into(),
                    phase: state::Phase::Published,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..pull_rec("s", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            },
        );
        run(&mirror, &sync, &mut st, PassKind::Steady, &ev_none(), &never_suspended, false)
            .unwrap();
        let rec = &st.sessions["s"];
        assert!(rec.task.is_none(), "the published task row is cleaned");
        assert!(rec.pull.is_some(), "everything else is preserved");
        // …and the NEXT pass classifies the same shape through the pull
        // rows instead of the row-5 shadow — the cleanup is what makes
        // rows 11/18 reachable for genuinely published sessions.
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, false,
        )
        .unwrap();
        let v = report
            .verdicts
            .iter()
            .find(|(s, _)| s == "s")
            .map(|(_, v)| *v)
            .unwrap();
        assert_eq!((v.row, v.action), (18, Action::Purge));
        // The corrupt shape (task{published} WITHOUT pull) is NOT cleaned:
        // it is field corruption by construction and belongs to the
        // corruption rows, not the cleanup arm. A file must be present —
        // without one, row 4 (task ∧ no file → terminate+tombstone) leads
        // row 5 and the shape is not row 5 at all.
        write_session(&mirror, "c", b"1234567");
        let mut st2 = State::empty_v3();
        st2.sessions.insert(
            "c".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/c.jsonl".into(),
                    phase: state::Phase::Published,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        run(&mirror, &sync, &mut st2, PassKind::Steady, &ev_none(), &never_suspended, false)
            .unwrap();
        assert!(
            st2.sessions["c"].task.is_some(),
            "pull-absent published task is corruption evidence — never cleaned"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- in-lock re-validation: mid-pass tombstone spares -----------------

    // `purge_commit` re-validates death_shape inside the commit lock: a
    // record that picked up a tombstone (mid-pass `sess delete` through
    // the journal drain) is user intent that outranks the death verdict —
    // the victim is spared. Drives the seam directly.
    #[test]
    fn purge_commit_spares_mid_pass_tombstone() {
        let (mirror, sync) = setup("purgespare");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "v".into(),
            pull_rec("v", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        // Death-shape victim: purged normally.
        assert!(st.purge_commit(&sync, "v").unwrap());
        assert!(!st.sessions.contains_key("v"));
        // Tombstoned victim: spared — bury clears pull, so death_shape's
        // `pull present` conjunct fails.
        st.sessions.insert(
            "w".into(),
            pull_rec("w", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        st.sessions.get_mut("w").unwrap().bury("t", None);
        assert!(!st.purge_commit(&sync, "w").unwrap(), "tombstone outranks the death verdict");
        assert!(st.sessions.contains_key("w"));
        // Task-carrying victim: spared — a task row is live user intent.
        st.sessions.insert(
            "x".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/x.jsonl".into(),
                    phase: state::Phase::Validated,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..pull_rec("x", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
            },
        );
        assert!(!st.purge_commit(&sync, "x").unwrap());
        assert!(st.sessions.contains_key("x"));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- resurrection end to end ------------------------------------------

    // After a purge, traffic rebuilds the session from scratch: the
    // record is GONE (not sealed), so a fresh pull intent lands on a
    // blank record — the exact resurrection channel row 27's reap
    // already proved, now pinned for the death verdict that touches
    // files. Bit-for-bit: pullPending-only, zero carryover.
    #[test]
    fn traffic_resurrection_after_purge() {
        let (mirror, sync) = setup("purge-resurrect");
        write_session(&mirror, "ps", b"{\"a\":1}\n");
        let mut st = State::empty_v3();
        st.sessions.insert(
            "ps".into(),
            pull_rec("ps", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &ev_emptyset(), &never_suspended, false,
        )
        .unwrap();
        assert_eq!(report.purged, vec!["ps".to_string()]);
        assert!(!st.sessions.contains_key("ps"));
        assert!(
            !mirror.join("projects/lab/ps.jsonl").exists(),
            "file and record both die"
        );
        // Traffic: a fresh pull intent lands through the journal read-in
        // path — the blank record accepts it as the exact pre-death
        // zombie shape, ready for a zero-cursor first pull.
        use crate::sync::persist::journal::{self, Intent};
        let journal_dir = sync.join("journal");
        crate::sync::persist::fs::ensure_dir(&journal_dir, 0o700).unwrap();
        journal::append(
            &journal_dir,
            &Intent::Pull {
                sid: "ps".into(),
                target: "latest".into(),
                enqueued_at: "t2".into(),
            },
        )
        .unwrap();
        journal::consume_ordered(&journal_dir, &sync, &mut st, |_: &State, _| None).unwrap();
        let rec = &st.sessions["ps"];
        assert!(rec.pull_pending.is_some(), "the fresh intent lands");
        assert!(
            rec.pull.is_none() && rec.deleted.is_none() && rec.published_at.is_none(),
            "bit-for-bit the blank resurrection shape — no tombstone sealing, no residue"
        );
        // And the shape classifies forward: with B answering Present the
        // pending requeues as pull work — the resurrection channel is
        // live, not theoretical.
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady,
            &ev(&present_set(&["ps"])), &never_suspended, false,
        )
        .unwrap();
        assert!(report.work.contains(&Work::Pull {
            sid: "ps".into(),
            force_reset: false
        }));
        assert!(report.purged.is_empty() && report.reaped.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();
    }
}
