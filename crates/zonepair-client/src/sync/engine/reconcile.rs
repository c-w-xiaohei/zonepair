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
//! keeps (`State` directly, or the pool's `Arc<Shared>`); B probes come in
//! through a `&dyn Fn(&str) -> BProbe` seam (production = `store_exists`,
//! tests = map/constant) so the whole pass is tempdir-testable.
//!
//! Tombstone commits need `deleted.fileId` — `tombstone_file_id()` is also
//! exported for the journal consumer's `note-remote-delete` probe: the
//! fingerprint of content present AT delete time, `None` when the file is
//! absent, `stub`, or `unloaded` (§3.3 — a sentinel fingerprint must never
//! reach the tombstone).

use anyhow::Result;
use std::collections::{BTreeMap, HashMap};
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
    /// Periodic sweep / manual `reconcile(all)`: any mismatch degrades.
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
    /// The mass-absent guard tripped this pass (absents ≥ 8 ∧ absents ×
    /// 2 ≥ answered). When `armed` is false every Purge/Reap verdict was
    /// withheld; when armed they executed under the explicit override —
    /// either way the loud note in `notes` carries the counts.
    pub guard_tripped: bool,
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

/// The conservative superset deciding whether a sid's verdict can depend
/// on B at all. `false` means NO row the shape can hit reads the probe —
/// the sid classifies on `BProbe::Unknown` and the verdict is byte-for-
/// byte what an answered probe would produce, so the probe is not paid.
///
/// Derivation over the §6.1 table, row family by row family:
///
/// - **task rows 1–5** never read `b`: every phase of `task` hits rows
///   1–5 under first-match BEFORE any later row — a `task`-carrying
///   record is probe-independent even with `pull` alongside (rows 1–5
///   shadow the pull rows). The predicate does NOT special-case this
///   (a `task ∧ pull` record still satisfies the `pull` conjunct) —
///   harmless over-probe, no verdict difference.
/// - **pull rows 7/8/12/13/14/16** read `b != BProbe::Absent` — they are
///   `needs_b: false` and fire under `Unknown`/`Present` alike, but
///   `Absent` diverts the same shape to row 18 (pull ∧ B 404), which is
///   `needs_b`. Any `pull` record therefore can depend on the probe.
/// - **rows 19/20/21** (`registered ∧ no pull`) are `needs_b` outright.
/// - **row 11** (`publishedAt ∧ file`) and **row 18** are `needs_b`; both
///   are reachable only with `pull` in practice (row 9 covers
///   `publishedAt ∧ no pull ∧ file` probe-independently) — `publishedAt`
///   stays in the conjunct regardless: the spec's conservative superset,
///   at near-zero cost.
/// - **row 24** (`no fields ∧ file`) is `needs_b`. The forked-file arm
///   of the same shape hits row 22 probe-independently — but which row
///   applies is content evidence, not available at pre-screen time, so
///   the shape probes.
/// - **row 27** (the zombie reap) is `needs_b`: a `pullPending`-only
///   record with no file MUST probe — otherwise the reap never fires and
///   the zombie lives forever (row-27 regression).
/// - **row 23** (`no record`) is `needs_b` unconditionally.
/// - Tombstoned records (`deleted` present, bury cleared everything
///   else): row 0's suppress is probe-independent, and the post-filter
///   remainder is an all-fields-absent record — `file` absent or
///   `forked_from` uncertain at pre-screen, but `no_record_fields` is
///   FALSE for it (`deleted` is a field), so rows 22/24/26 cannot hit;
///   nothing probe-dependent remains. The conjuncts below answer `false`
///   for it naturally.
fn needs_b_probe(rec: Option<&SessionRecord>, file_exists: bool) -> bool {
    let Some(r) = rec else {
        // Row 23 (needs_b) is reachable the moment B answers Present.
        return true;
    };
    if r.pull.is_some() || r.registered.is_some() || r.published_at.is_some() {
        return true;
    }
    if r.pull_pending.is_some() {
        // Row 27 candidate (or over-probe for `pullPending ∧ file`, which
        // cannot reap — cheap, conservative).
        return true;
    }
    // Row 24 candidate: a fieldless record with a file on disk.
    file_exists
        && r.task.is_none()
        && r.deleted.is_none()
        && r.materialized.is_none()
}

/// Bounded concurrency for phase-two probing — a compile-time constant by
/// design (spec §5.3: not a config knob, YAGNI). 16 lanes cover the
/// RTT-dominated probe cost; the evidence fans out per lane and every
/// lane's work is independent IO.
const PROBE_LANES: usize = 16;

/// Phase two of the pass: probe the pre-screened sids with bounded
/// concurrency. `std::thread::scope` — zero new dependencies, the threads
/// join before the function returns, so no probe outlives the pass. The
/// lanes are contiguous chunks of the target list: single-probe latency
/// is RTT-uniform, so a fair partition costs nothing a work-stealing
/// queue would earn back. `targets` empty or `len == 1` never spawns a
/// thread — the serial fallback keeps single-sid passes free of thread
/// machinery.
///
/// Every synchronous probe WAIT (the single-probe fast path as much as
/// the lane join) is a long block on the calling thread: on a multi-
/// thread tokio runtime it must ride `block_in_place` so the worker
/// yields its core and the runtime keeps driving the probes' IO —
/// otherwise a small runtime (a single free worker) deadlocks exactly
/// the way the serial probe never could: the pass thread waits on lane
/// join, the lanes wait on reactor progress, and the reactor waits on
/// the pass thread. `block_in_place` panics on a `current_thread`
/// runtime, so the wrap is flavor-gated; outside a runtime (sync tests)
/// it is a plain call anyway. This coupling is intentional: reconcile
/// stays generic and tokio-free for evidence semantics, and the one
/// tokio-aware line is confined to the fan-out mechanics, which are
/// precisely what the runtime interacts with.
fn probe_parallel(
    sids: &[String],
    b_probe: &(dyn Fn(&str) -> BProbe + Send + Sync),
) -> HashMap<String, BProbe> {
    use std::sync::mpsc::channel;
    let mut out = HashMap::new();
    if sids.is_empty() {
        return out;
    }
    let on_multi_thread = tokio::runtime::Handle::try_current()
        .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
    fn run_blocking<F: FnOnce() -> R, R>(on_multi_thread: bool, f: F) -> R {
        if on_multi_thread {
            tokio::task::block_in_place(f)
        } else {
            f()
        }
    }
    if sids.len() == 1 {
        let b = run_blocking(on_multi_thread, || b_probe(&sids[0]));
        out.insert(sids[0].clone(), b);
        return out;
    }
    let lanes = PROBE_LANES.min(sids.len());
    let width = sids.len().div_ceil(lanes);
    let (tx, rx) = channel::<(String, BProbe)>();
    run_blocking(on_multi_thread, || {
        std::thread::scope(|s| {
            for chunk in sids.chunks(width) {
                let tx = tx.clone();
                s.spawn(move || {
                    for sid in chunk {
                        let _ = tx.send((sid.clone(), b_probe(sid)));
                    }
                });
            }
        });
    });
    // Every lane clone is dead after the join — drop our own sender so the
    // drain terminates.
    drop(tx);
    for (sid, b) in rx {
        out.insert(sid, b);
    }
    out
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

/// Run one reconciliation pass, three phases (spec §5.1–§5.3):
///
/// ```text
/// phase 1 (serial, cheap):  clone each record, resolve its file path
///                           through ONE mirror scan, stat the file,
///                           read content ONLY for the three verdict
///                           inputs that consume it (§5.2) — and decide
///                           whether the verdict can depend on B at all.
/// phase 2 (parallel):       probe B for exactly those sids, bounded to
///                           16 lanes (PROBE_LANES) — the boot-time
///                           serial ~10000 × RTT cost collapses into
///                           lanes. RFC compatibility: classification is
///                           a pure function of (rec, file, B) snapshots,
///                           so concurrency changes only the ORDER the
///                           evidence is sampled in, never a verdict.
///                           Unknown answers skip the round unchanged.
/// phase 3 (serial):         per-sid classify + verdict execution,
///                           verbatim the pre-D4 loop body.
/// ```
///
/// `store` supplies the record table and takes one commit per mutation —
/// no cross-session batching: the crash window must never widen beyond
/// the record being settled. The single licensed exception is row 27's
/// reap batch: pure record deletion with no execution surface, committed
/// once at pass end (RFC-0002 §6.3).
///
/// `b_probe` answers "does B still hold this session" per sid; verdicts
/// that need it and get `BProbe::Unknown` skip the round (§6 preamble) —
/// this function never guesses. Sids the pre-screen proves probe-
/// independent classify on `Unknown` without the probe being paid at all
/// (their verdict cannot read it). `previously_suspended` lets the
/// caller (the pool's runtime overlay) report which sids recovered.
///
/// `armed` is the mass-absent guard's sole bypass: a pass driven by a
/// `sync --confirm-delete` reconcile intent executes its death verdicts
/// even when the guard trips; every other pass (periodic sweeps, boot,
/// bare `sync` — all armed=false) withholds them. The guard itself is
/// pass-level statistics over probe answers: `absents ≥ 8 ∧ absents × 2
/// ≥ answered` (answered = Present+Absent, Unknown uncounted) trips it,
/// because a wrong-root/wrong-backend accident's signature is a near-
/// total absence sweep, while legitimate steady-state cron churn is a
/// trickle per pass.
pub fn run<S: SessionReap>(
    mirror: &Path,
    sync_dir: &Path,
    store: &mut S,
    kind: PassKind,
    b_probe: &(dyn Fn(&str) -> BProbe + Send + Sync),
    previously_suspended: &dyn Fn(&str) -> bool,
    armed: bool,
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
    let mut probe_targets: Vec<String> = Vec::new();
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
        if !probe.unreadable && needs_b_probe(rec.as_ref(), probe.exists) {
            probe_targets.push(sid.clone());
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

    // ── phase 2: bounded-parallel B probing ─────────────────────────
    let bs = probe_parallel(&probe_targets, b_probe);

    // ── the mass-absent guard (E4) ───────────────────────────────────
    // Pass-level statistics over every probe answer, unbucketed by record
    // shape: the accident signature is an INDISCRIMINATE absence sweep,
    // and bucketing would only dilute it. FLOOR=8: a small installation's
    // total legitimate wipe must not trip the line (and sub-8 accident
    // loss is bounded); ratio 1/2: "half the store's evidence says the
    // bytes are gone" is the moral line past which executing irreversible
    // deletions on autopilot is indefensible. Unknown answers count in
    // neither number — a B outage shrinks `answered`, which moves the
    // ratio AWAY from tripping, and the needs_b rows skip the round
    // anyway: both failure directions fail safe.
    let mut answered = 0usize;
    let mut absents = 0usize;
    for b in bs.values() {
        match b {
            BProbe::Present => answered += 1,
            BProbe::Absent => {
                answered += 1;
                absents += 1;
            }
            BProbe::Unknown => {}
        }
    }
    let guard_tripped = absents >= 8 && absents * 2 >= answered;
    if guard_tripped {
        report.guard_tripped = true;
        if armed {
            report.notes.push(format!(
                "zonepaird: reconcile: mass-absent guard: {absents}/{answered} sessions absent — \
                 guard tripped but overridden by confirmMassDelete ({absents}/{answered})"
            ));
        } else {
            report.notes.push(format!(
                "zonepaird: reconcile: mass-absent guard: {absents}/{answered} sessions absent — \
                 death verdicts withheld; if this deletion is intended, \
                 re-run: stub-client sync --confirm-delete"
            ));
        }
    }
    // When the unarmed guard trips, death verdicts are inert this pass:
    // no file deletion, no record deletion, no batch-set entry — every
    // other verdict executes normally. The victims re-classify next pass
    // identically, which is exactly the guard's no-deadlock property:
    // the loud note repeats until the operator either fixes B or arms a
    // pass explicitly.
    let death_withheld = guard_tripped && !armed;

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
        // `bs` holds answers for pre-screened targets only — every other
        // sid classifies on `Unknown`, which its verdict provably cannot
        // read (needs_b_probe's conservative superset).
        let b = bs.get(&sid).copied().unwrap_or(BProbe::Unknown);
        let verdict = state_machine::classify(rec.as_ref(), &probe, b);
        report.verdicts.push((sid.clone(), verdict));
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
                if !death_withheld {
                    reap_sids.push(sid.clone());
                }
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
                if death_withheld {
                    continue;
                }
                if probe.exists {
                    if let Some(p) = path.as_ref() {
                        match std::fs::remove_file(p) {
                            Ok(()) => {}
                            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                            Err(e) => {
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
                        if let Some(dir) = p.parent() {
                            let _ = fsync_dir(dir);
                        }
                    }
                    let removed = store.purge_commit(sync_dir, &sid)?;
                    if removed {
                        report.purged.push(sid.clone());
                    } else {
                        // death_shape re-validation spared it: a mid-pass
                        // tombstone or task row outranks the death
                        // verdict. The file is already gone — organic
                        // rows re-judge the residue next pass.
                        report.notes.push(format!(
                            "{sid}: purge: record spared by in-lock re-validation (mid-pass user intent)"
                        ));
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

    fn b_unknown(_: &str) -> BProbe {
        BProbe::Unknown
    }

    // T-654/E7 appearance: a fork file with `forkedFrom` and no record gets
    // a task(writing) row committed — never published.
    #[test]
    fn t654_appeared_fork_registers_writing() {
        let (mirror, sync) = setup("t654a");
        write_session(&mirror, "s2", b"{\"forkedFrom\":{\"sessionId\":\"s1\"}}\n");
        let mut st = State::empty_v3();
        let report =
            run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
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
            run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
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
            &|_: &str| BProbe::Absent,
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
            run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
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
            &b_unknown,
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
            &b_unknown,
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
            &|_: &str| BProbe::Present,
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
            &|_: &str| BProbe::Absent,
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
            &|_: &str| BProbe::Present,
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
        run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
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
        let report = run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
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
            run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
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

    fn b_absent(_: &str) -> BProbe {
        BProbe::Absent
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
        // Present, so its verdict is steady/suspend, never a death row —
        // and it keeps the pass's absent count below the guard floor.
        st.sessions.insert(
            "real".into(),
            pull_rec("real", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let mut store = CountingStore::new(st);
        let probe = |sid: &str| {
            if sid == "real" {
                BProbe::Present
            } else {
                BProbe::Absent
            }
        };
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &probe,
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
            &b_absent,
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
            &b_unknown,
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
            &b_absent,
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
            &b_absent,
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
            &|_: &str| BProbe::Present,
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
            &b_absent,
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
            &|_: &str| BProbe::Present,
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
            &|_: &str| BProbe::Absent,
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
            &|_: &str| BProbe::Unknown,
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
            &|_: &str| BProbe::Unknown,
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
            &|_: &str| BProbe::Absent,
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

    // -- §5.3 pre-screen: probe only what can read the answer --------------

    #[test]
    fn needs_b_probe_table_driven() {
        let pull_only = || pull_rec("s", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        // No record → row 23 can hit: probe.
        assert!(needs_b_probe(None, false));
        assert!(needs_b_probe(None, true));
        // pull → rows 7/8/12–16 vs 18 discriminate on Absent: probe.
        assert!(needs_b_probe(Some(&pull_only()), true));
        assert!(needs_b_probe(Some(&pull_only()), false));
        // pullPending-only zombie → row 27 is needs_b: probe.
        assert!(needs_b_probe(Some(&zombie_rec()), false));
        // registered → rows 19–21 are needs_b: probe.
        let mut reg = SessionRecord::default();
        reg.registered = Some(state::Registered {
            kind: "b-owned".into(),
            at: "t".into(),
        });
        assert!(needs_b_probe(Some(&reg), true));
        assert!(needs_b_probe(Some(&reg), false));
        // publishedAt (spec's conservative conjunct): probe.
        let mut pubed = SessionRecord::default();
        pubed.published_at = Some("t".into());
        assert!(needs_b_probe(Some(&pubed), true));
        // task-carrying: rows 1–5 never read b — but the conjuncts don't
        // special-case a task+pull mix; the honest no-probe shape is a
        // bare task record.
        let mut tasked = SessionRecord::default();
        tasked.task = Some(Task {
            file: "f".into(),
            phase: state::Phase::Validated,
            first_seen: "t".into(),
            enqueued_at: "t".into(),
            last_error: None,
        });
        assert!(
            !needs_b_probe(Some(&tasked), true),
            "bare task rows 1–5 are probe-independent"
        );
        assert!(!needs_b_probe(Some(&tasked), false));
        // All-empty record WITH a file → row 24 is needs_b: probe.
        assert!(needs_b_probe(Some(&SessionRecord::default()), true));
        // …without a file → row 26 is probe-independent: NO probe.
        assert!(!needs_b_probe(Some(&SessionRecord::default()), false));
        // Tombstoned-only record: row 0 + fieldless remainder — no
        // probe-dependent row reachable even with a file (deleted is a
        // field, so rows 22/24/26 cannot hit): NO probe.
        let mut tomb = SessionRecord::default();
        tomb.bury("t", None);
        assert!(!needs_b_probe(Some(&tomb), true));
        assert!(!needs_b_probe(Some(&tomb), false));
    }

    // The probe-count pin of the pre-screen: a mixed pass probes exactly
    // the needing sids. The zombie MUST be probed (row 27 regression —
    // a zombie skipped by the pre-screen would live forever), the bare
    // task record must not.
    #[test]
    fn prescreen_probes_only_needing_sids() {
        let (mirror, sync) = setup("prescreen");
        let probed = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let probed2 = std::sync::Arc::clone(&probed);
        let counter = move |sid: &str| {
            probed2.lock().unwrap().push(sid.to_string());
            BProbe::Absent
        };
        let mut st = State::empty_v3();
        st.sessions.insert("z".into(), zombie_rec());
        st.sessions.insert(
            "t1".into(),
            SessionRecord {
                task: Some(Task {
                    file: "projects/lab/t1.jsonl".into(),
                    phase: state::Phase::Writing,
                    first_seen: "t".into(),
                    enqueued_at: "t".into(),
                    last_error: None,
                }),
                ..Default::default()
            },
        );
        write_session(&mirror, "t1", b"{\"a\":1}\n");
        st.sessions.insert(
            "p1".into(),
            pull_rec("p1", "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        );
        let report = run(&mirror, &sync, &mut st, PassKind::Steady, &counter, &never_suspended, false)
            .unwrap();
        let got = probed.lock().unwrap().clone();
        assert!(got.contains(&"z".to_string()), "zombie probed: {got:?}");
        assert!(got.contains(&"p1".to_string()), "pull probed: {got:?}");
        assert!(
            !got.contains(&"t1".to_string()),
            "bare task rows 1–5 never read the probe: {got:?}"
        );
        // …and the zombie actually reaped — the probe answer reached its
        // verdict through the parallel fan-out.
        assert!(report.reaped.contains(&"z".to_string()));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // -- §5.3 parallel fan-out: correctness and concurrency ----------------

    // Answer binding across lanes: every probe answer must land on its
    // OWN sid — a crosswired answer reaps a registered session or spares
    // a zombie, so the test forces per-sid DISTINCT answers through the
    // parallel path and checks the verdicts row by row. 20 targets spans
    // two lanes minimum.
    #[test]
    fn parallel_probe_answers_bind_to_their_own_sids() {
        let (mirror, sync) = setup("fanout");
        let mut st = State::empty_v3();
        // 10 zombies (reap iff Absent) + 10 registered-no-file records
        // (FirstPull iff Present, Hold iff Absent).
        for n in 0..10 {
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
        let probe = |sid: &str| {
            // Zombies answer Absent, registered answer Present — the
            // distinctness is in the sid prefix, and the verdicts below
            // differ row-for-row.
            if sid.starts_with('z') {
                BProbe::Absent
            } else {
                BProbe::Present
            }
        };
        let mut store = CountingStore::new(st);
        // 10 absents out of 20 answered trips the mass-absent guard —
        // this test's pass must be armed so its reaps execute (the
        // guard's own tests cover the withholding semantics).
        let report = run(
            &mirror,
            &sync,
            &mut store,
            PassKind::Steady,
            &probe,
            &never_suspended, true,
        )
        .unwrap();
        // Every zombie reaped — its OWN Absent answer, not a neighbor's.
        for n in 0..10 {
            assert!(
                report.reaped.contains(&format!("z{n}")),
                "z{n} reaped on its own Absent"
            );
        }
        // Every registered sid hit row 21 — its OWN Present answer.
        for n in 0..10 {
            let sid = format!("r{n}");
            assert!(
                report
                    .verdicts
                    .iter()
                    .any(|(s, v)| s == &sid && v.row == 21),
                "{sid} first-pull row 21 on its own Present: {:?}",
                report.verdicts.iter().filter(|(s, _)| s.starts_with('r')).collect::<Vec<_>>()
            );
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The concurrency is real, not decorative: overlapping probes must be
    // observed in flight. A barrier-style probe that sleeps briefly makes
    // serialization provably visible (max concurrency would be 1); lane
    // overlap drives it above 1. This is a lane count, not a wall-clock
    // assertion — no timing flakiness beyond the 5ms sleep granularity.
    #[test]
    fn parallel_probe_actually_overlaps() {
        use std::sync::atomic::{AtomicUsize, Ordering as AOrd};
        let inflight = std::sync::Arc::new(AtomicUsize::new(0));
        let max_inflight = std::sync::Arc::new(AtomicUsize::new(0));
        let inflight2 = std::sync::Arc::clone(&inflight);
        let max2 = std::sync::Arc::clone(&max_inflight);
        let probe = move |_sid: &str| {
            let now = inflight2.fetch_add(1, AOrd::SeqCst) + 1;
            max2.fetch_max(now, AOrd::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(5));
            inflight2.fetch_sub(1, AOrd::SeqCst);
            BProbe::Present
        };
        let targets: Vec<String> = (0..8).map(|n| format!("t{n}")).collect();
        let out = probe_parallel(&targets, &probe);
        assert_eq!(out.len(), 8, "every target answered");
        assert!(out.values().all(|b| *b == BProbe::Present));
        assert!(
            max_inflight.load(AOrd::SeqCst) > 1,
            "probes overlapped in flight — max concurrency {}",
            max_inflight.load(AOrd::SeqCst)
        );
        // Degenerate inputs never spawn and never lose answers.
        let empty: [String; 0] = [];
        assert!(probe_parallel(&empty, &probe).is_empty());
        let one = probe_parallel(&["solo".to_string()], &probe);
        assert_eq!(one.get("solo"), Some(&BProbe::Present));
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
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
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
            &mirror, &sync, &mut store, PassKind::Steady, &b_absent, &never_suspended, false,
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

    // -- the mass-absent guard (E4) -------------------------------------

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

    // 10 absent out of 10 answered: the guard trips and NOTHING executes —
    // every victim's record survives, no file is touched, no batch commit
    // lands, and the loud note carries the counts plus the arming command.
    #[test]
    fn guard_withholds_all_death_verdicts_when_tripped() {
        let (mirror, sync) = setup("guard-trip");
        write_session(&mirror, "d0", b"{\"a\":1}\n");
        let mut st = absent_pull_state(10);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
        )
        .unwrap();
        assert!(report.guard_tripped);
        assert!(report.purged.is_empty(), "zero purges under a tripped guard");
        assert!(report.reaped.is_empty());
        for i in 0..10 {
            assert!(
                st.sessions.contains_key(&format!("d{i}")),
                "d{i}'s record survives — the verdict is withheld, not executed"
            );
        }
        assert!(
            mirror.join("projects/lab/d0.jsonl").exists(),
            "no file is touched"
        );
        let note = report
            .notes
            .iter()
            .find(|n| n.contains("mass-absent guard"))
            .expect("the loud note is mandatory");
        assert!(note.contains("10/10"), "counts in the note: {note}");
        assert!(
            note.contains("stub-client sync --confirm-delete"),
            "the note carries the arming instruction: {note}"
        );
        // …but the verdicts were still classified — the guard blocks
        // execution, not judgment.
        assert!(
            report.verdicts.iter().any(|(_, v)| v.action == Action::Purge),
            "verdicts classify normally: {:?}",
            report.verdicts
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The armed pass is the sole bypass: same shape, armed=true — every
    // death verdict executes and the note records the override.
    #[test]
    fn armed_pass_executes_under_tripped_guard() {
        let (mirror, sync) = setup("guard-armed");
        let mut st = absent_pull_state(10);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, true,
        )
        .unwrap();
        assert!(report.guard_tripped, "the guard still trips — arming overrides, not erases");
        assert_eq!(report.purged.len(), 10, "every victim purged");
        for i in 0..10 {
            assert!(!st.sessions.contains_key(&format!("d{i}")));
        }
        let note = report
            .notes
            .iter()
            .find(|n| n.contains("overridden by confirmMassDelete"))
            .expect("the override is logged");
        assert!(note.contains("10/10"), "{note}");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // FLOOR boundary: 7 absents of 7 answered must NOT trip (sub-8
    // accident loss is bounded, small-installation wipes are legitimate);
    // 8 of 8 must. Ratio boundary: 8 absents among 17 answered is below
    // half (8×2=16 < 17) — no trip; 8 among 16 is exactly half — trips.
    #[test]
    fn guard_floor_and_ratio_boundaries() {
        let (mirror, sync) = setup("guard-floor");
        // 7/7 absent — below the floor: executes.
        let mut st = absent_pull_state(7);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
        )
        .unwrap();
        assert!(!report.guard_tripped);
        assert_eq!(report.purged.len(), 7, "sub-floor absents execute normally");
        std::fs::remove_dir_all(&mirror).unwrap();

        // 8/8 — at the floor: trips.
        let (mirror, sync) = setup("guard-floor8");
        let mut st = absent_pull_state(8);
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
        )
        .unwrap();
        assert!(report.guard_tripped, "8/8 trips");
        assert!(report.purged.is_empty());
        std::fs::remove_dir_all(&mirror).unwrap();

        // 8 absents among 17 answered — just below the half line: no trip.
        let (mirror, sync) = setup("guard-ratio-low");
        let mut st = absent_pull_state(8);
        for i in 0..9 {
            st.sessions.insert(
                format!("p{i}"),
                pull_rec(&format!("p{i}"), "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            );
        }
        let probe = |sid: &str| {
            if sid.starts_with('p') { BProbe::Present } else { BProbe::Absent }
        };
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &probe, &never_suspended, false,
        )
        .unwrap();
        assert!(!report.guard_tripped, "8/17 is below half — no trip");
        assert_eq!(report.purged.len(), 8);
        std::fs::remove_dir_all(&mirror).unwrap();

        // 8 absents among 16 answered — exactly half: trips (×2 ≥).
        let (mirror, sync) = setup("guard-ratio-half");
        let mut st = absent_pull_state(8);
        for i in 0..8 {
            st.sessions.insert(
                format!("p{i}"),
                pull_rec(&format!("p{i}"), "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
            );
        }
        let probe = |sid: &str| {
            if sid.starts_with('p') { BProbe::Present } else { BProbe::Absent }
        };
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &probe, &never_suspended, false,
        )
        .unwrap();
        assert!(report.guard_tripped, "8/16 is exactly half — trips");
        assert!(report.purged.is_empty());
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
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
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
            &|_: &str| BProbe::Present, &never_suspended, false,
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
        run(&mirror, &sync, &mut st, PassKind::Steady, &b_unknown, &never_suspended, false)
            .unwrap();
        let rec = &st.sessions["s"];
        assert!(rec.task.is_none(), "the published task row is cleaned");
        assert!(rec.pull.is_some(), "everything else is preserved");
        // …and the NEXT pass classifies the same shape through the pull
        // rows instead of the row-5 shadow — the cleanup is what makes
        // rows 11/18 reachable for genuinely published sessions.
        let report = run(
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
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
        run(&mirror, &sync, &mut st2, PassKind::Steady, &b_unknown, &never_suspended, false)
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
            &mirror, &sync, &mut st, PassKind::Steady, &b_absent, &never_suspended, false,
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
            &|_: &str| BProbe::Present, &never_suspended, false,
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
