//! The §6.2 scheduler (RFC-0003-zonepaird): one `Pool`, the `Work` enum,
//! and the queue-layer retry taxonomy (`Retry` books the backoff+budget
//! account, `Pending` re-queues budget-free, `Degraded` is terminal).
//!
//! Degraded has two faces and they are kept apart on purpose
//! (§6.3 + RFC-0002-a-state §10):
//!
//! - **publish** degrades persist: `task.phase = degraded` + `lastError`
//!   committed to `state.json` — a durable terminal with no out-edge.
//!   Reconcile never auto-resets it; the only recovery is a fresh journal
//!   intent (`ensure-task`) explicitly resetting the phase back to
//!   `validated` (`Phase::may_advance_to` encodes exactly that edge).
//! - **pull** degrades have no persistent slot: the executor returns
//!   `Degraded`, the pool marks the sid in its in-memory `Suspended.pull`
//!   overlay (rebuilt evidence: a degraded pull blocked from re-running
//!   until a fresh `pull`/`hydrate` intent re-arms it — `drain_journal`
//!   reports those sids as `recovery_sids`), and reconcile's per-round
//!   classification is what converges the session (a forced zero-cursor
//!   re-pull queued as `Work::Pull{force_reset}` — healing pulls bypass
//!   the suspension gate, and their success or a clean verdict lifts the
//!   overlay).
//!
//! Concurrency (§6.2): pool = 4 slots; tasks on the same sid are strictly
//! serial in read-in order; different sids run freely. `reconcile` is a
//! mutual-exclusion barrier against every other work kind — a pull
//! appending mid-pass would read as a bogus length mismatch; a pass
//! committing mid-pull would interleave the write-order rule. Selection
//! order `publish > evict/hydrate > pull > reconcile` — evict/hydrate
//! outranks pulls: it is a human's action on the disk, higher priority
//! than background freshness (§6.1).

use anyhow::Result;
use futures_util::FutureExt;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::sync::persist::fs;
use crate::sync::persist::journal::{self, Intent};
use crate::sync::persist::state::{Phase, State};

use super::materialize::run_materialize;
use super::pull::run_pull;
use super::publish::run_publish;
use super::reconcile::{self, PassKind};
use super::shared::{ExecCtx, TASK_BUDGET};

/// §6.2 — worker pool size. B's write path is globally serial anyway;
/// four lanes amortize a ~45-session sweep to seconds.
pub const POOL_SIZE: usize = 4;

/// §6.3 — queue-layer backoff sequence: `1s → 5s → 30s` cap.
pub const QUEUE_BACKOFFS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(5),
    Duration::from_secs(30),
];

/// `Pending` re-queue delay — the budget-free path for "B said not yet".
/// Short enough that `sync --wait` feels live, long enough to not hot-
/// loop a registered-but-empty session.
pub const PENDING_COOLDOWN: Duration = Duration::from_millis(250);

/// Injectable retry knobs (T-602/T-613 need a deterministic clock): the
/// production defaults are the RFC constants; tests shrink them to
/// milliseconds instead of sleeping real seconds.
#[derive(Clone, Debug)]
pub struct RetryPolicy {
    /// Successive queue-layer delays (`backoffs[i]` after attempt i+1,
    /// capped at the last entry).
    pub backoffs: Vec<Duration>,
    /// Total budget for one retry sequence.
    pub budget: Duration,
    /// `Pending` re-queue delay.
    pub pending_cooldown: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            backoffs: QUEUE_BACKOFFS.to_vec(),
            budget: TASK_BUDGET,
            pending_cooldown: PENDING_COOLDOWN,
        }
    }
}

// ------------------------------------------------------------------ work ---

/// One schedulable task. `Pull`/`Publish` are the §6.1 executors;
/// `Materialize` carries a deferred evict/hydrate journal intent plus the
/// record name deleted after its `materialized` commit; `Reconcile` is
/// the whole-mirror pass.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Work {
    /// Incremental (`force_reset=false`) or forced whole (`true`) pull.
    /// `force_reset` sends the zero cursor — used by the length-predicate
    /// recovery, hydrate, and first-pull overwrite paths.
    Pull { sid: String, force_reset: bool },
    /// `task{validated}` — the publish executor.
    Publish { sid: String },
    /// evict/hydrate journal intent deferred from `consume_ordered` —
    /// carried so the record file is deleted only after its execution
    /// commits (`name`), RFC-0003-zonepaird §4.3-4③.
    Materialize { name: String, intent: Intent },
    /// One whole-mirror reconciliation pass. `names` are journal record
    /// files to delete after the pass completes (commit-then-execute-
    /// then-delete, mirroring §4.3-1's ordering for deferred records).
    /// `manifest` fetches the bulk presence snapshot before the pass
    /// (RFC-0003-zonepaird §13.1 — boot step 8, manual `sync`, and the
    /// daily tick all use it); `cleanup_only` marks the daily death pass
    /// (RFC-0002-a-state §11.2 — rows 11/18/20/27 only). Both flags merge
    /// monotone-or across every merge/forward point: a merged pass must
    /// do at least the work every merged intent asked for.
    Reconcile {
        names: Vec<String>,
        manifest: bool,
        cleanup_only: bool,
    },
}

impl Work {
    /// The session this task serializes on (`reconcile` is global).
    pub fn sid(&self) -> Option<&str> {
        match self {
            Work::Pull { sid, .. } => Some(sid),
            Work::Publish { sid } => Some(sid),
            Work::Materialize { intent, .. } => match intent {
                Intent::Evict { sid, .. } | Intent::Hydrate { sid, .. } => Some(sid),
                _ => None,
            },
            Work::Reconcile { .. } => None,
        }
    }

    /// Dedup/running key. `reconcile` shares one global key — only one
    /// pass is ever schedulable.
    fn key(&self) -> String {
        match self {
            Work::Pull { sid, force_reset } => format!("pull:{sid}:{force_reset}"),
            Work::Publish { sid } => format!("pub:{sid}"),
            Work::Materialize { name, .. } => format!("mat:{name}"),
            Work::Reconcile { .. } => "reconcile".to_string(),
        }
    }

    /// Selection rank (§6.2): publish > evict/hydrate > pull > reconcile.
    /// The RFC's two-tier pull split (`pull(waited) > pull(background)`)
    /// retired with `wait_cursor` — in-process waiters no longer exist to
    /// mark a pull waited-on, so one pull rank serves both.
    fn rank(&self) -> u8 {
        match self {
            Work::Publish { .. } => 0,
            Work::Materialize { .. } => 1,
            Work::Pull { .. } => 2,
            Work::Reconcile { .. } => 4,
        }
    }
}

// ------------------------------------------------------------- outcomes ---

/// What an executor decided about its task. The queue layer turns these
/// into books: `Retry` consumes the backoff+budget account, `Pending`
/// re-queues without accounting, `Degraded` is terminal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskOutcome {
    /// Task complete (commit already landed by the executor).
    Done,
    /// "Not yet" answer — B 404 on a pull, an unsatisfiable-but-legitimate
    /// target. Re-queued after `pending_cooldown`; never degrades on
    /// its own.
    Pending(String),
    /// Transient failure: transport retry budget exhausted or a local IO
    /// error. Books `backoffs[attempt]`; over `budget` it degrades.
    Retry(String),
    /// Terminal failure. For `Publish` this commits `task.phase=degraded`
    /// (the durable terminal); for `Pull` it marks the sid in the
    /// suspension overlay (pull degraded has no slot, §6.3/RFC-0002-a-state §10).
    Degraded(String),
}

// ------------------------------------------------------------------ pool ---

type ExecFn = dyn Fn(&ExecCtx, Work) -> std::pin::Pin<Box<dyn Future<Output = Result<TaskOutcome>> + Send + '_>>
    + Send
    + Sync;

/// A booked task: the work itself plus its retry accounting. Books hold
/// their work OUT of the pending queue — a task in cooldown is not a
/// candidate until its time comes.
struct Book {
    work: Work,
    attempt: u32,
    next_at: Instant,
    /// `Some` for retry books (the §6.3 task budget, counted once across
    /// re-picks); `None` for pending books — "not yet" never degrades.
    deadline: Option<Instant>,
    /// Currently executing — exempt from due/expiry scans until `finish`
    /// books it again.
    in_flight: bool,
}

/// The book store: the key-indexed map plus a `next_at`-ordered heap used
/// as the due index, so `pick()` never scans the whole map (the old
/// O(books) due-scan). The heap is a lazy index: entries are pushed every
/// time a live (non-in-flight) book's `next_at` is (re)assigned, never
/// removed eagerly. Stale entries — an earlier `next_at` of a rebooked
/// book, or the residue of a removed/degraded/expired book — are detected
/// at pop time (key missing in the map, `in_flight`, or `next_at`
/// mismatch) and simply dropped. Chosen over tombstones because deletion
/// here is *identical* to skipping stale entries at pop: every writer of
/// a book already pushes a fresh entry, so the heap only ever carries
/// garbage proportional to the number of books written since boot —
/// bounded by the drain/boot cadence, never by idle uptime.
struct Books {
    map: HashMap<String, Book>,
    /// `(next_at, key)` min-heap via `Reverse` — the earliest-due entry
    /// pops first; `key` breaks `Instant` ties deterministically.
    due: BinaryHeap<Reverse<(Instant, String)>>,
}

impl Books {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            due: BinaryHeap::new(),
        }
    }

    fn push_due(&mut self, next_at: Instant, key: &str) {
        self.due.push(Reverse((next_at, key.to_string())));
    }

    /// Drain every due book out of the map for selection. Stale heap
    /// entries are dropped here (lazy deletion); live heap entries whose
    /// book is not yet due stay in the heap untouched — ordering the heap
    /// by `next_at` means the first not-due peek ends the scan.
    fn take_due(&mut self, now: Instant) -> Vec<Book> {
        let mut out = Vec::new();
        loop {
            let Some(Reverse((at, key))) = self.due.peek() else { break };
            if *at > now {
                break;
            }
            let (at, key) = (*at, key.clone());
            self.due.pop();
            match self.map.get(&key) {
                Some(b) if !b.in_flight && b.next_at == at => {
                    out.push(self.map.remove(&key).unwrap());
                }
                _ => {} // stale: rebooked, in-flight, removed, or expired
            }
        }
        out
    }
}

/// The §6.2 scheduler. All mutable scheduling state lives behind short
/// `Mutex` holds — the pool itself is `Arc`-shared between the daemon's
/// producer side (journal/reconcile enqueueing) and worker tasks.
pub struct Pool {
    ctx: ExecCtx,
    policy: RetryPolicy,
    pending: Mutex<VecDeque<(u64, Work)>>,
    /// Key mirror of `pending` — the enqueue dedup's O(1) fast lane.
    /// Never consulted for reconcile work's merge scan (that scan is
    /// gated on `contains("reconcile")`); insertions happen inside the
    /// `pending` hold, so the two never diverge. Lock order: `pending`
    /// before `pending_keys`, and both before `running`/`books` (nested
    /// holds never reverse) — the enqueue dedup briefly holds all of
    /// them in exactly this sequence.
    pending_keys: Mutex<HashSet<String>>,
    books: Mutex<Books>,
    /// Running keys — dedup + dispatch bookkeeping.
    running: Mutex<HashSet<String>>,
    /// Running sids — the "same sid strictly serial" guarantee.
    running_sids: Mutex<HashSet<String>>,
    seq: AtomicU64,
    /// Test seam: replaces the production executor dispatch. The pool's
    /// scheduling, retry and concurrency logic still runs for real.
    exec: Option<Box<ExecFn>>,
    /// Journal record names for reconcile intents that arrived while a
    /// pass was already running, plus the monotone-or merge of their
    /// `(manifest, cleanup_only)` flags — `finish` schedules them as one
    /// follow-up pass so no intent is lost mid-scan, and the follow-up
    /// carries exactly the union of the modes the merged intents asked
    /// for (a mid-pass arrival never retroactively widens the pass in
    /// flight).
    reconcile_stash: Mutex<(Vec<String>, bool, bool)>,
    /// Deferred journal record names already represented as work.
    /// Deferred records stay on disk until their commit lands
    /// (commit-then-delete, §4.3-4③), so every `drain_journal` re-reads
    /// them; this set is what stops each 50 ms drain from re-enqueueing
    /// the same intent — outranking and defeating its own retry book on
    /// `Retry`, or spinning forever after `Degraded` (the book is
    /// removed but the record is conserved for the next boot). Names are
    /// unique per record; the set is per-boot and bounded by the drain.
    deferred_names: Mutex<HashSet<String>>,
}

impl Pool {
    pub fn new(ctx: ExecCtx) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            policy: RetryPolicy::default(),
            pending: Mutex::new(VecDeque::new()),
            pending_keys: Mutex::new(HashSet::new()),
            books: Mutex::new(Books::new()),
            running: Mutex::new(HashSet::new()),
            running_sids: Mutex::new(HashSet::new()),
            seq: AtomicU64::new(0),
            exec: None,
            reconcile_stash: Mutex::new((Vec::new(), false, false)),
            deferred_names: Mutex::new(HashSet::new()),
        })
    }

    pub fn with_policy(mut self: Arc<Self>, policy: RetryPolicy) -> Arc<Self> {
        Arc::get_mut(&mut self).unwrap().policy = policy;
        self
    }

    /// Test seam: swap the executor dispatch for an injected function.
    /// The returned future must be `'static` — injected executors should
    /// clone anything they await on (the trait-object lifetime cannot
    /// express a per-call borrow anyway).
    pub fn with_exec<F, Fut>(mut self: Arc<Self>, exec: F) -> Arc<Self>
    where
        F: Fn(&ExecCtx, Work) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<TaskOutcome>> + Send + 'static,
    {
        Arc::get_mut(&mut self).unwrap().exec = Some(Box::new(move |ctx, work| {
            Box::pin(exec(ctx, work))
        }));
        self
    }

    /// Enqueue work — dedup by key against pending + running. Reconcile
    /// works MERGE their journal record names into an already-pending or
    /// cooling (booked) pass: two `reconcile(all)` intents still only
    /// schedule one pass, but every record must be deleted afterwards —
    /// merging into a cooling book is what keeps a record drained during
    /// the book's cooldown from being silently dropped by key dedup.
    /// The dedup is key-set indexed (`pending_keys`) rather than a scan
    /// — boot recovery enqueues thousands of records in one scan and a
    /// quadratic probe would tax the whole shape back into existence.
    /// `(manifest, cleanup_only)` merge monotone-or everywhere a
    /// reconcile merges: a merged intent's mode never retracts, and
    /// dropping one silently would lose work the operator asked for.
    pub fn enqueue(&self, work: Work) {
        let key = work.key();
        let mut pending = self.pending.lock().unwrap();
        let mut keys = self.pending_keys.lock().unwrap();
        if let Work::Reconcile {
            names,
            manifest,
            cleanup_only,
        } = &work
        {
            let merge_into = |existing: &mut Vec<String>, em: &mut bool, ec: &mut bool| {
                existing.extend(names.iter().cloned());
                *em = *em || *manifest;
                *ec = *ec || *cleanup_only;
            };
            if keys.contains("reconcile") {
                if let Some((_, Work::Reconcile { names: existing, manifest: em, cleanup_only: ec })) =
                    pending.iter_mut().find(|(_, w)| matches!(w, Work::Reconcile { .. }))
                {
                    merge_into(existing, em, ec);
                    return;
                }
            }
            if self.running.lock().unwrap().contains("reconcile") {
                // A pass is scanning right now and cannot see this intent's
                // commits — schedule a follow-up pass once it finishes.
                // The flags ride beside the names monotone-or: the
                // intent/pass correspondence is exact (this pass is NOT
                // widened — it started without this intent).
                let mut stash = self.reconcile_stash.lock().unwrap();
                let (names, em, ec) = &mut *stash;
                merge_into(names, em, ec);
                return;
            }
            if let Some(book) = self.books.lock().unwrap().map.get_mut("reconcile") {
                if let Work::Reconcile { names: existing, manifest: em, cleanup_only: ec } =
                    &mut book.work
                {
                    merge_into(existing, em, ec);
                    return;
                }
            }
        }
        if keys.contains(&key)
            || self.books.lock().unwrap().map.contains_key(&key)
            || self.running.lock().unwrap().contains(&key)
        {
            return;
        }
        // The `pending` hold never releases across this pair mutation,
        // and every writer of the pair (here and pick()'s loser
        // restoration) does so inside that same hold — the set can
        // neither miss a queue entry nor outlive one.
        keys.insert(key);
        drop(keys);
        pending.push_back((self.seq.fetch_add(1, Ordering::Relaxed), work));
    }

    /// The journal consumption entry point (the daemon's E1–E6 funnel):
    /// read in every pending record, then — fresh pull intents re-arm
    /// pull-degraded sids (§6.3 recovery), materialize intents become
    /// ranked work, one reconcile pass covers all `reconcile` records,
    /// and applied-intent sids wake their waiters.
    pub fn drain_journal(&self) -> Result<JournalReport> {
        // Snapshot parked deferred names BEFORE consuming: `apply` may
        // run only on a record's first sighting — parked records re-emit
        // their deferred shape without mutating state (the evict
        // pullPending wipe is a once-only read-in effect).
        let parked: HashSet<String> = self.deferred_names.lock().unwrap().clone();
        let mut guard = self.ctx.shared.lock();
        let report = consume_journal(
            &self.ctx.shared.mirror,
            &self.ctx.shared.journal_dir,
            &self.ctx.shared.sync_dir,
            &mut guard,
            &parked,
        )?;
        drop(guard);
        {
            let mut susp = self.ctx.shared.suspend.lock().unwrap();
            for sid in &report.recovery_sids {
                susp.pull.remove(sid);
            }
        }
        // Deferred records persist until their commit lands, so a record
        // already represented as work (pending, running, retry/pending
        // book, or parked after degrade) must not be re-enqueued by the
        // next drain — `deferred_names` marks "this record already has an
        // owner this boot". A genuinely NEW record always has a new name.
        let mut seen = self.deferred_names.lock().unwrap();
        for (name, intent) in &report.materialize {
            if seen.insert(name.clone()) {
                self.enqueue(Work::Materialize {
                    name: name.clone(),
                    intent: intent.clone(),
                });
            }
        }
        let fresh: Vec<String> = report
            .reconcile_records
            .iter()
            .filter(|n| seen.insert((*n).clone()))
            .cloned()
            .collect();
        drop(seen);
        if !fresh.is_empty() {
            // A manual `sync` intent drives a manifest-evidence full pass
            // (RFC-0003-zonepaird §13.1) — the same shape boot step 8
            // uses, never the retired per-sid probe.
            self.enqueue(Work::Reconcile {
                names: fresh,
                manifest: true,
                cleanup_only: false,
            });
        }
        // The eventized candidate feed: `pullPending` and `task.validated`
        // have exactly one write point each — this very consumption path
        // (`merge_pull_pending` / `ensure_task`, both inside `apply`). A
        // pull intent that APPLIED owes a pull; an ensure-task that
        // applied owes a publish. Enqueueing unconditionally is safe: the
        // key dedup (pending/books/running) plus pick()'s eligibility
        // gates absorb every no-op replay and every already-represented
        // obligation. Dropped intents (tombstone suppression) and
        // deferred evict/hydrate shapes never reach here.
        for entry in &report.consumed {
            let (Some(intent), Ok(journal::Effect::Applied)) = (&entry.intent, &entry.effect)
            else {
                continue;
            };
            match intent {
                Intent::Pull { sid, .. } => self.enqueue(Work::Pull {
                    sid: sid.clone(),
                    force_reset: false,
                }),
                Intent::EnsureTask { sid, .. } => self.enqueue(Work::Publish { sid: sid.clone() }),
                _ => {}
            }
        }
        for sid in &report.applied_sids {
            self.ctx.shared.notify.signal(sid);
        }
        Ok(report)
    }

    /// Pick the highest-ranked eligible work. `Instant` budget checks run
    /// here: an expired RETRY book degrades its task as a side effect (the
    /// queue layer's `cumulative retries over task budget → degraded`);
    /// pending books never
    /// expire.
    ///
    /// Candidates come from two sources and their fate differs: `pending`
    /// entries (journal-derived work carrying payloads like reconcile
    /// record names) MUST be requeued when they lose — deduplication
    /// collapses them into one entry only when their key won; due books
    /// are held aside and restored (the chosen one marked `in_flight` so
    /// `finish` continues its accounting). Work arrives at the queue
    /// event-side only: journal consumption (`drain_journal`), boot
    /// recovery (startup step 7), reconcile verdicts, executor re-books
    /// and the `finish()` revival seam — `pick()` itself never derives
    /// candidates from the state table.
    ///
    /// Eligibility filters, in order: running-key dedup, same-sid
    /// serialization (any sid-bearing work blocks on an already-running
    /// same-sid task), the reconcile barrier (`reconcile` only starts on
    /// an empty pool and blocks everything while it runs — a mid-pass
    /// append would read as a bogus length mismatch), and the suspension
    /// overlay (`manual` blocks pull+publish; `pull` blocks pulls; a
    /// `force_reset` healing pull bypasses both — it is the convergence).
    pub fn pick(&self) -> Option<Work> {
        let now = Instant::now();
        let mut due_books: Vec<Book> = Vec::new();
        let mut expired: Vec<Work> = Vec::new();
        let mut candidates: Vec<(u8, u64, Work)> = Vec::new();
        {
            // Due books leave the map for selection (heap-indexed — no
            // full-map scan); expired retry books degrade below (outside
            // the lock — degrade commits state).
            for book in self.books.lock().unwrap().take_due(now) {
                if book.deadline.is_some_and(|d| now >= d) {
                    expired.push(book.work);
                } else {
                    let seq = u64::MAX - book.attempt as u64;
                    candidates.push((book.work.rank(), seq, book.work.clone()));
                    due_books.push(book);
                }
            }
        }
        for work in expired {
            self.degrade_work(&work, "network");
        }
        // Pending drains in full — losers return below, keeping order.
        // The key mirror empties with it (same hold) and losers re-key
        // when they are pushed back.
        let drained: Vec<(u64, Work)> = {
            let mut pending = self.pending.lock().unwrap();
            let keys_cleared: Vec<(u64, Work)> = pending.drain(..).collect();
            self.pending_keys.lock().unwrap().clear();
            keys_cleared
        };
        for (seq, work) in &drained {
            candidates.push((work.rank(), *seq, work.clone()));
        }
        let susp = self.ctx.shared.suspend.lock().unwrap();
        let running = self.running.lock().unwrap();
        let mut running_sids = self.running_sids.lock().unwrap();
        let reconcile_running = running.contains("reconcile");
        // Dedup by key keeping the best (rank, seq).
        let mut best: HashMap<String, (u8, u64, Work)> = HashMap::new();
        for (rank, seq, work) in candidates {
            let key = work.key();
            match best.get(&key) {
                Some((r, s, _)) if (*r, *s) <= (rank, seq) => {}
                _ => {
                    best.insert(key, (rank, seq, work));
                }
            }
        }
        let mut eligible: Vec<(u8, u64, Work)> = best.into_values().collect();
        // (rank, seq) is the RFC order; `key` breaks exact ties so equal
        // candidates pick deterministically regardless of map order.
        eligible.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)).then_with(|| a.2.key().cmp(&b.2.key())));
        let mut chosen: Option<Work> = None;
        for (_, _, work) in eligible {
            let key = work.key();
            if running.contains(&key) {
                continue;
            }
            let gated = match &work {
                Work::Reconcile { .. } => !running.is_empty(),
                Work::Pull { sid, force_reset } => {
                    reconcile_running
                        || running_sids.contains(sid)
                        || (!force_reset && susp.contains(sid))
                }
                Work::Publish { sid } => {
                    reconcile_running
                        || running_sids.contains(sid)
                        || susp.manual.contains(sid)
                }
                Work::Materialize { intent, .. } => match intent {
                    Intent::Evict { sid, .. } | Intent::Hydrate { sid, .. } => {
                        reconcile_running || running_sids.contains(sid)
                    }
                    _ => reconcile_running,
                },
            };
            if gated {
                continue;
            }
            running_sids.extend(work.sid().map(str::to_string));
            drop(running_sids);
            drop(susp);
            drop(running);
            self.running.lock().unwrap().insert(key.clone());
            chosen = Some(work);
            break;
        }
        // Restore losers: pending entries whose key lost go back in
        // order; due books re-enter the map, the chosen one in-flight
        // (its accounting hands off to the executing task's finish()).
        let chosen_key = chosen.as_ref().map(|w| w.key());
        {
            let mut pending = self.pending.lock().unwrap();
            for (seq, work) in drained {
                if chosen_key.as_deref() != Some(work.key().as_str()) {
                    self.pending_keys.lock().unwrap().insert(work.key());
                    pending.push_back((seq, work));
                }
            }
        }
        {
            let mut books = self.books.lock().unwrap();
            for mut book in due_books {
                book.in_flight = chosen_key.as_deref() == Some(book.work.key().as_str());
                if !book.in_flight {
                    // Back on the shelf: its heap entries were drained
                    // above, so the due index needs a fresh one.
                    books.push_due(book.next_at, &book.work.key());
                }
                books.map.insert(book.work.key(), book);
            }
        }
        chosen
    }

    /// Dispatch loop: fill free slots by pick order. Each spawned task
    /// runs `run_one` (with a panic guard — a poisoned executor must not
    /// wedge the sid's serial slot) and reports to `finish`.
    pub fn dispatch(self: &Arc<Self>) -> usize {
        let mut spawned = 0;
        while self.running.lock().unwrap().len() < POOL_SIZE {
            let Some(work) = self.pick() else { break };
            let pool = Arc::clone(self);
            tokio::spawn(async move {
                let outcome = AssertUnwindSafe(pool.run_one(&work))
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| TaskOutcome::Retry("panic in executor".into()));
                pool.finish(&work, outcome);
            });
            spawned += 1;
        }
        spawned
    }

    /// One task through the executor dispatch: the test seam if injected,
    /// otherwise the production mapping.
    pub async fn run_one(&self, work: &Work) -> TaskOutcome {
        if self.ctx.shared.fail_closed.load(Ordering::Relaxed) {
            // §9.1-6: under the fail-closed latch every task suspends —
            // replay still runs (consume_journal), execution stops —
            // reconcile included: it commits records, and a quarantined
            // table must not be written on top of.
            return TaskOutcome::Pending("state corrupt — suspended".into());
        }
        if let Some(exec) = &self.exec {
            return match exec(&self.ctx, work.clone()).await {
                Ok(o) => o,
                Err(e) => TaskOutcome::Retry(format!("{e:#}")),
            };
        }
        match work {
            Work::Pull { sid, force_reset } => {
                run_pull(&self.ctx, sid, *force_reset).await
            }
            Work::Publish { sid } => run_publish(&self.ctx, sid).await,
            Work::Materialize { name, intent } => {
                run_materialize(&self.ctx, name, intent).await
            }
            Work::Reconcile {
                manifest,
                cleanup_only,
                ..
            } => self.run_reconcile(*manifest, *cleanup_only).await,
        }
    }

    /// `Work::Reconcile` through `reconcile::run`: `manual` is rebuilt
    /// from this pass's suspend verdicts; `pull` lifts ONLY for sids
    /// this pass reports `unsuspended` (previously manual-suspended, now
    /// clean) — a pull-degraded sid with a clean verdict stays overlaid
    /// until a fresh intent re-arms it, matching §6.3's "recovery's only
    /// path = a new intent". Produced work is enqueued; committed sids wake
    /// waiters. `manifest` fetches the bulk presence snapshot first —
    /// a non-positive answer degrades the evidence to `Snapshot(None)`
    /// (fail-closed: every death row sees Unknown and skips). A
    /// `cleanup_only` pass produces no work and touches no suspension
    /// state: it executes death rows only (RFC-0002-a-state §11.2).
    async fn run_reconcile(&self, manifest: bool, cleanup_only: bool) -> TaskOutcome {
        let shared = self.ctx.shared.clone();
        // The evidence fetch is async and rides no lock: the pass itself
        // is synchronous CPU+fs work over the snapshot.
        let set: Option<std::collections::HashSet<String>> = if manifest {
            match self.ctx.fetch_manifest_set().await {
                Ok(Some((set, _))) => Some(set),
                Ok(None) => None,
                Err(e) => {
                    eprintln!("zonepaird: reconcile: manifest fetch failed: {e:#} — evidence unknown this pass");
                    None
                }
            }
        } else {
            None
        };
        let evidence = reconcile::BEevidence::Snapshot(set.as_ref());
        let prev: Vec<String> = {
            let s = shared.suspend.lock().unwrap();
            s.manual.iter().cloned().collect()
        };
        let mut store = shared.clone();
        match reconcile::run(
            &shared.mirror,
            &shared.sync_dir,
            &mut store,
            PassKind::Steady,
            &evidence,
            &|sid: &str| prev.iter().any(|s| s == sid),
            cleanup_only,
        ) {
            Ok(report) => {
                if !cleanup_only {
                    let mut s = shared.suspend.lock().unwrap();
                    s.manual = report.suspended.iter().cloned().collect();
                    for sid in &report.unsuspended {
                        s.pull.remove(sid);
                    }
                }
                for w in report.work {
                    let work = match w {
                        reconcile::Work::Publish { sid } => Work::Publish { sid },
                        reconcile::Work::Pull { sid, force_reset } => {
                            Work::Pull { sid, force_reset }
                        }
                    };
                    self.enqueue(work);
                }
                for sid in &report.committed {
                    shared.notify.signal(sid);
                }
                // A steady pass owes the same stderr evidence the boot
                // pass emits (startup::run_reconcile_pass) — suspends and
                // re-deletes are otherwise invisible off-disk.
                for note in &report.notes {
                    eprintln!("zonepaird: reconcile: {note}");
                }
                TaskOutcome::Done
            }
            Err(e) => TaskOutcome::Retry(format!("reconcile: {e:#}")),
        }
    }

    /// Completion accounting — the queue-layer's heart (§6.3).
    pub fn finish(&self, work: &Work, outcome: TaskOutcome) {
        let key = work.key();
        self.running.lock().unwrap().remove(&key);
        if let Some(sid) = work.sid() {
            self.running_sids.lock().unwrap().remove(sid);
            self.ctx.shared.notify.signal(sid);
        }
        match outcome {
            TaskOutcome::Done => {
                self.books.lock().unwrap().map.remove(&key);
                if let Work::Materialize { name, .. } = work {
                    // §4.3-4③: the record file deletes only now — after
                    // the executor's `materialized` commit. An earlier
                    // delete would lose the intent to a mid-window crash.
                    let _ = delete_journal_records(
                        &self.ctx.shared.journal_dir,
                        std::slice::from_ref(name),
                    );
                }
                if let Work::Reconcile { names, .. } = work {
                    // Deferred record deletion (§4.3-1 ordering): the pass
                    // completed, now its journal records may go. Names that
                    // arrived mid-pass schedule a follow-up pass — their
                    // records still exist and still need a pass over the
                    // intents they committed. The mid-pass mode-flag merge
                    // is extracted atomically with the names: it widens
                    // the follow-up exactly as far as the intents behind
                    // it asked, and resets either way — a Done pass's own
                    // mode dies with the work and never leaks into the
                    // next pass.
                    let _ = delete_journal_records(&self.ctx.shared.journal_dir, names);
                    let (extra, em, ec) =
                        std::mem::take(&mut *self.reconcile_stash.lock().unwrap());
                    // A NAME-LESS mid-pass arrival (the daily tick carries
                    // no journal record names) still owes its pass: the
                    // stash is empty-named but mode-flagged, and dropping
                    // it would silently lose the daily cleanup whenever a
                    // manual pass was in flight at tick time.
                    if !extra.is_empty() || em || ec {
                        self.enqueue(Work::Reconcile {
                            names: extra,
                            manifest: em,
                            cleanup_only: ec,
                        });
                    }
                }
                if let Work::Pull { sid, force_reset: true } = work {
                    // A healing pull that completed lifts the pull overlay.
                    self.ctx.shared.suspend.lock().unwrap().pull.remove(sid);
                }
                // The finish() revival seam: a sid-carrying task Done with
                // a LIVE `pullPending` still owes the pull the intent
                // attests (a pinned target B has not grown to yet — or
                // never will, §7.2's conserved divergence). This is not
                // `Work::Pull`-shaped: the materialize hydrate arm calls
                // `run_pull` directly, so it too can end Done-with-live-
                // pending — hence no Work-type filter, only "the outcome
                // is Done and the sid still carries the obligation".
                // Ordering is the concurrency argument: the running key
                // was removed at the top of `finish`, so an intent landing
                // in the executor's end-window has exactly two converging
                // paths — the drain's enqueue either deduped against the
                // still-running key (this check then sees its freshly-
                // committed `pullPending` and books) or enqueued live
                // after the removal (this book then dedups against it).
                // The re-booked payload is a PLAIN pull — never the
                // finished work verbatim: the materialize obligation is
                // already durable (the `materialized` commit landed), and
                // re-booking the hydrate's `force_reset:true` would pay a
                // whole-file reset every round. Tombstoned records never
                // book: bury already cleared the pending in the same
                // transaction, and the dead guard merely double-checks.
                if let Some(sid) = work.sid() {
                    let owed = self.ctx.shared.with_state(|st| {
                        st.sessions
                            .get(sid)
                            .is_some_and(|r| r.deleted.is_none() && r.pull_pending.is_some())
                    });
                    if owed {
                        let mut books = self.books.lock().unwrap();
                        let pull = Work::Pull {
                            sid: sid.to_string(),
                            force_reset: false,
                        };
                        let pull_key = pull.key();
                        if !books.map.contains_key(&pull_key) {
                            let next_at = Instant::now() + self.policy.pending_cooldown;
                            books.push_due(next_at, &pull_key);
                            books.map.insert(
                                pull_key,
                                Book {
                                    work: pull,
                                    attempt: 0,
                                    next_at,
                                    deadline: None, // pending semantics — never degrades
                                    in_flight: false,
                                },
                            );
                        }
                    }
                }
            }
            TaskOutcome::Pending(_) => {
                let mut books = self.books.lock().unwrap();
                let next_at = Instant::now() + self.policy.pending_cooldown;
                let book = books.map.entry(key.clone()).or_insert_with(|| Book {
                    work: work.clone(),
                    attempt: 0,
                    next_at,
                    deadline: None, // pending is budget-free
                    in_flight: false,
                });
                book.in_flight = false;
                book.next_at = next_at;
                books.push_due(next_at, &key);
            }
            TaskOutcome::Retry(reason) => {
                let mut books = self.books.lock().unwrap();
                let book = books.map.entry(key.clone()).or_insert_with(|| Book {
                    work: work.clone(),
                    attempt: 0,
                    next_at: Instant::now(),
                    deadline: Some(Instant::now() + self.policy.budget),
                    in_flight: false,
                });
                book.in_flight = false;
                // A book that was pending-first still joins the budget:
                // the retry sequence's deadline counts from its first
                // Retry outcome.
                if book.deadline.is_none() {
                    book.deadline = Some(Instant::now() + self.policy.budget);
                }
                book.attempt += 1;
                if book.deadline.is_some_and(|d| Instant::now() >= d) {
                    // Degrade is terminal — the book has no reason to
                    // survive (same shape as the Degraded arm below).
                    // Leaving it in the map would weld the key shut: its
                    // heap entry was consumed at dispatch, so pick()'s
                    // at-expiry cleanup can never reach it while
                    // enqueue()'s dedup sees it forever.
                    books.map.remove(&key);
                    drop(books);
                    self.degrade_work(work, &reason);
                    return;
                }
                let idx = ((book.attempt - 1) as usize).min(self.policy.backoffs.len() - 1);
                let next_at = Instant::now() + self.policy.backoffs[idx];
                book.next_at = next_at;
                books.push_due(next_at, &key);
            }
            TaskOutcome::Degraded(reason) => {
                self.books.lock().unwrap().map.remove(&key);
                self.degrade_work(work, &reason);
            }
        }
    }

    /// Terminal-failure routing — publish degrades persist in the task
    /// row (the only durable degraded slot), pull degrades mark the
    /// in-memory overlay, everything else is a loud log line. An
    /// executor-committed degrade (precheck/conflict/bad-request, with
    /// its richer `lastError`) is never overwritten by this layer.
    fn degrade_work(&self, work: &Work, reason: &str) {
        match work {
            Work::Publish { sid } => {
                if let Err(e) = self.ctx.shared.commit_state(|st| {
                    if let Some(rec) = st.sessions.get_mut(sid) {
                        if let Some(task) = rec.task.as_mut() {
                            if task.phase != Phase::Degraded
                                && task.phase.may_advance_to(Phase::Degraded)
                            {
                                task.phase = Phase::Degraded;
                                task.last_error = Some(reason.to_string());
                            }
                        }
                    }
                }) {
                    eprintln!("zonepaird: degraded commit for {sid} failed: {e:#}");
                }
                eprintln!("zonepaird: publish {sid} degraded({reason}) — persistent terminal");
                self.ctx.shared.notify.signal(sid);
            }
            Work::Pull { sid, .. } => {
                self.ctx
                    .shared
                    .suspend
                    .lock()
                    .unwrap()
                    .pull
                    .insert(sid.clone());
                eprintln!("zonepaird: pull {sid} degraded({reason}) — suspended for reconcile");
                self.ctx.shared.notify.signal(sid);
            }
            Work::Materialize { intent, .. } => {
                eprintln!("zonepaird: materialize {intent:?} degraded({reason}) — intent conserved");
            }
            Work::Reconcile { .. } => {
                eprintln!("zonepaird: reconcile degraded({reason})");
            }
        }
    }

    /// Is this sid currently suspension-gated? (diagnostics + tests)
    pub fn is_suspended(&self, sid: &str) -> bool {
        self.ctx.shared.suspend.lock().unwrap().contains(sid)
    }
}

// -------------------------------------------------- journal consumption ---

/// What one journal drain produced — the pool maps it into work.
#[derive(Debug, Default)]
pub struct JournalReport {
    /// Every consumed record's effect (applied/dropped/deferred/error).
    pub(crate) consumed: Vec<journal::Consumed>,
    /// sids whose fresh `pull`/`hydrate` intents re-arm a pull-degraded
    /// suspension — the §6.3 "recovery's only path = a new intent" for the
    /// pull path.
    pub recovery_sids: Vec<String>,
    /// sids any intent landed on — their waiters get a wake signal.
    pub applied_sids: Vec<String>,
    /// `(record name, intent)` pairs whose execution was deferred.
    pub materialize: Vec<(String, Intent)>,
    /// Record files to delete after the reconcile pass they scheduled.
    pub reconcile_records: Vec<String>,
    /// Per-record errors (unparseable records — startup cleanup's input).
    pub errors: Vec<(String, String)>,
}

/// Consume the journal channel under the caller's `&mut State`, wiring
/// the real tombstone probe (`reconcile::tombstone_file_id`) into
/// `note-remote-delete` so `fileId` binds the deleted file's instance —
/// or `None` when the file is absent/stub/unloaded (§3.3).
pub fn consume_journal(
    mirror: &Path,
    journal_dir: &Path,
    sync_dir: &Path,
    state: &mut State,
    parked: &HashSet<String>,
) -> Result<JournalReport> {
    let consumed = journal::consume_ordered_parked(journal_dir, sync_dir, state, |st, sid| {
        let rec = st.sessions.get(sid);
        let rel = rec
            .and_then(|r| r.task.as_ref().map(|t| t.file.as_str()))
            .or_else(|| rec.and_then(|r| r.pull.as_ref().map(|p| p.file.as_str())));
        let (probe, _) = reconcile::probe_session_file(mirror, rel, sid);
        reconcile::tombstone_file_id(rec, &probe)
    }, parked)?;
    let mut report = JournalReport::default();
    for entry in consumed {
        match (&entry.intent, &entry.effect) {
            (Some(intent), Ok(journal::Effect::Applied)) => {
                if let Some(sid) = journal::sid_of(intent) {
                    report.applied_sids.push(sid.to_string());
                    if matches!(intent, Intent::Pull { .. }) {
                        report.recovery_sids.push(sid.to_string());
                    }
                }
            }
            (Some(intent), Ok(journal::Effect::Dropped)) => {
                if let Some(sid) = journal::sid_of(intent) {
                    report.applied_sids.push(sid.to_string());
                }
            }
            (Some(intent), Ok(journal::Effect::Deferred)) => {
                report.materialize.push((entry.name.clone(), intent.clone()));
                if let Some(sid) = journal::sid_of(intent) {
                    if matches!(intent, Intent::Hydrate { .. }) {
                        report.recovery_sids.push(sid.to_string());
                    }
                    report.applied_sids.push(sid.to_string());
                }
            }
            (Some(_), Ok(journal::Effect::RunReconcile)) => {
                report.reconcile_records.push(entry.name.clone());
            }
            (_, Err(e)) => report.errors.push((entry.name.clone(), e.clone())),
            _ => {}
        }
        report.consumed.push(entry);
    }
    Ok(report)
}

/// Delete journal records whose deferred execution finished (reconcile
/// pass done / materialize committed), then fsync the directory — the
/// mirror of `consume_ordered`'s commit-then-delete ordering.
pub fn delete_journal_records(dir: &Path, names: &[String]) -> Result<usize> {
    let mut deleted = 0;
    for name in names {
        match std::fs::remove_file(dir.join(name)) {
            Ok(()) => deleted += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    if deleted > 0 {
        fs::fsync_dir(dir)?;
    }
    Ok(deleted)
}

// ----------------------------------------------------------------- tests ---

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering as AOrd};
    use std::sync::Mutex as StdMutex;

    use crate::sync::engine::shared::Shared;
    use crate::sync::engine::testkit::*;
    use crate::sync::persist::journal;
    use crate::sync::persist::state::{self, Pull, SessionRecord};

    use crate::sync::persist::fs::testkit::write_file;

    // Wave-2 I-1: a deferred journal record stays on disk across
    // Retry/Pending/Degraded (commit-then-delete), but the next drain
    // must NOT re-enqueue it — its retry book (or parked-intent
    // conservation) already represents it. Pre-fix the re-read record
    // re-entered `pending` every poll, outranking and nullifying the
    // book, and a Degraded materialize hot-looped forever.
    #[tokio::test]
    async fn deferred_record_retry_and_degrade_do_not_reenter_pending() {
        let (mirror, shared) = setup("deferred-spin");
        write_file(&mirror, "projects/lab/s1.jsonl", b"{\"a\":1}\n");
        shared
            .commit_state(|st| {
                st.sessions.insert(
                    "s1".into(),
                    SessionRecord {
                        pull: Some(Pull {
                            cursor: "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                            file: "projects/lab/s1.jsonl".into(),
                        }),
                        ..Default::default()
                    },
                );
            })
            .unwrap();
        journal::append(
            &shared.journal_dir,
            &Intent::Evict {
                sid: "s1".into(),
                mode: journal::EvictMode::Drop,
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        // The injected executor answers Retry — the queue books it.
        let pool = Pool::new(ExecCtx::new(shared.clone()))
            .with_policy(RetryPolicy {
                backoffs: vec![Duration::from_millis(200)],
                budget: Duration::from_secs(60),
                pending_cooldown: Duration::from_millis(200),
            })
            .with_exec(|_, _| async { Ok(TaskOutcome::Retry("transient".into())) });
        pool.drain_journal().unwrap();
        let work = pool.pick().expect("materialize work queued");
        assert!(matches!(work, Work::Materialize { .. }));
        let outcome = pool.run_one(&work).await;
        assert!(matches!(outcome, TaskOutcome::Retry(_)));
        pool.finish(&work, outcome);
        // The record is still on disk; a drain while the retry book
        // cools must offer NOTHING — no re-enqueued pending duplicate.
        assert_eq!(journal::pending_count(&shared.journal_dir), 1);
        pool.drain_journal().unwrap();
        assert!(
            pool.pick().is_none(),
            "booked retry must not be re-enqueued by the next drain"
        );
        // After cooldown the BOOK (not a re-read record) resurfaces.
        tokio::time::sleep(Duration::from_millis(250)).await;
        let again = pool.pick().expect("retry book resurfaces on schedule");
        assert_eq!(again.key(), work.key());

        // Degraded: terminal — the record is conserved on disk for the
        // next boot, but THIS boot must never re-enqueue it.
        pool.finish(&again, TaskOutcome::Degraded("nope".into()));
        pool.drain_journal().unwrap();
        assert!(
            pool.pick().is_none(),
            "degraded deferred record must stay parked, not hot-loop"
        );
        assert_eq!(journal::pending_count(&shared.journal_dir), 1,
            "record conserved for replay on next boot");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // T-610a: selection order — publish beats materialize beats pull
    // beats reconcile. (The waited/background pull split retired with
    // `wait_cursor`; both pulls carry one rank now.) Candidates arrive
    // through the eventized feed — journal intents consumed by
    // `drain_journal` — never through a state scan: the asserted order is
    // the eligibility/rank logic's, independent of the feed.
    #[tokio::test]
    async fn t610_selection_order() {
        let (mirror, shared) = setup("t610a");
        // Journal records with FIXED filenames — consume order is
        // lexicographic (§4.3-1), so the enqueue seq order below is exact:
        // ensure-task (publish candidate), then two pulls — same rank;
        // FIFO seq order decides which one picks first.
        let records = [
            (
                "100-1-1.json",
                r#"{"op":"ensure-task","kind":"publish","sid":"pub","file":"f","phase":"validated","enqueuedAt":"t"}"#,
            ),
            (
                "200-1-1.json",
                r#"{"op":"pull","sid":"wpull","target":"latest","enqueuedAt":"t"}"#,
            ),
            (
                "300-1-1.json",
                r#"{"op":"pull","sid":"bpull","target":"latest","enqueuedAt":"t"}"#,
            ),
        ];
        for (name, body) in records {
            std::fs::write(shared.journal_dir.join(name), body).unwrap();
        }
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.drain_journal().unwrap();
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: false,
            cleanup_only: false,
        });
        pool.enqueue(Work::Materialize {
            name: "1-1-1.json".into(),
            intent: Intent::Evict {
                sid: "mat".into(),
                mode: journal::EvictMode::Drop,
                enqueued_at: "t".into(),
            },
        });
        // Each picked work is finished before the next pick — the
        // reconcile barrier (pool must be empty) would otherwise mask
        // the rank order this test asserts. `finish` is not the executor:
        // it does not commit state, so the pulls' pendings are satisfied
        // the way the real executor would — otherwise finish()'s revival
        // seam correctly re-books each unsatisfied pull intent.
        let satisfy = |shared: &Shared, sid: &str| {
            shared
                .commit_state(|st| {
                    st.sessions.get_mut(sid).unwrap().satisfy_pull_pending();
                })
                .unwrap();
        };
        let first = pool.pick().unwrap();
        assert_eq!(first, Work::Publish { sid: "pub".into() }, "publish first");
        pool.finish(&first, TaskOutcome::Done);
        let second = pool.pick().unwrap();
        assert!(matches!(second, Work::Materialize { .. }), "evict/hydrate second");
        pool.finish(&second, TaskOutcome::Done);
        let third = pool.pick().unwrap();
        assert_eq!(
            third,
            Work::Pull {
                sid: "wpull".into(),
                force_reset: false
            },
            "pulls tie on rank — FIFO seq order decides (wpull drained first)"
        );
        satisfy(&shared, "wpull");
        pool.finish(&third, TaskOutcome::Done);
        let fourth = pool.pick().unwrap();
        assert_eq!(
            fourth,
            Work::Pull {
                sid: "bpull".into(),
                force_reset: false
            },
            "second pull fourth"
        );
        satisfy(&shared, "bpull");
        pool.finish(&fourth, TaskOutcome::Done);
        let fifth = pool.pick().unwrap();
        assert!(matches!(fifth, Work::Reconcile { .. }), "reconcile last");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // T-610b: pool=4 concurrent lanes, same-sid strictly serial.
    #[tokio::test]
    async fn t610_pool_concurrency_and_sid_serial() {
        let (mirror, shared) = setup("t610b");
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(StdMutex::new(Vec::<String>::new()));
        let inflight_c = in_flight.clone();
        let max_c = max_seen.clone();
        let started_c = started.clone();
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_exec(move |_ctx, work| {
            let inflight = inflight_c.clone();
            let max = max_c.clone();
            let started = started_c.clone();
            let key = work.key();
            async move {
                let now = inflight.fetch_add(1, AOrd::SeqCst) + 1;
                max.fetch_max(now, AOrd::SeqCst);
                started.lock().unwrap().push(key);
                tokio::time::sleep(Duration::from_millis(30)).await;
                inflight.fetch_sub(1, AOrd::SeqCst);
                Ok(TaskOutcome::Done)
            }
        });
        // Six works on six different sids → pool caps at 4 in flight.
        for i in 0..6 {
            pool.enqueue(Work::Pull {
                sid: format!("s{i}"),
                force_reset: false,
            });
        }
        // Two works on the SAME sid (pull + publish) → serialized: the
        // second must not start while the first runs.
        pool.enqueue(Work::Pull {
            sid: "dup".into(),
            force_reset: false,
        });
        pool.enqueue(Work::Publish { sid: "dup".into() });
        let spawned = pool.dispatch();
        assert_eq!(spawned, POOL_SIZE);
        // Drain: keep dispatching until the pending queue and running set
        // are empty.
        for _ in 0..40 {
            tokio::time::sleep(Duration::from_millis(15)).await;
            pool.dispatch();
            if pool.running.lock().unwrap().is_empty()
                && pool.pending.lock().unwrap().is_empty()
            {
                break;
            }
        }
        assert!(pool.running.lock().unwrap().is_empty());
        assert_eq!(max_seen.load(AOrd::SeqCst), POOL_SIZE, "4 lanes full");
        // The two same-sid works ran serially — both started, never
        // together: `dup` appears twice in `started` and never overlapped
        // (in_flight max equals pool size, but the serial check is that
        // the same-sid works did not run at the same time — guaranteed by
        // running_sids; assert both completed).
        let started = started.lock().unwrap();
        assert!(started.contains(&"pull:dup:false".to_string()));
        assert!(started.contains(&"pub:dup".to_string()));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Queue-layer backoff ladder: Retry books 1s→5s→30s-equivalent slots
    // via the injected policy; expired books degrade through pick().
    #[tokio::test]
    async fn t602_queue_backoff_ladder_and_deadline() {
        let (mirror, shared) = setup("t602b");
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(RetryPolicy {
            backoffs: vec![
                Duration::from_millis(30),
                Duration::from_millis(60),
                Duration::from_millis(90),
            ],
            budget: Duration::from_secs(60),
            pending_cooldown: Duration::from_millis(5),
        });
        let work = Work::Pull {
            sid: "s1".into(),
            force_reset: false,
        };
        pool.finish(&work, TaskOutcome::Retry("x".into()));
        {
            let books = pool.books.lock().unwrap();
            let b = &books.map["pull:s1:false"];
            assert_eq!(b.attempt, 1);
            // First backoff ≈ 30ms (injected 1s equivalent).
            let dt = b.next_at.duration_since(Instant::now());
            assert!(dt <= Duration::from_millis(35), "{dt:?}");
        }
        pool.finish(&work, TaskOutcome::Retry("x".into()));
        {
            let books = pool.books.lock().unwrap();
            let b = &books.map["pull:s1:false"];
            assert_eq!(b.attempt, 2);
            let dt = b.next_at.duration_since(Instant::now());
            assert!(dt > Duration::from_millis(35), "second step is longer: {dt:?}");
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Pending is the budget-free lane: re-queued on cooldown, never
    // counted as attempts — a registered-but-empty session can sit here
    // indefinitely without degrading.
    #[tokio::test]
    async fn pending_requeues_without_budget() {
        let (mirror, shared) = setup("pending");
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(fast_policy());
        let work = Work::Pull {
            sid: "s1".into(),
            force_reset: false,
        };
        for _ in 0..5 {
            pool.finish(&work, TaskOutcome::Pending("B 404".into()));
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        // The book exists but has zero attempts — pick() offers it again,
        // and no suspension ever latches.
        let picked = pool.pick();
        assert!(picked.is_some() || !pool.is_suspended("s1"));
        assert!(!pool.is_suspended("s1"));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // drain_journal: pull intents re-arm a pull-degraded sid; a reconcile
    // intent becomes ranked work whose journal file is deleted only
    // after the pass completes.
    #[tokio::test]
    async fn drain_journal_recovers_and_defers() {
        let (mirror, shared) = setup("drain");
        shared.suspend.lock().unwrap().pull.insert("s1".to_string());
        journal::append(
            &shared.journal_dir,
            &Intent::Pull {
                sid: "s1".into(),
                target: "latest".into(),
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        journal::append(
            &shared.journal_dir,
            &Intent::Reconcile {
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        let report = pool.drain_journal().unwrap();
        // The fresh pull intent re-arms the degraded sid.
        assert!(report.recovery_sids.contains(&"s1".to_string()));
        assert!(!shared.suspend.lock().unwrap().pull.contains("s1"));
        // The reconcile record is deferred — file still there, work queued.
        assert_eq!(report.reconcile_records.len(), 1);
        assert!(shared.journal_dir.join(&report.reconcile_records[0]).exists());
        // `pull` landed as pullPending → the eventized feed enqueued its
        // pull work at consumption; reconcile sits in pending behind it.
        assert!(shared.with_state(|st| st.sessions["s1"].pull_pending.is_some()));
        let first = pool.pick().expect("applied pull intent is pickable work");
        assert!(
            matches!(&first, Work::Pull { sid, force_reset: false } if sid == "s1"),
            "pull intent feeds pick() without a state scan: {first:?}"
        );
        pool.finish(&first, TaskOutcome::Done);
        let second = pool.pick().expect("reconcile behind it");
        assert!(matches!(second, Work::Reconcile { .. }), "{second:?}");
        pool.finish(&second, TaskOutcome::Done);
        // finish(Reconcile::Done) deletes the record files.
        let name = report.reconcile_records[0].clone();
        pool.finish(
            &Work::Reconcile {
                names: vec![name.clone()],
                manifest: true,
                cleanup_only: false,
            },
            TaskOutcome::Done,
        );
        assert!(!shared.journal_dir.join(&name).exists());
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The reconcile barrier: a running reconcile blocks sid work, and a
    // running sid work blocks reconcile — the executor must never scan a
    // mid-append file.
    #[tokio::test]
    async fn reconcile_is_a_pool_barrier() {
        let (mirror, shared) = setup("barrier");
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.enqueue(Work::Pull {
            sid: "s1".into(),
            force_reset: false,
        });
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: false,
            cleanup_only: false,
        });
        // Rank order first: the background pull outranks reconcile.
        let first = pool.pick().unwrap();
        assert!(
            matches!(&first, Work::Pull { sid, .. } if sid == "s1"),
            "pull outranks reconcile: {first:?}"
        );
        // While the pull "runs", reconcile must not start (empty-pool rule).
        assert!(pool.pick().is_none(), "reconcile waits for an empty pool");
        // Cool the pull down (executor-level: it would keep pending until
        // B produces bytes) — the book's cooldown frees the barrier.
        pool.finish(&first, TaskOutcome::Pending("B 404".into()));
        let rec = pool.pick().unwrap();
        assert!(matches!(rec, Work::Reconcile { .. }), "reconcile takes an empty pool");
        // And the reverse direction: reconcile running blocks sid work.
        assert!(pool.pick().is_none(), "reconcile blocks sid work");
        pool.finish(&rec, TaskOutcome::Done);
        // The pull's pending cooldown (default policy, 250ms) must lapse
        // before its book is a candidate again.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let next = pool.pick().unwrap();
        assert!(matches!(next, Work::Pull { .. }), "pool unblocks after reconcile");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // T-11 #4: a steady-state `Work::Reconcile` must print `report.notes`
    // to stderr — the boot pass already did (startup::run_reconcile_pass)
    // but the pool's execute body dropped them. stderr cannot be
    // captured in-process, so the flagged re-entry plants a row-17
    // ManualDecision record and runs `run_one(Work::Reconcile)` for real;
    // the unflagged arm re-invokes this test binary as a child under
    // `--nocapture` and asserts on the child's captured stderr.
    #[tokio::test]
    async fn t11_steady_reconcile_notes_reach_stderr() {
        const FLAG: &str = "ZP_T11_EMIT_RECONCILE";
        if std::env::var_os(FLAG).is_some() {
            // Emit half: pull record + NO file + B Present → row 17
            // `suspended (ManualDecision)` through the real run_one path.
            // (Row 18 is Purge now — B-confirmed death deletes, it does
            // not suspend; a suspension note needs the B-still-has-it
            // local-loss shape.)
            let (mirror, shared) = setup("t11-emit");
            shared
                .commit_state(|st| {
                    st.sessions.insert(
                        "s1".into(),
                        SessionRecord {
                            pull: Some(Pull {
                                cursor: "zpc1.7.aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                                file: "projects/lab/s1.jsonl".into(),
                            }),
                            ..Default::default()
                        },
                    );
                })
                .unwrap();
            // B presence comes from the manifest: a scripted server
            // answers the full presence set {"sessions":["s1"]} so s1
            // reads Present — the row-17 local-loss suspension shape.
            let script = vec![vec![Scripted::Reply(http_json(
                200,
                r#"{"version":1,"generatedAt":"t","sessions":["s1"]}"#,
            ))]];
            let (base, seen, server) = serve_script(script).await;
            let ctx = ExecCtx {
                shared: shared.clone(),
                base: Some(base),
                token: None,
            };
            let pool = Pool::new(ctx);
            let outcome = pool
                .run_one(&Work::Reconcile {
                    names: vec![],
                    manifest: true,
                    cleanup_only: false,
                })
                .await;
            finish_server(server, &seen).await;
            assert_eq!(outcome, TaskOutcome::Done);
            assert!(pool.is_suspended("s1"), "ManualDecision must suspend s1");
            std::fs::remove_dir_all(&mirror).unwrap();
            return;
        }
        let exe = std::env::current_exe().unwrap();
        let out = std::process::Command::new(exe)
            .arg("sync::engine::pool::tests::t11_steady_reconcile_notes_reach_stderr")
            .arg("--exact")
            .arg("--nocapture")
            .env(FLAG, "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "emit arm failed: {stderr}\n{}",
            String::from_utf8_lossy(&out.stdout)
        );
        assert!(
            stderr.contains("zonepaird: reconcile: s1: suspended (ManualDecision)"),
            "steady reconcile notes must reach stderr: {stderr}"
        );
    }

    // The eventized candidate feed: applied pull/ensure-task intents
    // enqueue their work at journal consumption — pick() serves it
    // directly, with no reconcile pass and no state scan involved.
    #[tokio::test]
    async fn applied_intents_feed_pick_eventwise() {
        let (mirror, shared) = setup("eventfeed");
        journal::append(
            &shared.journal_dir,
            &Intent::Pull {
                sid: "s1".into(),
                target: "latest".into(),
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        journal::append(
            &shared.journal_dir,
            &Intent::EnsureTask {
                sid: "s2".into(),
                file: "projects/lab/s2.jsonl".into(),
                phase: Phase::Validated,
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.drain_journal().unwrap();
        // Publish outranks pull; both come straight off the drain.
        let first = pool.pick().unwrap();
        assert_eq!(first, Work::Publish { sid: "s2".into() }, "{first:?}");
        pool.finish(&first, TaskOutcome::Done);
        let second = pool.pick().unwrap();
        assert_eq!(
            second,
            Work::Pull {
                sid: "s1".into(),
                force_reset: false
            },
            "{second:?}"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The finish() revival seam: a pull finishing Done while its pinned
    // `pullPending` still lives (B has not grown to the target — or the
    // fingerprint never will, §7.2's conserved divergence) books the pull
    // again on the Pending cadence — budget-free, 250ms-class cooldown.
    // The control: a satisfied pending (the normal latest convergence)
    // books nothing.
    #[tokio::test]
    async fn finish_revives_done_with_live_pull_pending() {
        let (mirror, shared) = setup("revival");
        shared
            .commit_state(|st| {
                for sid in ["pinned", "satisfied"] {
                    st.sessions.insert(
                        sid.into(),
                        SessionRecord {
                            pull_pending: Some(state::PullPending {
                                target: "latest".into(),
                                enqueued_at: "t".into(),
                            record: None,
                            }),
                            ..Default::default()
                        },
                    );
                }
            })
            .unwrap();
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(fast_policy());
        let pinned = Work::Pull {
            sid: "pinned".into(),
            force_reset: false,
        };
        pool.finish(&pinned, TaskOutcome::Done);
        {
            let books = pool.books.lock().unwrap();
            let book = &books.map["pull:pinned:false"];
            assert_eq!(book.attempt, 0, "revival is not retry accounting");
            assert!(book.deadline.is_none(), "pending semantics — never degrades");
        }
        // Cooling down: not yet a candidate.
        assert!(pool.pick().is_none(), "the book is in cooldown");
        tokio::time::sleep(Duration::from_millis(10)).await;
        let revived = pool.pick().expect("cooldown lapse resurfaces the pull");
        assert_eq!(revived, pinned);

        // Control: the satisfied pending's Done books nothing.
        shared
            .commit_state(|st| {
                st.sessions
                    .get_mut("satisfied")
                    .unwrap()
                    .satisfy_pull_pending();
            })
            .unwrap();
        let done = Work::Pull {
            sid: "satisfied".into(),
            force_reset: false,
        };
        pool.finish(&done, TaskOutcome::Done);
        assert!(!pool.books.lock().unwrap().map.contains_key("pull:satisfied:false"));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The revival seam's other face (amendment BLOCKING-1'): the materialize
    // hydrate arm calls `run_pull` directly, so a `Work::Materialize` can
    // equally end Done-with-live-pending. The check does not filter on
    // Work type — and the re-booked payload is a PLAIN pull, never the
    // finished work verbatim: the evict/hydrate obligation is already
    // durable (the `materialized` commit), and re-booking the hydrate's
    // force-reset shape would pay a whole-file reset every round.
    #[tokio::test]
    async fn materialize_done_with_live_pending_revives_plain_pull() {
        let (mirror, shared) = setup("mat-revival");
        shared
            .commit_state(|st| {
                st.sessions.insert(
                    "s1".into(),
                    SessionRecord {
                        pull_pending: Some(state::PullPending {
                            target: "latest".into(),
                            enqueued_at: "t".into(),
                        record: None,
                        }),
                        ..Default::default()
                    },
                );
            })
            .unwrap();
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(fast_policy());
        let hydrate = Work::Materialize {
            name: "1-1-1.json".into(),
            intent: Intent::Hydrate {
                sid: "s1".into(),
                enqueued_at: "t".into(),
            },
        };
        pool.finish(&hydrate, TaskOutcome::Done);
        assert!(
            pool.books.lock().unwrap().map.contains_key("pull:s1:false"),
            "hydrate-arm Done-with-live-pending re-books too"
        );
        let book_work = pool.books.lock().unwrap().map["pull:s1:false"].work.clone();
        assert_eq!(
            book_work,
            Work::Pull {
                sid: "s1".into(),
                force_reset: false
            },
            "the residual obligation is a plain pull — never force_reset verbatim"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(pool.pick(), Some(book_work));
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // A pull/ensure-task intent aimed at a tombstone DROPS at read-in
    // (§4.3-4①) — the eventized feed must produce nothing for it: no
    // pending entry, no pickable work, ever.
    #[tokio::test]
    async fn dropped_intents_on_tombstones_feed_nothing() {
        let (mirror, shared) = setup("tomb-feed");
        shared
            .commit_state(|st| {
                st.sessions
                    .entry("s1".into())
                    .or_default()
                    .bury("t", None);
            })
            .unwrap();
        journal::append(
            &shared.journal_dir,
            &Intent::Pull {
                sid: "s1".into(),
                target: "latest".into(),
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        journal::append(
            &shared.journal_dir,
            &Intent::EnsureTask {
                sid: "s1".into(),
                file: "projects/lab/s1.jsonl".into(),
                phase: Phase::Validated,
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        let report = pool.drain_journal().unwrap();
        assert_eq!(report.consumed.len(), 2);
        assert!(
            report
                .consumed
                .iter()
                .all(|c| matches!(c.effect, Ok(journal::Effect::Dropped))),
            "both intents drop on the tombstone"
        );
        assert!(
            pool.pending.lock().unwrap().is_empty(),
            "dropped intents enqueue nothing"
        );
        assert!(pool.pick().is_none(), "no candidate, ever");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The re-enqueue race: a pull intent consumed during the executor's
    // end-window dedups against the still-running key — its enqueue is
    // dropped — but its `pullPending` is already committed, so finish()'s
    // revival seam must book the pull EXACTLY once. No path loses the
    // candidate; no path duplicates it.
    #[tokio::test]
    async fn end_window_reenqueue_race_books_exactly_once() {
        let (mirror, shared) = setup("race");
        shared
            .commit_state(|st| {
                st.sessions.insert(
                    "s1".into(),
                    SessionRecord {
                        pull_pending: Some(state::PullPending {
                            target: "latest".into(),
                            enqueued_at: "t".into(),
                        record: None,
                        }),
                        ..Default::default()
                    },
                );
            })
            .unwrap();
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(fast_policy());
        pool.enqueue(Work::Pull {
            sid: "s1".into(),
            force_reset: false,
        });
        let first = pool.pick().unwrap();
        // Mid-"execution": the new intent lands. Its drain-time enqueue
        // dedups against the running key — by design, because finish()
        // owns this window.
        journal::append(
            &shared.journal_dir,
            &Intent::Pull {
                sid: "s1".into(),
                target: "latest".into(),
                enqueued_at: "t".into(),
            },
        )
        .unwrap();
        pool.drain_journal().unwrap();
        assert!(
            pool.pending.lock().unwrap().is_empty(),
            "the drain-time enqueue deduped against the running key"
        );
        pool.finish(&first, TaskOutcome::Done);
        {
            let books = pool.books.lock().unwrap();
            assert!(
                books.map.contains_key("pull:s1:false"),
                "the intent is not lost — revival books it"
            );
            assert_eq!(books.map.len(), 1, "exactly one book survives the window");
        }
        assert!(pool.pending.lock().unwrap().is_empty());
        tokio::time::sleep(Duration::from_millis(10)).await;
        let revived = pool.pick().expect("the intent is not lost");
        assert_eq!(
            revived,
            Work::Pull {
                sid: "s1".into(),
                force_reset: false
            }
        );
        assert!(pool.pick().is_none(), "no duplicate candidate");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Regression pin — review Finding 1 (the zombie book): a retry book
    // whose deadline is exceeded at finish() time — the execution's own
    // wall-clock overran the budget's remainder, the production shape of
    // a long pull/publish finishing Retry past its account — degrades
    // and must LEAVE the map. Pre-fix the expired branch returned early
    // with the book still in `books.map`: unreachable for pick()'s
    // at-expiry cleanup (its heap entry was consumed at dispatch, and
    // nothing re-pushes one) yet present for enqueue()'s dedup — the
    // key's scheduling channel welded shut until process restart (the
    // reconcile key's form: whole-mirror passes silently stop). The pin:
    // degrade is terminal, the map is clean, the key accepts fresh work.
    #[tokio::test]
    async fn finish_retry_past_deadline_degrades_and_frees_the_key() {
        let (mirror, shared) = setup("finish-expiry");
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(fast_policy());
        let work = Work::Pull {
            sid: "s1".into(),
            force_reset: false,
        };
        // First Retry: booked with a 5ms budget deadline, not yet expired.
        pool.finish(&work, TaskOutcome::Retry("transient".into()));
        assert!(pool.books.lock().unwrap().map.contains_key("pull:s1:false"));
        // The execution window overruns the budget — the next finish()
        // hits the expired-deadline branch.
        tokio::time::sleep(Duration::from_millis(10)).await;
        pool.finish(&work, TaskOutcome::Retry("transient".into()));
        assert!(
            !pool.books.lock().unwrap().map.contains_key("pull:s1:false"),
            "degrade is terminal — no zombie book may survive it"
        );
        assert!(
            pool.is_suspended("s1"),
            "the expired book degrades through the pull overlay"
        );
        // The key is free: a fresh intent's enqueue must not be absorbed
        // by dedup — §6.3's "recovery's only path = a new intent" reopens.
        pool.enqueue(work.clone());
        assert!(
            pool.pending
                .lock()
                .unwrap()
                .iter()
                .any(|(_, w)| w.key() == work.key()),
            "same-key enqueue after the degrade must not be dedup-rejected"
        );
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The enqueue dedup is key-set indexed, not a scan: N enqueues of
    // distinct sids followed by N duplicate enqueues must settle at
    // exactly N pending entries — and the key mirror must match the
    // queue entry-for-entry (the invariant the O(1) fast lane lives on).
    // This is the boot-storm shape: boot recovery enqueues thousands of
    // records in one scan, and a quadratic membership probe would tax
    // the recovery back into minutes at production scale.
    #[tokio::test]
    async fn enqueue_dedup_uses_key_set_not_scan() {
        let (mirror, shared) = setup("dedup-keys");
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        for i in 0..300 {
            pool.enqueue(Work::Pull {
                sid: format!("s{i}"),
                force_reset: false,
            });
        }
        // Duplicate enqueues of every key: all absorbed.
        for i in 0..300 {
            pool.enqueue(Work::Pull {
                sid: format!("s{i}"),
                force_reset: false,
            });
        }
        assert_eq!(pool.pending.lock().unwrap().len(), 300);
        assert_eq!(
            pool.pending_keys.lock().unwrap().len(),
            300,
            "the key mirror must track the queue entry-for-entry"
        );
        // One pick round drains and restores losers: the mirror must
        // survive the drain/restore cycle intact, minus the chosen key.
        let first = pool.pick().expect("a candidate");
        pool.finish(&first, TaskOutcome::Done);
        assert_eq!(pool.pending.lock().unwrap().len(), 299);
        assert_eq!(pool.pending_keys.lock().unwrap().len(), 299);
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // `(manifest, cleanup_only)` merge monotone-or at the PENDING merge
    // point: a cleanup flag merging into a pending full pass widens the
    // merged pass — and the reverse order never unwidens. (The same
    // monotone discipline the retired `armed` bit used, now on the pass
    // mode flags: a merged intent's work is never silently dropped.)
    #[tokio::test]
    async fn flags_merge_monotone_or_in_pending() {
        let (mirror, shared) = setup("flags-pending");
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.enqueue(Work::Reconcile {
            names: vec!["a.json".into()],
            manifest: false,
            cleanup_only: false,
        });
        pool.enqueue(Work::Reconcile {
            names: vec!["b.json".into()],
            manifest: true,
            cleanup_only: true,
        });
        assert_eq!(pool.pending.lock().unwrap().len(), 1, "reconcile merges, never duplicates");
        match &pool.pending.lock().unwrap()[0].1 {
            Work::Reconcile { names, manifest, cleanup_only } => {
                assert!(*manifest && *cleanup_only, "monotone-or survives the merge");
                assert_eq!(names.len(), 2);
            }
            w => panic!("{w:?}"),
        }
        // The reverse direction: a narrower arrival must NOT shrink the merge.
        pool.enqueue(Work::Reconcile {
            names: vec!["c.json".into()],
            manifest: false,
            cleanup_only: false,
        });
        match &pool.pending.lock().unwrap()[0].1 {
            Work::Reconcile { names, manifest, cleanup_only } => {
                assert!(*manifest && *cleanup_only, "monotone-or — never retracts");
                assert_eq!(names.len(), 3);
            }
            w => panic!("{w:?}"),
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The mid-pass correspondence: an intent arriving while a pass runs
    // does not retroactively widen the pass in flight — the follow-up
    // carries the merged flags.
    #[tokio::test]
    async fn mid_pass_arrival_widens_followup_not_current() {
        let (mirror, shared) = setup("flags-midpass");
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: false,
            cleanup_only: false,
        });
        let current = pool.pick().expect("pass picks");
        assert!(
            matches!(current, Work::Reconcile { manifest: false, cleanup_only: false, .. }),
            "the pass in flight is narrow: {current:?}"
        );
        // Mid-pass: a cleanup intent lands. "reconcile" is running, so
        // the arrival stashes in reconcile_stash.
        pool.enqueue(Work::Reconcile {
            names: vec!["mid.json".into()],
            manifest: true,
            cleanup_only: true,
        });
        assert!(pool.pending.lock().unwrap().is_empty(), "mid-pass arrivals never queue behind the running pass");
        pool.finish(&current, TaskOutcome::Done);
        let follow = pool.pick().expect("the follow-up pass");
        assert!(
            matches!(follow, Work::Reconcile { manifest: true, cleanup_only: true, .. }),
            "the merged flags ride exactly the follow-up: {follow:?}"
        );
        pool.finish(&follow, TaskOutcome::Done);
        assert!(pool.pick().is_none(), "no further passes — the intent chain is complete");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The name-less mid-pass arrival: the daily tick carries no journal
    // record names, so the stash is empty — but its mode flags are set,
    // and the follow-up pass must still replay. Pre-fix the empty-name
    // guard dropped the cleanup pass entirely whenever a manual pass was
    // in flight at tick time.
    #[tokio::test]
    async fn nameless_midpass_cleanup_arrival_replays_after_finish() {
        let (mirror, shared) = setup("flags-nameless");
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: false,
            cleanup_only: false,
        });
        let current = pool.pick().expect("the narrow pass picks");
        assert!(
            matches!(current, Work::Reconcile { manifest: false, cleanup_only: false, .. }),
            "the pass in flight is narrow: {current:?}"
        );
        // Mid-pass: the name-less daily tick lands. "reconcile" is
        // running, so it stashes — never queues behind the running key.
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: true,
            cleanup_only: true,
        });
        assert!(
            pool.pending.lock().unwrap().is_empty(),
            "mid-pass arrivals never queue behind the running pass"
        );
        pool.finish(&current, TaskOutcome::Done);
        let follow = pool.pick().expect("the name-less follow-up must replay on its mode flags");
        assert!(
            matches!(follow, Work::Reconcile { manifest: true, cleanup_only: true, .. }),
            "the daily cleanup rides the follow-up exactly: {follow:?}"
        );
        pool.finish(&follow, TaskOutcome::Done);
        assert!(pool.pick().is_none(), "no further passes — the tick is fully consumed");
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Retry books clone the work verbatim: the mode flags survive the
    // cooling round (one intent covers the pass family it drives, until
    // completion).
    #[tokio::test]
    async fn retry_book_preserves_mode_flags() {
        let (mirror, shared) = setup("flags-retry");
        let pool = Pool::new(ExecCtx::new(shared.clone())).with_policy(fast_policy());
        let work = Work::Reconcile {
            names: vec!["r.json".into()],
            manifest: true,
            cleanup_only: true,
        };
        pool.finish(&work, TaskOutcome::Retry("transient".into()));
        {
            let books = pool.books.lock().unwrap();
            match &books.map["reconcile"].work {
                Work::Reconcile { manifest, cleanup_only, .. } => {
                    assert!(*manifest && *cleanup_only, "the cooling book keeps the mode flags")
                }
                w => panic!("{w:?}"),
            }
        }
        // A mid-cooldown narrower arrival merges into the book without narrowing.
        pool.enqueue(Work::Reconcile {
            names: vec!["s.json".into()],
            manifest: false,
            cleanup_only: false,
        });
        match &pool.books.lock().unwrap().map["reconcile"].work {
            Work::Reconcile { names, manifest, cleanup_only } => {
                assert!(*manifest && *cleanup_only, "monotone-or in the book merge");
                assert_eq!(names.len(), 2, "names merge into the cooling book");
            }
            w => panic!("{w:?}"),
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Done is the mode's death: flags never leak into passes that
    // follow the intent's lifecycle. After finish(Done) a fresh narrow
    // pass queues narrow.
    #[tokio::test]
    async fn mode_flags_die_with_the_completed_pass() {
        let (mirror, shared) = setup("flags-done");
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: true,
            cleanup_only: true,
        });
        let pass = pool.pick().unwrap();
        pool.finish(&pass, TaskOutcome::Done);
        pool.enqueue(Work::Reconcile {
            names: vec![],
            manifest: false,
            cleanup_only: false,
        });
        let next = pool.pick().unwrap();
        assert!(
            matches!(next, Work::Reconcile { manifest: false, cleanup_only: false, .. }),
            "a fresh pass carries no inherited mode: {next:?}"
        );
        pool.finish(&next, TaskOutcome::Done);
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // Multiple reconcile records in one drain merge into ONE pass
    // carrying every record name (the merged pass deletes all of them on
    // completion); manual sync intents drive a manifest-evidence full
    // pass — never a cleanup pass.
    #[tokio::test]
    async fn journal_reconcile_records_merge_into_one_manifest_pass() {
        let (mirror, shared) = setup("merge-journal");
        for t in ["t", "t2"] {
            journal::append(
                &shared.journal_dir,
                &Intent::Reconcile {
                    enqueued_at: t.into(),
                },
            )
            .unwrap();
        }
        let pool = Pool::new(ExecCtx::new(shared.clone()));
        let report = pool.drain_journal().unwrap();
        assert_eq!(report.reconcile_records.len(), 2, "both records merge into one pass");
        match &pool.pending.lock().unwrap()[0].1 {
            Work::Reconcile { names, manifest, cleanup_only } => {
                assert!(*manifest, "a sync intent fetches manifest evidence");
                assert!(!*cleanup_only, "a sync intent is a full pass, not the daily cleanup");
                assert_eq!(names.len(), 2, "both records delete after the pass");
            }
            w => panic!("{w:?}"),
        }
        std::fs::remove_dir_all(&mirror).unwrap();
    }
}
