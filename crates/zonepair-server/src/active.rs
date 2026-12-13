//! ActiveSessions (RFC-0004-b-endpoints §12.4, plan §3.4): the live-claude registry
//! the GC consults before deleting anything.
//!
//! Every claude child on machine B is spawned through `/v1/stdio`, so the
//! argv of the stdio hello is the complete enumeration of what claude may
//! be writing right now. The registry is deliberately small: a refcounted
//! set of known session ids plus a count of live `Latest` children. It is
//! NOT part of `Store` — the store owns files, this owns process liveness.

use parking_lot::Mutex;
use std::collections::HashMap;

/// Which session a claude child can possibly touch, parsed from its argv.
///
/// The shapes mirror the claude CLI: `--session-id X` pins a fresh id,
/// `--resume X`/`--resume=X` targets that existing session, and bare
/// `--resume`/`--continue` resume "the latest" session — which can be ANY
/// existing session, including one the GC would otherwise judge idle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionRef {
    /// `--session-id X`, `--session-id=X`, `--resume X`, `--resume=X`.
    Known(String),
    /// Bare `--resume`, `--resume=` (empty value), `--continue`, or a
    /// valueless/malformed `--session-id`: claude will pick a session we
    /// cannot name, so no idle session is safe to delete while this child
    /// lives.
    Latest,
    /// No session-selection flag at all: claude starts a brand-new session
    /// id that cannot collide with anything the GC is evaluating.
    None,
}

impl SessionRef {
    /// Parse the session-selection flags out of a claude argv. The first
    /// selection flag wins; later ones are claude's own problem.
    ///
    /// Value-taking forms accept both `--flag value` and `--flag=value`. A
    /// separated value is only consumed when it does not itself start with
    /// `-` — `--resume --verbose` is a bare `--resume` (Latest) followed by
    /// an unrelated flag, not a session literally named `--verbose`.
    pub fn from_argv(argv: &[String]) -> Self {
        let mut i = 0;
        while i < argv.len() {
            let arg = &argv[i];
            for flag in ["--session-id", "--resume"] {
                if arg == flag {
                    match argv.get(i + 1) {
                        Some(value) if !value.starts_with('-') => {
                            return SessionRef::Known(value.clone());
                        }
                        // Valueless: `--resume` bare is the canonical
                        // "latest" shape; a valueless `--session-id` is
                        // malformed input we cannot name either way.
                        _ => return SessionRef::Latest,
                    }
                }
                if let Some(value) = arg.strip_prefix(&format!("{flag}=")) {
                    return if value.is_empty() {
                        SessionRef::Latest
                    } else {
                        SessionRef::Known(value.to_string())
                    };
                }
            }
            if arg == "--continue" {
                return SessionRef::Latest;
            }
            i += 1;
        }
        SessionRef::None
    }
}

#[derive(Default)]
struct ActiveInner {
    /// Refcounted: two concurrent children may resume the same session, and
    /// the first to exit must not expose the second.
    sids: HashMap<String, usize>,
    latest: usize,
}

/// The live-child registry. Cheap to share (`Arc`) and trivially correct to
/// use: acquire a `guard` before spawning, let Drop handle every exit path.
pub struct ActiveSessions {
    inner: Mutex<ActiveInner>,
}

pub struct ActiveGuard<'a> {
    active: &'a ActiveSessions,
    reference: SessionRef,
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.active.inner.lock();
        match &self.reference {
            SessionRef::Known(sid) => {
                if let Some(count) = inner.sids.get_mut(sid) {
                    *count -= 1;
                    if *count == 0 {
                        inner.sids.remove(sid);
                    }
                }
            }
            SessionRef::Latest => inner.latest = inner.latest.saturating_sub(1),
            SessionRef::None => {}
        }
    }
}

impl ActiveSessions {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(ActiveInner::default()),
        }
    }

    /// Register a child that is about to spawn. The guard removes the
    /// registration on Drop — spawn failure, socket close, child exit, and
    /// panic paths all funnel through it, so the registry cannot leak.
    pub fn guard(&self, reference: &SessionRef) -> ActiveGuard<'_> {
        let mut inner = self.inner.lock();
        match reference {
            SessionRef::Known(sid) => *inner.sids.entry(sid.clone()).or_insert(0) += 1,
            SessionRef::Latest => inner.latest += 1,
            SessionRef::None => {}
        }
        ActiveGuard {
            active: self,
            reference: reference.clone(),
        }
    }

    /// Is a live child known to be able to write this exact session?
    pub fn contains(&self, sid: &str) -> bool {
        self.inner.lock().sids.contains_key(sid)
    }

    /// Is any child live whose target session we cannot name? While this is
    /// true the GC must not run at all — claude may be writing an existing
    /// idle session that looks deletable on mtime evidence alone.
    pub fn has_unresolved(&self) -> bool {
        self.inner.lock().latest > 0
    }
}

impl Default for ActiveSessions {
    fn default() -> Self {
        Self::new()
    }
}
