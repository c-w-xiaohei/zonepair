//! `.sync/manifest.json` — the A-side manifest cursor sidecar
//! (RFC-0002-a-state §11.5): `{version, lastSyncAt}` recording where the
//! last positive manifest reply left the bulk presence channel. It is a
//! SIDECAR, deliberately outside `state.json`: the state schema is
//! unchanged, and the sidecar carries no presence set — only the
//! version A may offer as `since` next time. Missing/corrupt is a full
//! re-fetch, never an error: the file is a cache, not a fact.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::path::Path;

use super::fs;

/// The sidecar's exact shape — both keys required, `version` the B
/// manifest version the last positive sync ended at, `lastSyncAt` the
/// RFC3339 stamp of that sync (observability, never a correctness input).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManifestSidecar {
    pub version: u64,
    pub last_sync_at: String,
}

fn sidecar_path(sync_dir: &Path) -> std::path::PathBuf {
    sync_dir.join("manifest.json")
}

/// Read the sidecar. Missing or unparseable/corrupt content answers
/// `None` — the caller's `since` is then absent and B serves a full
/// snapshot: the failure direction is always "more evidence", never a
/// guessed version that could shrink the delta window incorrectly.
pub fn load(sync_dir: &Path) -> Option<ManifestSidecar> {
    let bytes = std::fs::read(sidecar_path(sync_dir)).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Write the sidecar atomically — the same temp+rename discipline every
/// `.sync` artifact uses, so a crash leaves the previous version whole
/// rather than a torn half-cache.
pub fn store(sync_dir: &Path, sidecar: &ManifestSidecar) -> Result<()> {
    let bytes = serde_json::to_vec(sidecar)?;
    fs::write_atomic(
        &sync_dir.join(".manifest.json.tmp"),
        &sidecar_path(sync_dir),
        &bytes,
    )
}

// ----------------------------------------------------------------- tests ---

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::persist::fs::testkit::tmp;
    use crate::sync::persist::state::ensure_sync_dir;

    #[test]
    fn sidecar_roundtrip_and_fallbacks() {
        let mirror = tmp("manifest", "sidecar");
        let sync = ensure_sync_dir(&mirror).unwrap();
        // Missing → None (a full fetch next time).
        assert_eq!(load(&sync), None);
        let sc = ManifestSidecar {
            version: 42,
            last_sync_at: "2026-12-13T00:00:00Z".into(),
        };
        store(&sync, &sc).unwrap();
        assert_eq!(load(&sync), Some(sc.clone()));
        // The wire shape is exactly {version,lastSyncAt} camelCase.
        let raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(sidecar_path(&sync)).unwrap()).unwrap();
        assert_eq!(raw["version"], serde_json::json!(42));
        assert_eq!(raw["lastSyncAt"], serde_json::json!("2026-12-13T00:00:00Z"));
        assert_eq!(raw.as_object().unwrap().len(), 2, "no presence set in the sidecar");
        // Corrupt content → None, never an error.
        std::fs::write(sidecar_path(&sync), b"{torn").unwrap();
        assert_eq!(load(&sync), None);
        // Wrong shape (version missing) → None.
        std::fs::write(sidecar_path(&sync), br#"{"lastSyncAt":"t"}"#).unwrap();
        assert_eq!(load(&sync), None);
        std::fs::remove_dir_all(&mirror).unwrap();
    }

    // The write is atomic: a pre-existing file is replaced whole (the
    // temp name never survives the rename).
    #[test]
    fn sidecar_write_is_atomic_replace() {
        let mirror = tmp("manifest", "atomic");
        let sync = ensure_sync_dir(&mirror).unwrap();
        store(
            &sync,
            &ManifestSidecar {
                version: 1,
                last_sync_at: "t1".into(),
            },
        )
        .unwrap();
        store(
            &sync,
            &ManifestSidecar {
                version: 2,
                last_sync_at: "t2".into(),
            },
        )
        .unwrap();
        assert_eq!(load(&sync).unwrap().version, 2);
        assert!(!sync.join(".manifest.json.tmp").exists());
        std::fs::remove_dir_all(&mirror).unwrap();
    }
}
