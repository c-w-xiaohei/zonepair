//! ActiveSessions (RFC-0004-b-endpoints §12.4, plan §3.4): argv parsing shapes,
//! guard lifecycle, refcounting, and the unresolved-Latest gate the GC aborts on.

use zonepair_server::active::{ActiveSessions, SessionRef};

fn argv(parts: &[&str]) -> Vec<String> {
    parts.iter().map(|s| s.to_string()).collect()
}

#[test]
fn argv_shapes_known() {
    for args in [
        argv(&["claude", "--session-id", "abc-123"]),
        argv(&["claude", "--session-id=abc-123"]),
        argv(&["claude", "--resume", "abc-123"]),
        argv(&["claude", "--resume=abc-123"]),
        argv(&["claude", "--verbose", "--resume", "abc-123", "--print"]),
    ] {
        assert_eq!(
            SessionRef::from_argv(&args),
            SessionRef::Known("abc-123".to_string()),
            "{args:?}"
        );
    }
}

#[test]
fn argv_shapes_latest() {
    for args in [
        argv(&["claude", "--resume"]),          // bare resume = latest
        argv(&["claude", "--resume="]),         // empty value = latest
        argv(&["claude", "--continue"]),
        argv(&["claude", "--session-id"]),      // valueless = malformed, cannot name
        argv(&["claude", "--resume", "--print"]), // next token is a flag, not a value
    ] {
        assert_eq!(SessionRef::from_argv(&args), SessionRef::Latest, "{args:?}");
    }
}

#[test]
fn argv_shapes_none() {
    for args in [
        argv(&["claude"]),
        argv(&["claude", "--print", "--verbose"]),
        argv(&["claude", "--session-idk", "x"]),  // prefix lookalikes are not the flag
        argv(&["claude", "--resumee", "x"]),
    ] {
        assert_eq!(SessionRef::from_argv(&args), SessionRef::None, "{args:?}");
    }
}

#[test]
fn guard_registers_and_drops() {
    let active = ActiveSessions::new();
    assert!(!active.contains("s1"));
    {
        let _guard = active.guard(&SessionRef::Known("s1".to_string()));
        assert!(active.contains("s1"));
        assert!(!active.contains("s2"));
    }
    assert!(!active.contains("s1"), "drop must unregister");
}

#[test]
fn concurrent_guards_on_one_sid_are_refcounted() {
    let active = ActiveSessions::new();
    let g1 = active.guard(&SessionRef::Known("s1".to_string()));
    let g2 = active.guard(&SessionRef::Known("s1".to_string()));
    assert!(active.contains("s1"));
    drop(g1);
    assert!(active.contains("s1"), "the second child still owns the session");
    drop(g2);
    assert!(!active.contains("s1"));
}

#[test]
fn latest_children_count_as_unresolved() {
    let active = ActiveSessions::new();
    assert!(!active.has_unresolved());
    let g1 = active.guard(&SessionRef::Latest);
    assert!(active.has_unresolved());
    let g2 = active.guard(&SessionRef::Latest);
    drop(g1);
    assert!(active.has_unresolved(), "one Latest still live");
    drop(g2);
    assert!(!active.has_unresolved());
}

#[test]
fn none_ref_does_not_block_anything() {
    let active = ActiveSessions::new();
    let _guard = active.guard(&SessionRef::None);
    assert!(!active.has_unresolved());
    assert!(!active.contains("anything"));
}
