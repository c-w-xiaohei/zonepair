//! Session store over HTTP: the six endpoint calls `sess` and the mirror
//! sync drive (`store_list`/`exists`/`messages`/`fork`/`delete`/`merge`),
//! plus the one local file reader `sess merge` still needs.

use crate::transport::{ensure_ok, request_raw, request_with_retry, with_retry, Base, HTTP_CLIENT};
use anyhow::{Context, Result};
use reqwest::Method;
use serde_json::{json, Value};
use std::path::Path;

/// Parse a JSONL mirror/store file into line values — the `sess merge`
/// manual path (the only remaining reader; sync never parses content).
pub fn read_jsonl(path: &Path) -> Result<Vec<Value>> {
    let raw =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    raw.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).context("mirror line is not JSON"))
        .collect()
}

pub async fn store_list(base: &Base, token: Option<&str>) -> Result<Vec<String>> {
    let (status, v) = request_with_retry(
        &HTTP_CLIENT,
        base,
        Method::GET,
        "/v1/store/sessions",
        None,
        token,
    )
    .await?;
    ensure_ok(status, &v)?;
    Ok(v["sessions"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .filter_map(|s| s.as_str().map(str::to_string))
        .collect())
}

// ---------------------------------------------------------------- manifest ---

/// What one `GET /v1/store/manifest` round trip established
/// (RFC-0001-sync-protocol §12.1) — the bulk presence channel for the
/// daily convergence. The positive criterion is verbatim: only the exact
/// JSON shapes below, with every element a string, are presence evidence.
/// `Unknown` is the answer for everything else — wrong status, non-JSON
/// body, missing or mistyped key, non-string element — because a shape-
/// drifting server must never read as proof of presence or absence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManifestReply {
    /// `{"version":N,"generatedAt":<ts>,"sessions":[...]}` — the full
    /// presence set. `version`/`generated_at` are `None` when the reply
    /// came from the old-B `GET /v1/store/sessions` list fallback (an
    /// un-upgraded server carries no manifest versioning at all).
    Full {
        version: Option<u64>,
        generated_at: Option<String>,
        sessions: Vec<String>,
    },
    /// `{"version":N,"added":[...],"removed":[...]}` — the delta against
    /// a `since` inside the server's retention window.
    Delta {
        version: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
    /// `{"version":N,"unchanged":true}` — `since` equals the current
    /// version: nothing moved.
    Unchanged { version: u64 },
    /// Any non-positive shape — wrong status, non-JSON body, malformed
    /// key or element. NEVER presence evidence; no deletion verdict may
    /// run on it.
    Unknown,
}

/// Parse the `{"sessions":[...]}` list body under the same positive
/// criterion as the manifest: every element must be a string, anything
/// else is not a presence snapshot. Used for the old-B fallback — a
/// malformed list is `Unknown` there, never an empty presence set.
fn parse_string_array(v: &serde_json::Value, key: &str) -> Option<Vec<String>> {
    let arr = v.get(key)?.as_array()?;
    arr.iter().map(|e| e.as_str().map(str::to_string)).collect()
}

/// `GET /v1/store/manifest[?since=<version>]` with the old-B fallback
/// (RFC-0001-sync-protocol §12.1/§12.4):
///
/// - a positive manifest answer (full/delta/unchanged) passes through;
/// - ANY non-positive manifest answer — the primary case being a 404 on
///   a pre-manifest B, but also a shape-drifting 200, a non-JSON error
///   page, any other status, or an exhausted 5xx transport budget —
///   falls back to `GET /v1/store/sessions`, whose positive
///   `{"sessions":[...]}` body is a full snapshot with no version/delta;
/// - when the fallback itself cannot establish presence either
///   (transport error, off-shape body) the answer is `Unknown` — "no
///   evidence this round", never a presence snapshot.
///
/// The fallback deliberately serves every non-positive outcome, not
/// just the un-upgraded-server case: the list endpoint is a strictly
/// older, strictly simpler presence channel, so riding it after a
/// failed manifest never invents evidence — and the positive criterion
/// on BOTH hops is what keeps a failing B from ever reading as a
/// presence snapshot. A malformed 200 inside the retry loop is a
/// definitive shape answer (§12.1's positive criterion), never a retry.
pub async fn store_manifest(
    base: &Base,
    token: Option<&str>,
    since: Option<u64>,
) -> Result<ManifestReply> {
    let mut url = reqwest::Url::parse("zp://sync").expect("constant scheme+host parses");
    url.set_path("/v1/store/manifest");
    if let Some(v) = since {
        url.query_pairs_mut().append_pair("since", &v.to_string());
    }
    let path = url
        .query()
        .map_or_else(|| url.path().to_string(), |q| format!("{}?{q}", url.path()));
    let (_status, probe) = with_retry(|| async {
        let (status, _headers, body) =
            request_raw(&HTTP_CLIENT, base, Method::GET, &path, None, token).await?;
        // 5xx rides the retry budget through `with_retry`'s status rule;
        // an exhausted budget yields a non-positive 5xx answer — Unknown,
        // not a presence snapshot, exactly as the positive criterion wants.
        Ok((status, classify_manifest_body(status, &body)))
    })
    .await?;
    if probe != ManifestReply::Unknown {
        return Ok(probe);
    }
    // Old-B fallback: the list endpoint is the pre-manifest presence
    // channel — but ONLY a positive list shape counts. A list-shaped
    // 404/error page is still `Unknown`, never a presence snapshot.
    let path = "/v1/store/sessions";
    let (_status, probe) = with_retry(|| async {
        let (status, _headers, body) =
            request_raw(&HTTP_CLIENT, base, Method::GET, path, None, token).await?;
        let parsed = serde_json::from_slice::<serde_json::Value>(&body).ok();
        let probe = if (200..300).contains(&status) {
            match parsed.as_ref().and_then(|v| parse_string_array(v, "sessions")) {
                Some(sessions) => ManifestReply::Full {
                    version: None,
                    generated_at: None,
                    sessions,
                },
                None => ManifestReply::Unknown,
            }
        } else {
            ManifestReply::Unknown
        };
        Ok((status, probe))
    })
    .await?;
    Ok(probe)
}

/// The §12.1 positive criterion, pure: exact shapes only. `version` is
/// the one key all three shapes share — a wrong-typed `version` voids
/// the whole reply even when the set keys would parse.
fn classify_manifest_body(status: u16, body: &[u8]) -> ManifestReply {
    if !(200..300).contains(&status) {
        return ManifestReply::Unknown;
    }
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) else {
        return ManifestReply::Unknown;
    };
    let Some(version) = v.get("version").and_then(serde_json::Value::as_u64) else {
        return ManifestReply::Unknown;
    };
    if v.get("unchanged").and_then(serde_json::Value::as_bool) == Some(true) {
        return ManifestReply::Unchanged { version };
    }
    if let (Some(added), Some(removed)) = (
        parse_string_array(&v, "added"),
        parse_string_array(&v, "removed"),
    ) {
        // A full reply also carries `sessions` — that key wins; delta
        // requires both arrays AND no sessions key, so a superset body
        // cannot silently parse as the cheaper shape.
        if v.get("sessions").is_none() {
            return ManifestReply::Delta {
                version,
                added,
                removed,
            };
        }
    }
    match (
        parse_string_array(&v, "sessions"),
        v.get("generatedAt").and_then(serde_json::Value::as_str),
    ) {
        (Some(sessions), Some(generated_at)) => ManifestReply::Full {
            version: Some(version),
            generated_at: Some(generated_at.to_string()),
            sessions,
        },
        _ => ManifestReply::Unknown,
    }
}

/// What the B-side existence probe established — the three-valued answer
/// RFC-0001 §8's positive-match rule demands for a verdict that arms
/// deletion: `Absent` only on the `code: "missing"` signature, `Present`
/// only on an affirmative `exists: true`, and `Unknown` for everything
/// else, because an error page or a shape-drifting server must never read
/// as proof a session is gone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreProbe {
    Present,
    Absent,
    Unknown,
}

/// Positive-criterion existence probe: 404 is `Absent` only when the body
/// parses as JSON carrying `code == "missing"`; every other 404 shape, any
/// non-affirmative 2xx (`exists` false, key missing, not a bool, body not
/// JSON) and any other status classify as `Unknown` — indeterminate, for
/// the caller to decide. Transport errors stay `Err`; `with_retry` still
/// applies its budget to 5xx, and an exhausted 5xx classifies `Unknown`
/// like any non-positive shape. Raw-body decoding — `request`'s JSON
/// parse would turn a non-JSON 404 body into an `Err` before the
/// classifier ever saw it.
pub async fn store_exists(base: &Base, token: Option<&str>, session: &str) -> Result<StoreProbe> {
    let path = format!("/v1/store/sessions/{session}");
    let (_status, probe) = with_retry(|| async {
        let (status, _headers, body) =
            request_raw(&HTTP_CLIENT, base, Method::GET, &path, None, token).await?;
        let parsed = serde_json::from_slice::<Value>(&body).ok();
        let probe = if status == 404 {
            if parsed.as_ref().and_then(|v| v.get("code")).and_then(Value::as_str)
                == Some("missing")
            {
                StoreProbe::Absent
            } else if parsed.as_ref().and_then(|v| v.get("exists")).and_then(Value::as_bool)
                == Some(false)
                && parsed.as_ref().and_then(|v| v.get("error")).and_then(Value::as_str)
                    == Some("not found")
            {
                // Transitional compatibility with pre-signature B: the old
                // server's exact 404 shape (`exists:false` + `error:"not
                // found"`, no `code`) is accepted as absence so a new A
                // keeps converging against an un-upgraded B. Still an exact
                // shape — never "any JSON 404" — and naturally redundant
                // once B carries `code:"missing"`; safe to remove in a
                // later cleanup after B upgrades.
                StoreProbe::Absent
            } else {
                StoreProbe::Unknown
            }
        } else if (200..300).contains(&status) {
            match parsed.as_ref().and_then(|v| v.get("exists")).and_then(Value::as_bool) {
                Some(true) => StoreProbe::Present,
                _ => StoreProbe::Unknown,
            }
        } else {
            StoreProbe::Unknown
        };
        Ok((status, probe))
    })
    .await?;
    Ok(probe)
}

pub async fn store_messages(base: &Base, token: Option<&str>, session: &str) -> Result<Vec<Value>> {
    let path = format!("/v1/store/sessions/{session}/messages");
    let (status, v) =
        request_with_retry(&HTTP_CLIENT, base, Method::GET, &path, None, token).await?;
    ensure_ok(status, &v)?;
    Ok(v["messages"].as_array().cloned().unwrap_or_default())
}

pub async fn store_fork(
    base: &Base,
    token: Option<&str>,
    session: &str,
    up_to: &str,
) -> Result<(String, Vec<Value>, Vec<Value>)> {
    let path = format!("/v1/store/sessions/{session}/fork");
    let (status, v) = request_with_retry(
        &HTTP_CLIENT,
        base,
        Method::POST,
        &path,
        Some(&json!({"upTo": up_to})),
        token,
    )
    .await?;
    ensure_ok(status, &v)?;
    let new = v
        .get("sessionId")
        .and_then(Value::as_str)
        .context("fork response missing sessionId")?
        .to_string();
    let pairs = v["pairs"].as_array().cloned().unwrap_or_default();
    let messages = v["messages"].as_array().cloned().unwrap_or_default();
    Ok((new, pairs, messages))
}

pub async fn store_delete(base: &Base, token: Option<&str>, session: &str) -> Result<bool> {
    let path = format!("/v1/store/sessions/{session}");
    let (status, v) =
        request_with_retry(&HTTP_CLIENT, base, Method::DELETE, &path, None, token).await?;
    ensure_ok(status, &v)?;
    Ok(v.get("deleted").and_then(Value::as_bool).unwrap_or(false))
}

pub async fn store_merge(
    base: &Base,
    token: Option<&str>,
    session: &str,
    messages: &[Value],
) -> Result<(u64, u64)> {
    let path = format!("/v1/store/sessions/{session}/messages");
    let (status, v) = request_with_retry(
        &HTTP_CLIENT,
        base,
        Method::PUT,
        &path,
        Some(&json!({"messages": messages})),
        token,
    )
    .await?;
    ensure_ok(status, &v)?;
    Ok((
        v["added"].as_u64().unwrap_or(0),
        v["total"].as_u64().unwrap_or(0),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::sync::testkit::{finish_server, http_json, run, serve_script, Scripted};

    // The positive-criterion probe matrix: one scripted connection per row
    // (4xx never retries). Only `404 + code:"missing"` may read as absence
    // and only `2xx + exists:true` as presence — every other shape is
    // indeterminate evidence a deletion verdict must not act on.
    #[tokio::test]
    async fn store_exists_positive_criterion_matrix() {
        for (name, reply, expected) in [
            (
                "404 with code:missing",
                http_json(404, r#"{"exists":false,"code":"missing","error":"not found"}"#),
                StoreProbe::Absent,
            ),
            (
                "404 old-B exact shape (transitional compat)",
                http_json(404, r#"{"error":"not found","exists":false}"#),
                StoreProbe::Absent,
            ),
            (
                "404 without code and not the old shape",
                http_json(404, r#"{"exists":false}"#),
                StoreProbe::Unknown,
            ),
            (
                "200 exists:true",
                http_json(200, r#"{"exists":true}"#),
                StoreProbe::Present,
            ),
            (
                "200 exists:false",
                http_json(200, r#"{"exists":false}"#),
                StoreProbe::Unknown,
            ),
            (
                "200 missing exists key",
                http_json(200, r#"{"ok":true}"#),
                StoreProbe::Unknown,
            ),
        ] {
            let script = vec![vec![Scripted::Reply(reply)]];
            let (base, seen, server) = serve_script(script).await;
            let probe = run(&seen, store_exists(&base, None, "s1")).await;
            assert_eq!(probe, expected, "{name}");
            finish_server(server, &seen).await;
        }
    }

    // Non-JSON bodies — the wrong-backend / error-page shapes — are
    // indeterminate at any status, never absence: a 404 gateway error page
    // must not read as proof the session is gone.
    #[tokio::test]
    async fn store_exists_non_json_body_is_unknown() {
        for (name, status) in [("404 html error page", 404), ("200 html error page", 200)] {
            let body = "<html><body>not found</body></html>";
            let reply = format!(
                "HTTP/1.1 {status} Z\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            )
            .into_bytes();
            let script = vec![vec![Scripted::Reply(reply)]];
            let (base, seen, server) = serve_script(script).await;
            let probe = run(&seen, store_exists(&base, None, "s1")).await;
            assert_eq!(probe, StoreProbe::Unknown, "{name}");
            finish_server(server, &seen).await;
        }
    }

    // -- manifest (RFC-0001-sync-protocol §12.1) ---------------------------

    // The three positive shapes: full carries the presence set with its
    // version stamp, delta the added/removed pair, unchanged the bare
    // version — and `since` rides the query string.
    #[tokio::test]
    async fn store_manifest_positive_shapes() {
        for (name, body, since, expected) in [
            (
                "full",
                r#"{"version":42,"generatedAt":"2026-12-13T00:00:00Z","sessions":["s1","s2"]}"#,
                None,
                ManifestReply::Full {
                    version: Some(42),
                    generated_at: Some("2026-12-13T00:00:00Z".into()),
                    sessions: vec!["s1".into(), "s2".into()],
                },
            ),
            (
                "delta",
                r#"{"version":43,"added":["s3"],"removed":["s1"]}"#,
                Some(42),
                ManifestReply::Delta {
                    version: 43,
                    added: vec!["s3".into()],
                    removed: vec!["s1".into()],
                },
            ),
            (
                "unchanged",
                r#"{"version":42,"unchanged":true}"#,
                Some(42),
                ManifestReply::Unchanged { version: 42 },
            ),
        ] {
            let script = vec![vec![Scripted::Reply(http_json(200, body))]];
            let (base, seen, server) = serve_script(script).await;
            let reply = run(&seen, store_manifest(&base, None, since)).await;
            assert_eq!(reply, expected, "{name}");
            let line = &seen.lock().unwrap()[0].request_line;
            assert!(
                line.starts_with("GET /v1/store/manifest"),
                "the manifest endpoint: {line}"
            );
            match since {
                Some(v) => assert!(line.contains(&format!("since={v}")), "{line}"),
                None => assert!(!line.contains("since="), "{line}"),
            }
            finish_server(server, &seen).await;
        }
    }

    // The positive criterion matrix: every malformed shape is Unknown —
    // and Unknown falls back to the list endpoint (the old-B channel),
    // which here answers positively so the matrix also pins the fallback.
    #[tokio::test]
    async fn store_manifest_non_positive_shapes_are_unknown() {
        for (name, status, body) in [
            ("missing generatedAt", 200, r#"{"version":1,"sessions":["s1"]}"#),
            ("wrong-typed version", 200, r#"{"version":"1","generatedAt":"t","sessions":["s1"]}"#),
            ("non-string element", 200, r#"{"version":1,"generatedAt":"t","sessions":["s1",2]}"#),
            ("sessions not an array", 200, r#"{"version":1,"generatedAt":"t","sessions":{}}"#),
            ("delta missing removed", 200, r#"{"version":1,"added":["s1"]}"#),
            ("delta non-string element", 200, r#"{"version":1,"added":[2],"removed":[]}"#),
            ("unchanged wrong-typed version", 200, r#"{"version":"x","unchanged":true}"#),
        ] {
            let script = vec![
                vec![Scripted::Reply(http_json(status, body))],
                vec![Scripted::Reply(http_json(200, r#"{"sessions":["x","y"]}"#))],
            ];
            let (base, seen, server) = serve_script(script).await;
            let reply = run(&seen, store_manifest(&base, None, None)).await;
            assert_eq!(
                reply,
                ManifestReply::Full {
                    version: None,
                    generated_at: None,
                    sessions: vec!["x".into(), "y".into()],
                },
                "{name}: malformed manifest must never be presence evidence — the list fallback serves instead"
            );
            assert_eq!(seen.lock().unwrap().len(), 2, "{name}: fallback fetched");
            finish_server(server, &seen).await;
        }
    }

    // Non-JSON and non-200 manifest answers are non-positive too — the
    // html error page must not read as a presence snapshot.
    #[tokio::test]
    async fn store_manifest_html_body_is_non_positive() {
        let body = "<html><body>error</body></html>";
        let reply = format!(
            "HTTP/1.1 200 Z\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        )
        .into_bytes();
        let script = vec![
            vec![Scripted::Reply(reply)],
            vec![Scripted::Reply(http_json(200, r#"{"sessions":["x"]}"#))],
        ];
        let (base, seen, server) = serve_script(script).await;
        let probe = run(&seen, store_manifest(&base, None, None)).await;
        assert!(matches!(probe, ManifestReply::Full { version: None, .. }));
        finish_server(server, &seen).await;
    }

    // Old B: the manifest route does not exist (404). The fallback hits
    // `/v1/store/sessions` and treats its positive body as a full
    // snapshot WITHOUT version — no delta semantics ever ride a list.
    #[tokio::test]
    async fn store_manifest_404_falls_back_to_list() {
        let script = vec![
            vec![Scripted::Reply(http_json(
                404,
                &serde_json::json!({"ok": false, "error": "not found", "code": "missing"}).to_string(),
            ))],
            vec![Scripted::Reply(http_json(200, r#"{"sessions":["a","b"]}"#))],
        ];
        let (base, seen, server) = serve_script(script).await;
        let reply = run(&seen, store_manifest(&base, None, Some(7))).await;
        assert_eq!(
            reply,
            ManifestReply::Full {
                version: None,
                generated_at: None,
                sessions: vec!["a".into(), "b".into()],
            }
        );
        {
            let seen = seen.lock().unwrap();
            assert!(seen[0].request_line.contains("/v1/store/manifest?since=7"));
            assert_eq!(seen[1].request_line, "GET /v1/store/sessions HTTP/1.1");
        }
        finish_server(server, &seen).await;
    }

    // Double failure: both the manifest and the list answer non-positive
    // — nothing is presence evidence, so the answer is Unknown and no
    // deletion verdict may ever run on it.
    #[tokio::test]
    async fn store_manifest_double_failure_is_unknown() {
        let script = vec![
            vec![Scripted::Reply(http_json(404, r#"{"code":"missing"}"#))],
            vec![Scripted::Reply(http_json(200, r#"{"sessions":["x",3]}"#))],
        ];
        let (base, seen, server) = serve_script(script).await;
        let reply = run(&seen, store_manifest(&base, None, None)).await;
        assert_eq!(reply, ManifestReply::Unknown);
        finish_server(server, &seen).await;
    }

    // A 5xx on the manifest rides the transport retry budget (never
    // silently a presence snapshot), and an exhausted budget falls back
    // to the list — still Unknown if the list fails too.
    #[tokio::test]
    async fn store_manifest_5xx_retries_then_unknown() {
        let script = vec![
            vec![Scripted::Reply(http_json(500, r#"{"ok":false,"error":"io"}"#))],
            vec![Scripted::Reply(http_json(500, r#"{"ok":false,"error":"io"}"#))],
            vec![Scripted::Reply(http_json(500, r#"{"ok":false,"error":"io"}"#))],
            // The fallback list answers positively — the retry budget
            // having burned out on the manifest must not poison it.
            vec![Scripted::Reply(http_json(200, r#"{"sessions":["z"]}"#))],
        ];
        let (base, seen, server) = serve_script(script).await;
        let reply = run(&seen, store_manifest(&base, None, None)).await;
        assert!(matches!(reply, ManifestReply::Full { version: None, .. }));
        assert_eq!(seen.lock().unwrap().len(), 4, "3 manifest attempts + 1 list");
        finish_server(server, &seen).await;
    }
}
