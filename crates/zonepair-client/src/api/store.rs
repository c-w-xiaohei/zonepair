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
}
