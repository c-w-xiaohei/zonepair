//! stub-server: runs on machine B. One HTTP/WS entry (the `ws-line-v1`
//! carrier):
//!   WS /v1/stdio                    -> spawn one claude process per connection
//!   /v1/store/…                     -> session-store projection over HTTP
//!
//! Constraint enforced by construction: this binary only ever ACCEPTS
//! connections. There is no outbound dial anywhere in this file
//! (scripts/assert-nodial used to police it; the check lives in the Rust
//! suite now).

use anyhow::{bail, Context, Result};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<()> {
    // Each option has an environment fallback so the binary can run straight
    // from a container image with no wrapper script; an explicit flag always
    // wins over the environment. An empty value counts as unset.
    let env = |key: &str| std::env::var(key).ok().filter(|v| !v.is_empty());
    let mut listen = env("LISTEN").unwrap_or_else(|| "0.0.0.0:7789".to_string());
    let mut token = env("TOKEN");
    let mut store = env("STORE").or_else(|| env("CLAUDE_CONFIG_DIR"));
    let mut claude = env("CLAUDE_CMD").unwrap_or_else(|| "claude".to_string());
    let mut log_dir: Option<PathBuf> = env("LOG_DIR").map(PathBuf::from);
    let mut gc = zonepair_server::gc::GcConfig::default();
    // None = not set anywhere yet; the flag always wins over the env, and
    // either layer falling over a bad value is a startup error, never a
    // silent default.
    let mut gc_enabled: Option<String> = env("GC_ENABLED");
    let mut gc_idle: Option<String> = env("GC_IDLE");
    let mut gc_interval: Option<String> = env("GC_INTERVAL");

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--listen" => listen = args.next().context("--listen needs HOST:PORT")?,
            "--token" => token = Some(args.next().context("--token needs VALUE")?),
            "--store" => store = Some(args.next().context("--store needs DIR")?),
            "--claude" => claude = args.next().context("--claude needs \"CMD [ARG ...]\"")?,
            "--log-dir" => log_dir = Some(PathBuf::from(args.next().context("--log-dir needs DIR")?)),
            "--gc-enabled" => gc_enabled = Some(args.next().context("--gc-enabled needs BOOL")?),
            "--gc-idle" => gc_idle = Some(args.next().context("--gc-idle needs DUR")?),
            "--gc-interval" => gc_interval = Some(args.next().context("--gc-interval needs DUR")?),
            other => bail!("unknown arg {other}; usage: stub-server [--listen H:P] [--token VALUE] [--store DIR] [--claude \"CMD [ARG ...]\"] [--log-dir DIR] [--gc-enabled BOOL] [--gc-idle DUR] [--gc-interval DUR]; unset options fall back to env LISTEN / TOKEN / STORE / CLAUDE_CMD / LOG_DIR / GC_ENABLED / GC_IDLE / GC_INTERVAL"),
        }
    }
    if let Some(value) = gc_enabled.filter(|v| !v.is_empty()) {
        gc.enabled = zonepair_server::gc::parse_bool(&value)
            .with_context(|| format!("--gc-enabled/GC_ENABLED {value:?}"))?;
    }
    if let Some(value) = gc_idle.filter(|v| !v.is_empty()) {
        gc.idle = zonepair_server::gc::parse_duration(&value)
            .with_context(|| format!("--gc-idle/GC_IDLE {value:?}"))?;
    }
    if let Some(value) = gc_interval.filter(|v| !v.is_empty()) {
        gc.interval = zonepair_server::gc::parse_duration(&value)
            .with_context(|| format!("--gc-interval/GC_INTERVAL {value:?}"))?;
    }
    gc.validate()?;

    zonepair_server::run(listen, token, store, claude, log_dir, gc).await
}
