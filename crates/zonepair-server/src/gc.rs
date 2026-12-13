//! GC configuration surface (RFC-0004-b-endpoints §12.4, plan §3.3): the knobs
//! behind the daily idle-session deletion pass.

use anyhow::{bail, Result};
use std::time::Duration;

/// Defaults per the RFC: idle strictly beyond 3 days is deletion-eligible,
/// the pass runs once a day, and it is on unless the deployment turns it
/// off (the first run clearing the bulk of a long-lived store is the
/// intended default behavior, not an accident).
#[derive(Clone, Debug)]
pub struct GcConfig {
    pub enabled: bool,
    pub idle: Duration,
    pub interval: Duration,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            idle: Duration::from_secs(72 * 3600),
            interval: Duration::from_secs(24 * 3600),
        }
    }
}

impl GcConfig {
    /// Reject knobs the scheduler cannot honor. `idle = 0` is legitimate
    /// (delete anything older than now); `interval = 0` would panic
    /// `tokio::time::interval` inside the spawned task and silently leave
    /// the GC off, so it is a startup error instead.
    pub fn validate(&self) -> Result<()> {
        if self.interval.is_zero() {
            bail!("gc interval must be greater than zero");
        }
        Ok(())
    }
}

/// Parse a duration as plain seconds or with an `s`/`m`/`h`/`d` suffix:
/// `60`, `90s`, `90m`, `24h`, `3d`. Fractional, negative, empty, unit-less
/// non-numeric and unknown-suffix forms are all startup errors — a typo'd
/// duration must never silently mean something else.
pub fn parse_duration(text: &str) -> Result<Duration> {
    let text = text.trim();
    let (digits, multiplier) = match text.chars().last() {
        Some('s') => (&text[..text.len() - 1], 1u64),
        Some('m') => (&text[..text.len() - 1], 60),
        Some('h') => (&text[..text.len() - 1], 3600),
        Some('d') => (&text[..text.len() - 1], 86_400),
        _ => (text, 1),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        bail!("invalid duration {text:?}: use seconds or an s/m/h/d suffix, e.g. 60, 90m, 24h, 3d");
    }
    let value: u64 = digits
        .parse()
        .map_err(|_| anyhow::anyhow!("duration {text:?} is too large"))?;
    Ok(Duration::from_secs(
        value
            .checked_mul(multiplier)
            .ok_or_else(|| anyhow::anyhow!("duration {text:?} is too large"))?,
    ))
}

/// `true/false/1/0` — the deployment-switch shape. Anything else is a
/// startup error: a misspelled `GC_ENABLED=fasle` must not silently mean
/// either default.
pub fn parse_bool(text: &str) -> Result<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" => Ok(false),
        other => bail!("invalid boolean {other:?}: use true/false/1/0"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_duration_accepted_forms() {
        assert_eq!(parse_duration("60").unwrap(), Duration::from_secs(60));
        assert_eq!(parse_duration("90s").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("90m").unwrap(), Duration::from_secs(90 * 60));
        assert_eq!(parse_duration("24h").unwrap(), Duration::from_secs(24 * 3600));
        assert_eq!(parse_duration("3d").unwrap(), Duration::from_secs(3 * 86_400));
        assert_eq!(parse_duration("0").unwrap(), Duration::from_secs(0));
    }

    #[test]
    fn parse_duration_rejected_forms() {
        for bad in ["", "abc", "1.5h", "-3d", "3x", "h", "d", "90mm", "1w", "  ", "12 s"] {
            assert!(parse_duration(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn parse_bool_forms() {
        assert!(parse_bool("true").unwrap());
        assert!(parse_bool("1").unwrap());
        assert!(!parse_bool("false").unwrap());
        assert!(!parse_bool("0").unwrap());
        for bad in ["", "yes", "no", "2", "on", "off"] {
            assert!(parse_bool(bad).is_err(), "{bad:?} must be rejected");
        }
    }

    #[test]
    fn validate_rejects_zero_interval_only() {
        let mut cfg = GcConfig::default();
        assert!(cfg.validate().is_ok());
        cfg.idle = Duration::ZERO;
        assert!(cfg.validate().is_ok(), "zero idle is a legitimate 'delete anything older than now'");
        cfg.interval = Duration::ZERO;
        assert!(cfg.validate().is_err(), "zero interval would panic tokio::time::interval");
    }
}
