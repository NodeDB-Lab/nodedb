// SPDX-License-Identifier: BUSL-1.1

//! Shared time utilities for the security subsystem.

/// Current wall-clock time in seconds since Unix epoch.
///
/// Returns 0 on clock failure (extremely rare, only on broken systems).
/// Used across security modules for timestamps, TTL, and expiry checks.
pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Current wall-clock time in milliseconds since Unix epoch.
///
/// Returns 0 on clock failure (extremely rare, only on broken systems).
/// Used for OIDC token expiry and idle-timeout deadline arithmetic.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// `now` plus `secs` as an expiry timestamp. A sum past `i64::MAX` is refused
/// as out of range (SQLSTATE `22003`): readers show and compare an expiry as
/// a signed integer.
pub fn expiry_after(now: u64, secs: u64) -> crate::Result<u64> {
    now.checked_add(secs)
        .filter(|at| i64::try_from(*at).is_ok())
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!("expiry of {secs} seconds is out of range"),
        })
}

/// Parse a duration string like "90d", "24h", "3600s" to seconds.
pub fn parse_duration_secs(s: &str) -> Option<u64> {
    let s = s.trim();
    if let Some(n) = s.strip_suffix('d') {
        let n: u64 = n.parse().ok()?;
        n.checked_mul(86_400)
    } else if let Some(n) = s.strip_suffix('h') {
        let n: u64 = n.parse().ok()?;
        n.checked_mul(3_600)
    } else if let Some(n) = s.strip_suffix('s') {
        n.parse().ok()
    } else {
        s.parse().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::expiry_after;

    #[test]
    fn expiry_after_refuses_overflow() {
        assert_eq!(expiry_after(10, 5).unwrap(), 15);
        assert!(expiry_after(10, u64::MAX).is_err());
        assert!(expiry_after(u64::MAX, 1).is_err());
        assert!(expiry_after(10, i64::MAX as u64).is_err());
    }
}
