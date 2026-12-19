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

/// `now` plus `secs` as an expiry timestamp. A sum past `u64::MAX` is refused
/// as out of range (SQLSTATE `22003`) instead of wrapping.
pub fn expiry_after(now: u64, secs: u64) -> crate::Result<u64> {
    now.checked_add(secs)
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!("expiry of {secs} seconds is out of range"),
        })
}

#[cfg(test)]
mod tests {
    use super::expiry_after;

    #[test]
    fn expiry_after_refuses_overflow() {
        assert_eq!(expiry_after(10, 5).unwrap(), 15);
        assert!(expiry_after(10, u64::MAX).is_err());
        assert!(expiry_after(u64::MAX, 1).is_err());
    }
}
