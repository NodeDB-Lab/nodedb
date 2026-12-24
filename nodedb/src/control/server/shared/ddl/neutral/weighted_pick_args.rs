// SPDX-License-Identifier: BUSL-1.1

//! Argument parsing and the clock of WEIGHTED_PICK.

/// Parse a named parameter like "weight => 'col'" or "SEED => 'value'".
pub(super) fn strip_named_param(upper: &str, original: &str, name: &str) -> Option<String> {
    let prefix = format!("{name} =>");
    let prefix_eq = format!("{name}=>");
    let prefix_space = format!("{name} ");

    if upper.starts_with(&prefix) {
        Some(original[prefix.len()..].trim().to_string())
    } else if upper.starts_with(&prefix_eq) {
        Some(original[prefix_eq.len()..].trim().to_string())
    } else if upper.starts_with(&prefix_space) && original.contains("=>") {
        let after_arrow = original.split("=>").nth(1)?;
        Some(after_arrow.trim().to_string())
    } else {
        None
    }
}

pub(super) fn unquote(s: &str) -> String {
    let t = s.trim();
    if t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2 {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

/// Current time as Unix epoch seconds (for audit timestamps).
pub(super) fn unix_epoch_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
