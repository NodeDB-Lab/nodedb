// SPDX-License-Identifier: BUSL-1.1

//! Escapes for writers of line protocol.

/// Escape a measurement name. `None` when no escape can carry it: an empty
/// name, one with a line break, one that reads as a comment, or one whose
/// leading whitespace the parser trims.
pub(crate) fn escape_measurement(name: &str) -> Option<String> {
    if name.contains(['\n', '\r']) {
        return None;
    }
    let escaped = name
        .replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace(' ', "\\ ");
    let first = escaped.chars().next()?;
    (first != '#' && !first.is_whitespace()).then_some(escaped)
}
