// SPDX-License-Identifier: Apache-2.0

//! Working fields: keys a plan adds to its rows for its own use.
//!
//! A tail can number rows under a working key and filter on it, as
//! `DISTINCT ON` does. Every working key starts with two NULs, which no wire
//! identifier holds and no computed row key starts with. Every tail and join
//! keeps a working key. The response star leaves it out, so no client sees
//! one.

/// The prefix every working key starts with.
pub const WORKING_FIELD_MARK: &str = "\0\0";

/// Whether the row key `key` is a working key. A join's merged row keys it
/// `<qualifier>.<working key>`, which counts too.
pub fn is_working_field(key: &str) -> bool {
    let column = key.rsplit_once('.').map_or(key, |(_, column)| column);
    key.starts_with(WORKING_FIELD_MARK) || column.starts_with(WORKING_FIELD_MARK)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_working_key_is_never_a_stored_or_computed_key() {
        assert!(is_working_field("\0\0distinct_on_row"));
        assert!(is_working_field("t.\0\0distinct_on_row"));
        assert!(!is_working_field("\x000:alias"));
        assert!(!is_working_field("s.\x000:alias"));
        assert!(!is_working_field("amount"));
        assert!(!is_working_field("u.amount"));
    }
}
