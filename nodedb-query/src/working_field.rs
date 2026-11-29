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

/// The qualifier prefix a LATERAL plan gives each outer column its inner
/// side reads. `<prefix>.<relation>.<column>` names `column` of the outer
/// relation `relation`. An inner column never carries it, so the join binds
/// exactly these columns to the outer row.
pub const LATERAL_OUTER_QUALIFIER: &str = "\0\0lateral_outer";

/// The name a LATERAL plan gives the outer reference `qualified`.
///
/// `qualified` is `<relation>.<column>`, a bare `<relation>`, or the key of a
/// merged outer row. [`lateral_outer_column`] splits the name back.
pub fn lateral_outer_name(qualified: &str) -> String {
    format!("{LATERAL_OUTER_QUALIFIER}.{qualified}")
}

/// The `<relation>.<column>` an outer column reference of a LATERAL plan
/// names. `None` for every other column.
pub fn lateral_outer_column(column: &str) -> Option<&str> {
    column
        .strip_prefix(LATERAL_OUTER_QUALIFIER)
        .and_then(|rest| rest.strip_prefix('.'))
}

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

    #[test]
    fn a_lateral_outer_column_names_its_relation_and_column() {
        let marked = lateral_outer_name("u.target");
        assert_eq!(marked, format!("{LATERAL_OUTER_QUALIFIER}.u.target"));
        assert_eq!(lateral_outer_column(&marked), Some("u.target"));
        assert_eq!(lateral_outer_column("u.target"), None);
        assert_eq!(lateral_outer_column("target"), None);
    }
}
