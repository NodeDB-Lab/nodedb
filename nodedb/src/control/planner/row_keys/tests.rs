// SPDX-License-Identifier: BUSL-1.1

use std::collections::BTreeMap;

use nodedb_types::Value;

use super::{ProbeMode, RowKeys, match_side_prefix, rekey_rows};

fn keys(listed: &[&str], bare_names: bool) -> RowKeys {
    RowKeys {
        listed: Some(listed.iter().map(|key| (*key).to_string()).collect()),
        bare_names,
    }
}

/// A sort below a wrapper reads `id` over the keys `t.id` and `r.name`. With
/// no side recorded the read finds no key.
#[test]
fn a_bare_read_needs_the_sides_of_the_join() {
    let qualified = ["t.id", "r.name"];
    assert!(keys(&qualified, true).answers("id"));
    assert!(keys(&qualified, true).answers("r.name"));
    assert!(!keys(&qualified, false).answers("id"));
    assert!(!keys(&qualified, true).answers("n"));
}

#[test]
fn a_qualified_read_and_a_path_find_the_bare_key() {
    assert!(keys(&["id", "doc"], false).answers("q.id"));
    assert!(keys(&["id", "doc"], false).answers("doc.a.b"));
    assert!(!keys(&["id", "doc"], false).answers("q.n"));
}

#[test]
fn an_open_row_answers_every_name() {
    assert!(RowKeys::default().answers("anything"));
}

#[test]
fn a_mode_parses_in_any_case_and_an_unknown_one_does_not() {
    assert_eq!(ProbeMode::parse(" Refuse "), Some(ProbeMode::Refuse));
    assert_eq!(ProbeMode::parse("log"), Some(ProbeMode::Log));
    assert_eq!(ProbeMode::parse("OFF"), Some(ProbeMode::Off));
    assert_eq!(ProbeMode::parse("on"), None);
}

fn row(fields: &[(&str, i64)]) -> BTreeMap<String, Value> {
    fields
        .iter()
        .map(|(key, value)| ((*key).to_string(), Value::Integer(*value)))
        .collect()
}

/// The second row lacks `b.n`. The first row still decides that two sides
/// hold `n`.
#[test]
fn a_rekeyed_row_names_a_column_by_the_whole_result() {
    let sides = ["a".to_string(), "b".to_string()];
    let rows = vec![
        row(&[("a.id", 1), ("a.n", 2), ("b.n", 3)]),
        row(&[("a.id", 4), ("a.n", 5)]),
    ];
    assert_eq!(
        rekey_rows(rows, &sides),
        vec![
            row(&[("id", 1), ("\u{0}r0:n", 2), ("\u{0}r1:n", 3)]),
            row(&[("id", 4), ("\u{0}r0:n", 5)]),
        ]
    );
}

#[test]
fn a_field_name_keeps_its_own_dots() {
    let sides = ["t".to_string(), "t.u".to_string()];
    assert_eq!(match_side_prefix("t.a.b", &sides), Some((0, "a.b")));
    assert_eq!(match_side_prefix("t.u.g", &sides), Some((1, "g")));
    assert_eq!(match_side_prefix("x.g", &sides), None);
}
