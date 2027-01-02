// SPDX-License-Identifier: BUSL-1.1

use std::collections::BTreeMap;

use nodedb_types::Value;

use super::{ProbeMode, RowKeys, match_side_prefix, probe_answer, rekey_rows, side_names};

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

/// The side `o` is a join of two relations that both hold `g`. Each of the
/// three values keeps a key of its own, numbered in the order of the relations.
#[test]
fn a_side_that_is_a_join_keeps_both_values_of_a_name() {
    let sides = ["o".to_string(), "y".to_string()];
    let rows = vec![row(&[
        ("o.\u{0}r0:g", 1),
        ("o.\u{0}r1:g", 2),
        ("o.m", 3),
        ("y.g", 4),
    ])];
    let named = rekey_rows(rows, &sides);
    let values: Vec<Value> = named[0].values().cloned().collect();
    assert_eq!(named[0].len(), 4, "{named:?}");
    for value in 1..=4 {
        assert!(values.contains(&Value::Integer(value)), "{named:?}");
    }
    let of = |value: i64| {
        let found = named[0].iter().find(|(_, v)| **v == Value::Integer(value));
        found.map(|(key, _)| key.clone()).unwrap_or_default()
    };
    assert!(of(1) < of(2) && of(2) < of(4), "{named:?}");
    assert_eq!(of(3), "m");
}

/// Twelve relations behind one side keep twelve values, and the twelfth does
/// not sort between the second and the third.
#[test]
fn relations_are_numbered_by_their_count_and_not_by_their_text() {
    let sides = ["o".to_string(), "y".to_string()];
    let keys: Vec<String> = (0..12).map(|n| format!("o.\u{0}r{n}:g")).collect();
    let names = side_names(keys.iter().map(String::as_str), &sides);
    for (number, key) in keys.iter().enumerate() {
        assert_eq!(names[key].key, format!("\u{0}r{number}:g"));
    }
}

#[test]
fn a_field_name_keeps_its_own_dots() {
    let sides = ["t".to_string(), "t.u".to_string()];
    assert_eq!(match_side_prefix("t.a.b", &sides), Some((0, "a.b")));
    assert_eq!(match_side_prefix("t.u.g", &sides), Some((1, "g")));
    assert_eq!(match_side_prefix("x.g", &sides), None);
}

/// A tail that passes `t.id` through holds no key `id`. The answer then shows
/// NULL, and no node of the plan names the column.
#[test]
fn an_announced_column_needs_a_key_of_the_plan() {
    use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};

    use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
    use crate::control::server::response_shape::types::DdlColType;

    let tail = |key: &str| {
        PhysicalPlan::Query(QueryOp::PostProcess {
            input: Box::new(PhysicalPlan::Query(QueryOp::FacetCounts {
                collection: nodedb_types::id::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "t",
                ),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                fields: Vec::new(),
                limit_per_facet: 0,
                system_time: Default::default(),
            })),
            input_rows: Default::default(),
            filters: Vec::new(),
            projection: vec![key.to_string()],
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
        })
    };
    let schema = OutputSchema {
        columns: vec![OutputColumn {
            display_name: "id".into(),
            lookup_key: "id".into(),
            ty: DdlColType::Text,
        }],
        ..OutputSchema::default()
    };
    assert!(probe_answer(&tail("id"), &schema, ProbeMode::Refuse).is_ok());
    let error = probe_answer(&tail("t.id"), &schema, ProbeMode::Refuse).expect_err("no key `id`");
    assert!(error.to_string().contains("the answer reads column 'id'"));
    assert!(probe_answer(&tail("t.id"), &schema, ProbeMode::Off).is_ok());
}
