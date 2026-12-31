use nodedb_types::Value;

use super::*;

fn row(fields: &[(&str, Value)]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    )
}

fn native(fields: &[(&str, Value)]) -> Vec<u8> {
    zerompk::to_msgpack_vec(&row(fields)).expect("native row")
}

fn plain(fields: &[(&str, Value)]) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&row(fields)).expect("plain row")
}

/// Output row count of a hash join of `probe` against `build` on `k`.
fn join_rows(probe: &[(String, Vec<u8>)], build: &[(String, Vec<u8>)], join_type: &str) -> usize {
    let index = HashIndex::build(build, &["k"]).expect("build");
    let deadline = DeadlineCheck::none();
    probe_hash_index(&ProbeParams {
        probe_docs: probe,
        index: &index,
        index_docs: build,
        probe_keys: &["k"],
        join_type,
        limit: usize::MAX,
        probe_collection: "l",
        index_collection: "r",
        join_filters: None,
        emit_unmatched_right: true,
        output_budget: None,
        deadline: &deadline,
    })
    .expect("probe")
    .len()
}

/// The output budget keeps every row that fits and records the row
/// that passes it. A budget that holds every row keeps them all.
#[test]
fn output_budget_stops_emission_and_records_the_excess() {
    let docs: Vec<(String, Vec<u8>)> = (0..50)
        .map(|i| (String::new(), native(&[("k", Value::Integer(i))])))
        .collect();
    let index = HashIndex::build(&docs, &["k"]).expect("build");
    let deadline = DeadlineCheck::none();
    let probe = |budget: &Cell<RowBudget>| {
        probe_hash_index(&ProbeParams {
            probe_docs: &docs,
            index: &index,
            index_docs: &docs,
            probe_keys: &["k"],
            join_type: "inner",
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            join_filters: None,
            emit_unmatched_right: true,
            output_budget: Some(budget),
            deadline: &deadline,
        })
        .expect("probe")
    };
    let unlimited = Cell::new(RowBudget::new(0));
    let all = probe(&unlimited);
    assert_eq!(all.len(), 50);
    let total: usize = all.iter().map(Vec::len).sum();

    let exact = Cell::new(RowBudget::new(total));
    assert_eq!(probe(&exact).len(), 50, "a budget at the total keeps all");
    assert!(!exact.get().exceeded());

    let short = Cell::new(RowBudget::new(total - 1));
    assert!(probe(&short).len() < 50);
    assert!(short.get().exceeded(), "the budget records the excess");
}

/// NULL and missing keys match nothing: inner and semi drop them, anti
/// keeps the probe row, and outer joins null-extend them.
#[test]
fn null_keys_never_match() {
    let empty = zerompk::to_msgpack_vec(&Value::Object(Default::default())).expect("empty");
    let probe = vec![
        (String::new(), native(&[("k", Value::Null)])),
        (String::new(), empty.clone()),
        (String::new(), native(&[("k", Value::Integer(1))])),
    ];
    let build = vec![
        (String::new(), plain(&[("k", Value::Null)])),
        (String::new(), empty),
        (String::new(), plain(&[("k", Value::Integer(1))])),
    ];
    assert_eq!(join_rows(&probe, &build, "inner"), 1);
    assert_eq!(join_rows(&probe, &build, "semi"), 1);
    assert_eq!(join_rows(&probe, &build, "anti"), 2);
    assert_eq!(join_rows(&probe, &build, "left"), 3);
    assert_eq!(join_rows(&probe, &build, "right"), 3);
    assert_eq!(join_rows(&probe, &build, "full"), 5);
}

fn keyed(value: Value) -> (String, Vec<u8>) {
    (String::new(), native(&[("k", value)]))
}

/// `NOT IN`: a NULL in the non-empty subquery rejects every outer row,
/// an outer NULL is rejected unless the subquery is empty, and other
/// rows follow anti semantics. `NOT EXISTS` (`"anti"`) keeps NULL rows.
#[test]
fn null_aware_anti_follows_not_in_semantics() {
    let outer = vec![
        keyed(Value::Integer(1)),
        keyed(Value::Integer(2)),
        keyed(Value::Null),
    ];
    let plain_sub = vec![keyed(Value::Integer(1))];
    assert_eq!(join_rows(&outer, &plain_sub, NULL_AWARE_ANTI), 1);
    assert_eq!(join_rows(&outer, &plain_sub, "anti"), 2);

    let null_sub = vec![keyed(Value::Integer(1)), keyed(Value::Null)];
    assert_eq!(join_rows(&outer, &null_sub, NULL_AWARE_ANTI), 0);
    assert_eq!(join_rows(&outer, &null_sub, "anti"), 2);

    let missing_sub = vec![(
        String::new(),
        zerompk::to_msgpack_vec(&Value::Object(Default::default())).expect("empty"),
    )];
    assert_eq!(join_rows(&outer, &missing_sub, NULL_AWARE_ANTI), 0);

    assert_eq!(join_rows(&outer, &[], NULL_AWARE_ANTI), 3);
    assert_eq!(join_rows(&outer, &[], "anti"), 3);
}

/// A composite NOT IN key follows SQL row comparison: a NULL component
/// is unknown, so it rejects only when the other components agree.
#[test]
fn null_aware_anti_compares_composite_keys_row_wise() {
    let row = |a: Value, b: Value| {
        (
            String::new(),
            zerompk::to_msgpack_vec(&Value::Object(
                [("a".to_owned(), a), ("b".to_owned(), b)]
                    .into_iter()
                    .collect(),
            ))
            .expect("row"),
        )
    };
    let count = |outer: &[(String, Vec<u8>)], sub: &[(String, Vec<u8>)]| {
        let index = HashIndex::build(sub, &["a", "b"]).expect("build");
        let deadline = DeadlineCheck::none();
        probe_hash_index(&ProbeParams {
            probe_docs: outer,
            index: &index,
            index_docs: sub,
            probe_keys: &["a", "b"],
            join_type: NULL_AWARE_ANTI,
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            join_filters: None,
            emit_unmatched_right: true,
            output_budget: None,
            deadline: &deadline,
        })
        .expect("probe")
        .len()
    };
    use Value::{Integer as I, Null};
    let one = |a: Value, b: Value| vec![row(a, b)];
    // SQL row comparison: NULL components are unknown, not "always equal".
    assert_eq!(
        count(&one(I(1), I(1)), &one(I(2), Null)),
        1,
        "(1,1) NOT IN ((2,NULL))"
    );
    assert_eq!(
        count(&one(I(1), I(1)), &one(I(1), Null)),
        0,
        "(1,1) NOT IN ((1,NULL))"
    );
    assert_eq!(
        count(&one(I(1), Null), &one(I(2), I(2))),
        1,
        "(1,NULL) NOT IN ((2,2))"
    );
    assert_eq!(
        count(&one(I(1), Null), &one(I(1), I(2))),
        0,
        "(1,NULL) NOT IN ((1,2))"
    );
    assert_eq!(
        count(&one(I(1), Null), &[]),
        1,
        "empty subquery keeps every row"
    );
    assert_eq!(count(&one(I(1), I(1)), &one(I(1), I(1))), 0, "exact match");
}

/// Keys join by `Value::sql_order`: numeric text is distinct from numbers
/// (`#785`), and `NOT IN` drops a row an incomparable set value makes UNKNOWN.
#[test]
fn keys_join_by_sql_order_and_not_in_rejects_unknown() {
    let text = |s: &str| keyed(Value::String(s.into()));
    let build = vec![text("5"), keyed(Value::Integer(5)), text("abc")];
    assert_eq!(join_rows(&[text("5.0")], &build, "inner"), 0);
    assert_eq!(join_rows(&[keyed(Value::Integer(5))], &build, "inner"), 1);
    assert_eq!(join_rows(&[text("5")], &build, "inner"), 1);

    let bools = vec![keyed(Value::Bool(true))];
    assert_eq!(
        join_rows(&[keyed(Value::Integer(5))], &bools, NULL_AWARE_ANTI),
        0
    );
    assert_eq!(
        join_rows(&[keyed(Value::Bool(false))], &bools, NULL_AWARE_ANTI),
        1
    );
    assert_eq!(join_rows(&[keyed(Value::Integer(5))], &bools, "anti"), 1);
    let numbers = vec![keyed(Value::Integer(6)), text("7")];
    assert_eq!(
        join_rows(&[keyed(Value::Integer(5))], &numbers, NULL_AWARE_ANTI),
        0
    );
    assert_eq!(join_rows(&[text("6")], &numbers, NULL_AWARE_ANTI), 0);
}

#[test]
fn null_aware_anti_name_matches_the_planner() {
    assert_eq!(
        nodedb_sql::types::JoinType::AntiNullAware.as_str(),
        NULL_AWARE_ANTI
    );
}
