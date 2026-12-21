use super::*;
use nodedb_physical::physical_plan::SortKeySpec;
use std::collections::HashMap;

fn row(pairs: &[(&str, Value)]) -> Value {
    Value::Object(
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect::<HashMap<_, _>>(),
    )
}

fn sorted(mut rows: Vec<Value>, key: SortKeySpec) -> Vec<Value> {
    sort_aggregated_rows(&mut rows, &[key], &nodedb_crs::CrsContext::builtin_only()).expect("sort");
    rows
}

fn column(rows: &[Value], name: &str) -> Vec<Value> {
    rows.iter()
        .map(|r| match r {
            Value::Object(m) => m.get(name).cloned().unwrap_or(Value::Null),
            _ => Value::Null,
        })
        .collect()
}

fn s(text: &str) -> Value {
    Value::String(text.into())
}

/// `2^53 + 1` and `2^53` collapse to one `f64`. MAX outputs order exactly.
#[test]
fn max_outputs_past_two_pow_53_order_exactly() {
    let rows = vec![
        row(&[
            ("g", s("a")),
            ("max_v", Value::Integer(9_007_199_254_740_993)),
        ]),
        row(&[
            ("g", s("b")),
            ("max_v", Value::Integer(9_007_199_254_740_992)),
        ]),
    ];
    let asc = sorted(rows.clone(), SortKeySpec::column("max_v", true));
    assert_eq!(column(&asc, "g"), vec![s("b"), s("a")]);
    let desc = sorted(rows, SortKeySpec::column("max_v", false));
    assert_eq!(column(&desc, "g"), vec![s("a"), s("b")]);
}

#[test]
fn min_outputs_nanosecond_timestamps_order_exactly() {
    let rows = vec![
        row(&[
            ("g", s("late")),
            ("min_ts", Value::Integer(1_700_000_000_000_000_002)),
        ]),
        row(&[
            ("g", s("early")),
            ("min_ts", Value::Integer(1_700_000_000_000_000_001)),
        ]),
        row(&[
            ("g", s("mid")),
            ("min_ts", Value::Float(1_700_000_000_000_000_001.5)),
        ]),
    ];
    let asc = sorted(rows, SortKeySpec::column("min_ts", true));
    // The float rounds to `1_700_000_000_000_000_000`, below both integers.
    assert_eq!(column(&asc, "g"), vec![s("mid"), s("early"), s("late")]);
}

#[test]
fn u64_outputs_order_above_i64() {
    let rows = vec![
        row(&[("g", s("u")), ("v", Value::from_u64(u64::MAX))]),
        row(&[("g", s("i")), ("v", Value::Integer(i64::MAX))]),
        row(&[("g", s("neg")), ("v", Value::Integer(i64::MIN))]),
    ];
    let asc = sorted(rows, SortKeySpec::column("v", true));
    assert_eq!(column(&asc, "g"), vec![s("neg"), s("i"), s("u")]);
}

#[test]
fn small_values_and_nulls_keep_their_order() {
    let rows = vec![
        row(&[("g", s("two")), ("v", Value::Integer(2))]),
        row(&[("g", s("null")), ("v", Value::Null)]),
        row(&[("g", s("half")), ("v", Value::Float(1.5))]),
        row(&[("g", s("absent"))]),
        row(&[("g", s("one")), ("v", Value::Integer(1))]),
    ];
    let asc = sorted(rows.clone(), SortKeySpec::column("v", true));
    assert_eq!(
        column(&asc, "g"),
        vec![s("one"), s("half"), s("two"), s("null"), s("absent")]
    );
    let desc = sorted(rows, SortKeySpec::column("v", false));
    assert_eq!(
        column(&desc, "g"),
        vec![s("null"), s("absent"), s("two"), s("half"), s("one")]
    );
}

/// NaN and ±Infinity outputs keep their float values and order as in
/// PostgreSQL: NaN above every number.
#[test]
fn non_finite_outputs_order_as_postgres() {
    let rows = vec![
        row(&[("g", s("nan")), ("v", Value::Float(f64::NAN))]),
        row(&[("g", s("inf")), ("v", Value::Float(f64::INFINITY))]),
        row(&[("g", s("one")), ("v", Value::Integer(1))]),
        row(&[("g", s("neg")), ("v", Value::Float(f64::NEG_INFINITY))]),
    ];
    let asc = sorted(rows.clone(), SortKeySpec::column("v", true));
    assert_eq!(
        column(&asc, "g"),
        vec![s("neg"), s("one"), s("inf"), s("nan")]
    );
    let desc = sorted(rows, SortKeySpec::column("v", false));
    assert_eq!(
        column(&desc, "g"),
        vec![s("nan"), s("inf"), s("one"), s("neg")]
    );
}

#[test]
fn text_outputs_order_by_bytes() {
    let rows = vec![
        row(&[("g", s("10"))]),
        row(&[("g", s("9"))]),
        row(&[("g", s("abc"))]),
    ];
    let asc = sorted(rows, SortKeySpec::column("g", true));
    assert_eq!(column(&asc, "g"), vec![s("10"), s("9"), s("abc")]);
}

#[test]
fn user_aliases_rename_output_columns() {
    let mut rows = vec![row(&[("sum(v)", Value::Float(f64::INFINITY))])];
    let spec = AggregateSpec {
        function: "sum".into(),
        alias: "sum(v)".into(),
        user_alias: Some("total".into()),
        field: "v".into(),
        expr: None,
        param: None,
    };
    apply_user_aliases_to_rows(&mut rows, std::slice::from_ref(&spec));
    assert_eq!(column(&rows, "total"), vec![Value::Float(f64::INFINITY)]);
    assert_eq!(column(&rows, "sum(v)"), vec![Value::Null]);
}

/// Two user aliases of one canonical aggregate each receive its value.
/// An aggregate that keeps the canonical name keeps it too.
#[test]
fn user_aliases_of_one_canonical_column_each_receive_it() {
    let spec = |user_alias: Option<&str>| AggregateSpec {
        function: "count".into(),
        alias: "count(*)".into(),
        user_alias: user_alias.map(str::to_owned),
        field: "*".into(),
        expr: None,
        param: None,
    };
    let mut rows = vec![row(&[("count(*)", Value::Integer(2))])];
    apply_user_aliases_to_rows(&mut rows, &[spec(Some("a")), spec(Some("b"))]);
    assert_eq!(column(&rows, "a"), vec![Value::Integer(2)]);
    assert_eq!(column(&rows, "b"), vec![Value::Integer(2)]);
    assert_eq!(column(&rows, "count(*)"), vec![Value::Null]);

    let mut rows = vec![row(&[("count(*)", Value::Integer(2))])];
    apply_user_aliases_to_rows(&mut rows, &[spec(None), spec(Some("b"))]);
    assert_eq!(column(&rows, "count(*)"), vec![Value::Integer(2)]);
    assert_eq!(column(&rows, "b"), vec![Value::Integer(2)]);
}
