use super::*;

fn cmp(op: FilterOp, ms: i64) -> ScanFilter {
    ScanFilter {
        field: TS_SYSTEM.to_string(),
        op,
        value: Value::Integer(ms),
        clauses: Vec::new(),
        expr: None,
    }
}

/// The comparable parts of a filter list: field, operator, value.
fn shape(filters: &[ScanFilter]) -> Vec<(String, FilterOp, Value)> {
    filters
        .iter()
        .map(|f| (f.field.clone(), f.op, f.value.clone()))
        .collect()
}

fn rewrite_one(filter: ScanFilter) -> Vec<ScanFilter> {
    system_time_filters_to_ordinals(vec![filter]).expect("rewrite")
}

/// True when `ordinal` passes the rewritten AND-group.
fn admits(group: &[ScanFilter], ordinal: i64) -> bool {
    group.iter().all(|f| match f.op {
        FilterOp::Or => f.clauses.iter().any(|c| admits(c, ordinal)),
        FilterOp::Not => !f.clauses.iter().any(|c| admits(c, ordinal)),
        FilterOp::Lte => matches!(f.value, Value::Integer(b) if ordinal <= b),
        FilterOp::Gt => matches!(f.value, Value::Integer(b) if ordinal > b),
        other => panic!("unexpected op {other:?}"),
    })
}

const MS: i64 = 1_000;
const FIRST: i64 = MS * nodedb_types::NANOS_PER_MS;
const LAST: i64 = FIRST + nodedb_types::NANOS_PER_MS - 1;

#[test]
fn each_operator_admits_the_ordinals_of_its_milliseconds() {
    let cases: [(FilterOp, [bool; 4]); 6] = [
        // ordinals: last of ms-1, first of ms, last of ms, first of ms+1
        (FilterOp::Lte, [true, true, true, false]),
        (FilterOp::Lt, [true, false, false, false]),
        (FilterOp::Gt, [false, false, false, true]),
        (FilterOp::Gte, [false, true, true, true]),
        (FilterOp::Eq, [false, true, true, false]),
        (FilterOp::Ne, [true, false, false, true]),
    ];
    let probes = [FIRST - 1, FIRST, LAST, LAST + 1];
    for (op, expected) in cases {
        let group = rewrite_one(cmp(op, MS));
        for (probe, want) in probes.iter().zip(expected) {
            assert_eq!(admits(&group, *probe), want, "{op:?} at {probe}");
        }
    }
}

#[test]
fn in_and_not_in_rewrite_to_ranges() {
    let list = |op| ScanFilter {
        field: TS_SYSTEM.to_string(),
        op,
        value: Value::Array(vec![Value::Integer(MS), Value::Integer(MS + 5)]),
        clauses: Vec::new(),
        expr: None,
    };
    let inside = rewrite_one(list(FilterOp::In));
    let excluded = rewrite_one(list(FilterOp::NotIn));
    for (probe, member) in [
        (FIRST, true),
        (LAST + 1, false),
        (LAST + 5 * 1_000_000, true),
    ] {
        assert_eq!(admits(&inside, probe), member, "IN at {probe}");
        assert_eq!(admits(&excluded, probe), !member, "NOT IN at {probe}");
    }
}

#[test]
fn predicates_inside_an_or_rewrite_and_other_fields_pass_through() {
    let other = ScanFilter {
        field: "v".to_string(),
        op: FilterOp::Gt,
        value: Value::Integer(MS),
        clauses: Vec::new(),
        expr: None,
    };
    let group = rewrite_one(or(vec![vec![cmp(FilterOp::Eq, MS)], vec![other.clone()]]));
    let [ScanFilter { clauses, .. }] = group.as_slice() else {
        panic!("one OR filter, got {group:?}");
    };
    assert!(admits(&clauses[0], FIRST));
    assert!(!admits(&clauses[0], LAST + 1));
    assert_eq!(shape(&clauses[1]), shape(std::slice::from_ref(&other)));
    assert_eq!(
        shape(&rewrite_one(other.clone())),
        shape(std::slice::from_ref(&other))
    );
}

#[test]
fn a_qualified_field_rewrites() {
    let mut filter = cmp(FilterOp::Lte, MS);
    filter.field = format!("t.{TS_SYSTEM}");
    let group = rewrite_one(filter);
    assert_eq!(group[0].value, Value::Integer(LAST));
}

#[test]
fn shapes_without_an_ordinal_form_are_refused() {
    let mut like = cmp(FilterOp::Like, MS);
    like.value = Value::String("1%".into());
    assert!(system_time_filters_to_ordinals(vec![like]).is_err());
    let mut float = cmp(FilterOp::Gt, MS);
    float.value = Value::Float(1.5);
    assert!(system_time_filters_to_ordinals(vec![float]).is_err());
    let expr = ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(nodedb_query::expr::SqlExpr::Column(TS_SYSTEM.to_string())),
    };
    assert!(system_time_filters_to_ordinals(vec![expr]).is_err());
    let null_check = cmp(FilterOp::IsNotNull, 0);
    assert_eq!(
        shape(&rewrite_one(null_check.clone())),
        shape(std::slice::from_ref(&null_check))
    );
}
