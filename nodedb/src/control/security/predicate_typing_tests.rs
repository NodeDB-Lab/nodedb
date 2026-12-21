use super::*;
use crate::control::security::predicate::CompareOp;
use crate::control::security::predicate_parser::parse_predicate;
use nodedb_sql::types::SqlDataType;
use nodedb_types::datetime::NdbDateTime;

/// `2020-03-05T10:00:00Z` as epoch milliseconds.
const EARLY_MS: i64 = 1_583_402_400_000;

fn early() -> NdbDateTime {
    NdbDateTime::from_micros(EARLY_MS * 1_000)
}

fn column(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: true,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

fn columns() -> Vec<ColumnInfo> {
    vec![
        column("id", SqlDataType::String, true),
        column("captured_at", SqlDataType::Timestamp, false),
        column("seen_at", SqlDataType::Timestamptz, false),
        column("n", SqlDataType::Int64, false),
    ]
}

fn typed(text: &str) -> crate::Result<RlsPredicate> {
    let parsed = parse_predicate(text).expect("policy text parses");
    type_predicate_literals(parsed, &columns())
}

fn compare_value(predicate: &RlsPredicate) -> &PredicateValue {
    match predicate {
        RlsPredicate::Compare { value, .. } => value,
        other => panic!("expected a comparison, got {other:?}"),
    }
}

/// A numeric literal against a `TIMESTAMP` column is epoch milliseconds
/// and becomes a naive instant.
#[test]
fn numeric_literal_on_an_instant_column_becomes_a_naive_instant() {
    let predicate = typed(&format!("captured_at >= {EARLY_MS}")).expect("types");
    assert!(matches!(
        compare_value(&predicate),
        PredicateValue::Instant { at, kind: InstantKind::Naive } if *at == early()
    ));
}

/// A text literal against a `TIMESTAMPTZ` column is parsed as ISO-8601
/// and becomes a zoned instant.
#[test]
fn text_literal_on_a_zoned_column_becomes_a_utc_instant() {
    let predicate = typed("seen_at > '2020-03-05 10:00:00'").expect("types");
    assert!(matches!(
        compare_value(&predicate),
        PredicateValue::Instant { at, kind: InstantKind::Utc } if *at == early()
    ));
}

/// Typing reaches every comparison under `AND` / `OR` / `NOT`.
#[test]
fn typing_descends_through_composite_nodes() {
    let predicate = typed(&format!(
        "(captured_at >= {EARLY_MS} OR owner = $auth.username) AND NOT seen_at < '2020-03-05'"
    ))
    .expect("types");
    let RlsPredicate::And(children) = &predicate else {
        panic!("expected AND, got {predicate:?}");
    };
    let RlsPredicate::Or(or_children) = &children[0] else {
        panic!("expected OR, got {:?}", children[0]);
    };
    assert!(matches!(
        compare_value(&or_children[0]),
        PredicateValue::Instant { .. }
    ));
    let RlsPredicate::Not(inner) = &children[1] else {
        panic!("expected NOT, got {:?}", children[1]);
    };
    assert!(matches!(
        compare_value(inner),
        PredicateValue::Instant { .. }
    ));
}

/// A literal no instant can be read from is refused, naming the column.
#[test]
fn non_instant_literal_on_an_instant_column_is_refused_naming_the_column() {
    let error = typed("captured_at >= true").expect_err("a boolean is refused");
    let detail = error.to_string();
    assert!(
        detail.contains("captured_at") && detail.contains("boolean"),
        "error must name the column and the literal kind: {detail}"
    );
    let error = typed("captured_at >= 'not a date'").expect_err("non-datetime text is refused");
    let detail = error.to_string();
    assert!(
        detail.contains("captured_at") && detail.contains("not a date"),
        "error must name the column and the literal: {detail}"
    );
}

/// A column that is not an instant, an undeclared field, the primary
/// key, and an `$auth.*` reference are all left as written.
#[test]
fn non_instant_targets_are_left_as_written() {
    for text in [
        "n > 5",
        "undeclared > 5",
        "id = '2020-03-05'",
        "captured_at = $auth.id",
    ] {
        let predicate = typed(text).unwrap_or_else(|e| panic!("{text}: {e}"));
        assert!(
            !matches!(compare_value(&predicate), PredicateValue::Instant { .. }),
            "{text} must not be typed as an instant: {predicate:?}"
        );
    }
    let predicate = typed("n > 5").expect("types");
    assert!(matches!(
        predicate,
        RlsPredicate::Compare {
            op: CompareOp::Gt,
            value: PredicateValue::Literal(_),
            ..
        }
    ));
}
