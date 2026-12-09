// SPDX-License-Identifier: Apache-2.0

//! Type the comparisons of a predicate against the declared columns of its
//! relations, once, at plan time.
//!
//! Every comparison runs on the class [`super::compare_type`] resolves for
//! its pair:
//!
//! - A literal compared against a declared column reads as the column's
//!   type. `at > 1583402400000` and `at > '2020-03-05 10:00:00'` both become
//!   a typed instant, and `n = '5'` becomes the integer 5. The Data Plane
//!   then only compares values of one type.
//! - A literal the column's type cannot read fails the statement, as in
//!   PostgreSQL: `n = 'x'` is `22P02` and `at = 'x'` is `22007`.
//! - Two typed operands of different families fail as `42883`, such as
//!   `at = true` or `name > 5`.
//! - A column the scope does not declare, a schemaless field among them,
//!   defers to the runtime comparison.
//!
//! An instant-typed primary key is coerced the same as any other instant
//! column — it is not exempt. Non-instant primary keys keep their literal as
//! written, mirroring the write side: the engines derive a row's identity from
//! the literal's own text. Every typed write path re-types instant keys to
//! their declared instant, so read predicates must match that typed instant.
//!
//! [`crate::resolver::expr::convert_expr`] types every comparison it
//! converts. This pass re-runs the typing over a predicate a caller
//! assembles from converted parts, such as a join's combined `ON`. Typing is
//! idempotent, so a predicate typed twice is unchanged.

use crate::error::Result;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::types::SqlExpr;

use super::compare_type::type_comparisons;

/// Type, in place, every comparison `expr` holds against the declared
/// columns of `scope`.
pub(crate) fn coerce_predicate_literals(expr: &mut SqlExpr, scope: &TableScope) -> Result<()> {
    type_comparisons(expr, &ColumnScope::Relations(scope))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resolver::columns::ResolvedTable;
    use crate::types::{
        BinaryOp, CollectionInfo, ColumnInfo, EngineType, SqlDataType, SqlValue, UnaryOp,
    };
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

    /// `t (id TEXT PRIMARY KEY, at TIMESTAMP, at_tz TIMESTAMPTZ, n BIGINT,
    /// pk_at TIMESTAMP PRIMARY KEY)` under alias `a`.
    fn scope() -> TableScope {
        let info = CollectionInfo {
            name: "t".into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                column("id", SqlDataType::String, true),
                column("at", SqlDataType::Timestamp, false),
                column("at_tz", SqlDataType::Timestamptz, false),
                column("n", SqlDataType::Int64, false),
                column("pk_at", SqlDataType::Timestamp, true),
            ],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: info.name.clone(),
            alias: Some("a".into()),
            info,
        })
        .expect("single-relation scope")
    }

    fn col(table: Option<&str>, name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: table.map(str::to_string),
            name: name.into(),
        }
    }

    fn lit(value: SqlValue) -> SqlExpr {
        SqlExpr::Literal(value)
    }

    fn cmp(left: SqlExpr, op: BinaryOp, right: SqlExpr) -> SqlExpr {
        SqlExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    fn literal_of(expr: &SqlExpr) -> &SqlValue {
        match expr {
            SqlExpr::Literal(v) => v,
            other => panic!("expected a literal, got {other:?}"),
        }
    }

    fn coerced(mut expr: SqlExpr) -> SqlExpr {
        coerce_predicate_literals(&mut expr, &scope()).expect("predicate coerces");
        expr
    }

    #[test]
    fn column_op_literal_coerces_a_numeric_literal_to_the_declared_instant() {
        let expr = coerced(cmp(
            col(None, "at"),
            BinaryOp::Gt,
            lit(SqlValue::Int(EARLY_MS)),
        ));
        let SqlExpr::BinaryOp { right, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::Timestamp(early()));
    }

    #[test]
    fn literal_op_column_is_coerced_in_the_mirrored_orientation() {
        let expr = coerced(cmp(
            lit(SqlValue::String("2020-03-05 10:00:00".into())),
            BinaryOp::Lt,
            col(Some("a"), "at_tz"),
        ));
        let SqlExpr::BinaryOp { left, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(left), &SqlValue::Timestamptz(early()));
    }

    #[test]
    fn between_coerces_both_bounds() {
        let expr = coerced(SqlExpr::Between {
            expr: Box::new(col(None, "at")),
            low: Box::new(lit(SqlValue::Int(EARLY_MS))),
            high: Box::new(lit(SqlValue::String("2020-03-05T11:00:00Z".into()))),
            negated: false,
        });
        let SqlExpr::Between { low, high, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(low), &SqlValue::Timestamp(early()));
        assert_eq!(
            literal_of(high),
            &SqlValue::Timestamp(NdbDateTime::from_micros((EARLY_MS + 3_600_000) * 1_000))
        );
    }

    #[test]
    fn in_list_coerces_every_literal_element() {
        let expr = coerced(SqlExpr::InList {
            expr: Box::new(col(None, "at")),
            list: vec![
                lit(SqlValue::Int(EARLY_MS)),
                lit(SqlValue::String("2020-03-05 10:00:00".into())),
            ],
            negated: true,
        });
        let SqlExpr::InList { list, .. } = &expr else {
            panic!("shape preserved");
        };
        for element in list {
            assert_eq!(literal_of(element), &SqlValue::Timestamp(early()));
        }
    }

    #[test]
    fn nested_and_or_not_reach_every_predicate() {
        let expr = coerced(SqlExpr::UnaryOp {
            op: UnaryOp::Not,
            expr: Box::new(cmp(
                cmp(col(None, "at"), BinaryOp::Ge, lit(SqlValue::Int(EARLY_MS))),
                BinaryOp::Or,
                cmp(
                    cmp(col(None, "n"), BinaryOp::Eq, lit(SqlValue::Int(1))),
                    BinaryOp::And,
                    cmp(
                        col(None, "at_tz"),
                        BinaryOp::Le,
                        lit(SqlValue::Int(EARLY_MS)),
                    ),
                ),
            )),
        });
        let SqlExpr::UnaryOp { expr, .. } = &expr else {
            panic!("shape preserved");
        };
        let SqlExpr::BinaryOp { left, right, .. } = expr.as_ref() else {
            panic!("shape preserved");
        };
        let SqlExpr::BinaryOp { right: at_lit, .. } = left.as_ref() else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(at_lit), &SqlValue::Timestamp(early()));
        let SqlExpr::BinaryOp {
            left: n_pred,
            right: tz_pred,
            ..
        } = right.as_ref()
        else {
            panic!("shape preserved");
        };
        let SqlExpr::BinaryOp { right: n_lit, .. } = n_pred.as_ref() else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(n_lit), &SqlValue::Int(1), "BIGINT is untouched");
        let SqlExpr::BinaryOp { right: tz_lit, .. } = tz_pred.as_ref() else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(tz_lit), &SqlValue::Timestamptz(early()));
    }

    #[test]
    fn a_column_the_scope_does_not_declare_is_left_untouched() {
        let expr = coerced(cmp(
            col(None, "created"),
            BinaryOp::Eq,
            lit(SqlValue::Int(EARLY_MS)),
        ));
        let SqlExpr::BinaryOp { right, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::Int(EARLY_MS));
    }

    #[test]
    fn a_qualifier_naming_another_relation_is_left_untouched() {
        let expr = coerced(cmp(
            col(Some("other"), "at"),
            BinaryOp::Eq,
            lit(SqlValue::Int(EARLY_MS)),
        ));
        let SqlExpr::BinaryOp { right, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::Int(EARLY_MS));
    }

    #[test]
    fn a_non_instant_primary_key_column_is_exempt() {
        let expr = coerced(cmp(
            col(None, "id"),
            BinaryOp::Eq,
            lit(SqlValue::String("5".into())),
        ));
        let SqlExpr::BinaryOp { right, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::String("5".into()));
    }

    #[test]
    fn an_instant_typed_primary_key_column_is_coerced_on_equality() {
        let expr = coerced(cmp(
            col(None, "pk_at"),
            BinaryOp::Eq,
            lit(SqlValue::Int(EARLY_MS)),
        ));
        let SqlExpr::BinaryOp { right, .. } = &expr else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::Timestamp(early()));
    }

    #[test]
    fn an_instant_typed_primary_key_column_is_coerced_on_every_range_operator() {
        for op in [BinaryOp::Gt, BinaryOp::Ge, BinaryOp::Lt, BinaryOp::Le] {
            let expr = coerced(cmp(col(None, "pk_at"), op, lit(SqlValue::Int(EARLY_MS))));
            let SqlExpr::BinaryOp { right, .. } = &expr else {
                panic!("shape preserved");
            };
            assert_eq!(
                literal_of(right),
                &SqlValue::Timestamp(early()),
                "operator {op:?} must coerce the instant-typed pk's literal"
            );
        }
    }

    #[test]
    fn an_instant_typed_primary_key_column_is_coerced_in_between_and_in_list() {
        let between = coerced(SqlExpr::Between {
            expr: Box::new(col(None, "pk_at")),
            low: Box::new(lit(SqlValue::Int(EARLY_MS))),
            high: Box::new(lit(SqlValue::String("2020-03-05T11:00:00Z".into()))),
            negated: false,
        });
        let SqlExpr::Between { low, high, .. } = &between else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(low), &SqlValue::Timestamp(early()));
        assert_eq!(
            literal_of(high),
            &SqlValue::Timestamp(NdbDateTime::from_micros((EARLY_MS + 3_600_000) * 1_000))
        );

        let in_list = coerced(SqlExpr::InList {
            expr: Box::new(col(None, "pk_at")),
            list: vec![
                lit(SqlValue::Int(EARLY_MS)),
                lit(SqlValue::String("2020-03-05 10:00:00".into())),
            ],
            negated: false,
        });
        let SqlExpr::InList { list, .. } = &in_list else {
            panic!("shape preserved");
        };
        for element in list {
            assert_eq!(literal_of(element), &SqlValue::Timestamp(early()));
        }
    }

    #[test]
    fn column_vs_column_and_null_are_left_alone() {
        let expr = coerced(cmp(
            cmp(col(None, "at"), BinaryOp::Lt, col(None, "at_tz")),
            BinaryOp::And,
            cmp(col(None, "at"), BinaryOp::Eq, lit(SqlValue::Null)),
        ));
        let SqlExpr::BinaryOp { right, .. } = &expr else {
            panic!("shape preserved");
        };
        let SqlExpr::BinaryOp {
            right: null_lit, ..
        } = right.as_ref()
        else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(null_lit), &SqlValue::Null);
    }

    /// A boolean against an instant column is `42883`, naming both types.
    #[test]
    fn a_boolean_literal_is_an_undefined_operator() {
        let mut expr = cmp(col(None, "at"), BinaryOp::Eq, lit(SqlValue::Bool(true)));
        let err = coerce_predicate_literals(&mut expr, &scope())
            .expect_err("a boolean carries no instant");
        assert_eq!(
            err.to_string(),
            "operator does not exist: timestamp without time zone = boolean"
        );
    }

    /// Text that spells no instant is `22007`, naming the text.
    #[test]
    fn unparseable_text_is_an_invalid_datetime_naming_the_literal() {
        let mut expr = SqlExpr::InList {
            expr: Box::new(col(None, "at")),
            list: vec![lit(SqlValue::String("not a date".into()))],
            negated: false,
        };
        let err = coerce_predicate_literals(&mut expr, &scope())
            .expect_err("text that spells no instant is refused");
        assert!(
            matches!(&err, crate::error::SqlError::InvalidDatetimeFormat { text, .. }
                if text == "not a date"),
            "{err:?}"
        );
    }

    /// Typing a typed predicate again changes nothing.
    #[test]
    fn typing_is_idempotent() {
        let once = coerced(cmp(
            col(None, "n"),
            BinaryOp::Eq,
            lit(SqlValue::String("5".into())),
        ));
        let SqlExpr::BinaryOp { right, .. } = &once else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::Int(5));
        let twice = coerced(once.clone());
        let SqlExpr::BinaryOp { right, .. } = &twice else {
            panic!("shape preserved");
        };
        assert_eq!(literal_of(right), &SqlValue::Int(5));
    }
}
