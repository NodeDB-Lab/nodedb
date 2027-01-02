// SPDX-License-Identifier: Apache-2.0

//! AST extraction helpers shared by the DML planners: pulling a bare table
//! name out of a join tree, and pulling primary-key point-lookup keys out of
//! a `WHERE` clause.

use nodedb_query::functions::SessionEvalContext;
use sqlparser::ast;

use super::value_convert::expr_to_sql_value_with_session;
use crate::error::{Result, SqlError};
use crate::parser::normalize::{normalize_ident, normalize_object_name_checked};
use crate::planner::compare_type::coerce_column_literal;
use crate::types::*;

/// Reject non-table factors or unhandled table modifiers (table functions,
/// hints, versions, ordinality, partitions, JSON paths, samples) in DML.
pub(crate) fn check_plain_table_factor(factor: &ast::TableFactor, context: &str) -> Result<()> {
    match factor {
        ast::TableFactor::Table {
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_hints,
            ..
        } => {
            if args.is_some()
                || !with_hints.is_empty()
                || version.is_some()
                || *with_ordinality
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_hints.is_empty()
            {
                return Err(SqlError::FeatureNotSupported {
                    detail: format!(
                        "{context} does not support table functions, hints, versions, \
                         partitions, or sampling"
                    ),
                });
            }
            Ok(())
        }
        _ => Err(SqlError::Unsupported {
            detail: format!("non-table relation in {context}"),
        }),
    }
}

pub(crate) fn extract_table_name_from_table_with_joins(
    table: &ast::TableWithJoins,
) -> Result<String> {
    if !table.joins.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: "JOIN in DML relation is not supported; use UPDATE ... FROM, MERGE, or \
                     WHERE <col> IN (SELECT ...)"
                .into(),
        });
    }
    check_plain_table_factor(&table.relation, "DML")?;
    match &table.relation {
        ast::TableFactor::Table { name, .. } => normalize_object_name_checked(name),
        _ => Err(SqlError::Unsupported {
            detail: "non-table target in DML".into(),
        }),
    }
}

/// Extract point-operation keys from WHERE clause (WHERE pk = literal OR pk IN (...)).
/// Geo functions in a key value resolve SRIDs through `crs`.
///
/// Each key takes the read-side literal rule of the key column
/// ([`coerce_column_literal`]), the rule the write side applies to the same
/// column. An instant-typed key is stored under its typed instant, so a raw
/// integer or text key names no stored row. A key the rule refuses makes the
/// statement take the predicate path, whose own coercion reports the literal.
pub fn extract_point_keys(
    selection: Option<&ast::Expr>,
    info: &CollectionInfo,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Vec<SqlValue> {
    extract_point_keys_with_session(selection, info, crs, &SessionEvalContext::default()).0
}

/// Like [`extract_point_keys`], also resolving session functions against
/// `session` and reporting whether any session value contributed to the keys.
pub fn extract_point_keys_with_session(
    selection: Option<&ast::Expr>,
    info: &CollectionInfo,
    crs: &nodedb_crs::CrsContext<'_>,
    session: &SessionEvalContext,
) -> (Vec<SqlValue>, bool) {
    let pk = match &info.primary_key {
        Some(pk) => pk.clone(),
        None => return (Vec::new(), false),
    };

    let expr = match selection {
        Some(e) => e,
        None => return (Vec::new(), false),
    };

    let key_column = info
        .columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(&pk));
    let key = PointKey {
        name: &pk,
        column: key_column,
        crs,
        session,
    };
    let mut keys = Vec::new();
    let mut used_session = false;
    // The keys stand for the WHERE only when they cover every row it matches.
    // A disjunct that is no key equality (`id = 'd' OR v < 2`) matches rows no
    // key names, so the statement takes the predicate path.
    if collect_pk_equalities(expr, &key, &mut keys, &mut used_session) {
        (keys, used_session)
    } else {
        (Vec::new(), false)
    }
}

/// The key column a point key is extracted for.
struct PointKey<'a, 'c> {
    name: &'a str,
    /// The declared key column. `None` when the catalog declares no column
    /// under the key name (the KV `key` convention): its literal stays as
    /// written.
    column: Option<&'a ColumnInfo>,
    crs: &'a nodedb_crs::CrsContext<'c>,
    session: &'a SessionEvalContext,
}

impl PointKey<'_, '_> {
    /// The key a literal expression names, coerced by the key column's
    /// read-side rule. `None` when the expression is no literal or the rule
    /// refuses it.
    fn literal(&self, expr: &ast::Expr, used_session: &mut bool) -> Option<SqlValue> {
        let (value, used) =
            expr_to_sql_value_with_session(expr, self.crs, self.session, false).ok()?;
        let coerced = match self.column {
            Some(column) => coerce_column_literal(column, "=", value).ok()?,
            None => value,
        };
        *used_session |= used;
        Some(coerced)
    }
}

/// Push the keys `expr` names into `keys`. Returns `false` when `expr` matches
/// a row no pushed key names: a disjunct that is no key equality, or a key
/// value that is no literal.
fn collect_pk_equalities(
    expr: &ast::Expr,
    key: &PointKey<'_, '_>,
    keys: &mut Vec<SqlValue>,
    used_session: &mut bool,
) -> bool {
    match expr {
        ast::Expr::Nested(inner) => collect_pk_equalities(inner, key, keys, used_session),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq,
            right,
        } => {
            let value = if is_column(left, key.name) {
                right
            } else if is_column(right, key.name) {
                left
            } else {
                return false;
            };
            match key.literal(value, used_session) {
                Some(SqlValue::Null) => true,
                Some(v) => {
                    keys.push(v);
                    true
                }
                None => false,
            }
        }
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Or,
            right,
        } => {
            collect_pk_equalities(left, key, keys, used_session)
                && collect_pk_equalities(right, key, keys, used_session)
        }
        ast::Expr::InList {
            expr: inner,
            list,
            negated: false,
        } if is_column(inner, key.name) => {
            list.iter()
                .all(|item| match key.literal(item, used_session) {
                    Some(SqlValue::Null) => true,
                    Some(v) => {
                        keys.push(v);
                        true
                    }
                    None => false,
                })
        }
        _ => false,
    }
}

fn is_column(expr: &ast::Expr, name: &str) -> bool {
    match expr {
        ast::Expr::Identifier(ident) => normalize_ident(ident) == name,
        // Three or more parts: schema.table.col — never matches a plain pk name.
        ast::Expr::CompoundIdentifier(parts) if parts.len() >= 3 => false,
        ast::Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            normalize_ident(&parts[1]) == name
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::datetime::NdbDateTime;

    use super::*;

    /// `2020-03-05 10:00:00 UTC`, in epoch milliseconds.
    const EARLY_MS: i64 = 1_583_402_400_000;

    fn column(name: &str, data_type: SqlDataType) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: false,
            is_primary_key: true,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn collection(key: ColumnInfo) -> CollectionInfo {
        CollectionInfo {
            name: "t".to_string(),
            engine: EngineType::DocumentStrict,
            primary_key: Some(key.name.clone()),
            columns: vec![key],
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    fn keys(info: &CollectionInfo, selection: &str) -> Vec<SqlValue> {
        let dialect = sqlparser::dialect::PostgreSqlDialect {};
        let expr = sqlparser::parser::Parser::new(&dialect)
            .try_with_sql(selection)
            .and_then(|mut parser| parser.parse_expr())
            .expect("selection parses");
        extract_point_keys(Some(&expr), info, &nodedb_crs::CrsContext::builtin_only())
    }

    /// An instant-typed key is written under its typed instant, so the key
    /// an `UPDATE` / `DELETE` targets must be that instant too. Left as the
    /// bare literal, the key renders as `1583402400000` while the stored row
    /// is keyed by its instant text, and the statement touches no row.
    #[test]
    fn an_instant_typed_key_is_coerced_to_its_instant() {
        let early = SqlValue::Timestamp(NdbDateTime::from_micros(EARLY_MS * 1_000));
        let info = collection(column("pk_at", SqlDataType::Timestamp));
        assert_eq!(
            keys(&info, &format!("pk_at = {EARLY_MS}")),
            vec![early.clone()]
        );
        assert_eq!(
            keys(
                &info,
                &format!("pk_at IN ({EARLY_MS}, '2020-03-05 10:00:00')")
            ),
            vec![early.clone(), early]
        );
    }

    /// A key literal the instant rule refuses names no point key: the
    /// statement takes the predicate path, whose coercion reports it.
    #[test]
    fn an_unparseable_instant_key_names_no_point_key() {
        let info = collection(column("pk_at", SqlDataType::Timestamp));
        assert!(keys(&info, "pk_at = 'not a date'").is_empty());
    }

    /// A text primary key refuses an integer literal (takes the predicate path
    /// where `42883` is reported); a numeric primary key coerces a numeric
    /// string literal to its declared integer type.
    #[test]
    fn a_non_instant_key_coerces_by_its_declared_type() {
        let text_pk = collection(column("id", SqlDataType::String));
        assert!(keys(&text_pk, "id = 5").is_empty());
        let int_pk = collection(column("id", SqlDataType::Int64));
        assert_eq!(keys(&int_pk, "id = '5'"), vec![SqlValue::Int(5)]);
    }

    #[test]
    fn null_key_equality_and_in_null_never_produce_null_point_keys() {
        let info = collection(column("id", SqlDataType::String));
        assert!(keys(&info, "id = NULL").is_empty());
        assert!(keys(&info, "id IN (NULL)").is_empty());
        assert_eq!(
            keys(&info, "id IN ('a', NULL, 'b')"),
            vec![SqlValue::String("a".into()), SqlValue::String("b".into())]
        );
    }
}
