// SPDX-License-Identifier: BUSL-1.1

//! The rules `ADD MATERIALIZED_SUM` holds its target and source to.

use nodedb_types::columnar::{
    ColumnDef, ColumnType, DocumentMode, FloatWidth, IntWidth, StrictSchema,
    is_untyped_declared_type,
};
use nodedb_types::{CollectionType, DatabaseId};

use crate::bridge::expr_eval::SqlExpr;
use crate::control::planner::redaction_refusal::collect_columns;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::types::MaterializedSumDef;
use crate::control::server::shared::ddl::neutral::collection::helpers::parse_origin_column_def;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;
use crate::control::target_identity::{TargetPk, resolve_target_pk};

use super::support::err;

/// Refuse a target that cannot hold the running total `column`.
pub(super) fn validate_target(target: &StoredCollection, column: &str) -> Result<(), DdlError> {
    crate::control::server::shared::ddl::neutral::collection::enforcement::validate_sum_target(
        target,
    )
    .map_err(|e| err(e.sqlstate(), e.to_string()))?;
    validate_sum_collection(target, "target")?;
    if target
        .materialized_sums
        .iter()
        .any(|m| m.target_column == column)
    {
        return Err(err(
            "42710",
            format!("materialized sum already defined for column '{column}'"),
        ));
    }
    Ok(())
}

/// Refuse an `ON` target column that is not the row key of `target`.
///
/// Maintenance addresses the target row by its key. A join on any other column
/// credits the row whose key equals the source value.
pub(super) fn validate_join_target(
    target: &StoredCollection,
    source_collection: &str,
    target_join_column: &str,
) -> Result<(), DdlError> {
    let table = &target.name;
    let pk = resolve_target_pk(target, "MATERIALIZED_SUM").map_err(|e| DdlError::from_error(&e))?;
    let TargetPk::Field { name: key, .. } = pk else {
        return Err(err(
            "0A000",
            format!(
                "MATERIALIZED_SUM ON names '{table}.{target_join_column}', but '{table}' has no \
                 declared PRIMARY KEY; create '{table}' with a PRIMARY KEY column and join on it"
            ),
        ));
    };
    if target_join_column.eq_ignore_ascii_case(&key) {
        return Ok(());
    }
    Err(err(
        "0A000",
        format!(
            "MATERIALIZED_SUM ON names '{table}.{target_join_column}', which is not the row key \
             of '{table}'; the row key is '{key}', so write \
             ON {source_collection}.<column> = {table}.{key}"
        ),
    ))
}

/// Refuse a total column of a strict target that cannot hold a DECIMAL result
/// without loss. A schemaless target declares no type for the total.
pub(super) fn validate_total_column_type(
    target: &StoredCollection,
    column: &str,
    declared_type: &str,
) -> Result<(), DdlError> {
    if !target.collection_type.is_strict() {
        return Ok(());
    }
    let column_type = parse_origin_column_def(&format!("{column} {declared_type}"))
        .map_err(|e| err("42601", e.to_string()))?
        .column_type;
    if matches!(column_type, ColumnType::Decimal(_)) {
        return Ok(());
    }
    Err(err(
        "42804",
        format!(
            "MATERIALIZED_SUM column '{}.{column}' is declared {declared_type}, which cannot hold \
             a DECIMAL total without loss; declare it DECIMAL",
            target.name
        ),
    ))
}

/// Refuse a join or `VALUE` column the source does not declare as the binding
/// needs it.
///
/// A strict source declares every column, so both must exist. A schemaless
/// source accepts a name it does not declare, because a row can carry any
/// field. A `VALUE` column with a declared type must be numeric on both.
pub(super) fn validate_source_columns(
    source: &StoredCollection,
    join_column: &str,
    value_expr: &SqlExpr,
) -> Result<(), DdlError> {
    let mut value_columns = Vec::new();
    collect_columns(value_expr, &mut value_columns);
    match &source.collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => {
            strict_source_column(source, schema, join_column)?;
            for column in value_columns {
                let column_type = &strict_source_column(source, schema, column)?.column_type;
                if !is_numeric(column_type) {
                    return Err(non_numeric_value(source, column, &column_type.to_string()));
                }
            }
        }
        CollectionType::Document(DocumentMode::Schemaless) => {
            for column in value_columns {
                let Some((_, declared_type)) =
                    source.fields.iter().find(|(name, _)| name == column)
                else {
                    continue;
                };
                if is_untyped_declared_type(declared_type) {
                    continue;
                }
                if !is_numeric_declared_type(declared_type) {
                    return Err(non_numeric_value(source, column, declared_type));
                }
            }
        }
        // `validate_sum_collection` refuses these engines.
        CollectionType::KeyValue(_) | CollectionType::Columnar(_) => {}
    }
    Ok(())
}

/// The column `column` of a strict source. The name matches exactly: the
/// Data Plane reads the row field by this spelling.
fn strict_source_column<'a>(
    source: &StoredCollection,
    schema: &'a StrictSchema,
    column: &str,
) -> Result<&'a ColumnDef, DdlError> {
    schema
        .columns
        .iter()
        .find(|c| c.name == column)
        .ok_or_else(|| {
            err(
                "42703",
                format!(
                    "MATERIALIZED_SUM column '{column}' does not exist on source '{}'; name a \
                     declared column of it",
                    source.name
                ),
            )
        })
}

fn is_numeric(column_type: &ColumnType) -> bool {
    matches!(
        column_type,
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Decimal(_)
    )
}

/// Whether the declared type text of a schemaless column names a numeric type.
/// The width resolvers read `FLOAT(10)` and `INT(11)`, which `ColumnType`
/// does not parse.
fn is_numeric_declared_type(declared_type: &str) -> bool {
    IntWidth::from_declared_type(declared_type).is_some()
        || FloatWidth::from_declared_type(declared_type).is_some()
        || ColumnType::from_declared_type(declared_type).is_some_and(|t| is_numeric(&t))
}

fn non_numeric_value(source: &StoredCollection, column: &str, declared_type: &str) -> DdlError {
    err(
        "42804",
        format!(
            "MATERIALIZED_SUM VALUE column '{}.{column}' is declared {declared_type}, which is \
             not numeric; sum an integer, float or DECIMAL column",
            source.name
        ),
    )
}

/// Refuse a binding that will make some collection both a materialized-sum
/// source and a materialized-sum target.
///
/// Maintenance of a materialized sum writes the target row through a plain
/// document write that deliberately does not re-enter enforcement — that is
/// what makes the recursion floor structural rather than depth-limited. The
/// consequence is that propagation stops after exactly one hop: in a chain
/// `A -> B -> C`, a write to `A` updates `B` but never reaches `C`, and the
/// sum on `C` silently drifts. A cycle is the same defect closed on itself.
///
/// Every stored binding is an edge `source -> target`. Requiring that no
/// collection carries both an inbound and an outbound edge bounds every path
/// at length one, which rules out chains and cycles of any length alike.
pub(super) fn validate_binding_depth(
    existing: &[MaterializedSumDef],
    target_collection: &str,
    source_collection: &str,
) -> Result<(), DdlError> {
    let chain_error = |downstream: &str, upstream: &str| {
        err(
            "0A000",
            format!(
                "materialized sum from '{source_collection}' into '{target_collection}' would \
                 chain through '{upstream}' -> '{downstream}': a materialized-sum target cannot \
                 also be a source for another materialized sum, because maintenance writes do \
                 not propagate past the first hop"
            ),
        )
    };

    if target_collection.eq_ignore_ascii_case(source_collection) {
        return Err(chain_error(target_collection, source_collection));
    }

    // The new target already feeds another collection: it will become both a
    // sink (of this binding) and a source (of that one).
    if let Some(downstream) = existing
        .iter()
        .find(|m| m.source_collection.eq_ignore_ascii_case(target_collection))
    {
        return Err(chain_error(
            &downstream.target_collection,
            target_collection,
        ));
    }

    // The new source is already fed by another collection: same defect, one
    // hop upstream.
    if let Some(upstream) = existing
        .iter()
        .find(|m| m.target_collection.eq_ignore_ascii_case(source_collection))
    {
        return Err(chain_error(source_collection, &upstream.source_collection));
    }

    Ok(())
}

/// Refuse an array collection, which has no materialized-sum trigger path.
pub(super) fn ensure_not_array(
    state: &SharedState,
    tenant_id: nodedb_types::TenantId,
    database_id: DatabaseId,
    collection: &str,
    role: &str,
) -> Result<(), DdlError> {
    let is_array = {
        let guard = state
            .array_catalog
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .lookup_by_name_in_database(tenant_id, database_id, collection)
            .is_some()
    };
    if is_array {
        return Err(err(
            "0A000",
            format!(
                "collection '{collection}' cannot be a materialized-sum {role}: array \
                 collections do not support materialized-sum triggers"
            ),
        ));
    }
    Ok(())
}

/// Refuse `ADD MATERIALIZED_SUM` when `coll` is not an active document collection
/// (`CRDT`, `vector-primary`, `columnar`, `timeseries`, `spatial`, or `kv`).
pub(super) fn validate_sum_collection(coll: &StoredCollection, role: &str) -> Result<(), DdlError> {
    let unsupported = |reason: &str| {
        err(
            "0A000",
            format!(
                "collection '{}' cannot be a materialized-sum {role}: {reason}",
                coll.name
            ),
        )
    };
    if coll.crdt {
        return Err(unsupported(
            "CRDT collections reconcile writes outside the atomic materialized-sum path",
        ));
    }
    if coll.primary == nodedb_types::PrimaryEngine::Vector || coll.vector_primary.is_some() {
        return Err(unsupported(
            "vector-primary collections do not support materialized-sum triggers",
        ));
    }
    match &coll.collection_type {
        CollectionType::Document(_) => Ok(()),
        CollectionType::Columnar(profile) => Err(unsupported(&format!(
            "{} collections do not support materialized-sum triggers",
            profile.as_str()
        ))),
        CollectionType::KeyValue(_) => Err(unsupported(
            "key-value collections do not support materialized-sum triggers",
        )),
    }
}

#[cfg(test)]
#[path = "materialized_sum_tests.rs"]
mod tests;
