// SPDX-License-Identifier: BUSL-1.1

//! `ALTER COLLECTION accounts ADD COLUMN balance DECIMAL DEFAULT 0 AS MATERIALIZED_SUM ...`
//! — ADD COLUMN variant that binds a computed balance to another collection's
//! per-row contribution. Atomically maintained on INSERT into the source side.
//!
//! The value-expression validation, duplicate binding guard,
//! `materialized_sums` push, `PutCollection` propose, `schema_version` bump,
//! and audit all live here, as does the `ALTER COLLECTION` command tag.
//!
//! The statement declares a real column as well as a binding, and both halves
//! are applied. Declaring only the binding leaves a strict target with no
//! `balance` field, and every maintenance write into it is a full document
//! write that the Binary Tuple encoder rejects on a field the schema does not
//! carry — the balance will never land, and neither will the source row that
//! caused it. Column and binding are mutated into one `StoredCollection` and
//! committed in one batch by `materialized_sum_commit`, so no committed state
//! ever holds a binding whose column does not exist.

use nodedb_types::columnar::StrictSchema;
use nodedb_types::{CollectionType, DatabaseId};

use crate::bridge::expr_eval::SqlExpr;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::types::MaterializedSumDef;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::collection::helpers::parse_origin_column_def;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::state::SharedState;

use super::materialized_sum_validate::{
    ensure_not_array, validate_binding_depth, validate_join_target, validate_source_columns,
    validate_sum_collection, validate_target, validate_total_column_type,
};
use super::support::{err, load_active_collection, status};

/// The fully parsed `ADD COLUMN ... MATERIALIZED_SUM ...` statement.
pub(super) struct MaterializedSumRequest<'a> {
    /// Collection whose column holds the running total.
    pub target_collection: &'a str,
    /// Column that holds the running total.
    pub target_column: &'a str,
    /// Declared type of that column, as written.
    pub target_column_type: &'a str,
    /// Collection whose rows contribute to the total.
    pub source_collection: &'a str,
    /// Column on the source side that names the target row.
    pub join_column: &'a str,
    /// Column the `ON` clause names on the target side: its row key.
    pub target_join_column: &'a str,
    /// Source column whose value each row contributes.
    pub value_expr: &'a str,
}

pub(super) async fn add_materialized_sum(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    req: &MaterializedSumRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    // Materialized-sum wiring re-registers both target and source collections
    // directly on the Data Plane without transaction rollback compensation.
    if crate::control::server::shared::session::ddl_buffer::is_active() {
        return Err(DdlError::from_error(&crate::Error::NotInTransactionBlock {
            statement: "ALTER COLLECTION ... ADD MATERIALIZED_SUM".into(),
        }));
    }
    let tenant_id = identity.tenant_id.as_u64();
    let MaterializedSumRequest {
        target_collection,
        target_column,
        target_column_type,
        source_collection,
        join_column,
        target_join_column,
        value_expr,
    } = *req;

    let expr = parse_value_expression(value_expr)?;

    let def = MaterializedSumDef {
        target_collection: target_collection.to_string(),
        target_column: target_column.to_string(),
        source_collection: source_collection.to_string(),
        join_column: join_column.to_string(),
        value_expr: expr,
    };

    ensure_not_array(
        state,
        identity.tenant_id,
        database_id,
        target_collection,
        "target",
    )?;
    let target = load_active_collection(state, database_id, tenant_id, target_collection)?;
    validate_target(&target, target_column)?;

    authorize_and_validate_sum_source(
        state,
        identity,
        database_id,
        tenant_id,
        source_collection,
        join_column,
        &def.value_expr,
    )
    .await?;

    // The Data Plane learns the column and the source's fold in the batch's
    // post-apply, before this returns.
    super::materialized_sum_commit::commit_binding(
        state,
        identity.tenant_id,
        database_id,
        &def,
        target_column_type,
        target_join_column,
    )
    .await?;

    state.schema_version.bump();

    state.audit_record(
        AuditEvent::ConfigChange,
        Some(identity.tenant_id),
        &identity.username,
        &format!("ADD MATERIALIZED_SUM {target_column} on {target_collection}"),
    );

    Ok(status("ALTER COLLECTION"))
}

/// The target and source rows that bind `def`, each built from the committed
/// catalog as it stands now. The source row is unchanged: it is in the batch
/// so its descriptor drains with the target's.
///
/// Runs under the DDL preparation lock, so a concurrent `ALTER` of the target
/// is part of the row this returns.
pub(super) fn bound_collections(
    state: &SharedState,
    tenant_id: u64,
    database_id: DatabaseId,
    def: &MaterializedSumDef,
    target_column_type: &str,
    target_join_column: &str,
) -> Result<[StoredCollection; 2], DdlError> {
    let mut target = load_active_collection(state, database_id, tenant_id, &def.target_collection)?;
    validate_target(&target, &def.target_column)?;
    validate_join_target(&target, &def.source_collection, target_join_column)?;
    validate_total_column_type(&target, &def.target_column, target_column_type)?;
    let existing: Vec<MaterializedSumDef> = state
        .credentials
        .catalog()
        .load_collections_for_tenant(database_id, tenant_id)
        .map_err(|e| DdlError::from_error(&e))?
        .into_iter()
        .flat_map(|c| c.materialized_sums)
        .collect();
    validate_binding_depth(&existing, &def.target_collection, &def.source_collection)?;
    let source = load_active_collection(state, database_id, tenant_id, &def.source_collection)?;
    validate_sum_collection(&source, "source")?;
    validate_source_columns(&source, &def.join_column, &def.value_expr)?;
    declare_target_column(&mut target, &def.target_column, target_column_type)?;
    target.materialized_sums.push(def.clone());
    Ok([target, source])
}

/// Record the declared total column on the target collection, in place.
///
/// A strict target appends the column to its `StrictSchema` and bumps the
/// schema version so rows written before this statement keep reading back at
/// their own version. A schemaless target records a declared `DECIMAL` type
/// in `coll.fields` so its balance column keeps the declared precision and
/// scale on disk.
fn declare_target_column(
    coll: &mut StoredCollection,
    column: &str,
    declared_type: &str,
) -> Result<(), DdlError> {
    if !coll.collection_type.is_strict() {
        if matches!(
            nodedb_types::columnar::ColumnType::from_declared_type(declared_type),
            Some(nodedb_types::columnar::ColumnType::Decimal(_))
        ) {
            super::strict_schema::add_field(coll, column, declared_type);
        }
        return Ok(());
    }

    let config_json = coll.timeseries_config.as_deref().ok_or_else(|| {
        DdlError::internal(format!(
            "strict collection '{}' has no stored schema",
            coll.name
        ))
    })?;
    let mut schema: StrictSchema = sonic_rs::from_str(config_json)
        .map_err(|e| DdlError::internal(format!("strict schema decode: {e}")))?;

    if schema.columns.iter().any(|c| c.name == column) {
        return Err(err(
            "42P07",
            format!("column '{column}' already exists on '{}'", coll.name),
        ));
    }

    let mut col = parse_origin_column_def(&format!("{column} {declared_type}"))
        .map_err(|e| err("42601", e.to_string()))?;
    let new_version = schema.version.saturating_add(1);
    col.added_at_version = new_version;
    schema.columns.push(col);
    schema.version = new_version;

    coll.collection_type = CollectionType::strict(schema.clone());
    coll.timeseries_config = Some(
        sonic_rs::to_string(&schema)
            .map_err(|e| DdlError::internal(format!("strict schema encode: {e}")))?,
    );
    super::strict_schema::add_field(coll, column, declared_type);
    Ok(())
}

/// Convert a pre-validated value expression string into [`SqlExpr`].
fn parse_value_expression(value_expr: &str) -> Result<SqlExpr, DdlError> {
    if value_expr.chars().all(|c| c.is_alphanumeric() || c == '_') {
        Ok(SqlExpr::Column(value_expr.to_string()))
    } else {
        Err(err(
            "0A000",
            format!(
                "complex VALUE expressions not yet supported; use a pre-computed column. Got: '{value_expr}'"
            ),
        ))
    }
}

/// Authorize and validate the source collection of an `ADD MATERIALIZED_SUM`
/// binding before altering the target collection.
///
/// Enforces:
/// 1. Caller holds `Permission::Read` on `source_collection`.
/// 2. `source_collection` is an active document collection (not missing/dropped,
///    array, KV, columnar/timeseries/spatial, CRDT, or vector-primary).
/// 3. Neither `join_column` nor any column in `value_expr` carries a redaction
///    rule for any role (`42501`).
/// 4. No read RLS policy restricts the caller on `source_collection` (`0A000`).
/// 5. No permission tree governs `source_collection` for non-superusers (`0A000`).
async fn authorize_and_validate_sum_source(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    tenant_id: u64,
    source_collection: &str,
    join_column: &str,
    value_expr: &SqlExpr,
) -> Result<(), DdlError> {
    let read_gate =
        crate::control::server::shared::ddl::neutral::refuse_gate::RefusingReadGate::for_request(
            state,
            identity,
            database_id,
        )?;
    read_gate.collection_gate().authorize(source_collection)?;

    ensure_not_array(
        state,
        identity.tenant_id,
        database_id,
        source_collection,
        "source",
    )?;

    let source = load_active_collection(state, database_id, tenant_id, source_collection)?;
    validate_sum_collection(&source, "source")?;

    let qualified_source = nodedb_types::QualifiedCollection::new(database_id, source_collection);
    crate::control::planner::redaction_refusal::refuse_redacted_materialized_sum(
        &state.redaction,
        tenant_id,
        qualified_source.as_str(),
        join_column,
        value_expr,
    )
    .map_err(|error| DdlError::from_error(&error))?;

    read_gate
        .collection_gate()
        .refuse_if_read_policy(qualified_source.as_str(), "a materialized sum")?;

    if !read_gate.auth().is_superuser() && source.permission_tree_def.is_some() {
        return Err(err(
            "0A000",
            format!(
                "permission tree on '{source_collection}' is not supported with a materialized \
                 sum: it cannot be filtered by the caller's resource subtree"
            ),
        ));
    }
    read_gate
        .refuse_if_permission_tree(source_collection, "a materialized sum")
        .await?;

    Ok(())
}

#[cfg(test)]
mod declare_target_tests {
    use super::*;
    use crate::control::server::shared::ddl::neutral::collection::declared_columns;
    use nodedb_types::columnar::{ColumnType, DecimalTypmod};

    #[test]
    fn schemaless_target_records_declared_decimal_scale() {
        let mut coll = StoredCollection::new(1, "la", "owner");
        declare_target_column(&mut coll, "balance", "DECIMAL(12,2)")
            .expect("declare schemaless balance");
        assert!(
            coll.fields
                .iter()
                .any(|(name, ty)| name == "balance" && ty == "DECIMAL(12,2)")
        );
        let declared = declared_columns(&coll);
        let balance = declared
            .iter()
            .find(|c| c.name == "balance")
            .expect("balance in declared_columns");
        assert_eq!(
            balance.column_type,
            ColumnType::Decimal(Some(DecimalTypmod::new(12, 2).expect("typmod")))
        );
    }
}
