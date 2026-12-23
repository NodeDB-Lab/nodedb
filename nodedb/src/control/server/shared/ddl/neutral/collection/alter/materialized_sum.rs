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

/// Refuse a target that cannot hold the running total `column`.
fn validate_target(target: &StoredCollection, column: &str) -> Result<(), DdlError> {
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
) -> Result<[StoredCollection; 2], DdlError> {
    let mut target = load_active_collection(state, database_id, tenant_id, &def.target_collection)?;
    validate_target(&target, &def.target_column)?;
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
    declare_target_column(&mut target, &def.target_column, target_column_type)?;
    target.materialized_sums.push(def.clone());
    Ok([target, source])
}

/// Append the declared total column to a strict target's schema, in place.
///
/// A schemaless target carries no column list to append to, and its writes
/// accept any field, so it needs no declaration. A strict target does: its
/// encoder rejects fields the schema does not carry, and the maintenance write
/// is an ordinary document write through that encoder.
///
/// Mirrors `ALTER ... ADD COLUMN`'s multi-version add — `added_at_version`
/// stamp plus `schema.version` bump — so rows written before this statement
/// keep reading back at their own version, and records the *declared* type
/// alongside the resolved one so the column reports the same width on the wire
/// as an identical column declared at CREATE time.
fn declare_target_column(
    coll: &mut StoredCollection,
    column: &str,
    declared_type: &str,
) -> Result<(), DdlError> {
    if !coll.collection_type.is_strict() {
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
    coll.timeseries_config = sonic_rs::to_string(&schema).ok();
    super::strict_schema::add_field(coll, column, declared_type);
    Ok(())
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
fn validate_binding_depth(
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

fn ensure_not_array(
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
fn validate_sum_collection(coll: &StoredCollection, role: &str) -> Result<(), DdlError> {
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
