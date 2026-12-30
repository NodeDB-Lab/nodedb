// SPDX-License-Identifier: BUSL-1.1

//! Array DDL through the replicated catalog.
//!
//! `CREATE`, `ALTER`, and `DROP ARRAY` each propose one catalog entry through
//! the metadata group, built from committed state under the DDL preparation
//! lease. Every node applies it: the `_system.arrays` row, the in-memory
//! mirror, and the per-core open or drop in post-apply. With no metadata
//! group this node applies the same entry through the same apply path.
//!
//! SQL conversion only validates and emits the DDL task. The front doors hand
//! the authorized task here instead of dispatching it to a core.

use nodedb_physical::physical_plan::{ArrayOp, MetaOp};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::Hlc;

use crate::bridge::envelope::{Payload, PhysicalPlan, Response, Status};
use crate::control::array_catalog::ArrayCatalogEntry;
use crate::control::array_catalog::retention::check_retention_floor;
use crate::control::array_catalog::schema_recode::check_same_content;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::catalog::SystemCatalog;
use crate::control::server::shared::authorization::AuthorizedTask;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, Lsn, RequestId, TenantId};

/// Whether `plan` is array DDL, which runs through [`run_authorized_array_ddl`]
/// and never reaches a core as a task.
pub(crate) fn is_array_ddl(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Array(ArrayOp::OpenArray { .. } | ArrayOp::DropArray { .. })
            | PhysicalPlan::Meta(MetaOp::AlterArray { .. })
    )
}

/// Propose the catalog entry an authorized array DDL task names, and answer
/// with the status the statement reports. The front doors call this with the
/// authorization they hold, so none of them unwraps it.
pub(crate) async fn run_authorized_array_ddl(
    state: &SharedState,
    authorized: AuthorizedTask,
) -> crate::Result<Response> {
    run_trusted_array_ddl(state, authorized.into_physical_task()).await
}

/// [`run_authorized_array_ddl`] for a task whose authority comes from an
/// already admitted operation.
pub(crate) async fn run_trusted_array_ddl(
    state: &SharedState,
    task: PhysicalTask,
) -> crate::Result<Response> {
    let PhysicalTask {
        tenant_id,
        database_id,
        plan,
        ..
    } = task;
    let (statement, key, count) = match &plan {
        PhysicalPlan::Array(ArrayOp::OpenArray { array_id, .. }) => {
            refuse_name_under_redaction(&state.redaction, array_id)?;
            ("CREATE ARRAY", "opened", 1)
        }
        PhysicalPlan::Array(ArrayOp::DropArray { .. }) => ("DROP ARRAY", "dropped", 1),
        PhysicalPlan::Meta(MetaOp::AlterArray {
            audit_retain_ms, ..
        }) => {
            // The acknowledgement reported for ALTER ARRAY: the updated retention
            // in milliseconds, or 0 when cleared.
            let ack = audit_retain_ms
                .flatten()
                .and_then(|ms| usize::try_from(ms).ok())
                .unwrap_or(0);
            ("ALTER ARRAY", "altered", ack)
        }
        _ => {
            return Err(crate::Error::PlanError {
                detail: "array DDL path received a non-DDL plan".into(),
            });
        }
    };
    // No catalog overlay replays uncommitted array DDL, so a transaction
    // cannot read the array it created.
    if crate::control::server::shared::session::ddl_buffer::is_active() {
        return Err(crate::Error::NotInTransactionBlock {
            statement: statement.into(),
        });
    }
    propose_array_entries(state, |catalog| {
        Ok(vec![entry_for(catalog, tenant_id, database_id, &plan)?])
    })
    .await?;
    let payload = crate::data::executor::response_codec::encode_count(key, count)?;
    Ok(Response {
        request_id: RequestId::new(0),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(payload),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    })
}

/// Propose the entries `plan` builds from the committed catalog.
///
/// `plan` reads committed state under the DDL preparation lease, and the
/// apply follows it under the same guard. Two statements never both find an identity absent and both
/// create it. Every core opens or drops the array before this returns.
pub(crate) async fn propose_array_entries(
    state: &SharedState,
    plan: impl FnOnce(&SystemCatalog) -> crate::Result<Vec<CatalogEntry>>,
) -> crate::Result<()> {
    propose_catalog_batch_async(state, plan).await?;
    Ok(())
}

/// The entry `plan` makes of the committed catalog. CREATE requires the
/// identity absent, ALTER and DROP require it present.
fn entry_for(
    catalog: &SystemCatalog,
    tenant_id: TenantId,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
) -> crate::Result<CatalogEntry> {
    let committed = |name: &str| catalog.get_array_in_database(tenant_id, database_id, name);
    match plan {
        PhysicalPlan::Array(ArrayOp::OpenArray {
            array_id,
            schema_msgpack,
            schema_hash,
            prefix_bits,
            audit_retain_ms,
            minimum_audit_retain_ms,
        }) => {
            crate::control::relation_name::check_relation_name("array", &array_id.name)?;
            if committed(&array_id.name)?.is_some() {
                return Err(crate::Error::PlanError {
                    detail: format!("CREATE ARRAY {}: already exists", array_id.name),
                });
            }
            // Arrays share the relation namespace, and bind surrogates in a
            // scope keyed by name. A dropped collection keeps its name until
            // it is purged, so UNDROP never meets an array in its place.
            if catalog
                .get_collection(database_id, tenant_id.as_u64(), &array_id.name)?
                .is_some()
                || catalog
                    .get_continuous_aggregate(
                        database_id.as_u64(),
                        tenant_id.as_u64(),
                        &array_id.name,
                    )?
                    .is_some()
                || catalog
                    .get_streaming_mv(database_id, tenant_id.as_u64(), &array_id.name)?
                    .is_some()
            {
                return Err(crate::Error::PlanError {
                    detail: format!(
                        "CREATE ARRAY {}: a relation with this name already exists",
                        array_id.name
                    ),
                });
            }
            Ok(CatalogEntry::PutArray(Box::new(ArrayCatalogEntry {
                array_id: array_id.clone(),
                name: array_id.name.clone(),
                schema_msgpack: schema_msgpack.clone(),
                schema_hash: *schema_hash,
                created_at_ms: nodedb_types::checked_wall_now_ms().ok_or_else(|| {
                    crate::Error::Internal {
                        detail: format!(
                            "CREATE ARRAY {}: the system clock reads before the Unix epoch; \
                             correct the NTP or RTC config and retry",
                            array_id.name
                        ),
                    }
                })?,
                prefix_bits: *prefix_bits,
                audit_retain_ms: *audit_retain_ms,
                minimum_audit_retain_ms: *minimum_audit_retain_ms,
                // Frozen by the proposer's stamp.
                modification_hlc: Hlc::ZERO,
                incarnation: nodedb_types::Hlc::ZERO,
            })))
        }
        PhysicalPlan::Meta(MetaOp::AlterArray {
            array_id,
            audit_retain_ms,
            minimum_audit_retain_ms,
            schema_msgpack,
        }) => {
            let current = committed(array_id)?.ok_or_else(|| crate::Error::PlanError {
                detail: format!("ALTER ARRAY {array_id}: not found"),
            })?;
            check_retention_floor(
                array_id,
                &current,
                *audit_retain_ms,
                *minimum_audit_retain_ms,
            )?;
            // A georef or attr metadata change keeps every field
            // `schema_hash` covers. Checked
            // against the committed schema, so the kept hash stays true.
            let schema_msgpack = match schema_msgpack {
                Some(altered) => {
                    check_same_content(
                        &format!("ALTER ARRAY {array_id}"),
                        &current.schema_msgpack,
                        altered,
                    )?;
                    altered.clone()
                }
                None => current.schema_msgpack.clone(),
            };
            Ok(CatalogEntry::PutArray(Box::new(ArrayCatalogEntry {
                audit_retain_ms: audit_retain_ms.unwrap_or(current.audit_retain_ms),
                minimum_audit_retain_ms: minimum_audit_retain_ms
                    .unwrap_or(current.minimum_audit_retain_ms),
                schema_msgpack,
                ..current
            })))
        }
        PhysicalPlan::Array(ArrayOp::DropArray { array_id }) => {
            if committed(&array_id.name)?.is_none() {
                return Err(crate::Error::PlanError {
                    detail: format!("DROP ARRAY {}: not found", array_id.name),
                });
            }
            Ok(CatalogEntry::DeleteArray {
                database_id: database_id.as_u64(),
                tenant_id: tenant_id.as_u64(),
                name: array_id.name.clone(),
                // Frozen by the proposer's stamp.
                target_hlc: Hlc::ZERO,
                moved_to: None,
            })
        }
        _ => Err(crate::Error::PlanError {
            detail: "array DDL path received a non-DDL plan".into(),
        }),
    }
}

/// Refuse an array named by a redaction policy.
///
/// Column redaction does not cover array attributes, so the policy DDL
/// refuses an existing array. This is the same rule for the other order: a
/// policy first, then an array of its name, whose reads the policy cannot mask.
fn refuse_name_under_redaction(
    store: &crate::control::security::redaction::RedactionStore,
    array_id: &nodedb_array::types::ArrayId,
) -> crate::Result<()> {
    let qualified = nodedb_types::QualifiedCollection::new(array_id.database_id, &array_id.name);
    if store.has_any_rule_for_collection_any_role(array_id.tenant_id.as_u64(), qualified.as_str()) {
        return Err(crate::Error::FeatureNotSupported {
            detail: format!(
                "CREATE ARRAY {name}: a redaction policy names '{name}', and column redaction \
                 does not cover array attributes; drop the policy or choose another name",
                name = array_id.name
            ),
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "ddl_tests.rs"]
mod tests;
