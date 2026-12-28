// SPDX-License-Identifier: BUSL-1.1

//! Pre-execution resolution of the row selection of an `UPDATE` or `DELETE`:
//! a `WHERE` subquery, or the `LIMIT` of a `DELETE`.

use std::collections::HashSet;
use std::sync::Arc;

use nodedb_physical::physical_task::PhysicalTask;
use nodedb_sql::planner::cte::inline_cte;
use nodedb_sql::types::{
    CtePlan, DmlSelectionQuery, EngineType, Filter, FilterExpr, PlanCacheEligibility, SqlPlan,
    SqlValue, VectorPrimaryDeletePlan, VectorPrimaryUpdatePlan,
};
use nodedb_types::{DatabaseId, TenantId, Value};

use super::QueryContext;
use super::dml_selection_targets::{
    canonical_tuple_bytes, materialize_selection_targets, nodedb_value_to_sql_value,
};
use crate::control::planner::context::security::PlanSecurityContext;
use crate::control::planner::descriptor_set::DescriptorVersionSet;
use crate::control::planner::plan_error_map::map_plan_error;
use crate::control::planner::sql_plan_convert::PlanningPurpose;
use crate::control::planner::sql_plan_convert::output_schema::build_output_schema;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::Permission;
use crate::control::server::response_shape::compose::{ShapeOutcome, shape_response_materialized};
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::types::describe_plan;
use crate::control::server::shared::authorization::{authorize_collection, authorize_task_set};
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::source_read::{SourceReadContext, run_source_plan};
use crate::control::state::SharedState;

struct SelectionSlot<'a> {
    collection: &'a str,
    filters: &'a mut Vec<Filter>,
    target_keys: &'a mut Vec<SqlValue>,
    selection_query: &'a mut Option<DmlSelectionQuery>,
    /// The `LIMIT` of a `DELETE`. The selection applies it, so the write that
    /// names the selected keys carries none.
    limit: Option<&'a mut Option<usize>>,
    supports_point_keys: bool,
}

impl SelectionSlot<'_> {
    /// Take the selection to run, and the limit it applies.
    fn take_selection(&mut self) -> Option<DmlSelectionQuery> {
        let selection = self.selection_query.take()?;
        if let Some(limit) = self.limit.as_deref_mut() {
            *limit = None;
        }
        Some(selection)
    }
}

impl QueryContext {
    /// Resolve any `selection_query` attached to `plans` during `Execute`
    /// planning, executing the selection read once under full authorization,
    /// RLS, redaction, and snapshot isolation, then materializing matched
    /// primary-key filters onto each target write plan.
    ///
    /// Returns `true` when at least one selection subquery was resolved.
    pub(super) async fn resolve_dml_selections(
        &self,
        plans: &mut [SqlPlan],
        sec: &PlanSecurityContext<'_>,
        database_id: DatabaseId,
        tenant_id: TenantId,
        version_set: &mut DescriptorVersionSet,
    ) -> crate::Result<bool> {
        if !plans.iter().any(SqlPlan::has_unresolved_dml_selection) {
            return Ok(false);
        }
        let state = self
            .cut_state
            .as_ref()
            .and_then(|weak| weak.upgrade())
            .ok_or_else(|| crate::Error::Internal {
                detail: "no live node state to execute DML selection subquery".into(),
            })?;
        let emitter = ArcAuditEmitter(Arc::clone(&state.audit));

        for plan in plans.iter_mut() {
            if !plan.has_unresolved_dml_selection() {
                continue;
            }
            inline_cte_wrapper_if_needed(plan);
            let Some(mut slot) = extract_selection_slot(plan) else {
                continue;
            };
            let Some(selection) = slot.take_selection() else {
                continue;
            };
            // Refuse unauthorized targets before touching any subquery source.
            authorize_collection(
                sec.identity,
                database_id,
                slot.collection,
                Permission::Write,
                sec.permissions,
                sec.roles,
                &emitter,
            )?;

            let key_columns = selection.key_columns.clone();
            let residual_filters = selection.residual_filters.clone();
            let (is_crdt, is_shadowed_clone) =
                collection_write_flags(&state, database_id, tenant_id, slot.collection)?;
            let matched = self
                .execute_dml_selection_query(
                    &state,
                    &emitter,
                    selection,
                    sec,
                    database_id,
                    tenant_id,
                    version_set,
                )
                .await?;
            materialize_selection_targets(
                slot.filters,
                slot.target_keys,
                &key_columns,
                matched,
                slot.supports_point_keys && (is_crdt || is_shadowed_clone),
            )?;
            // Recheck subquery-free conjuncts atomically at write time.
            slot.filters.extend(residual_filters);
        }
        Ok(true)
    }

    /// Extract and convert selection subqueries for `Metadata` planning
    /// (`EXPLAIN`, `Parse`/`Describe`) without executing them, clearing
    /// `selection_query` on each write plan so policy and explain passes inspect
    /// both the read subquery and the target write plan.
    pub(super) async fn extract_metadata_dml_selections(
        &self,
        plans: &mut [SqlPlan],
        database_id: DatabaseId,
        tenant_id: TenantId,
    ) -> crate::Result<Vec<PhysicalTask>> {
        let mut selection_plans = Vec::new();
        for plan in plans.iter_mut() {
            if !plan.has_unresolved_dml_selection() {
                continue;
            }
            inline_cte_wrapper_if_needed(plan);
            let Some(mut slot) = extract_selection_slot(plan) else {
                continue;
            };
            if let Some(sel) = slot.take_selection() {
                if let Some(first_key) = sel.key_columns.first() {
                    // Keep CRDT write conversion valid during metadata planning.
                    *slot.filters = vec![Filter {
                        expr: FilterExpr::InList {
                            field: first_key.clone(),
                            values: Vec::new(),
                        },
                    }];
                }
                selection_plans.push(*sel.query);
            }
        }
        if selection_plans.is_empty() {
            return Ok(Vec::new());
        }
        self.convert_prefetched(
            &selection_plans,
            PlanningPurpose::Metadata,
            database_id,
            tenant_id,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_dml_selection_query(
        &self,
        state: &Arc<SharedState>,
        emitter: &ArcAuditEmitter,
        selection: DmlSelectionQuery,
        sec: &PlanSecurityContext<'_>,
        database_id: DatabaseId,
        tenant_id: TenantId,
        version_set: &mut DescriptorVersionSet,
    ) -> crate::Result<Vec<Vec<SqlValue>>> {
        let DmlSelectionQuery {
            query,
            key_columns,
            residual_filters: _,
        } = selection;
        let sel_plan = *query;
        let schema_catalog = crate::control::planner::catalog_adapter::OriginCatalog::new(
            Arc::clone(&self.catalog_inputs.credentials),
            self.catalog_inputs.array_catalog.clone(),
            tenant_id.as_u64(),
            database_id,
            self.catalog_inputs.retention_policy_registry.clone(),
        )
        .describing();
        let sel_output_schema = build_output_schema(
            std::slice::from_ref(&sel_plan),
            &schema_catalog,
            database_id,
            None,
        )
        .map_err(|error| map_plan_error(error, tenant_id))?;

        let mut sel_tasks = self
            .convert_prefetched(
                &[sel_plan],
                PlanningPurpose::Execute,
                database_id,
                tenant_id,
            )
            .await?;
        self.apply_task_policy(&mut sel_tasks, sec, tenant_id, version_set)
            .await?;
        let _preauthorized = authorize_task_set(
            sec.identity,
            &sel_tasks,
            sec.permissions,
            sec.roles,
            emitter,
        )?;
        self.pin_statement_cut(
            &mut sel_tasks,
            PlanningPurpose::Execute,
            PlanCacheEligibility::DataDependent,
        )
        .await?;

        let _lease_scope = state.acquire_plan_lease_scope(version_set).await?;
        let read_ctx = SourceReadContext {
            state,
            identity: sec.identity,
            tenant_id,
            database_id,
            txn_id: self.txn_id(),
        };

        let mut rows_out = Vec::new();
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        for task in sel_tasks {
            let phys_plan = task.plan.clone();
            let plan_kind = describe_plan(&phys_plan);
            let redaction = QueryRedaction::for_plan(tenant_id, database_id, sec.auth, &phys_plan);
            let response = run_source_plan(&read_ctx, task.plan).await?;
            let found = response.status != crate::bridge::envelope::Status::NotFound;
            let payload = if found {
                payload_or_typed_error(response)?
            } else {
                Vec::new()
            };
            let shaped = shape_response_materialized(MaterializedShapeRequest {
                payload: &payload,
                found,
                plan: &phys_plan,
                plan_kind,
                projection: Some(&sel_output_schema),
                state,
                database_id,
                tenant_id,
                redaction: Some(redaction.ctx(sec.redaction_store)),
                sequences: None,
            })
            .await?;
            let ShapeOutcome::Rows(shaped) = shaped else {
                return Err(crate::Error::Internal {
                    detail: "DML selection query returned non-row outcome".into(),
                });
            };
            let cell_keys = shaped.cell_keys();
            if cell_keys.len() < key_columns.len() {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "DML selection query produced {} columns, expected {}",
                        cell_keys.len(),
                        key_columns.len()
                    ),
                });
            }
            for row in shaped.rows {
                let mut tuple = Vec::with_capacity(key_columns.len());
                let mut has_null = false;
                for cell_key in &cell_keys[..key_columns.len()] {
                    let value = row.get(cell_key).unwrap_or(&Value::Null);
                    let sql_val = nodedb_value_to_sql_value(value)?;
                    if matches!(sql_val, SqlValue::Null) {
                        has_null = true;
                        break;
                    }
                    tuple.push(sql_val);
                }
                if has_null {
                    continue;
                }
                let canonical = canonical_tuple_bytes(&tuple)?;
                if seen.insert(canonical) {
                    rows_out.push(tuple);
                }
            }
        }
        Ok(rows_out)
    }
}

fn inline_cte_wrapper_if_needed(plan: &mut SqlPlan) {
    if let SqlPlan::Cte(CtePlan { definitions, outer }) = plan
        && outer.has_unresolved_dml_selection()
    {
        let mut resolved = (**outer).clone();
        for (name, body) in definitions.iter().rev() {
            resolved = inline_cte(&resolved, name, body);
        }
        *plan = resolved;
    }
}

fn extract_selection_slot(plan: &mut SqlPlan) -> Option<SelectionSlot<'_>> {
    match plan {
        SqlPlan::Update {
            collection,
            engine,
            filters,
            target_keys,
            selection_query,
            ..
        } => Some(SelectionSlot {
            collection,
            filters,
            target_keys,
            selection_query,
            limit: None,
            supports_point_keys: takes_point_keys(engine),
        }),
        SqlPlan::Delete {
            collection,
            engine,
            filters,
            target_keys,
            selection_query,
            limit,
            ..
        } => Some(SelectionSlot {
            collection,
            filters,
            target_keys,
            selection_query,
            limit: Some(limit),
            supports_point_keys: takes_point_keys(engine),
        }),
        SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
            collection,
            filters,
            target_keys,
            selection_query,
            ..
        })
        | SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan {
            collection,
            filters,
            target_keys,
            selection_query,
            ..
        }) => Some(SelectionSlot {
            collection,
            filters,
            target_keys,
            selection_query,
            limit: None,
            supports_point_keys: false,
        }),
        _ => None,
    }
}

fn takes_point_keys(engine: &EngineType) -> bool {
    matches!(
        engine,
        EngineType::DocumentSchemaless | EngineType::DocumentStrict
    )
}

fn collection_write_flags(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
) -> crate::Result<(bool, bool)> {
    let Some(info) =
        state
            .credentials
            .catalog()
            .get_collection(database_id, tenant_id.as_u64(), collection)?
    else {
        return Ok((false, false));
    };
    let is_shadowed_clone = info.cloned_from.is_some()
        && !matches!(info.clone_status, nodedb_types::CloneStatus::Materialized);
    Ok((info.crdt, is_shadowed_clone))
}
