// SPDX-License-Identifier: BUSL-1.1

//! Pre-execution resolution of `WHERE` subqueries on `UPDATE` and `DELETE`.

use std::collections::HashSet;
use std::sync::Arc;

use nodedb_physical::physical_task::PhysicalTask;
use nodedb_sql::planner::cte::inline_cte;
use nodedb_sql::types::{
    CompareOp, CtePlan, DmlSelectionQuery, EngineType, Filter, FilterExpr, PlanCacheEligibility,
    SqlPlan, SqlValue, VectorPrimaryDeletePlan, VectorPrimaryUpdatePlan,
};
use nodedb_types::{DatabaseId, TenantId, Value};

use super::QueryContext;
use crate::control::planner::context::security::PlanSecurityContext;
use crate::control::planner::descriptor_set::DescriptorVersionSet;
use crate::control::planner::plan_error_map::map_plan_error;
use crate::control::planner::sql_plan_convert::PlanningPurpose;
use crate::control::planner::sql_plan_convert::output_schema::build_output_schema;
use crate::control::planner::sql_plan_convert::value::sql_value_to_nodedb_value;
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
    supports_point_keys: bool,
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
            let Some(slot) = extract_selection_slot(plan) else {
                continue;
            };
            let Some(selection) = slot.selection_query.take() else {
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
            let Some(slot) = extract_selection_slot(plan) else {
                continue;
            };
            if let Some(sel) = slot.selection_query.take() {
                if slot.filters.is_empty()
                    && let Some(first_key) = sel.key_columns.first()
                {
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
        let DmlSelectionQuery { query, key_columns } = selection;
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
        }
        | SqlPlan::Delete {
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
            supports_point_keys: matches!(
                engine,
                EngineType::DocumentSchemaless | EngineType::DocumentStrict
            ),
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
            supports_point_keys: false,
        }),
        _ => None,
    }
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

fn materialize_selection_targets(
    filters: &mut Vec<Filter>,
    target_keys: &mut Vec<SqlValue>,
    key_columns: &[String],
    matched: Vec<Vec<SqlValue>>,
    set_point_keys: bool,
) -> crate::Result<()> {
    let Some(first_key) = key_columns.first() else {
        return Err(crate::Error::Internal {
            detail: "DML selection query has no key columns".into(),
        });
    };
    if matched.is_empty() {
        *target_keys = Vec::new();
        *filters = vec![Filter {
            expr: FilterExpr::InList {
                field: first_key.clone(),
                values: Vec::new(),
            },
        }];
        return Ok(());
    }
    if key_columns.len() == 1 {
        let values: Vec<SqlValue> = matched
            .into_iter()
            .filter_map(|mut tuple| tuple.pop())
            .collect();
        *target_keys = if set_point_keys {
            values.clone()
        } else {
            Vec::new()
        };
        *filters = vec![Filter {
            expr: FilterExpr::InList {
                field: first_key.clone(),
                values,
            },
        }];
        return Ok(());
    }
    *target_keys = Vec::new();
    let clauses = matched
        .into_iter()
        .map(|tuple| Filter {
            expr: FilterExpr::And(
                key_columns
                    .iter()
                    .zip(tuple)
                    .map(|(col, value)| Filter {
                        expr: FilterExpr::Comparison {
                            field: col.clone(),
                            op: CompareOp::Eq,
                            value,
                        },
                    })
                    .collect(),
            ),
        })
        .collect();
    *filters = vec![Filter {
        expr: FilterExpr::Or(clauses),
    }];
    Ok(())
}

fn canonical_tuple_bytes(tuple: &[SqlValue]) -> crate::Result<Vec<u8>> {
    let normalized: Vec<Value> = tuple
        .iter()
        .map(sql_value_to_nodedb_value)
        .map(normalize_zero_float)
        .collect();
    zerompk::to_msgpack_vec(&normalized).map_err(|error| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("DML selection key canonicalization: {error}"),
    })
}

fn normalize_zero_float(value: Value) -> Value {
    match value {
        Value::Float(0.0) => Value::Float(0.0),
        Value::Array(items) => Value::Array(items.into_iter().map(normalize_zero_float).collect()),
        other => other,
    }
}

pub(crate) fn nodedb_value_to_sql_value(value: &Value) -> crate::Result<SqlValue> {
    match value {
        Value::Null => Ok(SqlValue::Null),
        Value::Bool(b) => Ok(SqlValue::Bool(*b)),
        Value::Integer(i) => Ok(SqlValue::Int(*i)),
        Value::Float(f) => Ok(SqlValue::Float(*f)),
        Value::Decimal(d) => Ok(SqlValue::Decimal(*d)),
        Value::String(s) | Value::Ulid(s) | Value::Regex(s) => Ok(SqlValue::String(s.clone())),
        Value::Bytes(b) => Ok(SqlValue::Bytes(b.clone())),
        Value::Uuid(u) => Ok(SqlValue::Uuid(u.clone())),
        Value::NaiveDateTime(dt) => Ok(SqlValue::Timestamp(*dt)),
        Value::DateTime(dt) => Ok(SqlValue::Timestamptz(*dt)),
        Value::Duration(d) => Ok(SqlValue::Duration(*d)),
        Value::Geometry(g) => Ok(SqlValue::Geometry(g.clone())),
        Value::Array(items) | Value::Set(items) => Ok(SqlValue::Array(
            items
                .iter()
                .map(nodedb_value_to_sql_value)
                .collect::<crate::Result<_>>()?,
        )),
        Value::Object(map) => Ok(SqlValue::Object(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), nodedb_value_to_sql_value(v)?)))
                .collect::<crate::Result<_>>()?,
        )),
        Value::Record { table, id } => Ok(SqlValue::String(format!("{table}:{id}"))),
        Value::Vector(v) => Ok(SqlValue::Array(
            v.iter().map(|f| SqlValue::Float(f64::from(*f))).collect(),
        )),
        other => Err(crate::Error::PlanError {
            detail: format!(
                "unsupported primary-key value returned by DML selection subquery: {other:?}"
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn materialize_empty_single_crdt_and_composite_keys() {
        let mut filters = Vec::new();
        let mut target_keys = vec![SqlValue::String("stale".into())];
        materialize_selection_targets(
            &mut filters,
            &mut target_keys,
            &["id".to_string()],
            Vec::new(),
            true,
        )
        .expect("empty materialize");
        assert!(target_keys.is_empty());
        assert!(matches!(
            filters.as_slice(),
            [Filter { expr: FilterExpr::InList { field, values } }] if field == "id" && values.is_empty()
        ));

        materialize_selection_targets(
            &mut filters,
            &mut target_keys,
            &["id".to_string()],
            vec![vec![SqlValue::String("a".into())]],
            false,
        )
        .expect("non-crdt materialize");
        assert!(target_keys.is_empty());
        assert!(matches!(
            filters.as_slice(),
            [Filter { expr: FilterExpr::InList { field, values } }]
                if field == "id" && values == &[SqlValue::String("a".into())]
        ));

        materialize_selection_targets(
            &mut filters,
            &mut target_keys,
            &["id".to_string()],
            vec![vec![SqlValue::String("a".into())]],
            true,
        )
        .expect("crdt materialize");
        assert_eq!(target_keys, vec![SqlValue::String("a".into())]);

        materialize_selection_targets(
            &mut filters,
            &mut target_keys,
            &["a".to_string(), "b".to_string()],
            vec![
                vec![SqlValue::Int(1), SqlValue::String("x".into())],
                vec![SqlValue::Int(2), SqlValue::String("y".into())],
            ],
            false,
        )
        .expect("composite materialize");
        assert!(target_keys.is_empty());
        assert!(matches!(
            filters.as_slice(),
            [Filter { expr: FilterExpr::Or(clauses) }] if clauses.len() == 2
        ));
    }

    #[test]
    fn canonical_tuple_bytes_normalizes_negative_zero_and_converts_values() {
        let a = canonical_tuple_bytes(&[SqlValue::Float(-0.0)]).expect("bytes");
        let b = canonical_tuple_bytes(&[SqlValue::Float(0.0)]).expect("bytes");
        assert_eq!(a, b);
        assert_eq!(
            nodedb_value_to_sql_value(&Value::Integer(42)).expect("int"),
            SqlValue::Int(42)
        );
        assert_eq!(
            nodedb_value_to_sql_value(&Value::Uuid("00000000-0000-0000-0000-000000000001".into()))
                .expect("uuid"),
            SqlValue::Uuid("00000000-0000-0000-0000-000000000001".into())
        );
    }
}
