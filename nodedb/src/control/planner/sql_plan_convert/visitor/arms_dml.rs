// SPDX-License-Identifier: BUSL-1.1
//! `PlanVisitor` method bodies for DML variants on `ConvertVisitor`.
//! Defined as a macro and invoked once from `adapter.rs` inside the single impl block.

/// Resolve the primary-key name for an INSERT/UPSERT converter call.
///
/// Composite-key collections carry `primary_key == None` because no single
/// column identifies a row; `declared_key_columns_of` identifies that case so
/// only unexpected `None` plans fail.
pub(super) fn resolve_write_primary_key<'a>(
    ctx: &super::super::convert::ConvertContext,
    collection: &str,
    primary_key: Option<&'a str>,
    verb: &str,
) -> crate::Result<&'a str> {
    match primary_key {
        Some(pk) => Ok(pk),
        None => {
            let key = ctx.collection_key(collection);
            if super::super::dml::declared_key_columns_of(ctx, key)?.len() < 2 {
                return Err(crate::Error::PlanError {
                    detail: format!(
                        "{verb} converter reached collection '{collection}' with no resolved \
                         primary key"
                    ),
                });
            }
            Ok(nodedb_types::DEFAULT_IDENTITY_COLUMN)
        }
    }
}

macro_rules! impl_dml_arms_for_convert_visitor {
    () => {
        fn insert(
            &mut self,
            args: nodedb_sql::InsertVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::InsertVisitArgs {
                returning: _,
                collection,
                engine: _engine,
                route,
                rows,
                valid_time,
                if_absent,
                column_schema,
                primary_key,
            } = args;
            let primary_key = super::arms_dml::resolve_write_primary_key(
                self.ctx,
                collection,
                primary_key,
                "insert",
            )?;
            // The columnar ingest reads valid time from the row's own cells.
            // A document row carries it on its op instead.
            let rows = match route {
                nodedb_sql::types::WriteRoute::ColumnarFamily => {
                    nodedb_sql::valid_time::rows_with_valid_time(collection, rows, valid_time)
                        .map_err(|e| {
                            crate::control::planner::plan_error_map::map_plan_error(
                                e,
                                self.tenant_id,
                            )
                        })?
                }
                nodedb_sql::types::WriteRoute::Document => std::borrow::Cow::Borrowed(rows),
            };
            super::super::dml::convert_insert(super::super::dml::ConvertInsertArgs {
                collection,
                route,
                rows: &rows,
                valid_time,
                column_schema,
                if_absent,
                primary_key,
                tenant_id: self.tenant_id,
                ctx: self.ctx,
            })
        }

        fn upsert(
            &mut self,
            args: nodedb_sql::UpsertVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::UpsertVisitArgs {
                returning: _,
                collection,
                engine: _engine,
                route,
                rows,
                valid_time,
                on_conflict_updates,
                on_conflict_valid_time,
                column_schema,
                primary_key,
            } = args;
            let primary_key = super::arms_dml::resolve_write_primary_key(
                self.ctx,
                collection,
                primary_key,
                "upsert",
            )?;
            // The columnar ingest reads valid time from the row and from the
            // conflict assignments, as for `insert`. A document op carries
            // both apart from the row.
            let (rows, on_conflict_updates) = match route {
                nodedb_sql::types::WriteRoute::ColumnarFamily => (
                    nodedb_sql::valid_time::rows_with_valid_time(collection, rows, valid_time)
                        .map_err(|e| {
                            crate::control::planner::plan_error_map::map_plan_error(
                                e,
                                self.tenant_id,
                            )
                        })?,
                    nodedb_sql::valid_time::assignments_with_valid_time(
                        on_conflict_updates,
                        &on_conflict_valid_time,
                    ),
                ),
                nodedb_sql::types::WriteRoute::Document => (
                    std::borrow::Cow::Borrowed(rows),
                    std::borrow::Cow::Borrowed(on_conflict_updates),
                ),
            };
            super::super::dml::convert_upsert(super::super::dml::ConvertUpsertArgs {
                collection,
                route,
                rows: &rows,
                valid_time,
                column_schema,
                on_conflict_updates: &on_conflict_updates,
                on_conflict_valid_time,
                primary_key,
                tenant_id: self.tenant_id,
                ctx: self.ctx,
            })
        }

        fn kv_insert(
            &mut self,
            collection: &str,
            entries: &[(
                nodedb_sql::types_expr::SqlValue,
                Vec<(String, nodedb_sql::types_expr::SqlValue)>,
            )],
            ttl_secs: &[u64],
            intent: nodedb_sql::types::plan::KvInsertIntent,
            on_conflict_updates: &[(String, nodedb_sql::types_expr::SqlExpr)],
            _returning: Option<&nodedb_sql::types::ResolvedReturning>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            super::super::dml::convert_kv_insert(
                collection,
                entries,
                ttl_secs,
                intent,
                on_conflict_updates,
                self.tenant_id,
                self.ctx,
            )
        }

        fn update(
            &mut self,
            args: nodedb_sql::UpdateVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::UpdateVisitArgs {
                collection,
                engine,
                assignments,
                valid_time,
                filters,
                target_keys,
                returning,
            } = args;
            // `convert_update` writes the change back into a columnar update's
            // assignments, and carries it on a document op.
            super::super::dml::convert_update(super::super::dml::UpdateParams {
                collection,
                engine: &engine,
                assignments,
                valid_time,
                filters,
                target_keys,
                returning: returning.is_some(),
                tenant_id: self.tenant_id,
                ctx: self.ctx,
            })
        }

        fn update_from(
            &mut self,
            args: nodedb_sql::UpdateFromVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::UpdateFromVisitArgs {
                collection,
                engine: _engine,
                source,
                source_alias,
                target_join_col,
                source_join_col,
                assignments,
                target_filters,
                returning,
            } = args;
            super::super::dml::convert_update_from(super::super::dml::UpdateFromParams {
                collection,
                source,
                source_alias,
                target_join_col,
                source_join_col,
                assignments,
                target_filters,
                returning: returning.is_some(),
                tenant_id: self.tenant_id,
                ctx: self.ctx,
            })
        }

        fn delete(
            &mut self,
            collection: &str,
            engine: nodedb_sql::types::query::EngineType,
            filters: &[nodedb_sql::types::filter::Filter],
            target_keys: &[nodedb_sql::types_expr::SqlValue],
            _returning: Option<&nodedb_sql::types::ResolvedReturning>,
            limit: Option<usize>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            super::super::dml::convert_delete(
                collection,
                &engine,
                filters,
                target_keys,
                limit,
                self.tenant_id,
                self.ctx,
            )
        }

        fn vector_primary_insert(
            &mut self,
            args: nodedb_sql::VectorPrimaryInsertVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::VectorPrimaryInsertVisitArgs {
                returning: _,
                collection,
                field,
                quantization,
                storage_dtype,
                payload_indexes,
                rows,
                intent,
                on_conflict_updates,
                primary_key,
            } = args;
            let primary_key = primary_key.ok_or_else(|| crate::Error::PlanError {
                detail: format!(
                    "vector-primary insert converter reached collection '{collection}' with no                      resolved primary key"
                ),
            })?;
            super::super::dml::convert_vector_primary_insert(
                super::super::dml::VectorPrimaryInsertArgs {
                    collection,
                    cfg: &super::super::dml::VectorPrimaryCfg {
                        field,
                        quantization,
                        storage_dtype,
                        payload_indexes,
                    },
                    rows,
                    intent,
                    on_conflict_updates,
                    primary_key,
                    tenant_id: self.tenant_id,
                    ctx: self.ctx,
                },
            )
        }

        fn vector_primary_delete(
            &mut self,
            args: nodedb_sql::VectorPrimaryDeleteVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::VectorPrimaryDeleteVisitArgs {
                returning: _,
                collection,
                field,
                filters,
                target_keys,
                // Point keys are already extracted against it by the planner.
                primary_key: _,
            } = args;
            super::super::dml::convert_vector_primary_delete(
                collection,
                field,
                filters,
                target_keys,
                self.tenant_id,
                self.ctx,
            )
        }

        fn vector_primary_truncate(
            &mut self,
            collection: &str,
            field: &str,
            restart_identity: bool,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            Ok(super::super::dml::convert_vector_primary_truncate(
                collection,
                field,
                restart_identity,
                self.tenant_id,
                self.ctx,
            ))
        }

        fn vector_primary_update(
            &mut self,
            args: nodedb_sql::VectorPrimaryUpdateVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::VectorPrimaryUpdateVisitArgs {
                collection,
                field,
                quantization,
                storage_dtype,
                payload_indexes,
                new_vector,
                assignments,
                filters,
                target_keys,
                // Attached by `inject_returning_spec` after plan conversion.
                returning: _,
                // Point keys are already extracted against it by the planner.
                primary_key: _,
            } = args;
            super::super::dml::convert_vector_primary_update(
                super::super::dml::VectorPrimaryUpdateArgs {
                    collection,
                    cfg: &super::super::dml::VectorPrimaryCfg {
                        field,
                        quantization,
                        storage_dtype,
                        payload_indexes,
                    },
                    new_vector,
                    assignments,
                    filters,
                    target_keys,
                    tenant_id: self.tenant_id,
                    ctx: self.ctx,
                },
            )
        }

        fn merge(
            &mut self,
            args: nodedb_sql::MergeVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::MergeVisitArgs {
                target,
                engine: _engine,
                source,
                target_join_col,
                source_join_col,
                source_alias,
                clauses,
                returning,
            } = args;
            super::super::dml::convert_merge(super::super::dml::ConvertMergeArgs {
                target,
                source,
                target_join_col,
                source_join_col,
                source_alias,
                clauses,
                returning: returning.is_some(),
                tenant_id: self.tenant_id,
                ctx: self.ctx,
            })
        }
    };
}

pub(super) use impl_dml_arms_for_convert_visitor;

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{ColumnarOp, TimeseriesOp};
    use nodedb_sql::types::{
        EngineType, SqlExpr, SqlPlan, SqlValue, TimeseriesIngestPlan, ValidInterval,
        ValidIntervalAssign,
    };
    use nodedb_types::Value;

    use crate::bridge::envelope::PhysicalPlan;
    use crate::control::planner::sql_plan_convert::{
        ConvertContext, PlanningPurpose, convert, convert_bound, test_support,
    };
    use crate::types::{DatabaseId, TenantId};

    const TENANT: TenantId = TenantId::new(0);

    fn ctx() -> ConvertContext {
        ConvertContext {
            purpose: PlanningPurpose::Execute,
            retention_registry: None,
            array_catalog: None,
            credentials: None,
            surrogate_assigner: test_support::test_assigner(),
            bitemporal_retention_registry: None,
            max_vector_dim: 0,
            force_shuffle_join: false,
            shuffle_num_parts: 0,
            force_shuffle_agg: false,
            shuffle_agg_num_parts: 0,
            broadcast_threshold_bytes: 8 * 1024 * 1024,
            shuffle_agg_threshold: 10_000,
            prefetched: Default::default(),
            reads_txn_snapshot: false,
            database_id: DatabaseId::DEFAULT,
            tenant_id: TENANT,
        }
    }

    /// A columnar UPDATE that sets one bound writes only that bound back as
    /// an assignment the columnar update reads.
    #[test]
    fn a_columnar_update_writes_its_valid_time_bound_back() {
        let plan = SqlPlan::Update {
            collection: "m".into(),
            engine: EngineType::Columnar,
            assignments: vec![("v".into(), SqlExpr::Literal(SqlValue::Int(1)))],
            valid_time: ValidIntervalAssign {
                from_ms: Some(10),
                until_ms: None,
            },
            filters: Vec::new(),
            target_keys: Vec::new(),
            returning: None,
            volatile_defaults: false,
            selection_query: None,
        };
        let tasks = convert(&[plan], TENANT, &ctx()).expect("converts");
        match &tasks[0].plan {
            PhysicalPlan::Columnar(ColumnarOp::Update { updates, .. }) => {
                let names: Vec<&str> = updates.iter().map(|(name, _)| name.as_str()).collect();
                assert_eq!(names, ["v", "_ts_valid_from"]);
            }
            other => panic!("expected a columnar update, got {other:?}"),
        }
    }

    /// Each ingested row gets its own interval back as row cells, and a row
    /// without one gets none.
    #[tokio::test]
    async fn a_timeseries_ingest_writes_each_row_interval_back() {
        let plan = SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
            returning: None,
            collection: "metrics".into(),
            rows: vec![
                vec![("v".into(), SqlValue::Int(1))],
                vec![("v".into(), SqlValue::Int(2))],
            ],
            valid_time: vec![
                Some(ValidInterval {
                    from_ms: 10,
                    until_ms: Some(20),
                }),
                None,
            ],
            volatile_defaults: false,
        });
        let mut ctx = ctx();
        let tasks = convert_bound(&[plan], TENANT, &mut ctx)
            .await
            .expect("converts");
        let PhysicalPlan::Timeseries(TimeseriesOp::Ingest { payload, .. }) = &tasks[0].plan else {
            panic!("expected a timeseries ingest, got {:?}", tasks[0].plan);
        };
        let Ok(Value::Array(rows)) = nodedb_types::value_from_msgpack(payload) else {
            panic!("the payload is a msgpack array of rows");
        };
        let cell = |row: &Value, name: &str| match row {
            Value::Object(map) => map.get(name).cloned(),
            other => panic!("expected a row object, got {other:?}"),
        };
        assert_eq!(cell(&rows[0], "_ts_valid_from"), Some(Value::Integer(10)));
        assert_eq!(cell(&rows[0], "_ts_valid_until"), Some(Value::Integer(20)));
        assert_eq!(cell(&rows[1], "_ts_valid_from"), None);
        assert_eq!(cell(&rows[1], "_ts_valid_until"), None);
    }
}
