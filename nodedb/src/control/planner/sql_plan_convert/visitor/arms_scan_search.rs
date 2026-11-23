// SPDX-License-Identifier: BUSL-1.1
//! `PlanVisitor` method bodies for timeseries/vector/text/hybrid/spatial search variants
//! on `ConvertVisitor`. Defined as a macro and invoked once from `adapter.rs`.

macro_rules! impl_scan_search_arms_for_convert_visitor {
    () => {
        fn timeseries_scan(
            &mut self,
            args: nodedb_sql::TimeseriesScanVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::TimeseriesScanVisitArgs {
                collection,
                time_range,
                bucket_interval_ms,
                group_by,
                aggregates,
                filters,
                having,
                projection,
                gap_fill,
                limit,
                sort_keys,
                tiered,
                temporal,
                output,
            } = args;
            super::super::scan::convert_timeseries_scan(
                super::super::scan_params::TimeseriesScanParams {
                    collection,
                    time_range: &time_range,
                    bucket_interval_ms: &bucket_interval_ms,
                    group_by,
                    aggregates,
                    filters,
                    having,
                    projection,
                    gap_fill,
                    limit: &limit,
                    sort_keys,
                    tiered: &tiered,
                    tenant_id: self.tenant_id,
                    ctx: self.ctx,
                    temporal,
                    output,
                },
            )
        }

        fn timeseries_ingest(
            &mut self,
            collection: &str,
            rows: &[Vec<(String, nodedb_sql::types_expr::SqlValue)>],
            valid_time: &[Option<nodedb_sql::types::ValidInterval>],
            _returning: Option<&nodedb_sql::types::ResolvedReturning>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            // The timeseries ingest reads valid time from the row.
            let rows = nodedb_sql::valid_time::rows_with_valid_time(collection, rows, valid_time)
                .map_err(|e| {
                crate::control::planner::plan_error_map::map_plan_error(e, self.tenant_id)
            })?;
            super::super::scan::convert_timeseries_ingest(
                collection,
                &rows,
                self.tenant_id,
                self.ctx,
            )
        }

        fn vector_search(
            &mut self,
            args: nodedb_sql::VectorSearchVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::VectorSearchVisitArgs {
                collection,
                field,
                query_vector,
                top_k,
                ef_search,
                metric,
                filters,
                array_prefilter,
                index_prefilter,
                ann_options,
                skip_payload_fetch,
                payload_filters,
                pk_prefilter,
                temporal,
            } = args;
            let system_time =
                super::super::scan::search_system_time(temporal, collection, "vector search")?;
            super::super::scan::convert_vector_search(
                super::super::scan_params::VectorSearchParams {
                    collection,
                    field,
                    query_vector,
                    top_k: &top_k,
                    ef_search: &ef_search,
                    metric: &metric,
                    filters,
                    array_prefilter,
                    index_prefilter,
                    ann_options,
                    tenant_id: self.tenant_id,
                    ctx: self.ctx,
                    skip_payload_fetch,
                    payload_filters,
                    pk_prefilter,
                    system_time,
                },
            )
        }

        fn sparse_search(
            &mut self,
            collection: &str,
            field: &str,
            query_entries: &[(u32, f32)],
            top_k: usize,
            filters: &[nodedb_sql::types::Filter],
            temporal: &nodedb_sql::TemporalScope,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let system_time =
                super::super::scan::search_system_time(temporal, collection, "sparse search")?;
            super::super::scan::convert_sparse_search(
                super::super::scan_params::SparseSearchParams {
                    collection,
                    field,
                    query_entries,
                    top_k: &top_k,
                    filters,
                    tenant_id: self.tenant_id,
                    database_id: self.ctx.database_id,
                    system_time,
                },
            )
        }

        fn text_search(
            &mut self,
            args: nodedb_sql::TextSearchVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::TextSearchVisitArgs {
                collection,
                shape,
                filters,
                scores,
                temporal,
            } = args;
            let system_time =
                super::super::scan::search_system_time(temporal, collection, "text search")?;
            super::super::scan::convert_text_search(
                super::super::scan_params::TextSearchConvertParams {
                    collection,
                    shape,
                    filters,
                    scores,
                    tenant_id: self.tenant_id,
                    database_id: self.ctx.database_id,
                    system_time,
                },
            )
        }

        fn hybrid_search(
            &mut self,
            args: nodedb_sql::HybridSearchVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::HybridSearchVisitArgs {
                collection,
                vector_field,
                query_vector,
                text_field,
                query_text,
                filters,
                top_k,
                ef_search,
                vector_weight,
                mode,
                fuzzy,
                score_alias,
                temporal,
            } = args;
            let system_time =
                super::super::scan::search_system_time(temporal, collection, "hybrid search")?;
            super::super::scan::convert_hybrid_search(
                super::super::scan_params::HybridSearchParams {
                    collection,
                    vector_field,
                    query_vector,
                    text_field,
                    query_text,
                    filters,
                    top_k: &top_k,
                    ef_search: &ef_search,
                    vector_weight: &vector_weight,
                    mode,
                    fuzzy: &fuzzy,
                    score_alias,
                    tenant_id: self.tenant_id,
                    database_id: self.ctx.database_id,
                    system_time,
                },
            )
        }

        fn hybrid_search_triple(
            &mut self,
            args: nodedb_sql::HybridSearchTripleVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::HybridSearchTripleVisitArgs {
                collection,
                vector_field,
                query_vector,
                text_field,
                query_text,
                filters,
                graph_seed_id,
                graph_depth,
                graph_edge_label,
                top_k,
                ef_search,
                mode,
                fuzzy,
                rrf_k,
                score_alias,
                temporal,
            } = args;
            let system_time =
                super::super::scan::search_system_time(temporal, collection, "hybrid search")?;
            let graph_edge_label_owned: Option<String> = graph_edge_label.map(str::to_owned);
            super::super::scan::convert_hybrid_search_triple(
                super::super::scan_params::HybridSearchTripleParams {
                    collection,
                    vector_field,
                    query_vector,
                    text_field,
                    query_text,
                    filters,
                    graph_seed_id,
                    graph_depth: &graph_depth,
                    graph_edge_label: &graph_edge_label_owned,
                    top_k: &top_k,
                    ef_search: &ef_search,
                    mode,
                    fuzzy: &fuzzy,
                    rrf_k: &rrf_k,
                    score_alias,
                    tenant_id: self.tenant_id,
                    database_id: self.ctx.database_id,
                    system_time,
                },
            )
        }

        fn spatial_scan(
            &mut self,
            args: nodedb_sql::SpatialScanVisitArgs<'_>,
        ) -> crate::Result<Vec<nodedb_physical::physical_task::PhysicalTask>> {
            let nodedb_sql::SpatialScanVisitArgs {
                collection,
                field,
                predicate,
                query_geometry,
                distance_meters,
                attribute_filters,
                limit,
                projection,
                temporal,
            } = args;
            let system_time =
                super::super::scan::search_system_time(temporal, collection, "spatial scan")?;
            super::super::scan::convert_spatial_scan(super::super::scan_params::SpatialScanParams {
                collection,
                field,
                predicate,
                query_geometry,
                distance_meters: &distance_meters,
                attribute_filters,
                limit: &limit,
                projection,
                tenant_id: self.tenant_id,
                database_id: self.ctx.database_id,
                system_time,
            })
        }
    };
}

pub(super) use impl_scan_search_arms_for_convert_visitor;
