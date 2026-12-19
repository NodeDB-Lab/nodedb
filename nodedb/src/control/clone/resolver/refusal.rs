// SPDX-License-Identifier: BUSL-1.1

//! Outcome type and refusal rule for clone read rewriting.
//!
//! A read over a shadowed clone either reads through to the source or refuses.
//! Returning target-only rows is never an option: the target holds post-clone
//! writes alone, so the answer would be silently incomplete.

use nodedb_physical::physical_plan::{
    ArrayOp, ClusterArrayOp, DocumentOp, GatheredSource, GraphOp, KvOp, MetaOp, PhysicalPlan,
    QueryOp, RowSource, VectorOp,
};

use crate::control::security::identity::{Permission, required_permission};
use crate::control::server::shared::plan_util::{extract_collection, plan_engine};

/// Outcome of rewriting one target-side plan into its source-side twin.
///
/// The two "no plan produced" cases never share a value: a plan not reading
/// the cloned collection is [`SourceRewrite::NoSourceTask`]; one that reads
/// it with no rewrite is a typed error, so a new query shape refuses loudly.
#[derive(Debug)]
pub enum SourceRewrite {
    /// Dispatch this plan against the source database.
    Task(Box<PhysicalPlan>),
    /// No source task is needed: writes, DDL, plans over another collection,
    /// and `DocumentOp::PointGet` whose key has no binding in the source (the
    /// row never existed there, so there is nothing to fetch).
    NoSourceTask,
}

impl SourceRewrite {
    /// Dispatch `plan` against the source database.
    pub fn task(plan: PhysicalPlan) -> Self {
        Self::Task(Box::new(plan))
    }
}

/// Typed refusal for a read that names the cloned collection but has no
/// source-side rewrite.
///
/// Answering such a read from the target alone returns rows that are silently
/// incomplete; concatenating an unrewritable shape returns rows that are
/// silently wrong. Both are worse than an error naming the way out.
pub fn refuse_clone_read_shape(plan: &PhysicalPlan, target_coll: &str) -> crate::Error {
    crate::Error::PlanError {
        detail: format!(
            "'{target_coll}' cannot be read through an unmaterialized clone with this query \
             shape ({:?} engine); run ALTER DATABASE <clone> MATERIALIZE first",
            plan_engine(plan)
        ),
    }
}

/// Whether `plan` READS the cloned collection `qualified`.
///
/// Writes are excluded: they execute against the target only and need no
/// source task, so they are not a dropped-source-rows hazard.
pub fn plan_reads_cloned_collection(plan: &PhysicalPlan, qualified: &str) -> bool {
    if required_permission(plan) != Permission::Read {
        return false;
    }
    collect_plan_collections(plan).contains(&qualified)
}

/// Collect every collection name referenced by `plan` across joins,
/// subqueries, set operations, bitmap prefilters, and resolved sources,
/// preserving first-seen order without duplicates.
pub(crate) fn collect_plan_collections(plan: &PhysicalPlan) -> Vec<&str> {
    let mut out = Vec::new();
    collect_into(plan, &mut out);
    out
}

fn push_unique<'a>(out: &mut Vec<&'a str>, name: &'a str) {
    if !name.is_empty() && !out.contains(&name) {
        out.push(name);
    }
}

fn collect_row_source<'a>(source: &'a RowSource, out: &mut Vec<&'a str>) {
    match source {
        RowSource::DocumentPages(page) => push_unique(out, page.collection.as_str()),
        RowSource::Query(query) => collect_into(&query.plan, out),
    }
}

fn collect_query<'a>(op: &'a QueryOp, out: &mut Vec<&'a str>) {
    match op {
        QueryOp::Exchange(exchange) => collect_into(&exchange.child, out),
        QueryOp::PostProcess { input, .. } | QueryOp::UnbudgetedScan(input) => {
            collect_into(input, out);
        }
        QueryOp::SetOp { inputs, .. } => {
            for input in inputs {
                collect_into(input, out);
            }
        }
        QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            ..
        } => {
            push_unique(out, left_collection.as_str());
            push_unique(out, right_collection.as_str());
            for child in [left_input, right_input, left_bitmap, right_bitmap]
                .into_iter()
                .flatten()
            {
                collect_into(child, out);
            }
        }
        QueryOp::NestedLoopJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            ..
        }
        | QueryOp::SortMergeJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            ..
        } => {
            push_unique(out, left_collection.as_str());
            push_unique(out, right_collection.as_str());
            if let Some(child) = left_input {
                collect_into(child, out);
            }
            if let Some(child) = right_input {
                collect_into(child, out);
            }
        }
        QueryOp::Aggregate {
            collection, input, ..
        }
        | QueryOp::PartialAggregateState {
            collection, input, ..
        } => {
            push_unique(out, collection.as_str());
            if let Some(child) = input {
                collect_into(child, out);
            }
        }
        QueryOp::PartialAggregate { collection, .. }
        | QueryOp::FacetCounts { collection, .. }
        | QueryOp::RecursiveScan { collection, .. } => {
            push_unique(out, collection.as_str());
        }
        QueryOp::LateralTopK {
            outer_plan,
            inner_collection,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            inner_collection,
            on_subqueries,
            ..
        } => {
            collect_into(outer_plan, out);
            push_unique(out, inner_collection.as_str());
            for sub in on_subqueries {
                collect_into(&sub.plan, out);
            }
        }
        QueryOp::ProviderScan { sources, .. } => {
            for src in sources {
                if let GatheredSource::Collection(name) = src {
                    push_unique(out, name.as_str());
                }
            }
        }
        QueryOp::ShuffleJoinConsume { .. }
        | QueryOp::ShuffleAggregateConsume { .. }
        | QueryOp::RecursiveValue { .. } => {}
    }
}

fn collect_into<'a>(plan: &'a PhysicalPlan, out: &mut Vec<&'a str>) {
    match plan {
        PhysicalPlan::Query(op) => collect_query(op, out),
        PhysicalPlan::Document(doc_op) => {
            let mut op: &'a DocumentOp = doc_op;
            while let DocumentOp::ResolveWrite(inner) = op {
                op = inner.as_ref();
            }
            match op {
                DocumentOp::InsertSelect {
                    target_collection,
                    source,
                    ..
                }
                | DocumentOp::Merge {
                    target_collection,
                    source,
                    ..
                }
                | DocumentOp::UpdateFromJoin {
                    target_collection,
                    source,
                    ..
                } => {
                    push_unique(out, target_collection.as_str());
                    collect_row_source(source, out);
                }
                DocumentOp::ResolvedWrite { mutations, .. } => {
                    for m in mutations {
                        push_unique(out, m.collection().as_str());
                    }
                }
                _ => {
                    if let Some(c) = extract_collection(plan) {
                        push_unique(out, c);
                    }
                }
            }
        }
        PhysicalPlan::Vector(VectorOp::Search {
            collection,
            inline_prefilter_plan,
            ..
        }) => {
            push_unique(out, collection.as_str());
            if let Some(sub) = inline_prefilter_plan {
                collect_into(sub, out);
            }
        }
        PhysicalPlan::Kv(kv_op) => {
            let mut op: &'a KvOp = kv_op;
            while let KvOp::ResolveWrite(inner) = op {
                op = inner.as_ref();
            }
            match op {
                KvOp::TransferItem {
                    source_collection,
                    dest_collection,
                    ..
                } => {
                    push_unique(out, source_collection.as_str());
                    push_unique(out, dest_collection.as_str());
                }
                KvOp::ResolvedWrite { mutations, .. } => {
                    for m in mutations {
                        push_unique(out, m.collection().as_str());
                    }
                }
                _ => {
                    if let Some(c) = extract_collection(plan) {
                        push_unique(out, c);
                    }
                }
            }
        }
        PhysicalPlan::Graph(
            GraphOp::EdgePutBatch { edges } | GraphOp::EdgeDeleteBatch { edges },
        ) => {
            for edge in edges {
                push_unique(out, edge.collection.as_str());
            }
        }
        PhysicalPlan::Array(ArrayOp::Elementwise { left, right, .. })
        | PhysicalPlan::ClusterArray(ClusterArrayOp::Elementwise { left, right, .. }) => {
            push_unique(out, left.name.as_str());
            push_unique(out, right.name.as_str());
        }
        PhysicalPlan::Meta(MetaOp::StageWrite { plan: inner }) => collect_into(inner, out),
        _ => {
            if let Some(c) = extract_collection(plan) {
                push_unique(out, c);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::{
        DocumentOp, ExchangeMode, ExchangeOp, LateralOnSubquery, LateralOnTest, SetOpKind,
    };
    use nodedb_types::vector_distance::DistanceMetric;
    use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

    fn qc(name: &str) -> QualifiedCollection {
        QualifiedCollection::new(DatabaseId::new(7), name)
    }

    fn doc_scan(name: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Scan {
            collection: qc(name),
            limit: 10,
            offset: 0,
            sort_keys: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        })
    }

    #[test]
    fn collector_finds_right_side_join_and_nested_collections() {
        let hash_join = PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: qc("orders"),
            right_collection: qc("clone_users"),
            left_alias: None,
            right_alias: None,
            on: vec![("user_id".into(), "id".into())],
            join_type: "inner".into(),
            limit: 0,
            projection: Vec::new(),
            computed_projection: Vec::new(),
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: Some(Box::new(doc_scan("orders"))),
            right_input: Some(Box::new(PhysicalPlan::Query(QueryOp::Exchange(
                ExchangeOp {
                    child: Box::new(doc_scan("clone_users")),
                    mode: ExchangeMode::Gather {
                        as_aggregate: false,
                    },
                },
            )))),
            left_bitmap: None,
            right_bitmap: Some(Box::new(doc_scan("bitmap_src"))),
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
        });
        assert_eq!(
            collect_plan_collections(&hash_join),
            vec!["7/orders", "7/clone_users", "7/bitmap_src"]
        );
        assert!(plan_reads_cloned_collection(&hash_join, "7/clone_users"));

        let lateral = PhysicalPlan::Query(QueryOp::LateralTopK {
            outer_plan: Box::new(doc_scan("outer_t")),
            outer_alias: "o".into(),
            inner_collection: qc("inner_t"),
            inner_filters: Vec::new(),
            inner_rls_filters: Vec::new(),
            inner_order_by: Vec::new(),
            inner_limit: 1,
            inner_computed: Vec::new(),
            correlation_keys: Vec::new(),
            lateral_alias: "l".into(),
            projection: Vec::new(),
            join_filters: Vec::new(),
            on_subqueries: vec![LateralOnSubquery {
                plan: Box::new(doc_scan("subq_t")),
                keys: Vec::new(),
                test: LateralOnTest::Semi,
                filters: Vec::new(),
            }],
            left_join: true,
            inner_system_time: SystemTimeScope::Current,
        });
        assert_eq!(
            collect_plan_collections(&lateral),
            vec!["7/outer_t", "7/inner_t", "7/subq_t"]
        );
        assert!(plan_reads_cloned_collection(&lateral, "7/subq_t"));

        let set_op = PhysicalPlan::Query(QueryOp::SetOp {
            inputs: vec![
                doc_scan("left_u"),
                PhysicalPlan::Vector(VectorOp::Search {
                    collection: qc("vecs"),
                    query_vector: vec![1.0],
                    top_k: Some(5),
                    ef_search: 10,
                    metric: Some(DistanceMetric::L2),
                    filter_bitmap: None,
                    field_name: String::new(),
                    rls_filters: Vec::new(),
                    filters: Vec::new(),
                    inline_prefilter_plan: Some(Box::new(doc_scan("vec_clone_filter"))),
                    ann_options: nodedb_types::VectorAnnOptions::default(),
                    skip_payload_fetch: false,
                    payload_filters: Vec::new(),
                    system_time: SystemTimeScope::Current,
                }),
            ],
            op: SetOpKind::UnionAll,
            columns: Vec::new(),
            computed: Vec::new(),
        });
        assert_eq!(
            collect_plan_collections(&set_op),
            vec!["7/left_u", "7/vecs", "7/vec_clone_filter"]
        );
        assert!(plan_reads_cloned_collection(&set_op, "7/vec_clone_filter"));
    }
}
