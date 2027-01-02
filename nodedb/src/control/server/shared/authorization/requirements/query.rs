use nodedb_physical::physical_plan::GatheredSource;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::gateway::version_set::touched_collections;
use crate::control::security::identity::{Permission, required_permission};

use super::AuthorizationRequirement;
use super::collect::{add_collection_requirement, add_general_requirements, add_read};

pub(super) fn collect_query_requirements<'a>(
    plan: &'a PhysicalPlan,
    pending: &mut Vec<&'a PhysicalPlan>,
    out: &mut Vec<AuthorizationRequirement>,
) -> bool {
    use nodedb_physical::physical_plan::{QueryOp, VectorOp};

    match plan {
        PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            ..
        }) => {
            add_read(left_collection.as_str(), out);
            add_read(right_collection.as_str(), out);
            for nested in [left_input, right_input, left_bitmap, right_bitmap]
                .into_iter()
                .flatten()
            {
                pending.push(nested);
            }
            true
        }
        PhysicalPlan::Query(QueryOp::NestedLoopJoin {
            left_collection,
            right_collection,
            ..
        })
        | PhysicalPlan::Query(QueryOp::SortMergeJoin {
            left_collection,
            right_collection,
            ..
        }) => {
            add_read(left_collection.as_str(), out);
            add_read(right_collection.as_str(), out);
            true
        }
        PhysicalPlan::Query(QueryOp::Aggregate { input, .. })
        | PhysicalPlan::Query(QueryOp::PartialAggregateState { input, .. }) => {
            match input {
                // An input-sourced aggregate reads its input. Its own
                // collection is empty unless it names a provider relation,
                // and an empty name is no relation to authorize.
                Some(nested) => {
                    let permission = required_permission(plan);
                    for collection in touched_collections(plan) {
                        add_collection_requirement(&collection, permission, out);
                    }
                    pending.push(nested);
                }
                None => add_general_requirements(plan, out),
            }
            true
        }
        // Each ON subquery plan reads its own collections, so each is
        // authorized beside the outer side.
        PhysicalPlan::Query(QueryOp::LateralTopK {
            outer_plan,
            inner_collection,
            on_subqueries,
            ..
        })
        | PhysicalPlan::Query(QueryOp::LateralLoop {
            outer_plan,
            inner_collection,
            on_subqueries,
            ..
        }) => {
            add_read(inner_collection.as_str(), out);
            pending.push(outer_plan);
            pending.extend(on_subqueries.iter().map(|on| &*on.plan));
            true
        }
        PhysicalPlan::Query(QueryOp::Exchange(exchange)) => {
            pending.push(&exchange.child);
            true
        }
        PhysicalPlan::Query(QueryOp::UnbudgetedScan(inner)) => {
            pending.push(inner);
            true
        }
        // Recurse into the post-processor's materialized child so the wrapped
        // subquery body's collection is authorized; without this the catch-all
        // returns `false` and the body would go unchecked.
        PhysicalPlan::Query(QueryOp::PostProcess { input, .. }) => {
            pending.push(input);
            true
        }
        // Every set-operation branch is a body whose collections are authorized.
        PhysicalPlan::Query(QueryOp::SetOp { inputs, .. }) => {
            pending.extend(inputs.iter());
            true
        }
        PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: Some(provider),
            ..
        }) => {
            add_read(provider, out);
            true
        }
        // Gathered rows carry the requirements of the child they came from.
        // Constant rows carry none, and the tenant-wide fallback applies.
        PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: None,
            sources,
            ..
        }) => {
            for source in sources {
                match source {
                    GatheredSource::Collection(collection) => add_read(collection, out),
                    GatheredSource::Renamed(_) | GatheredSource::MergedJoin(_) => {}
                    GatheredSource::Tenant => {
                        out.push(AuthorizationRequirement::tenant(Permission::Read))
                    }
                }
            }
            true
        }
        PhysicalPlan::Vector(VectorOp::Search {
            inline_prefilter_plan,
            ..
        }) => {
            add_general_requirements(plan, out);
            if let Some(nested) = inline_prefilter_plan {
                pending.push(nested);
            }
            true
        }
        PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Document(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => false,
    }
}
