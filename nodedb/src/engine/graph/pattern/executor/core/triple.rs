// SPDX-License-Identifier: BUSL-1.1

//! Single-triple `(src)-[edge]->(dst)` evaluation: fixed-hop and
//! variable-length expansion, read-your-own-writes overlay dispatch, and
//! cross-shard frontier recording.

use nodedb_types::Value;

use crate::engine::graph::csr::{CsrIndex, GraphOverlayDelta};
use crate::engine::graph::edge_store::Direction;
use crate::engine::graph::pattern::ast::PatternTriple;
use crate::engine::graph::pattern::executor::edge_props::CrossedEdge;
use crate::engine::graph::pattern::executor::expansion;
use crate::engine::graph::pattern::executor::overlay_expand;
use crate::engine::graph::pattern::executor::row::{
    bind_edge_id, record_trail_edge, trail_contains_edge,
};
use crate::engine::graph::pattern::executor::types::{
    BindingRow, ExecutionState, UnresolvedExpansion, VarLenResume,
};
use crate::engine::graph::pattern::executor::varlen_named::{self, NameOrId};

use super::binding::{
    bind_edge_identity, bind_node, bind_unnamed_parts, bind_unnamed_source, binding_compatible,
    resolve_binding,
};

/// Execute a single triple `(src)-[edge]->(dst)` against a binding row.
///
/// `triple_idx` is the 0-based position of this triple within its chain;
/// it is recorded in any `UnresolvedExpansion` emitted.
pub(in crate::engine::graph::pattern::executor) fn execute_triple(
    triple: &PatternTriple,
    triple_idx: usize,
    csr: &CsrIndex,
    input_row: &BindingRow,
    state: &mut ExecutionState,
    frontier_bitmap: Option<&nodedb_types::SurrogateBitmap>,
    overlay: Option<&GraphOverlayDelta>,
) -> Result<Vec<BindingRow>, crate::Error> {
    if let Some(ov) = overlay
        && !ov.is_empty()
        && !triple.edge.is_variable_length()
    {
        return overlay_expand::expand_triple_overlay(
            triple,
            triple_idx,
            csr,
            input_row,
            state,
            frontier_bitmap,
            ov,
        );
    }

    let direction = triple.edge.direction.to_csr_direction();
    let label_filter = triple.edge.edge_type.as_deref();
    let src_nodes = resolve_binding(&triple.src, csr, input_row, frontier_bitmap);

    if src_nodes.is_empty() {
        return Ok(Vec::new());
    }

    let mut results = Vec::new();

    if triple.edge.is_variable_length() {
        let want_path = triple.edge.name.is_some();
        let pattern = expansion::VarLenPattern {
            label_filter,
            direction,
            min_hops: triple.edge.min_hops,
            max_hops: triple.edge.max_hops,
            want_path,
            collection_filter: state.collection_filter,
        };
        for &src_id in &src_nodes {
            let expansion = expansion::expand_variable_length(
                csr,
                src_id,
                &pattern,
                state.varlen_caps,
                overlay,
            );
            if let Some(cursor) = expansion.cursor {
                let mut source_row = input_row.clone();
                bind_node(&mut source_row, &triple.src, csr, src_id);
                bind_unnamed_source(
                    &mut source_row,
                    triple,
                    triple_idx,
                    csr.node_name_raw(src_id),
                );
                state.record_truncation(VarLenResume {
                    triple_idx,
                    source_row,
                    frontier: cursor.frontier,
                    depth: cursor.depth,
                });
            }

            if !expansion.boundary.is_empty() && state.is_remote_node.is_some() {
                let mut source_row = input_row.clone();
                bind_node(&mut source_row, &triple.src, csr, src_id);
                bind_unnamed_source(
                    &mut source_row,
                    triple,
                    triple_idx,
                    csr.node_name_raw(src_id),
                );
                varlen_named::record_boundary_resumes(
                    state,
                    triple_idx,
                    &source_row,
                    &expansion.boundary,
                );
            }

            for (dst_id, path) in expansion.results {
                if !binding_compatible(&triple.dst, csr, input_row, dst_id) {
                    continue;
                }
                let mut row = input_row.clone();
                bind_node(&mut row, &triple.src, csr, src_id);
                bind_node(&mut row, &triple.dst, csr, dst_id);
                bind_unnamed_parts(
                    &mut row,
                    triple,
                    triple_idx,
                    csr.node_name_raw(src_id),
                    csr.node_name_raw(dst_id),
                    None,
                    None,
                );
                if let Some(ref edge_name) = triple.edge.name {
                    row.insert(edge_name.clone(), Value::String(path));
                }
                results.push(row);
            }

            for (bound, path) in expansion.named_results {
                match bound {
                    NameOrId::Id(dst_id) => {
                        if !binding_compatible(&triple.dst, csr, input_row, dst_id) {
                            continue;
                        }
                        let mut row = input_row.clone();
                        bind_node(&mut row, &triple.src, csr, src_id);
                        bind_node(&mut row, &triple.dst, csr, dst_id);
                        bind_unnamed_parts(
                            &mut row,
                            triple,
                            triple_idx,
                            csr.node_name_raw(src_id),
                            csr.node_name_raw(dst_id),
                            None,
                            None,
                        );
                        if let Some(ref edge_name) = triple.edge.name {
                            row.insert(edge_name.clone(), Value::String(path));
                        }
                        results.push(row);
                    }
                    NameOrId::Name(dst_name) => {
                        if !overlay_expand::dst_compatible(&triple.dst, csr, input_row, &dst_name) {
                            continue;
                        }
                        let mut row = input_row.clone();
                        bind_node(&mut row, &triple.src, csr, src_id);
                        overlay_expand::bind_name(&mut row, &triple.dst, &dst_name);
                        bind_unnamed_parts(
                            &mut row,
                            triple,
                            triple_idx,
                            csr.node_name_raw(src_id),
                            &dst_name,
                            None,
                            None,
                        );
                        if let Some(ref edge_name) = triple.edge.name {
                            row.insert(edge_name.clone(), Value::String(path));
                        }
                        results.push(row);
                    }
                }
            }
        }
    } else {
        let source_is_bound = triple
            .src
            .name
            .as_deref()
            .is_some_and(|n| input_row.contains_key(n));

        for &src_id in &src_nodes {
            let raw_degree = match direction {
                Direction::Out => csr.out_degree_raw(src_id),
                Direction::In => csr.in_degree_raw(src_id),
                Direction::Both => csr.out_degree_raw(src_id) + csr.in_degree_raw(src_id),
            };
            if raw_degree == 0 {
                if source_is_bound && let Some(pred) = state.is_remote_node {
                    let node_name = csr.node_name_raw(src_id).to_string();
                    if pred(&node_name) {
                        let binding_var =
                            triple.src.name.clone().unwrap_or_else(|| node_name.clone());
                        state.frontier.push(UnresolvedExpansion {
                            binding_var,
                            node_name,
                            triple_idx,
                            partial_row: input_row.clone(),
                        });
                    }
                }
                continue;
            }

            let neighbors = expansion::collect_oriented_neighbors(
                csr,
                src_id,
                label_filter,
                direction,
                state.collection_filter,
            );
            for neighbor in neighbors {
                let (lid, dst_id) = (neighbor.label, neighbor.other);
                let src_name = csr.node_name_raw(src_id);
                let dst_name = csr.node_name_raw(dst_id);
                let label_name = csr.label_name(lid);
                let edge_id = csr.edge_id_name(neighbor.edge_id);
                let (src, dst) = if neighbor.outgoing {
                    (src_name, dst_name)
                } else {
                    (dst_name, src_name)
                };
                let collection = csr.collection_name(neighbor.collection);
                let coll_key = collection.unwrap_or("");
                if state.track_trail
                    && trail_contains_edge(input_row, coll_key, src, label_name, dst, edge_id)
                {
                    continue;
                }
                if !binding_compatible(&triple.dst, csr, input_row, dst_id) {
                    continue;
                }
                let mut row = input_row.clone();
                bind_node(&mut row, &triple.src, csr, src_id);
                bind_node(&mut row, &triple.dst, csr, dst_id);
                bind_unnamed_parts(
                    &mut row,
                    triple,
                    triple_idx,
                    src_name,
                    dst_name,
                    Some(label_name),
                    Some(edge_id),
                );
                bind_edge_identity(
                    &mut row,
                    triple,
                    triple_idx,
                    neighbor.outgoing,
                    collection,
                    state.collection_filter == expansion::CollectionFilter::Unscoped,
                );
                if let Some(ref edge_name) = triple.edge.name {
                    row.insert(
                        edge_name.clone(),
                        Value::String(format!("{src_name}|{label_name}|{dst_name}")),
                    );
                    bind_edge_id(&mut row, edge_name, edge_id);
                    let crossed = CrossedEdge {
                        collection,
                        src,
                        label: label_name,
                        dst,
                        edge_id,
                    };
                    state.capture_edge(&mut row, edge_name, crossed)?;
                }
                if state.track_trail {
                    record_trail_edge(&mut row, coll_key, src, label_name, dst, edge_id);
                }
                results.push(row);
            }
        }
    }

    Ok(results)
}

#[cfg(test)]
pub(in crate::engine::graph::pattern::executor) use super::triple_tests as tests;
