// SPDX-License-Identifier: BUSL-1.1

//! `SetOp` exchange resolution: materialize every branch on the coordinator,
//! merge the rows with the set operation, and lower to a `ProviderScan`.

use nodedb_physical::physical_plan::{GatheredSource, PhysicalPlan, SetOpKind};

use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::server::payload_merge::merge_payload_rows;
use crate::control::server::set_op_merge::{
    SetMergeMode, dedup_union_payloads, merge_set_op_payloads,
};
use crate::control::state::SharedState;

use super::entry::Resolved;
use super::post_process_arm::{ChildRows, materialize_child_rows, provider_scan_of_rows};
use super::set_op_stamp::{BranchSources, BranchStamper, Positions};
use crate::control::server::exchange::read_scope::ReadScope;

/// The fields of one `QueryOp::SetOp` node.
pub(super) struct SetOpInputs {
    pub inputs: Vec<PhysicalPlan>,
    pub op: SetOpKind,
    /// Each input's output column keys in SELECT-list order.
    pub columns: Vec<Vec<String>>,
    /// Each input's Control-Plane computed columns, msgpack-encoded.
    pub computed: Vec<Vec<u8>>,
}

/// Resolve a `QueryOp::SetOp` node.
///
/// Every branch is an independent body, so all of them materialize
/// concurrently, each into its own read-capture list. The captures are then
/// appended to `captures` in branch order, so the in-transaction read-set
/// sees every branch's base collection exactly once. A branch that resolves
/// to a root `Gathered` / `Stream` result merges its rows like any other.
///
/// Each branch's rows are masked and its Control-Plane computed columns
/// evaluate before the merge, in branch order, so a branch's rows carry its
/// own values and a `UNION` compares them. A branch follows the plain SELECT
/// order: the requester's redaction masks the stored cells, then the
/// computed columns read them, with sequence accessors against the
/// requester's session `currval` map. No later stage masks these rows again.
///
/// The merged rows are embedded as a `ProviderScan{provider: None}` with an
/// empty relational tail and every branch's requirements as its sources; the
/// enclosing post-processor or input-sourced aggregate supplies its own tail
/// over these rows.
pub(super) async fn resolve_set_op(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    set: SetOpInputs,
) -> crate::Result<Resolved> {
    let SetOpInputs {
        inputs,
        op,
        columns,
        computed,
    } = set;
    // Each branch is masked by its own sources, as a plain SELECT of it is.
    // A nested set operation masks its own rows, so it adds no source here.
    let mask_sources: Vec<BranchSources> = inputs
        .iter()
        .map(|input| BranchSources::of(input, ctx.database_id))
        .collect::<crate::Result<_>>()?;
    let unmasked = BranchSources::default();
    let branches = inputs.into_iter().map(|input| async move {
        let mut branch_captures = Vec::new();
        let ChildRows { rows, sources } =
            materialize_child_rows(state, ctx, &mut branch_captures, input).await?;
        Ok::<_, crate::Error>(((rows, sources), branch_captures))
    });
    let materialized = futures::future::try_join_all(branches).await?;

    // Positional branches project onto the first branch's keys, which the
    // statement's output schema announces. A schemaless `*` branch declares
    // no positions, so every branch then keeps its own keys.
    let output = positional_output(&columns, materialized.len());
    let stamper = BranchStamper::new(state, ctx);
    let mut payloads = Vec::with_capacity(materialized.len());
    let mut sources = Vec::new();
    for (index, ((rows, branch_sources), branch_captures)) in materialized.into_iter().enumerate() {
        captures.extend(branch_captures);
        let branch_computed = computed.get(index).map_or(&[][..], Vec::as_slice);
        let branch_mask_sources = mask_sources.get(index).unwrap_or(&unmasked);
        let positions = output
            .zip(columns.get(index))
            .map(|(output, branch)| Positions {
                branch: branch.as_slice(),
                output,
            });
        payloads.push(stamper.stamp(rows, branch_computed, branch_mask_sources, positions)?);
        // The branch's renamed cells are masked. A record of them would mask
        // the merged rows again.
        sources.extend(
            branch_sources
                .into_iter()
                .filter(|source| !matches!(source, GatheredSource::Renamed(_))),
        );
    }

    // Projected rows all carry the output keys, so every branch compares
    // under them.
    let merge_columns = match output {
        Some(output) => vec![output.to_vec(); payloads.len()],
        None => columns.clone(),
    };
    // The merged rows carry the requirements of every branch.
    let merged = merge_set_op_rows(&payloads, op, &merge_columns)?;
    Ok(Resolved::Plan(
        Box::new(provider_scan_of_rows(merged, sources)),
        Vec::new(),
    ))
}

/// Positional branches project onto the first branch's keys, or `None`
/// when counts differ.
fn positional_output(columns: &[Vec<String>], branches: usize) -> Option<&[String]> {
    let first = columns.first()?;
    let positional = columns.len() == branches
        && columns
            .iter()
            .all(|branch| !branch.is_empty() && branch.len() == first.len());
    positional.then_some(first.as_slice())
}

/// Merge materialized branch payloads with `op`. Each payload is one msgpack
/// array of flat row maps, and `columns[i]` is branch `i`'s output column
/// keys in SELECT-list order. `UNION`, `INTERSECT`, and `EXCEPT` dedup by positional value identity.
/// `INTERSECT ALL` and `EXCEPT ALL` keep multiplicity (minimum and difference of counts). `UNION ALL`
/// concatenates. A payload in no row shape, or branches of different column
/// counts, fail the merge.
fn merge_set_op_rows(
    payloads: &[Vec<u8>],
    op: SetOpKind,
    columns: &[Vec<String>],
) -> crate::Result<Vec<u8>> {
    match op {
        SetOpKind::UnionAll => merge_payload_rows(payloads),
        SetOpKind::UnionDistinct => dedup_union_payloads(payloads, columns),
        SetOpKind::Intersect => merge_set_op_payloads(payloads, SetMergeMode::Intersect, columns),
        SetOpKind::IntersectAll => {
            merge_set_op_payloads(payloads, SetMergeMode::IntersectAll, columns)
        }
        SetOpKind::Except => merge_set_op_payloads(payloads, SetMergeMode::Except, columns),
        SetOpKind::ExceptAll => merge_set_op_payloads(payloads, SetMergeMode::ExceptAll, columns),
    }
}

#[cfg(test)]
#[path = "set_op_arm_tests.rs"]
mod tests;
