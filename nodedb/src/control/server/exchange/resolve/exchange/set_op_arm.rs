// SPDX-License-Identifier: BUSL-1.1

//! `SetOp` exchange resolution: materialize every branch on the coordinator,
//! merge the rows with the set operation, and lower to a `ProviderScan`.

use nodedb_physical::physical_plan::{PhysicalPlan, SetOpKind};

use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::server::payload_merge::merge_payload_rows;
use crate::control::server::response_shape::redaction::mask_source_collections;
use crate::control::server::set_op_merge::{
    SetMergeMode, dedup_union_payloads, merge_set_op_payloads,
};
use crate::control::server::shared::authorization::gathered_sources;
use crate::control::state::SharedState;

use super::entry::Resolved;
use super::post_process_arm::{ChildRows, materialize_child_rows, provider_scan_of_rows};
use super::set_op_stamp::{BranchStamper, Positions};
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
    let mask_sources: Vec<Vec<(String, String)>> = inputs
        .iter()
        .map(|input| mask_source_collections(input, ctx.database_id))
        .collect();
    let branches = inputs.into_iter().map(|input| async move {
        let mut branch_captures = Vec::new();
        let requirements = gathered_sources(&input, ctx.database_id)?;
        let rows = match materialize_child_rows(state, ctx, &mut branch_captures, input).await? {
            ChildRows::Rows { rows, sources } => (rows, sources),
            ChildRows::Passthrough(resolved) => (
                resolved_rows(resolved, &mut branch_captures).await?,
                requirements,
            ),
        };
        Ok::<_, crate::Error>((rows, branch_captures))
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
        let branch_mask_sources = mask_sources.get(index).map_or(&[][..], Vec::as_slice);
        let positions = output
            .zip(columns.get(index))
            .map(|(output, branch)| Positions {
                branch: branch.as_slice(),
                output,
            });
        payloads.push(stamper.stamp(rows, branch_computed, branch_mask_sources, positions)?);
        sources.extend(branch_sources);
    }

    // Projected rows all carry the output keys, so every branch compares
    // under them.
    let merge_columns = match output {
        Some(output) => vec![output.to_vec(); payloads.len()],
        None => columns.clone(),
    };
    // The merged rows carry the requirements of every branch.
    let merged = merge_set_op_rows(&payloads, op, &merge_columns)?;
    Ok(Resolved::Plan(Box::new(provider_scan_of_rows(
        merged, sources,
    ))))
}

/// The set operation's output keys, when every branch declares positions
/// of one count: the first branch's keys. `None` when a branch declares no
/// positions or the counts differ, so the merge compares as declared and
/// refuses an arity mismatch itself.
fn positional_output(columns: &[Vec<String>], branches: usize) -> Option<&[String]> {
    let first = columns.first()?;
    let positional = columns.len() == branches
        && columns
            .iter()
            .all(|branch| !branch.is_empty() && branch.len() == first.len());
    positional.then_some(first.as_slice())
}

/// The rows of a branch whose body resolved to a ready result rather than
/// a plan: a coordinator gather or a stream. The branch merges like any
/// other, so no branch's rows leave the set operation unmerged or unmasked.
/// The gather's read captures join `captures`.
async fn resolved_rows(
    resolved: Resolved,
    captures: &mut Vec<DistributedReadCapture>,
) -> crate::Result<Vec<u8>> {
    match resolved {
        Resolved::Gathered(response, _watermarks, gathered) => {
            captures.extend(gathered);
            Ok(response.payload.to_vec())
        }
        Resolved::Stream(stream) => {
            let response =
                crate::control::server::exchange::gather::stream_to_response(stream).await?;
            Ok(response.payload.to_vec())
        }
        Resolved::Plan(_) => Err(crate::Error::Internal {
            detail: "a set-operation branch resolved to an undispatched plan".into(),
        }),
    }
}

/// Merge materialized branch payloads with `op`. Each payload is one msgpack
/// array of flat row maps, and `columns[i]` is branch `i`'s output column
/// keys in SELECT-list order. `UNION` dedups, and `INTERSECT [ALL]` and
/// `EXCEPT [ALL]` filter, by positional value identity. `UNION ALL`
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
        SetOpKind::Intersect | SetOpKind::IntersectAll => {
            merge_set_op_payloads(payloads, SetMergeMode::Intersect, columns)
        }
        SetOpKind::Except | SetOpKind::ExceptAll => {
            merge_set_op_payloads(payloads, SetMergeMode::Except, columns)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::merge_set_op_rows;
    use nodedb_physical::physical_plan::SetOpKind;

    fn encode_array(rows: &[serde_json::Value]) -> Vec<u8> {
        nodedb_types::json_to_msgpack(&serde_json::Value::Array(rows.to_vec())).unwrap()
    }

    fn x() -> Vec<Vec<String>> {
        vec![vec!["x".to_string()], vec!["x".to_string()]]
    }

    fn decode(payload: &[u8]) -> String {
        crate::data::executor::response_codec::decode_payload_to_json(payload)
    }

    #[test]
    fn union_all_keeps_every_row_in_branch_order() {
        let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
        let right = encode_array(&[serde_json::json!({"x": 2})]);
        let merged = merge_set_op_rows(&[left, right], SetOpKind::UnionAll, &x()).unwrap();
        assert_eq!(decode(&merged), r#"[{"x":1},{"x":2},{"x":2}]"#);
    }

    #[test]
    fn union_distinct_drops_duplicates() {
        let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
        let right = encode_array(&[serde_json::json!({"x": 2})]);
        let merged = merge_set_op_rows(&[left, right], SetOpKind::UnionDistinct, &x()).unwrap();
        assert_eq!(decode(&merged), r#"[{"x":1},{"x":2}]"#);
    }

    #[test]
    fn intersect_keeps_rows_present_in_every_branch() {
        let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
        let right = encode_array(&[serde_json::json!({"x": 2}), serde_json::json!({"x": 3})]);
        let merged = merge_set_op_rows(&[left, right], SetOpKind::Intersect, &x()).unwrap();
        assert_eq!(decode(&merged), r#"[{"x":2}]"#);
    }

    #[test]
    fn except_drops_rows_present_in_later_branches() {
        let left = encode_array(&[serde_json::json!({"x": 1}), serde_json::json!({"x": 2})]);
        let right = encode_array(&[serde_json::json!({"x": 2})]);
        let merged = merge_set_op_rows(&[left, right], SetOpKind::Except, &x()).unwrap();
        assert_eq!(decode(&merged), r#"[{"x":1}]"#);
    }

    /// A branch payload in no row shape fails the merge in every mode.
    #[test]
    fn a_scalar_branch_fails_every_merge() {
        let left = encode_array(&[serde_json::json!({"x": 1})]);
        for op in [
            SetOpKind::UnionAll,
            SetOpKind::UnionDistinct,
            SetOpKind::Intersect,
            SetOpKind::Except,
        ] {
            assert!(matches!(
                merge_set_op_rows(&[left.clone(), vec![0x2a]], op, &x()),
                Err(crate::Error::Codec { .. })
            ));
        }
    }
}
