// SPDX-License-Identifier: BUSL-1.1

//! `SetOp` exchange resolution: materialize every branch on the coordinator,
//! merge the rows with the set operation, and lower to a `ProviderScan`.

use nodedb_physical::physical_plan::{PhysicalPlan, SetOpKind};

use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::server::payload_merge::merge_payload_rows;
use crate::control::server::response_shape::schema::CpComputedColumn;
use crate::control::server::response_shape::stamp::stamp_rows;
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::server::set_op_merge::{
    SetMergeMode, dedup_union_payloads, merge_set_op_payloads,
};
use crate::control::state::SharedState;

use super::entry::Resolved;
use super::post_process_arm::{ChildRows, materialize_child_rows, provider_scan_of_rows};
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
/// to a root `Gathered` / `Stream` result is returned as-is, the way the
/// post-processor returns it.
///
/// Each branch's Control-Plane computed columns evaluate over that branch's
/// rows before the merge, so a branch's rows carry its own values and a
/// `UNION` compares them. A sequence accessor draws from the node registry.
///
/// The merged rows are embedded as a `ProviderScan{provider: None}` with an
/// empty relational tail and every branch's requirements as its sources; the
/// enclosing post-processor or input-sourced aggregate supplies its own tail
/// over these rows.
pub(super) async fn resolve_set_op(
    state: &SharedState,
    ctx: ReadScope,
    captures: &mut Vec<DistributedReadCapture>,
    set: SetOpInputs,
) -> crate::Result<Resolved> {
    let SetOpInputs {
        inputs,
        op,
        columns,
        computed,
    } = set;
    let branches = inputs.into_iter().map(|input| async move {
        let mut branch_captures = Vec::new();
        let rows = materialize_child_rows(state, ctx, &mut branch_captures, input).await?;
        Ok::<_, crate::Error>((rows, branch_captures))
    });
    let materialized = futures::future::try_join_all(branches).await?;

    let sequences = crate::control::sequence::SessionSequenceAccess::for_session(
        state,
        None,
        ctx.database_id,
        ctx.tenant_id,
    );
    let crs = crate::control::crs_context::crs_context_for(state);
    let mut payloads = Vec::with_capacity(materialized.len());
    let mut sources = Vec::new();
    for (index, (rows, branch_captures)) in materialized.into_iter().enumerate() {
        captures.extend(branch_captures);
        match rows {
            ChildRows::Rows {
                rows,
                sources: branch_sources,
            } => {
                let branch_computed = computed.get(index).map_or(&[][..], Vec::as_slice);
                payloads.push(stamp_branch_rows(rows, branch_computed, &sequences, &crs)?);
                sources.extend(branch_sources);
            }
            ChildRows::Passthrough(resolved) => return Ok(resolved),
        }
    }

    // The merged rows carry the requirements of every branch.
    let merged = merge_set_op_rows(&payloads, op, &columns)?;
    Ok(Resolved::Plan(Box::new(provider_scan_of_rows(
        merged, sources,
    ))))
}

/// `rows`, one branch's msgpack row array, with each of `computed_bytes`'
/// columns evaluated per row and written under its alias. A column reads
/// the columns stamped before it, as the response shaper evaluates them.
fn stamp_branch_rows(
    rows: Vec<u8>,
    computed_bytes: &[u8],
    sequences: &dyn crate::control::sequence::SequenceAccess,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    if computed_bytes.is_empty() {
        return Ok(rows);
    }
    let columns: Vec<crate::bridge::expr_eval::ComputedColumn> =
        zerompk::from_msgpack(computed_bytes).map_err(|e| crate::Error::Internal {
            detail: format!("malformed set-operation computed columns: {e}"),
        })?;
    let columns: Vec<CpComputedColumn> = columns
        .into_iter()
        .map(|column| CpComputedColumn {
            alias: column.alias,
            expr: column.expr,
        })
        .collect();
    let mut shaped = Vec::new();
    for row in crate::control::server::payload_merge::payload_rows(&rows)? {
        let value =
            nodedb_types::object_msgpack::decode_object(&row).map_err(|e| crate::Error::Codec {
                detail: format!("set-operation branch row: {e}"),
            })?;
        let nodedb_types::Value::Object(fields) = value else {
            return Err(crate::Error::Codec {
                detail: "set-operation branch row is not an object".into(),
            });
        };
        shaped.push(fields.into_iter().collect::<ShapedRow>());
    }
    stamp_rows(&mut shaped, &columns, sequences, crs)?;
    let encoded = shaped
        .into_iter()
        .map(|row| {
            zerompk::to_msgpack_vec(&nodedb_types::Value::Object(row.into_iter().collect()))
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("set-operation branch row: {e}"),
                })
        })
        .collect::<crate::Result<Vec<_>>>()?;
    Ok(crate::data::executor::response_codec::encode_binary_rows(
        &encoded,
    ))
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
