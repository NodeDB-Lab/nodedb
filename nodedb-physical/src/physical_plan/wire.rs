// SPDX-License-Identifier: Apache-2.0

//! Wire-format encode/decode helpers for PhysicalPlan.
//!
//! MessagePack encoding via zerompk. Used by the cluster layer to ship
//! physical plans over the wire as part of `ExecuteRequest` RPC.

use super::{PhysicalPlan, QueryOp};

/// Errors produced by the wire encode/decode helpers. Self-contained so this
/// module can move into the shared `nodedb-physical` crate without dragging
/// Origin's `Error` type along.
#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("{0}")]
    InvalidPlan(&'static str),
    #[error("plan codec: {0}")]
    Codec(String),
}

/// Encode a `PhysicalPlan` to MessagePack bytes.
///
/// Returns an error for plans that are node-local by construction and must
/// never be shipped over the QUIC wire:
/// - `ClusterArray` variants (handled on the Control Plane); and
/// - `QueryOp::ShuffleJoinConsume` and `QueryOp::ShuffleAggregateConsume`
///   (carry node-local staged-file paths; built locally by the part-owner's
///   consume hook and dispatched only to that same node's Data Plane).
///
/// `QueryOp::PartialAggregateState` is wire-SHIPPABLE — it carries a collection
/// name plus an optional `input` sub-plan (a wire-shippable `ProviderScan`) and
/// is dispatched to a remote producer's Data Plane — so it is intentionally NOT
/// rejected here.
/// Return an error when `plan` (or any nested sub-plan) carries node-local
/// variants or local spill paths that must never be shipped over the wire.
fn check_wire_shippable(plan: &PhysicalPlan, sequencer: bool) -> Result<(), WireError> {
    if matches!(plan, PhysicalPlan::ClusterArray(_)) {
        return Err(WireError::InvalidPlan(if sequencer {
            "ClusterArray plans must not be shipped via the sequencer"
        } else {
            "ClusterArray plans must not be sent over the wire"
        }));
    }
    let PhysicalPlan::Query(op) = plan else {
        return Ok(());
    };
    match op {
        QueryOp::ShuffleJoinConsume { .. } => Err(WireError::InvalidPlan(if sequencer {
            "ShuffleJoinConsume plans carry node-local paths and must not be shipped via the sequencer"
        } else {
            "ShuffleJoinConsume plans carry node-local paths and must not be sent over the wire"
        })),
        QueryOp::ShuffleAggregateConsume { .. } => Err(WireError::InvalidPlan(if sequencer {
            "ShuffleAggregateConsume plans carry node-local paths and must not be shipped via the sequencer"
        } else {
            "ShuffleAggregateConsume plans carry node-local paths and must not be sent over the wire"
        })),
        QueryOp::ProviderScan {
            spill_path: Some(_),
            ..
        } => Err(WireError::InvalidPlan(
            "ProviderScan plans with node-local spill_path must not be sent over the wire",
        )),
        QueryOp::UnbudgetedScan(inner) => check_wire_shippable(inner, sequencer),
        QueryOp::Exchange(exchange) => check_wire_shippable(&exchange.child, sequencer),
        QueryOp::PostProcess { input, .. } => check_wire_shippable(input, sequencer),
        QueryOp::SetOp { inputs, .. } => {
            for input in inputs {
                check_wire_shippable(input, sequencer)?;
            }
            Ok(())
        }
        QueryOp::Aggregate { input, .. }
        | QueryOp::PartialAggregateState { input, .. }
        | QueryOp::RecursiveScan { input, .. } => {
            if let Some(child) = input {
                check_wire_shippable(child, sequencer)?;
            }
            Ok(())
        }
        QueryOp::HashJoin {
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            ..
        } => {
            for child in [left_input, right_input, left_bitmap, right_bitmap]
                .into_iter()
                .flatten()
            {
                check_wire_shippable(child, sequencer)?;
            }
            Ok(())
        }
        QueryOp::NestedLoopJoin {
            left_input,
            right_input,
            ..
        }
        | QueryOp::SortMergeJoin {
            left_input,
            right_input,
            ..
        } => {
            for child in [left_input, right_input].into_iter().flatten() {
                check_wire_shippable(child, sequencer)?;
            }
            Ok(())
        }
        QueryOp::LateralTopK {
            outer_plan,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            on_subqueries,
            ..
        } => {
            check_wire_shippable(outer_plan, sequencer)?;
            for on in on_subqueries {
                check_wire_shippable(&on.plan, sequencer)?;
            }
            Ok(())
        }
        QueryOp::ProviderScan { .. }
        | QueryOp::PartialAggregate { .. }
        | QueryOp::FacetCounts { .. }
        | QueryOp::RecursiveValue { .. } => Ok(()),
    }
}

pub fn encode(plan: &PhysicalPlan) -> Result<Vec<u8>, WireError> {
    check_wire_shippable(plan, false)?;
    zerompk::to_msgpack_vec(plan).map_err(|e| WireError::Codec(format!("encode: {e}")))
}

/// Decode a `PhysicalPlan` from MessagePack bytes.
pub fn decode(bytes: &[u8]) -> Result<PhysicalPlan, WireError> {
    zerompk::from_msgpack(bytes).map_err(|e| WireError::Codec(format!("decode: {e}")))
}

/// Encode a `Vec<PhysicalPlan>` to MessagePack bytes.
///
/// Used by the Calvin scheduler when building `TxClass::plans` bytes for a
/// cross-shard transaction that will be shipped through the sequencer.
pub fn encode_batch(plans: &Vec<PhysicalPlan>) -> Result<Vec<u8>, WireError> {
    for plan in plans {
        check_wire_shippable(plan, true)?;
    }
    zerompk::to_msgpack_vec(plans).map_err(|e| WireError::Codec(format!("batch encode: {e}")))
}

/// Decode a `Vec<PhysicalPlan>` from MessagePack bytes.
///
/// Used by the Calvin scheduler to decode the opaque `TxClass::plans` blob
/// into executable plans for dispatch via `MetaOp::CalvinExecute`.
pub fn decode_batch(bytes: &[u8]) -> Result<Vec<PhysicalPlan>, WireError> {
    zerompk::from_msgpack(bytes).map_err(|e| WireError::Codec(format!("batch decode: {e}")))
}

#[cfg(test)]
mod tests {
    use nodedb_types::{DatabaseId, QualifiedCollection};

    use super::*;
    use crate::physical_plan::JoinProjection;

    #[test]
    fn hash_join_tail_semantics_roundtrip() {
        let plan = PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "left"),
            right_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "right"),
            left_alias: Some("l".into()),
            right_alias: Some("r".into()),
            on: vec![("id".into(), "id".into())],
            join_type: "left".into(),
            limit: 10,
            projection: vec![JoinProjection {
                source: "l.id".into(),
                output: "id".into(),
            }],
            computed_projection: vec![1, 2],
            join_filters: vec![3, 4],
            post_filters: vec![5, 6],
            left_input: None,
            right_input: None,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
            left_rows: Default::default(),
            right_rows: Default::default(),
            left_bitmap: None,
            right_bitmap: None,
        });

        let encoded = encode(&plan).expect("hash join encodes");
        let decoded = decode(&encoded).expect("hash join decodes");
        assert_eq!(decoded, plan);
    }

    #[test]
    fn provider_scan_with_spill_path_is_rejected_on_wire() {
        let spilled = PhysicalPlan::Query(QueryOp::ProviderScan {
            provider: None,
            rows: Vec::new(),
            sources: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            system_time: nodedb_types::SystemTimeScope::Current,
            spill_path: Some("/tmp/coord-1.frames".into()),
        });
        assert!(matches!(encode(&spilled), Err(WireError::InvalidPlan(_))));

        let wrapped = PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "left"),
            right_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "right"),
            left_alias: None,
            right_alias: None,
            on: vec![("id".into(), "id".into())],
            join_type: "inner".into(),
            limit: 10,
            projection: Vec::new(),
            computed_projection: Vec::new(),
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: None,
            right_input: Some(Box::new(spilled)),
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
            left_rows: Default::default(),
            right_rows: Default::default(),
            left_bitmap: None,
            right_bitmap: None,
        });
        assert!(matches!(encode(&wrapped), Err(WireError::InvalidPlan(_))));
        assert!(matches!(
            encode_batch(&vec![wrapped]),
            Err(WireError::InvalidPlan(_))
        ));
    }
}
