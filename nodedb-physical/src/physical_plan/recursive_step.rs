// SPDX-License-Identifier: Apache-2.0

//! The per-row work of a recursive scan's two arms.

/// What the arms of a [`QueryOp::RecursiveScan`](super::QueryOp::RecursiveScan)
/// evaluate over each row.
///
/// Each step joins one collection row to one row of the previous step. The
/// joined row is keyed `alias.column`. The default returns every collection
/// row as stored.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct RecursiveStep {
    /// The recursive arm's name for the collection.
    pub collection_alias: String,
    /// The recursive arm's name for the previous step's rows.
    pub working_alias: String,
    /// Predicates over the joined row, as msgpack `Vec<ScanFilter>`. Empty
    /// admits every joined row.
    pub filters: Vec<u8>,
    /// The anchor arm's output columns over the collection row, as msgpack
    /// `Vec<ComputedColumn>`. Empty keeps the row as stored.
    pub base_columns: Vec<u8>,
    /// The recursive arm's output columns over the joined row, as msgpack
    /// `Vec<ComputedColumn>`. Empty keeps the collection row as stored.
    pub step_columns: Vec<u8>,
}
