// SPDX-License-Identifier: BUSL-1.1

//! Self-describing WAL payload for CRDT list-op records
//! (`CrdtOp::ListInsert` / `ListDelete` / `ListMove`).
//!
//! These ops mutate a nested `LoroMovableList` inside a row's `LoroMap`,
//! live in the Data Plane. The Data Plane never appends to the WAL, and the
//! delta cannot be computed in the Control Plane (it has no `LoroDoc`), so
//! this record carries the **intent** — collection, document, list path,
//! operation kind, and position(s) — rather than a Loro delta. Replay
//! re-executes the exact same live handler
//! (`execute_crdt_list_insert` / `_delete` / `_move`) that ran when the
//! write was first accepted, exactly the "log the predicate, re-apply
//! deterministically" contract `ColumnarDmlWalRecord` uses for
//! `ColumnarOp::Update` / `Delete`.
//!
//! Deliberately NOT `RecordType::CrdtDelta`: that record type's replay
//! contract is idempotent, commutative Loro import with no LSN gate. List
//! ops are position-based — re-applying the same insert/delete/move twice
//! does not converge to the same state — so mixing them into `CrdtDelta`'s
//! replay path would violate that documented invariant.
//!
//! Both the writer (`control/server/wal_dispatch/core.rs`) and the reader
//! (`data/executor/wal_replay/crdt_list.rs`) live in this crate and use this
//! single enum, encoded/decoded with `zerompk`, so there is exactly one
//! unambiguous decode path.
//!
//! Each variant carries exactly the fields its operation needs — no
//! `Option<_>` position fields that a truncated/corrupt record could
//! decode with `None` and have replay silently fall back to position `0`.
//! A record missing `index` (say) simply fails to decode at all, instead
//! of replaying as "insert/delete at position 0" and silently diverging
//! replica state from what was actually written.
//!
//! Each variant carries the parent document's bound `surrogate`. The writer
//! refuses `Surrogate::ZERO`, and replay refuses a record that carries it.

use serde::{Deserialize, Serialize};

/// WAL payload for a `RecordType::CrdtListOp` record.
///
/// Tagged by variant name (zerompk's default enum tag), each variant an
/// array of exactly its own required fields in declaration order — no
/// `Option<_>` fields that could decode into a wrong-but-valid state.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub(crate) enum CrdtListOpWalRecord {
    Insert {
        collection: String,
        document_id: String,
        /// The parent document's bound surrogate, never `Surrogate::ZERO`.
        surrogate: u32,
        list_path: String,
        index: u64,
        /// The inserted block's fields: a native object body, see
        /// `nodedb_physical::physical_plan::crdt::fields_body`.
        fields: Vec<u8>,
    },
    Delete {
        collection: String,
        document_id: String,
        /// The parent document's bound surrogate, never `Surrogate::ZERO`.
        surrogate: u32,
        list_path: String,
        index: u64,
    },
    Move {
        collection: String,
        document_id: String,
        /// The parent document's bound surrogate, never `Surrogate::ZERO`.
        surrogate: u32,
        list_path: String,
        from_index: u64,
        to_index: u64,
    },
}

#[cfg(test)]
#[path = "crdt_list_payload_tests.rs"]
mod tests;
