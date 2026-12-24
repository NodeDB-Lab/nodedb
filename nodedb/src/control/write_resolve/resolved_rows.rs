// SPDX-License-Identifier: BUSL-1.1

//! The decided row set a governed predicate write resolved to.

use nodedb_physical::physical_plan::{
    DocumentResolvedMutation, EdgePrecondition, KvResolvedMutation, VectorResolvedMutation,
};
use nodedb_types::{Surrogate, Value};

/// Concrete rows a governed predicate `UPDATE`/`DELETE` resolved to, after the
/// Data Plane decided the write policy against each one's exact image.
/// Native `nodedb_types::Value` throughout — `Value::from(serde_json::Value)`
/// is lossy for several types, so a JSON-roundtripped row is not the row.
pub enum ResolvedRows {
    /// `(primary key, full post-image)` for every row the policy admitted,
    /// plus each matched row's live `sys_from` version ordinal. The ordinals
    /// are empty for a resolve inside a transaction block.
    Update {
        rows: Vec<(Value, Vec<Value>)>,
        expected_versions: Vec<i64>,
        /// The surrogate bound to the new primary key of each row the update
        /// moves to another key, aligned with `rows`. Empty when no row moves.
        new_surrogates: Vec<Option<Surrogate>>,
    },
    /// Primary key of every row the policy admitted for removal, plus each
    /// matched row's live `sys_from` version ordinal.
    Delete {
        pks: Vec<Value>,
        expected_versions: Vec<i64>,
    },
    /// KV mutations plus the exact response payload — not row-set shaped, so
    /// e.g. a `CAS` miss owes a reply while writing nothing.
    Kv {
        mutations: Vec<KvResolvedMutation>,
        response_payload: Vec<u8>,
    },
    /// One shape for all five governed deferred document writes: a point op
    /// resolves to one mutation, a bulk op to N, plus the reply payload.
    Document {
        mutations: Vec<DocumentResolvedMutation>,
        response_payload: Vec<u8>,
    },
    /// Row mutations of a governed vector-primary write plus the exact
    /// response payload, decided against each row's stored sidecar.
    Vector {
        mutations: Vec<VectorResolvedMutation>,
        response_payload: Vec<u8>,
    },
    /// The encoded `ResolvedTsBatch` a governed ingest resolved to: the exact
    /// rows it stores, every timestamp stamped.
    Timeseries { batch: Vec<u8> },
    /// The governed edge delete's pre-image satisfied the policy. The delete
    /// names its edge in full, so only the pre-image travels back, as the
    /// precondition the decided delete carries.
    GraphEdgeDeleteAdmitted { precondition: EdgePrecondition },
}
