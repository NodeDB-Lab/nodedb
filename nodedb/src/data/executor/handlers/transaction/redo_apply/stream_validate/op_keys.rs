// SPDX-License-Identifier: BUSL-1.1

//! The fence keys of state a sub-record's install writes beside its
//! collection: the sync high-water mark a sync frame advances, and the
//! graph state of the record's tenant.
//!
//! A stream marker's keys declare both, and its install arms them before
//! the validate. The walk keys each sub-record again, and each slice checks
//! what it walked against what the fence holds. The proposer declares the
//! keys through the same sub-record reads (see
//! `crate::wal::redo::stream_keys`), so the declared keys cover the walk.

use std::collections::BTreeSet;

use crate::data::executor::core_loop::install_fence::FenceKey;
use crate::types::{DatabaseId, TenantId};
use crate::wal::RedoSubRecord;
use crate::wal::redo::stream_keys::{
    sub_record_provenance, sub_record_writes_crdt, sub_record_writes_graph,
};

/// Add to `keys` the keys of the state the install of `sub` writes beside
/// its collection. `db` and `tenant` are the installing request's. The
/// install fence keys a whole record's ops with it too.
pub(in crate::data::executor) fn add_sub_record_keys(
    sub: &RedoSubRecord,
    db: DatabaseId,
    tenant: TenantId,
    keys: &mut BTreeSet<FenceKey>,
) {
    keys.extend(
        sub_record_provenance(sub)
            .as_ref()
            .and_then(FenceKey::sync_stream),
    );
    // The graph key joins once. The edge and label decode runs only until
    // a record has joined it.
    let graph = FenceKey::Graph { db, tenant };
    if !keys.contains(&graph) && sub_record_writes_graph(sub) {
        keys.insert(graph);
    }
    let crdt = FenceKey::CrdtTenant { db, tenant };
    if !keys.contains(&crdt) && sub_record_writes_crdt(sub) {
        keys.insert(crdt);
    }
}

#[cfg(test)]
#[path = "op_keys_tests.rs"]
mod tests;
