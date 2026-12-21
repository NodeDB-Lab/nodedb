// SPDX-License-Identifier: BUSL-1.1

//! A clone copy keeps its row's identity.
//!
//! A schemaless row with no `id` in its body takes its identity from its
//! surrogate. A copy into the clone target lands under a new surrogate, so
//! without `id` in the body the copy shows a new identity, and a clone
//! read cannot match it to its source row by primary key. The copy writes
//! the source identity into `id` instead. A collection that declares its
//! primary key already carries the key in the body. A strict row carries its
//! identity in `_rowid`, and a hash-chained row carries `id` from its first
//! write, so the copy leaves both unchanged.

use nodedb_query::msgpack_scan;
use nodedb_types::DEFAULT_IDENTITY_COLUMN;

use crate::control::security::catalog::StoredCollection;

/// `body` as the clone target of `coll` stores it, for the row whose identity
/// is `identity`.
pub(crate) fn carry_identity(coll: &StoredCollection, body: Vec<u8>, identity: &str) -> Vec<u8> {
    if !coll.declared_primary_key.is_empty()
        || !coll.collection_type.is_schemaless()
        || msgpack_scan::map_header(&body, 0).is_none()
    {
        return body;
    }
    // Leaves a body that already carries `id` unchanged.
    msgpack_scan::inject_str_field(&body, DEFAULT_IDENTITY_COLUMN, identity)
}

#[cfg(test)]
#[path = "identity_tests.rs"]
mod tests;
