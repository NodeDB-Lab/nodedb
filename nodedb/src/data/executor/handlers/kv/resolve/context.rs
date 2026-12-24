// SPDX-License-Identifier: BUSL-1.1

//! Shared state reads and mutation constructors for resolving a governed KV
//! write. Every resolver here reads state and computes images; none writes.
//! Each mutation carries a `precondition` (exactly what it read) so the
//! apply can refuse a resolution state has moved past.

use nodedb_physical::physical_plan::{KvResolveOutcome, KvResolvedMutation};
use nodedb_types::DatabaseId;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;

/// What a resolver returns: the decided mutations and the decided reply, or
/// the error the live handler would have returned for the same input.
pub(super) type ResolveResult = Result<KvResolveOutcome, ErrorCode>;

impl CoreLoop {
    /// The stored body of `key`, or `None` when absent or expired. Becomes
    /// the mutation's `precondition`: `Some` requires exact bytes, `None`
    /// requires the key to still be absent.
    pub(super) fn kv_resolve_read(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        key: &[u8],
        now_ms: u64,
    ) -> Option<Vec<u8>> {
        self.kv_engine.get(did, tid, collection, key, now_ms)
    }

    /// The live absolute expiry instant `key` carries at `now_ms`, or `0` when
    /// the key is absent, persistent, or already expired at `now_ms`.
    /// Delegates to [`crate::engine::kv::KvEngine::live_expiry_at`] so every
    /// resolved write shares the engine's single write-expiry rule.
    pub(super) fn kv_resolve_preserved_expiry(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        key: &[u8],
        now_ms: u64,
    ) -> u64 {
        self.kv_engine
            .live_expiry_at(did, tid, collection, key, now_ms)
    }

    /// The live body of `key` with the absolute expiry it stores, `0` for
    /// none. An expired row is `None`, so its expiry is never carried. For a
    /// write that keeps the row's expiry, which `KvEngine::put` does not.
    pub(super) fn kv_resolve_row(
        &self,
        did: u64,
        tid: u64,
        collection: &str,
        key: &[u8],
        now_ms: u64,
    ) -> Option<(Vec<u8>, u64)> {
        let body = self.kv_resolve_read(did, tid, collection, key, now_ms)?;
        let expire_at_ms = self.kv_engine.stored_expiry_ms(did, tid, collection, key);
        Some((body, expire_at_ms))
    }
}

/// Bundled inputs for [`put_mutation`] — a plain positional list of seven
/// exceeds clippy's arity threshold.
pub(super) struct ResolvedPut<'a> {
    pub collection: &'a str,
    pub key: &'a [u8],
    pub value: Vec<u8>,
    pub ttl_ms: u64,
    pub expire_at_ms: u64,
    pub surrogate: nodedb_types::Surrogate,
    pub precondition: Option<Vec<u8>>,
}

/// Build the `Put` mutation a resolved write applies.
pub(super) fn put_mutation(
    database_id: DatabaseId,
    put: ResolvedPut<'_>,
) -> Result<KvResolvedMutation, ErrorCode> {
    let collection = qualified(database_id, put.collection)?;
    Ok(KvResolvedMutation::Put {
        collection,
        key: put.key.to_vec(),
        value: put.value,
        ttl_ms: put.ttl_ms,
        expire_at_ms: put.expire_at_ms,
        surrogate: put.surrogate,
        precondition: put.precondition,
        expected_expire_at_ms: None,
    })
}

/// The stored collection name for `collection`, or the error a name that
/// does not match `database_id` raises.
pub(super) fn qualified(
    database_id: DatabaseId,
    collection: &str,
) -> Result<nodedb_types::QualifiedCollection, ErrorCode> {
    nodedb_types::QualifiedCollection::from_stored(database_id, collection.to_owned())
        .map_err(|e| ErrorCode::from(crate::Error::from(e)))
}

/// Bundled inputs for [`rewrite_mutation`]: a new value for a row the key
/// already holds. It carries no surrogate: the row keeps its bound identity.
pub(super) struct ResolvedRewrite<'a> {
    pub collection: &'a str,
    pub key: &'a [u8],
    pub value: Vec<u8>,
    pub ttl_ms: u64,
    pub expire_at_ms: u64,
    pub precondition: Vec<u8>,
}

/// Build the `Rewrite` mutation a resolved write applies.
pub(super) fn rewrite_mutation(
    database_id: DatabaseId,
    rewrite: ResolvedRewrite<'_>,
) -> Result<KvResolvedMutation, ErrorCode> {
    let collection = qualified(database_id, rewrite.collection)?;
    Ok(KvResolvedMutation::Rewrite {
        collection,
        key: rewrite.key.to_vec(),
        value: rewrite.value,
        ttl_ms: rewrite.ttl_ms,
        expire_at_ms: rewrite.expire_at_ms,
        precondition: rewrite.precondition,
        expected_expire_at_ms: None,
    })
}

/// Build the `Delete` mutation a resolved write applies.
pub(super) fn delete_mutation(
    database_id: DatabaseId,
    collection: &str,
    key: &[u8],
    precondition: Option<Vec<u8>>,
) -> Result<KvResolvedMutation, ErrorCode> {
    let collection = qualified(database_id, collection)?;
    Ok(KvResolvedMutation::Delete {
        collection,
        key: key.to_vec(),
        precondition,
        expected_expire_at_ms: None,
    })
}

/// Absolute expiry for a write that installs `ttl_ms` from `now_ms`, matching
/// `KvEngine::put`: a zero TTL means no expiry at all, not "expire now".
pub(super) fn expiry_from_ttl(ttl_ms: u64, now_ms: u64) -> u64 {
    if ttl_ms == 0 {
        0
    } else {
        now_ms.saturating_add(ttl_ms)
    }
}

/// The outcome of a resolver that decided exactly one mutation.
pub(super) fn one(mutation: KvResolvedMutation, response_payload: Vec<u8>) -> KvResolveOutcome {
    KvResolveOutcome {
        mutations: vec![mutation],
        response_payload,
    }
}
