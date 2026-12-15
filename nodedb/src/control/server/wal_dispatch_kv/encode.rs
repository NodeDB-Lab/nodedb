// SPDX-License-Identifier: BUSL-1.1

//! Pure payload encoders for KV WAL records.

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_physical::physical_plan::KvCounterShape;
use nodedb_physical::physical_plan::KvTtlMode;
use nodedb_physical::physical_plan::TransferAmount;
use nodedb_physical::physical_plan::UpdateValue;

/// Serialize `value` to a MessagePack WAL payload, wrapping any encode error
/// into a `crate::Error::Serialization` tagged with `context`.
fn encode<T: zerompk::ToMessagePack>(context: &str, value: &T) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(value).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal kv {context}: {e}"),
    })
}

/// Encode a `kv_put` WAL payload: `("kv_put", collection, key, value, ttl_ms,
/// expire_at_ms, surrogate, declared)`. `surrogate` is the row's bound
/// identity. Replay refuses a record that carries `0`. `declared` holds the
/// columns `value` re-types under. A value already fitted carries none.
pub(crate) fn encode_kv_put(
    collection: &str,
    key: &[u8],
    value: &[u8],
    ttl_ms: u64,
    expire_at_ms: Option<u64>,
    surrogate: u32,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "put",
        &(
            "kv_put",
            collection,
            key,
            value,
            ttl_ms,
            expire_at_ms,
            surrogate,
            declared,
        ),
    )
}

/// Fields of a `kv_insert_on_conflict_update` WAL payload.
pub(crate) struct KvInsertOnConflictRecord<'a> {
    pub collection: &'a str,
    pub key: &'a [u8],
    /// The pre-merge `EXCLUDED` row.
    pub value: &'a [u8],
    pub ttl_ms: u64,
    /// The `DO UPDATE SET` inputs.
    pub updates: &'a [(String, UpdateValue)],
    pub expire_at_ms: Option<u64>,
    /// The identity the live write binds the row to.
    pub surrogate: u32,
    /// The columns both branches re-type the row under.
    pub declared: &'a [DeclaredColumn],
}

/// Encode a `kv_insert_on_conflict_update` WAL payload:
/// `("kv_insert_on_conflict_update", collection, key, value, ttl_ms, updates,
/// expire_at_ms, surrogate, declared)`. Delta record: replay re-runs the merge.
pub(crate) fn encode_kv_insert_on_conflict_update(
    record: KvInsertOnConflictRecord<'_>,
) -> crate::Result<Vec<u8>> {
    let KvInsertOnConflictRecord {
        collection,
        key,
        value,
        ttl_ms,
        updates,
        expire_at_ms,
        surrogate,
        declared,
    } = record;
    encode(
        "insert on conflict update",
        &(
            "kv_insert_on_conflict_update",
            collection,
            key,
            value,
            ttl_ms,
            updates,
            expire_at_ms,
            surrogate,
            declared,
        ),
    )
}

/// Fields of a `kv_transfer` WAL payload, bundled so [`encode_kv_transfer`]
/// stays under the `too_many_arguments` clippy threshold.
pub(crate) struct KvTransferFields<'a> {
    pub collection: &'a str,
    pub source_key: &'a [u8],
    pub dest_key: &'a [u8],
    pub field: &'a str,
    pub amount: TransferAmount,
    pub debit_surrogate: u32,
    pub credit_surrogate: u32,
    /// The columns both written rows re-type under.
    pub declared: &'a [DeclaredColumn],
}

/// Encode a `kv_transfer` delta WAL payload: `("kv_transfer", collection,
/// source_key, dest_key, field, amount, debit_surrogate, credit_surrogate,
/// declared)`.
/// Delta record: replay re-executes `compute_transfer`, not a captured post-image.
pub(crate) fn encode_kv_transfer(f: KvTransferFields<'_>) -> crate::Result<Vec<u8>> {
    encode(
        "transfer",
        &(
            "kv_transfer",
            f.collection,
            f.source_key,
            f.dest_key,
            f.field,
            f.amount,
            f.debit_surrogate,
            f.credit_surrogate,
            f.declared,
        ),
    )
}

/// Encode a `kv_transfer_item` delta WAL payload: `("kv_transfer_item",
/// source_collection, dest_collection, item_key, dest_key, surrogate,
/// declared)`. Replay re-verifies source ownership and re-executes the
/// delete+insert pair. `declared` holds the destination's columns.
pub(crate) fn encode_kv_transfer_item(
    source_collection: &str,
    dest_collection: &str,
    item_key: &[u8],
    dest_key: &[u8],
    surrogate: u32,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "transfer item",
        &(
            "kv_transfer_item",
            source_collection,
            dest_collection,
            item_key,
            dest_key,
            surrogate,
            declared,
        ),
    )
}

/// Encode a `kv_cas` WAL payload: `("kv_cas", collection, key, expected,
/// new_value, surrogate, declared)`. Carries the CAS inputs, not the live
/// result — replay re-runs the compare against whatever value is present.
pub(crate) fn encode_kv_cas(
    collection: &str,
    key: &[u8],
    expected: &[u8],
    new_value: &[u8],
    surrogate: u32,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "cas",
        &(
            "kv_cas", collection, key, expected, new_value, surrogate, declared,
        ),
    )
}

/// Encode a `kv_incr_float` WAL payload: `("kv_incr_float", collection, key,
/// delta, surrogate, shape, declared)`. `delta` is the client's decimal text.
/// Delta record: replay re-runs `incr_float` on the present value, and an
/// absent key takes `shape`.
pub(crate) fn encode_kv_incr_float(
    collection: &str,
    key: &[u8],
    delta: &str,
    surrogate: u32,
    shape: &KvCounterShape,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "incr_float",
        &(
            "kv_incr_float",
            collection,
            key,
            delta,
            surrogate,
            shape,
            declared,
        ),
    )
}

/// Encode a `kv_field_set` WAL payload: `("kv_field_set", collection, key,
/// updates, surrogate, if_present, declared)`. Delta record: `updates`
/// carries field-level inputs, not the post-merge document — replay re-runs
/// `merge_field_updates`. `if_present` pins the SQL-UPDATE-vs-HSET no-op
/// rule so replay matches the live decision.
pub(crate) fn encode_kv_field_set(
    collection: &str,
    key: &[u8],
    updates: &[(String, UpdateValue)],
    surrogate: u32,
    if_present: bool,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "field set",
        &(
            "kv_field_set",
            collection,
            key,
            updates,
            surrogate,
            if_present,
            declared,
        ),
    )
}

/// Encode a `kv_getset` WAL payload: `("kv_getset", collection, key,
/// new_value, surrogate, declared)`.
pub(crate) fn encode_kv_getset(
    collection: &str,
    key: &[u8],
    new_value: &[u8],
    surrogate: u32,
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "getset",
        &("kv_getset", collection, key, new_value, surrogate, declared),
    )
}

/// Encode a `kv_delete` WAL payload: `("kv_delete", collection, keys)`.
pub(crate) fn encode_kv_delete(collection: &str, keys: &[Vec<u8>]) -> crate::Result<Vec<u8>> {
    encode("delete", &("kv_delete", collection, keys))
}

/// Encode a `kv_batch_put` WAL payload: `("kv_batch_put", collection, entries,
/// entry_ttls_ms, entry_expire_at_ms, surrogates, declared)`. `surrogates` is
/// positional against `entries`, one bound identity per entry. `declared` holds
/// the columns every value re-types under.
pub(crate) fn encode_kv_batch_put(
    collection: &str,
    entries: &[(Vec<u8>, Vec<u8>)],
    entry_ttls_ms: &[u64],
    entry_expire_at_ms: &[Option<u64>],
    surrogates: &[u32],
    declared: &[DeclaredColumn],
) -> crate::Result<Vec<u8>> {
    encode(
        "batch put",
        &(
            "kv_batch_put",
            collection,
            entries,
            entry_ttls_ms,
            entry_expire_at_ms,
            surrogates,
            declared,
        ),
    )
}

/// Encode a `kv_rewrite` WAL payload: `("kv_rewrite", collection, key, value,
/// ttl_ms, expire_at_ms)`. It replaces the value of a row the table already
/// holds and carries no surrogate: the row keeps its bound identity.
pub(crate) fn encode_kv_rewrite(
    collection: &str,
    key: &[u8],
    value: &[u8],
    ttl_ms: u64,
    expire_at_ms: u64,
) -> crate::Result<Vec<u8>> {
    encode(
        "rewrite",
        &("kv_rewrite", collection, key, value, ttl_ms, expire_at_ms),
    )
}

/// Encode a `kv_expire` WAL payload: `("kv_expire", collection, key, ttl_ms,
/// expire_at_ms)`. `ttl_ms == 0` means "expire now", not "no TTL" — the
/// instant is always resolved and carried.
pub(crate) fn encode_kv_expire(
    collection: &str,
    key: &[u8],
    ttl_ms: u64,
    expire_at_ms: u64,
) -> crate::Result<Vec<u8>> {
    encode(
        "expire",
        &("kv_expire", collection, key, ttl_ms, expire_at_ms),
    )
}

/// Encode a `kv_reap` WAL payload: `("kv_reap", collection, key,
/// expire_at_ms)`. Replay reaps the key only while it still holds exactly
/// this expiry, as the live apply did at the same point in log order.
pub(crate) fn encode_kv_reap(
    collection: &str,
    key: &[u8],
    expire_at_ms: u64,
) -> crate::Result<Vec<u8>> {
    encode("reap", &("kv_reap", collection, key, expire_at_ms))
}

/// Encode a `kv_persist` WAL payload: `("kv_persist", collection, key)`.
pub(crate) fn encode_kv_persist(collection: &str, key: &[u8]) -> crate::Result<Vec<u8>> {
    encode("persist", &("kv_persist", collection, key))
}

/// Encode a `kv_register_index` WAL payload: `("kv_register_index",
/// collection, field, field_position, backfill)`. `backfill` is not derivable —
/// replay must reproduce whichever the user chose.
pub(crate) fn encode_kv_register_index(
    collection: &str,
    field: &str,
    field_position: usize,
    backfill: bool,
) -> crate::Result<Vec<u8>> {
    encode(
        "register index",
        &(
            "kv_register_index",
            collection,
            field,
            field_position,
            backfill,
        ),
    )
}

/// Encode a `kv_drop_index` WAL payload: `("kv_drop_index", collection,
/// field)`.
pub(crate) fn encode_kv_drop_index(collection: &str, field: &str) -> crate::Result<Vec<u8>> {
    encode("drop index", &("kv_drop_index", collection, field))
}

/// Fields of a `kv_incr` WAL payload.
pub(crate) struct KvIncrRecord<'a> {
    pub collection: &'a str,
    pub key: &'a [u8],
    pub delta: i64,
    /// Applied as `ttl_mode` names.
    pub ttl_ms: u64,
    pub surrogate: u32,
    /// The row an absent key becomes.
    pub shape: &'a KvCounterShape,
    /// The absolute expiry the live write resolved. `Some` only when
    /// `ttl_ms > 0`, so replay installs the exact instant.
    pub expire_at_ms: Option<u64>,
    /// The columns the computed image re-types under.
    pub declared: &'a [DeclaredColumn],
    /// When `ttl_ms` arms the key's expiry.
    pub ttl_mode: KvTtlMode,
}

/// Encode a `kv_incr` WAL payload: `("kv_incr", collection, key, delta,
/// ttl_ms, surrogate, shape, expire_at_ms, declared, ttl_mode)`.
pub(crate) fn encode_kv_incr(record: KvIncrRecord<'_>) -> crate::Result<Vec<u8>> {
    let KvIncrRecord {
        collection,
        key,
        delta,
        ttl_ms,
        surrogate,
        shape,
        expire_at_ms,
        declared,
        ttl_mode,
    } = record;
    encode(
        "incr",
        &(
            "kv_incr",
            collection,
            key,
            delta,
            ttl_ms,
            surrogate,
            shape,
            expire_at_ms,
            declared,
            ttl_mode,
        ),
    )
}

/// Fields of a `kv_register_sorted_index` WAL payload, bundled so
/// [`encode_kv_register_sorted_index`] stays under the `too_many_arguments`
/// clippy threshold.
pub(crate) struct KvRegisterSortedIndexFields<'a> {
    pub collection: &'a str,
    pub index_name: &'a str,
    pub sort_columns: &'a [(String, String)],
    pub key_column: &'a str,
    pub window_type: &'a str,
    pub window_timestamp_column: &'a str,
    pub window_start_ms: u64,
    pub window_end_ms: u64,
}

/// Encode a `kv_register_sorted_index` WAL payload: `("kv_register_sorted_index",
/// collection, index_name, sort_columns, key_column, window_type,
/// window_timestamp_column, window_start_ms, window_end_ms)`.
pub(crate) fn encode_kv_register_sorted_index(
    f: KvRegisterSortedIndexFields<'_>,
) -> crate::Result<Vec<u8>> {
    encode(
        "register sorted index",
        &(
            "kv_register_sorted_index",
            f.collection,
            f.index_name,
            f.sort_columns,
            f.key_column,
            f.window_type,
            f.window_timestamp_column,
            f.window_start_ms,
            f.window_end_ms,
        ),
    )
}

/// Encode a `kv_drop_sorted_index` WAL payload: `("kv_drop_sorted_index",
/// index_name)`.
pub(crate) fn encode_kv_drop_sorted_index(index_name: &str) -> crate::Result<Vec<u8>> {
    encode("drop sorted index", &("kv_drop_sorted_index", index_name))
}

/// Encode a `kv_truncate` WAL payload: `("kv_truncate", collection)`.
pub(crate) fn encode_kv_truncate(collection: &str) -> crate::Result<Vec<u8>> {
    encode("truncate", &("kv_truncate", collection))
}

#[cfg(test)]
#[path = "encode_tests.rs"]
mod tests;
