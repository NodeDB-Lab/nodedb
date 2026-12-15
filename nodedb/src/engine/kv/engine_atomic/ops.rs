// SPDX-License-Identifier: BUSL-1.1

//! Atomic KV operations: INCR, INCR_FLOAT, CAS, GETSET.
//!
//! All operations are atomic within a single TPC core (which owns the key's
//! hash slot). No cross-core coordination is needed because each key maps
//! to exactly one core.

use nodedb_physical::kv_atomic::compute;
use nodedb_physical::physical_plan::{KvCounterShape, KvTtlMode};

use super::super::counter_refit::fitted_counter_f64;
use super::super::engine::KvEngine;
use super::super::engine_helpers::{expiry_key, table_key};
use super::super::engine_write::require_bound;
use super::super::entry::NO_EXPIRY;
use super::super::hash_table::KvHashTable;
use super::super::write_refusal::{KvRowTooLarge, KvWriteRefusal};
use super::types::{
    AtomicError, AtomicImageGate, AtomicKeyCtx, CasResult, GetSetResult, IncrStep, Incremented,
    gated,
};

impl KvEngine {
    /// Atomically increment an i64 value by `delta`. Returns the new value
    /// and the bytes stored.
    ///
    /// - If key doesn't exist: initializes to 0, adds delta, and stores the
    ///   row `shape` names: decimal text, or a typed row.
    /// - A raw body is read as decimal text and written back as decimal
    ///   text. A typed row moves its first integer column in key order.
    /// - A raw body that is not a decimal i64: returns
    ///   `Counter(NotAnInteger)`. A typed row without an integer column:
    ///   returns `TypeMismatch`.
    /// - On i64 overflow: returns `Counter(IntegerOverflow)`. It never wraps.
    /// - TTL behavior: if `ttl_ms > 0` and key is new, sets TTL.
    ///   If key exists and `ttl_ms > 0`, resets TTL. If `ttl_ms == 0`, preserves.
    /// - `admit` fits the computed row to the declared columns and decides
    ///   it. A refusal returns its error and writes nothing.
    pub fn incr(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        delta: i64,
        ttl_ms: u64,
        shape: &KvCounterShape,
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<Incremented<i64>, AtomicError> {
        self.incr_step(
            ctx,
            IncrStep {
                delta,
                ttl_ms,
                ttl_mode: KvTtlMode::from_ttl_ms(ttl_ms),
                shape,
            },
            admit,
            pk_column,
        )
    }

    /// [`incr`] with an explicit TTL mode: `step.ttl_mode` decides, against
    /// the entry stored at `ctx.now_ms`, whether `step.ttl_ms` arms the
    /// key's expiry.
    ///
    /// [`incr`]: KvEngine::incr
    pub fn incr_step(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        step: IncrStep<'_>,
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<Incremented<i64>, AtomicError> {
        self.incr_resolved(ctx, step, None, admit, pk_column)
    }

    /// Atomically increment an i64 value by `delta`, installing an
    /// already-resolved absolute `expire_at_ms` instant instead of deriving
    /// one as `now_ms + ttl_ms`.
    ///
    /// Only meaningful when `ttl_ms > 0` — WAL redo replay uses this so a
    /// TTL'd `INCR`'s expiry recovers with the exact instant the original
    /// write computed, rather than recomputing `now_ms + ttl_ms` at recovery
    /// time (which would push expiry forward by the crash-to-restart delay).
    /// When `step.ttl_mode` arms no TTL for this key, `expire_at_ms` is
    /// ignored and the existing TTL is preserved, exactly as [`incr`]
    /// preserves it.
    ///
    /// [`incr`]: KvEngine::incr
    pub fn incr_with_absolute_expiry(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        step: IncrStep<'_>,
        expire_at_ms: u64,
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<Incremented<i64>, AtomicError> {
        self.incr_resolved(ctx, step, Some(expire_at_ms), admit, pk_column)
    }

    /// Shared INCR body: computes the new value, then installs it via
    /// `atomic_put` with an optional resolved-expiry override. `ttl_mode`
    /// picks the TTL from the same read the value is computed from, so no
    /// other write lands between the existence test and the expiry it
    /// selects. `expire_override` is only consulted when that TTL is
    /// `> 0` — see `atomic_put`'s doc comment.
    fn incr_resolved(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        step: IncrStep<'_>,
        expire_override: Option<u64>,
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<Incremented<i64>, AtomicError> {
        let IncrStep {
            delta,
            ttl_ms,
            ttl_mode,
            shape,
        } = step;
        require_bound(ctx.collection, ctx.surrogate)?;
        let tkey = table_key(ctx.database_id, ctx.tenant_id, ctx.collection);
        let table = self.ensure_table(tkey, &ctx)?;

        let current = table.get(ctx.key, ctx.now_ms).map(|v| v.to_vec());
        let (value, computed) = compute::incr_with_pk(current.as_deref(), delta, shape, pk_column)?;
        // Decided before `atomic_put`, so a refused image is never durable and
        // never reaches the expiry wheel or the secondary indexes. A declared
        // rule never changes an integer it accepts, so `value` stands.
        let written = gated(admit, computed)?;
        let is_new_key = current.is_none();
        self.atomic_put(
            ctx,
            tkey,
            &written,
            ttl_mode.effective_ttl_ms(ttl_ms, is_new_key),
            is_new_key,
            expire_override,
        )?;

        Ok(Incremented { value, written })
    }

    /// Atomically increment an f64 value by `delta`. Returns the new value
    /// and the bytes stored.
    ///
    /// - `delta` is the client's decimal text.
    /// - If key doesn't exist: initializes to 0, adds delta, and stores the
    ///   row `shape` names: decimal text, or a typed row.
    /// - A raw body is read as decimal text and written back as decimal
    ///   text. A typed row moves its first numeric column in key order.
    /// - A raw body that is not a decimal float: returns
    ///   `Counter(NotAFloat)`. A typed row without a numeric column: returns
    ///   `TypeMismatch`.
    /// - A NaN or infinite result: returns `Counter(NonFinite)`.
    /// - `admit` fits the computed row to the declared columns and decides
    ///   it. A refusal returns its error and writes nothing. The returned
    ///   value is the one the fitted row stores: a `DECIMAL(p,s)` column
    ///   rounds it to its scale.
    pub fn incr_float(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        delta: &str,
        shape: &KvCounterShape,
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<Incremented<f64>, AtomicError> {
        require_bound(ctx.collection, ctx.surrogate)?;
        let tkey = table_key(ctx.database_id, ctx.tenant_id, ctx.collection);
        let table = self.ensure_table(tkey, &ctx)?;

        let current = table.get(ctx.key, ctx.now_ms).map(|v| v.to_vec());
        let (value, computed) =
            compute::incr_float_with_pk(current.as_deref(), delta, shape, pk_column)?;
        // Decided before the value is installed — see `incr_resolved`.
        let (value, written) = match admit(&computed)? {
            None => (value, computed),
            Some(fitted) => (fitted_counter_f64(value, &computed, &fitted), fitted),
        };
        // incr_float always preserves existing TTL (ttl_ms = 0).
        self.atomic_put(ctx, tkey, &written, 0, current.is_none(), None)?;

        Ok(Incremented { value, written })
    }

    /// Atomic compare-and-swap.
    ///
    /// If current value equals `expected`, sets to `new_value` and returns success.
    /// If current value differs, returns the actual current value.
    /// If key doesn't exist and `expected` is empty, creates the key (create-if-not-exists).
    /// `admit` fits the bytes the swap would store to the declared columns
    /// and decides them. A refusal returns its error and writes nothing.
    pub fn cas(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        expected: &[u8],
        new_value: &[u8],
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<CasResult, AtomicError> {
        require_bound(ctx.collection, ctx.surrogate)?;
        let tkey = table_key(ctx.database_id, ctx.tenant_id, ctx.collection);
        let table = self.ensure_table(tkey, &ctx)?;

        let current = table.get(ctx.key, ctx.now_ms).map(|v| v.to_vec());

        let (matches, write_bytes) =
            compute::cas_with_pk(current.as_deref(), expected, new_value, pk_column)?;
        if !matches {
            return Ok(CasResult {
                written: None,
                current_value: current,
            });
        }
        // Decided before the value is installed — see `incr_resolved`.
        let write_bytes = gated(admit, write_bytes)?;
        self.atomic_put(ctx, tkey, &write_bytes, 0, current.is_none(), None)?;
        Ok(CasResult {
            written: Some(write_bytes),
            current_value: current,
        })
    }

    /// Atomic get-and-set: sets new value, returns old value.
    ///
    /// If key didn't exist, `old` is `None`.
    /// Preserves existing TTL.
    /// `admit` fits the bytes the write would store to the declared columns
    /// and decides them. A refusal returns its error and writes nothing.
    pub fn getset(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        new_value: &[u8],
        admit: AtomicImageGate<'_>,
        pk_column: Option<&str>,
    ) -> Result<GetSetResult, AtomicError> {
        require_bound(ctx.collection, ctx.surrogate)?;
        let tkey = table_key(ctx.database_id, ctx.tenant_id, ctx.collection);
        let table = self.ensure_table(tkey, &ctx)?;
        let old = table.get(ctx.key, ctx.now_ms).map(|v| v.to_vec());
        let write_bytes = compute::getset_with_pk(old.as_deref(), new_value, pk_column)?;
        // Decided before the value is installed — see `incr_resolved`.
        let write_bytes = gated(admit, write_bytes)?;

        // GetSet preserves existing TTL (ttl_ms = 0).
        self.atomic_put(ctx, tkey, &write_bytes, 0, old.is_none(), None)?;
        Ok(GetSetResult {
            old,
            written: write_bytes,
        })
    }

    /// Ensure a hash table exists for (database, tenant, collection),
    /// creating if needed. Returns a mutable reference to the table.
    fn ensure_table(
        &mut self,
        tkey: u64,
        ctx: &AtomicKeyCtx<'_>,
    ) -> Result<&mut KvHashTable, AtomicError> {
        self.check_table_identity(tkey, ctx.database_id, ctx.tenant_id, ctx.collection)?;
        if !self.bypass_quota() {
            self.reserve_new_table_memory(tkey, ctx.database_id, ctx.tenant_id, ctx.collection)?;
        }
        self.register_table_identity(tkey, ctx.database_id, ctx.tenant_id, ctx.collection)?;
        let default_capacity = self.default_capacity;
        let load_factor_threshold = self.load_factor_threshold;
        let rehash_batch_size = self.rehash_batch_size;
        let inline_threshold = self.inline_threshold;
        Ok(self.tables.entry(tkey).or_insert_with(|| {
            KvHashTable::new(
                default_capacity,
                load_factor_threshold,
                rehash_batch_size,
                inline_threshold,
            )
        }))
    }

    /// Internal helper: put a value into the hash table, handling TTL and expiry.
    ///
    /// If `ttl_ms == 0`, preserves the existing TTL on an existing key —
    /// `expire_override` is ignored entirely in this case, so a caller that
    /// passes `Some(..)` alongside `ttl_ms == 0` cannot accidentally install
    /// an absolute instant into the preserve branch.
    /// If `ttl_ms > 0`, installs `expire_override` verbatim when given
    /// (WAL redo replay uses this so a TTL survives crash-restart with the
    /// exact instant the original write resolved), otherwise derives
    /// `now_ms + ttl_ms` the way a live write does.
    ///
    /// A key and value over the row limit, or a conflicting table identity,
    /// is refused before anything changes.
    fn atomic_put(
        &mut self,
        ctx: AtomicKeyCtx<'_>,
        tkey: u64,
        value: &[u8],
        ttl_ms: u64,
        is_new_key: bool,
        expire_override: Option<u64>,
    ) -> Result<(), AtomicError> {
        let AtomicKeyCtx {
            database_id,
            tenant_id,
            collection,
            key,
            now_ms,
            surrogate,
        } = ctx;
        KvRowTooLarge::check(collection, key, value)?;
        self.check_table_identity(tkey, database_id, tenant_id, collection)?;
        // Cache metadata lookup to avoid double HashMap access.
        let old_meta = if is_new_key {
            None
        } else {
            self.tables.get(&tkey).and_then(|t| t.get_entry_meta(key))
        };

        // Determine the target expire_at.
        let expire_at = if ttl_ms > 0 {
            // Explicit TTL: install the caller-resolved absolute instant if
            // given (replay), otherwise derive it live.
            expire_override.unwrap_or_else(|| now_ms.saturating_add(ttl_ms))
        } else if let Some(ref meta) = old_meta {
            // Existing key, preserve TTL.
            meta.expire_at_ms
        } else {
            // New key with no TTL request: persistent.
            NO_EXPIRY
        };

        // Cancel old expiry before mutation.
        if let Some(ref meta) = old_meta
            && meta.has_ttl
        {
            let composite = expiry_key(database_id, tenant_id, collection, key);
            self.expiry.cancel(&composite, meta.expire_at_ms);
        }

        let has_secondary_indexes = self.indexes.get(&tkey).is_some_and(|idx| !idx.is_empty());
        // Sorted indexes are maintained here too. Every atomic KV write —
        // `UPDATE ... SET`, `INCR`, `CAS`, `GETSET`, `TRANSFER`, and upsert's
        // conflict branch — reaches the store through this one body, so an
        // index refreshed only by `KvEngine::put` would keep answering `TOPK`
        // and `RANK` from the pre-update score of every row any of them
        // touched, with nothing to signal the divergence.
        let has_sorted_indexes = self.sorted_indexes.has_indexes(tkey);

        // Extract old field values BEFORE overwriting — needed so on_put can
        // remove stale index entries when a field changes. The sorted index
        // re-keys a primary key in place and needs no before-image.
        let old_fields = if !is_new_key && has_secondary_indexes {
            self.tables
                .get(&tkey)
                .and_then(|t| t.get(key, now_ms))
                .map(|old_val| {
                    super::super::engine_helpers::extract_all_field_values_from_msgpack(old_val)
                })
        } else {
            None
        };

        // Write the value, bumping this table's write epoch — the single
        // chokepoint the aggregate result cache reads to detect this write.
        let ordinal = self.write_ordinal();
        let table = self
            .table_for_live_write_or_create(tkey, database_id, tenant_id, collection)
            .map_err(|e| match e {
                KvWriteRefusal::Unbound(e) => AtomicError::Unbound(e),
                KvWriteRefusal::RowTooLarge(e) => AtomicError::RowTooLarge(e),
                KvWriteRefusal::IdentityConflict(e) => AtomicError::Identity(e),
                KvWriteRefusal::MemoryQuotaExceeded(e) => AtomicError::MemoryQuotaExceeded(e),
            })?;
        table.put(key, value, expire_at, surrogate, ordinal);
        self.recharge_table(tkey);

        // Schedule new expiry if needed.
        if expire_at != NO_EXPIRY {
            let composite = expiry_key(database_id, tenant_id, collection, key);
            self.expiry.insert(composite, expire_at);
        }

        // Index maintenance — the same pair `KvEngine::put` performs.
        if has_secondary_indexes || has_sorted_indexes {
            if has_secondary_indexes {
                let new_fields =
                    super::super::engine_helpers::extract_all_field_values_from_msgpack(value);
                let old_refs: Option<Vec<(&str, &[u8])>> = old_fields.as_ref().map(|fields| {
                    fields
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_slice()))
                        .collect()
                });
                let new_refs: Vec<(&str, &[u8])> = new_fields
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_slice()))
                    .collect();
                if let Some(idx_set) = self.indexes.get_mut(&tkey) {
                    idx_set.on_put(key, &new_refs, old_refs.as_deref());
                }
            }

            if has_sorted_indexes {
                let new_document = super::super::engine_helpers::decode_document(value);
                self.sorted_indexes.on_put(tkey, key, new_document.as_ref());
            }
        }
        Ok(())
    }
}
