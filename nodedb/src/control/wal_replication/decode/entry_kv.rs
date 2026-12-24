// SPDX-License-Identifier: BUSL-1.1

//! Grouped decode arm for `ReplicatedWrite` variants that produce
//! `PhysicalPlan::Kv`. Returns `(PhysicalPlan, Option<u64>)`: TTL-bearing
//! `Kv*` variants stamp `resolved_now_ms` so every replica installs the same
//! `expire_at_ms`. Every re-typing variant carries the declared columns the
//! proposer resolved, and decodes them as resolved. See
//! `entry_document::decode_arm` for the trailing-arm contract.

use super::super::decode_sync_engines::{decode_provenance, decode_returning};
use super::super::types::ReplicatedWrite;
use super::ctx::DecodeCtx;
use super::kv::{BatchPutFields, PutFields, ReturningFields, Target};
use super::{kv, kv_resolved};
use crate::bridge::envelope::PhysicalPlan;

pub(super) fn decode_arm(
    ctx: &DecodeCtx,
    write: &ReplicatedWrite,
) -> crate::Result<(PhysicalPlan, Option<u64>)> {
    let database_id = ctx.database_id;
    let mut resolved_now_ms: Option<u64> = None;
    let plan = match write {
        ReplicatedWrite::KvTruncate {
            collection,
            restart_identity,
        } => kv::truncate(database_id, collection, *restart_identity)?,
        ReplicatedWrite::KvPut {
            collection,
            declared_columns,
            key,
            value,
            ttl_ms,
            surrogate,
            resolved_now_ms: rn,
            returning,
            rls_filters,
            provenance,
            rls_write_check,
        } => {
            resolved_now_ms = *rn;
            kv::put(
                database_id,
                PutFields {
                    target: Target {
                        collection,
                        declared_columns,
                    },
                    key,
                    value,
                    ttl_ms: *ttl_ms,
                    surrogate: *surrogate,
                },
                ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                decode_provenance(provenance)?,
                rls_write_check,
            )?
        }
        ReplicatedWrite::KvDelete {
            collection,
            keys,
            returning,
            rls_filters,
            provenance,
        } => kv::delete(
            database_id,
            collection,
            keys,
            ReturningFields {
                returning: decode_returning(returning)?,
                rls_filters,
            },
            decode_provenance(provenance)?,
        )?,
        ReplicatedWrite::KvInsert {
            collection,
            declared_columns,
            key,
            value,
            ttl_ms,
            surrogate,
            resolved_now_ms: rn,
            returning,
            rls_filters,
            rls_write_check,
        } => {
            resolved_now_ms = *rn;
            kv::insert(
                database_id,
                PutFields {
                    target: Target {
                        collection,
                        declared_columns,
                    },
                    key,
                    value,
                    ttl_ms: *ttl_ms,
                    surrogate: *surrogate,
                },
                ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                rls_write_check,
            )?
        }
        ReplicatedWrite::KvInsertOnConflictUpdate {
            collection,
            declared_columns,
            key,
            value,
            ttl_ms,
            zero_ttl,
            updates,
            surrogate,
            resolved_now_ms: rn,
            returning,
            rls_filters,
        } => {
            resolved_now_ms = *rn;
            kv::insert_on_conflict_update(
                database_id,
                Target {
                    collection,
                    declared_columns,
                },
                kv::ConflictEntry {
                    key,
                    value,
                    ttl_ms: *ttl_ms,
                    zero_ttl: *zero_ttl,
                    updates,
                    surrogate: *surrogate,
                },
                ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
            )?
        }
        ReplicatedWrite::KvBatchPut {
            collection,
            declared_columns,
            entries,
            ttl_ms,
            intent,
            surrogates,
            resolved_now_ms: rn,
            returning,
            rls_filters,
            rls_write_check,
        } => {
            resolved_now_ms = *rn;
            kv::batch_put(
                database_id,
                BatchPutFields {
                    target: Target {
                        collection,
                        declared_columns,
                    },
                    entries,
                    entry_ttls_ms: vec![*ttl_ms; entries.len()],
                    intent: intent.clone(),
                    surrogates,
                    returning: ReturningFields {
                        returning: decode_returning(returning)?,
                        rls_filters,
                    },
                    rls_write_check,
                },
            )?
        }
        ReplicatedWrite::KvBatchPutEntryTtls {
            collection,
            declared_columns,
            entries,
            entry_ttls_ms,
            intent,
            surrogates,
            resolved_now_ms: rn,
            returning,
            rls_filters,
            rls_write_check,
        } => {
            resolved_now_ms = *rn;
            kv::batch_put(
                database_id,
                BatchPutFields {
                    target: Target {
                        collection,
                        declared_columns,
                    },
                    entries,
                    entry_ttls_ms: entry_ttls_ms.clone(),
                    intent: intent.clone(),
                    surrogates,
                    returning: ReturningFields {
                        returning: decode_returning(returning)?,
                        rls_filters,
                    },
                    rls_write_check,
                },
            )?
        }
        ReplicatedWrite::KvExpire {
            collection,
            key,
            ttl_ms,
            resolved_now_ms: rn,
        } => {
            resolved_now_ms = *rn;
            kv::expire(database_id, collection, key, *ttl_ms)?
        }
        ReplicatedWrite::KvPersist { collection, key } => {
            kv::persist(database_id, collection, key)?
        }
        ReplicatedWrite::KvIncr {
            collection,
            declared_columns,
            key,
            delta,
            ttl_ms,
            surrogate,
            resolved_now_ms: rn,
            shape,
            ttl_mode,
        } => {
            resolved_now_ms = *rn;
            kv::incr(
                database_id,
                Target {
                    collection,
                    declared_columns,
                },
                key,
                *delta,
                (*ttl_ms, *ttl_mode),
                *surrogate,
                shape,
            )?
        }
        ReplicatedWrite::KvIncrFloat {
            collection,
            declared_columns,
            key,
            delta,
            surrogate,
            shape,
        } => kv::incr_float(
            database_id,
            Target {
                collection,
                declared_columns,
            },
            key,
            delta,
            *surrogate,
            shape,
        )?,
        ReplicatedWrite::KvCas {
            collection,
            declared_columns,
            key,
            expected,
            new_value,
            surrogate,
        } => kv::cas(
            database_id,
            Target {
                collection,
                declared_columns,
            },
            key,
            expected,
            new_value,
            *surrogate,
        )?,
        ReplicatedWrite::KvGetSet {
            collection,
            declared_columns,
            key,
            new_value,
            surrogate,
            rls_filters,
        } => kv::get_set(
            database_id,
            Target {
                collection,
                declared_columns,
            },
            key,
            new_value,
            *surrogate,
            rls_filters,
        )?,
        ReplicatedWrite::KvRegisterSortedIndex {
            collection,
            index_name,
            sort_columns,
            key_column,
            window_type,
            window_timestamp_column,
            window_start_ms,
            window_end_ms,
        } => kv::register_sorted_index(
            database_id,
            kv::RegisterSortedIndexFields {
                collection,
                index_name,
                sort_columns,
                key_column,
                window_type,
                window_timestamp_column,
                window_start_ms: *window_start_ms,
                window_end_ms: *window_end_ms,
            },
        )?,
        ReplicatedWrite::KvDropSortedIndex { index_name } => kv::drop_sorted_index(index_name),
        ReplicatedWrite::KvRegisterIndex {
            collection,
            field,
            field_position,
            backfill,
        } => kv::register_index(database_id, collection, field, *field_position, *backfill)?,
        ReplicatedWrite::KvDropIndex { collection, field } => {
            kv::drop_index(database_id, collection, field)?
        }
        ReplicatedWrite::KvFieldSet {
            collection,
            declared_columns,
            key,
            updates,
            surrogate,
            if_present,
            returning,
            rls_filters,
        } => kv::field_set(
            database_id,
            Target {
                collection,
                declared_columns,
            },
            key,
            updates,
            *surrogate,
            *if_present,
            ReturningFields {
                returning: decode_returning(returning)?,
                rls_filters,
            },
        )?,
        ReplicatedWrite::KvTransfer {
            collection,
            declared_columns,
            source_key,
            dest_key,
            field,
            amount,
            debit_surrogate,
            credit_surrogate,
        } => kv_resolved::transfer(
            database_id,
            kv_resolved::TransferFields {
                target: Target {
                    collection,
                    declared_columns,
                },
                source_key,
                dest_key,
                field,
                amount: *amount,
                debit_surrogate: *debit_surrogate,
                credit_surrogate: *credit_surrogate,
            },
        )?,
        ReplicatedWrite::KvResolvedWrite {
            mutations,
            response_payload,
            resolved_now_ms: rn,
        } => {
            // Every replica judges the drift checks at the proposer's instant.
            resolved_now_ms = Some(*rn);
            kv_resolved::resolved_write(database_id, mutations, response_payload)?
        }
        ReplicatedWrite::KvTransferItem {
            source_collection,
            dest_collection,
            declared_columns,
            item_key,
            dest_key,
            surrogate,
        } => kv_resolved::transfer_item(
            database_id,
            source_collection,
            Target {
                collection: dest_collection,
                declared_columns,
            },
            item_key,
            dest_key,
            *surrogate,
        )?,
        _ => {
            return Err(crate::Error::Internal {
                detail: "entry_kv::decode_arm called with a non-Kv ReplicatedWrite variant \
                    (dispatch bug in decode/entry.rs's grouped Kv match arm)"
                    .into(),
            });
        }
    };
    Ok((plan, resolved_now_ms))
}

#[cfg(test)]
#[path = "entry_kv_tests.rs"]
mod tests;
