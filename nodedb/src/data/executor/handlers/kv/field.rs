// SPDX-License-Identifier: BUSL-1.1

//! KV field-level operation handlers: FieldGet, FieldSet.

use nodedb_physical::physical_plan::UpdateValue;
use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape};
use tracing::debug;

use super::search_index::KvSearchTarget;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::current_ms;

/// Arguments for [`CoreLoop::execute_kv_field_get`].
///
/// Bundled so the handler keeps a readable signature while the read carries
/// its row-level-security filters alongside the field selection.
pub(in crate::data::executor) struct KvFieldGetArgs<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub key: &'a [u8],
    pub fields: &'a [String],
    pub rls_filters: &'a [u8],
    /// The system-time cut the base read answers at.
    pub system_time: nodedb_types::SystemTimeScope,
}

/// Arguments for [`CoreLoop::execute_kv_field_set`] beyond the shared
/// single-key identity context.
pub(in crate::data::executor) struct KvFieldSetArgs<'a> {
    /// Field name → new value (literal msgpack or SQL expression).
    pub updates: &'a [(String, UpdateValue)],
    /// See `KvOp::FieldSet::if_present`.
    pub if_present: bool,
    /// When `Some`, project the STORED post-image (the merged row) per spec
    /// instead of reporting the field-count payload.
    pub returning: Option<&'a nodedb_physical::physical_plan::ReturningSpec>,
    /// Compiled read policy bounding which of those rows may be shown back.
    pub rls_filters: &'a [u8],
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_kv_field_get(
        &self,
        task: &ExecutionTask,
        args: KvFieldGetArgs<'_>,
    ) -> Response {
        let KvFieldGetArgs {
            did,
            tid,
            collection,
            key,
            fields,
            rls_filters,
            system_time,
        } = args;
        debug!(core = self.core_id, %collection, field_count = fields.len(), "kv field get");
        let now_ms = current_ms();

        // Read-your-own-writes: consult this transaction's staging overlay
        // before falling back to base storage (see `execute_kv_batch_get`).
        let staged = if system_time.merges_txn_overlay() {
            match self.kv_overlay_body(task, tid, collection, key) {
                Ok(staged) => staged,
                Err(e) => return self.response_error(task, e),
            }
        } else {
            None
        };
        let value = match staged {
            Some(overlay_result) => overlay_result,
            None => self
                .kv_engine
                .get_at(did, tid, collection, key, system_time, now_ms)
                .map(|(value, _)| value),
        };
        let Some(value) = value else {
            return self.response_error(task, ErrorCode::NotFound);
        };

        // A row the read policy excludes is reported exactly as an absent row:
        // returning a distinguishable error would let a caller probe for keys
        // it may not read.
        match self.row_passes_rls(&value, rls_filters) {
            Ok(true) => {}
            Ok(false) => return self.response_error(task, ErrorCode::NotFound),
            Err(e) => {
                return self.response_error(task, ErrorCode::from(e));
            }
        }

        // A raw body (the single-`value` SQL form, RESP `SET`) is not a
        // hash: the verdict Redis gives `HGET` on a string key.
        if kv_body_shape(&value) == KvBodyShape::Raw {
            return self.response_error(
                task,
                ErrorCode::TypeMismatch {
                    collection: collection.to_string(),
                    detail: "key holds a bare value, not a hash".into(),
                },
            );
        }
        // Decode as standard msgpack map.
        let doc = match nodedb_types::json_from_msgpack(&value) {
            Ok(serde_json::Value::Object(map)) => map,
            _ => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "value is not a msgpack-encoded object".into(),
                    },
                );
            }
        };

        // Extract requested fields.
        let mut result = serde_json::Map::new();
        for f in fields {
            let v = doc.get(f).cloned().unwrap_or(serde_json::Value::Null);
            result.insert(f.clone(), v);
        }

        match response_codec::encode_json_as_msgpack(&serde_json::Value::Object(result)) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }

    pub(in crate::data::executor) fn execute_kv_field_set(
        &mut self,
        ctx: super::atomic::KvAtomicCtx<'_>,
        args: KvFieldSetArgs<'_>,
    ) -> Response {
        let super::atomic::KvAtomicCtx {
            task,
            did,
            tid,
            collection,
            key,
            surrogate,
            rls_write_check,
            declared,
        } = ctx;
        let KvFieldSetArgs {
            updates,
            if_present,
            returning,
            rls_filters,
        } = args;
        debug!(core = self.core_id, %collection, field_count = updates.len(), "kv field set");
        let now_ms = current_ms();

        // Read current value.
        let current = self.kv_engine.get(did, tid, collection, key, now_ms);

        // SQL UPDATE against an absent key is `UPDATE 0`, not a create: the
        // RESP hash-set family (`if_present: false`) is the only caller that
        // may create a row from nothing.
        if if_present && current.is_none() {
            if let Some(spec) = returning {
                return self.kv_stored_returning_response(
                    task,
                    did,
                    tid,
                    collection,
                    spec,
                    rls_filters,
                    &[],
                );
            }
            return match response_codec::encode_json_as_msgpack(
                &serde_json::json!({ "affected": 0, "fields_added": 0 }),
            ) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            };
        }

        // If updating an existing row, the stored pre-image must also satisfy
        // the write policy so a caller cannot take over another owner's key.
        if let Some(existing) = current.as_deref()
            && let Err(e) = super::rls::admit_kv_row(
                rls_write_check,
                existing,
                key,
                tid,
                collection,
                &self.crs_context(),
            )
        {
            return self.response_error(task, e);
        }

        // Merge field updates via the pure computation shared with the
        // in-transaction staging handler (`stage_kv_transfer.rs`), so a
        // staged value and its COMMIT-time durable replay never diverge.
        let computed = match super::field_compute::merge_field_updates(
            collection,
            key,
            current.as_deref(),
            updates,
            declared,
            if_present,
            &self.crs_context(),
        ) {
            Ok(c) => c,
            Err(e) => return self.response_error(task, e),
        };

        // The merged body is the row that will exist afterwards, and it exists
        // only now — decided before it is persisted, so a rejected merge leaves
        // the stored row untouched.
        if let Err(e) = super::rls::admit_kv_row(
            rls_write_check,
            &computed.new_value,
            key,
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, e);
        }
        if let Err(e) = self.check_kv_constraints(did, tid, collection, &computed.new_value, key) {
            return self.response_error(task, e);
        }

        let search_target = KvSearchTarget::new(did, tid, collection);
        let undo = self.begin_kv_search_undo(search_target, key);
        if let Err(e) = self.kv_engine.put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: tid,
            collection,
            key,
            value: &computed.new_value,
            ttl_ms: 0,
            now_ms,
            surrogate,
        }) {
            return self.response_error(task, e);
        }
        if let Err(response) = self.sync_kv_key_search_or_rollback(task, search_target, key, undo) {
            return response;
        }
        let op = if current.is_some() {
            crate::event::WriteOp::Update
        } else {
            crate::event::WriteOp::Insert
        };
        self.emit_kv_write_event(
            task,
            collection,
            op,
            key,
            Some(computed.new_value.as_slice()),
            current.as_deref(),
        );
        if let Err(e) = self.note_kv_write(task, did, tid, collection, key) {
            return self.response_error(task, e);
        }
        if let Some(spec) = returning {
            // `computed.new_value` IS the stored body: the merge is persisted
            // verbatim, so projecting it is projecting the post-image.
            return self.kv_stored_returning_response(
                task,
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &[(key, computed.new_value.as_slice())],
            );
        }
        // `affected` is the row count the SQL `UPDATE` tag reads;
        // `fields_added` is what RESP `HSET` reports. The merge always
        // persists exactly one row.
        match response_codec::encode_json_as_msgpack(
            &serde_json::json!({ "affected": 1, "fields_added": computed.fields_added }),
        ) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::{MAX_ROW_IMAGE_BYTES, RlsWriteCheck, Surrogate, Value};

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::kv::atomic::KvAtomicCtx;

    fn text(len: usize) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&Value::String("x".repeat(len))).expect("encode")
    }

    /// Each FieldSet grows the stored value. The one that would grow it past
    /// the row limit refuses with SQLSTATE 54000, and the value stays.
    #[test]
    fn a_field_set_growing_past_the_limit_refuses_and_keeps_the_value() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let did = task.request.database_id.as_u64();
        let check = RlsWriteCheck::NoPolicyApplies;
        let set = |core: &mut CoreLoop, field: &str, len: usize| {
            let updates = [(field.to_string(), UpdateValue::Literal(text(len)))];
            core.execute_kv_field_set(
                KvAtomicCtx {
                    task: &task,
                    did,
                    tid: 1,
                    collection: "cache",
                    key: b"k",
                    surrogate: Surrogate::new(1),
                    rls_write_check: &check,
                    declared: &[],
                },
                KvFieldSetArgs {
                    updates: &updates,
                    if_present: false,
                    returning: None,
                    rls_filters: &[],
                },
            )
        };
        let half = MAX_ROW_IMAGE_BYTES / 2;
        assert_eq!(set(&mut core, "a", half).status, Status::Ok);
        let before = core
            .kv_engine
            .get(did, 1, "cache", b"k", current_ms())
            .expect("the first set stores the row");

        let refused = set(&mut core, "b", half);
        assert_eq!(refused.status, Status::Error, "{refused:?}");
        assert!(
            matches!(
                refused.error_code.as_deref(),
                Some(ErrorCode::ProgramLimitExceeded { .. })
            ),
            "{refused:?}"
        );
        assert_eq!(
            core.kv_engine.get(did, 1, "cache", b"k", current_ms()),
            Some(before),
            "the refused set leaves the stored value"
        );
    }
}
