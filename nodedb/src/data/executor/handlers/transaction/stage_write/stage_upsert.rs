// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for `DocumentOp::Upsert` (`UPSERT INTO`).
//!
//! Mirrors the autocommit handler (`handlers/upsert.rs::execute_upsert`)
//! exactly: absent -> insert `value`; present with an empty
//! `on_conflict_updates` -> merge incoming fields onto the existing
//! document (`merge_values`); present with `on_conflict_updates` -> apply
//! those assignments, with `EXCLUDED.col` support, against the existing row
//! (`apply_on_conflict_updates`). The only difference from autocommit is
//! *where* "current" resolves from -- BASE ∪ OVERLAY instead of BASE only --
//! and that the result lands in the per-transaction overlay instead of
//! durable storage.

use nodedb_physical::physical_plan::{StorageMode, UpdateValue, UpsertValidTime, ValidTimeBounds};
use nodedb_types::columnar::StrictSchema;

/// The conflict branch of one staged upsert.
struct StagedConflict<'a> {
    on_conflict_updates: &'a [(String, UpdateValue)],
    /// True when the conflict runs `DO UPDATE SET`, field or valid time.
    assigns: bool,
    /// The merged row's valid interval, encoded into a strict tuple.
    valid: ValidTimeBounds,
}

use super::context::StageCtx;
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::handlers::transaction::redo_apply::fit_stored_rewrite;
use crate::data::executor::handlers::typed_post_image::finish_post_image;
use crate::data::executor::handlers::upsert::{apply_on_conflict_updates, merge_values};
use crate::data::executor::handlers::write_body;
use crate::data::executor::strict_format;
use crate::types::TenantId;

impl CoreLoop {
    /// Stage a `DocumentOp::Upsert` into the per-transaction overlay.
    pub(in crate::data::executor) fn stage_document_upsert(
        &mut self,
        ctx: &StageCtx<'_>,
        value: &[u8],
        on_conflict_updates: &[(String, UpdateValue)],
        rls_write_check: &nodedb_types::RlsWriteCheck,
        valid_time: UpsertValidTime,
    ) -> Response {
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "document",
            ctx.collection,
            ctx.surrogate,
        ) {
            return self.response_error(ctx.task, refusal);
        }
        let existing_bytes = match self.stage_current_body(ctx) {
            Ok(b) => b,
            Err(e) => return self.response_error(ctx.task, e),
        };
        // A conflict that sets only valid time is an update of the row.
        let assigns = valid_time.conflict_assigns(!on_conflict_updates.is_empty());
        let change = match existing_bytes {
            None => valid_time.on_insert(),
            Some(_) => valid_time.on_conflict(assigns),
        };
        let valid = match self.stage_resolve_valid(ctx, change) {
            Ok(valid) => valid,
            Err(e) => return self.response_error(ctx.task, e),
        };

        let (stored_bytes, op) = match existing_bytes {
            None => {
                let body = match self.stage_encode_put_body(
                    ctx.database_id,
                    ctx.tid,
                    ctx.collection,
                    ctx.surrogate,
                    value,
                    valid,
                ) {
                    Ok(b) => b,
                    Err(e) => return self.response_error(ctx.task, e),
                };
                (body, "insert")
            }
            Some(current_bytes) => {
                if let Err(e) = self.stage_admit_write(
                    rls_write_check,
                    &current_bytes,
                    &ctx.document_id,
                    ctx.database_id,
                    ctx.tid,
                    ctx.collection,
                ) {
                    return self.response_error(ctx.task, e);
                }
                match self.stage_merge_upsert(
                    ctx,
                    &current_bytes,
                    value,
                    StagedConflict {
                        on_conflict_updates,
                        assigns,
                        valid,
                    },
                ) {
                    Ok(b) => (b, "update"),
                    Err(e) => return self.response_error(ctx.task, e),
                }
            }
        };
        if let Err(e) = self.stage_check_ctx_row_image(ctx, &stored_bytes) {
            return self.response_error(ctx.task, e);
        }
        if let Err(e) = self.stage_check_doc_constraints(
            &stored_bytes,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }

        // Gate whichever body this branch actually resolved — the incoming row
        // when absent, the merge with the stored row when present. The merged
        // image exists only here, which is why the plan cannot admit it.
        if let Err(e) = self.stage_admit_write(
            rls_write_check,
            &stored_bytes,
            &ctx.document_id,
            ctx.database_id,
            ctx.tid,
            ctx.collection,
        ) {
            return self.response_error(ctx.task, e);
        }

        if let Err(e) = self.stage_put_valid(ctx, stored_bytes, valid) {
            return self.response_error(ctx.task, e);
        }

        self.response_affected_with_op(ctx.task, 1, op)
    }

    /// Merge `value` (or apply `on_conflict_updates`) onto an existing body,
    /// re-encoding via the same strict/schemaless/bitemporal pipeline
    /// `execute_upsert` uses.
    fn stage_merge_upsert(
        &self,
        ctx: &StageCtx<'_>,
        current_bytes: &[u8],
        value: &[u8],
        conflict: StagedConflict<'_>,
    ) -> crate::Result<Vec<u8>> {
        let StagedConflict {
            on_conflict_updates,
            assigns,
            valid,
        } = conflict;
        let config_key = (
            crate::types::DatabaseId::new(ctx.database_id),
            TenantId::new(ctx.tid),
            ctx.collection.to_string(),
        );
        // The stored bytes are in the core's current storage mode, so they
        // decode under the current config.
        let strict_schema: Option<StrictSchema> =
            self.doc_configs.get(&config_key).and_then(|config| {
                if let StorageMode::Strict { ref schema } = config.storage_mode {
                    Some(schema.clone())
                } else {
                    None
                }
            });

        let existing_val = self.decode_doc_value(current_bytes, strict_schema.as_ref())?;
        // The incoming body and a base-storage row can each be a plain map or
        // a native object, so both decode as documents.
        let new_val = doc_format::decode_document_value(value)?;

        // The fields this merge writes: the `ON CONFLICT DO UPDATE SET`
        // targets, else every field of the incoming body. A conflict that
        // sets only valid time assigns no field.
        let assigned: Vec<String> = if assigns {
            write_body::assigned_names(on_conflict_updates)
        } else {
            match &new_val {
                nodedb_types::Value::Object(fields) => fields.keys().cloned().collect(),
                _ => Vec::new(),
            }
        };
        if let Some(config) = self.install_doc_config(&config_key)? {
            strict_format::refuse_reserved_strict_field(
                &config.storage_mode,
                ctx.collection,
                GuardScope::Assigned(&assigned),
                std::iter::empty(),
            )?;
        }

        // The merged row is a row body: it derives under the install config
        // and its CRS set. A pinned stage's are its proposer's.
        let crs = self.install_crs_context();
        let merged = if assigns {
            apply_on_conflict_updates(existing_val, &new_val, on_conflict_updates, &crs)?
        } else {
            merge_values(existing_val, new_val)
        };

        // Apply typeguards and generated columns to the merged row, as the
        // durable merge does, judging the assigned and injected fields.
        // A field the rewrite leaves alone keeps its typed value.
        let mut merged = match self.install_doc_config(&config_key)? {
            Some(config) if write_body::rewrites_body(config) => {
                let baseline = serde_json::Value::from(merged.clone());
                let mut doc = baseline.clone();
                write_body::materialize_write_body(
                    config,
                    &mut doc,
                    GuardScope::Assigned(&assigned),
                    &crs,
                )
                .map_err(crate::Error::DataPlane)?;
                let mut typed = merged;
                finish_post_image(&mut typed, &baseline, &doc, &[])?;
                typed
            }
            _ => merged,
        };

        let bitemporal = self.install_is_bitemporal(ctx.database_id, ctx.tid, ctx.collection)?;
        let sys_from = if bitemporal {
            self.bitemporal_ordinal()
        } else {
            0
        };

        if strict_schema.is_some() {
            // The tuple encodes under the install config's schema, as an
            // update's rewrite does. A pin older than the stored row's layout
            // refuses the upsert.
            let Some(schema) = self.write_rewrite_schema(&config_key, current_bytes)? else {
                return Err(crate::Error::Internal {
                    detail: "strict config missing during staged upsert re-encode".into(),
                });
            };
            if let nodedb_types::Value::Object(fields) = &mut merged {
                fit_stored_rewrite(schema, fields, &assigned);
            }
            if bitemporal && schema.bitemporal {
                strict_format::value_to_binary_tuple_bitemporal(
                    &merged,
                    schema,
                    sys_from,
                    valid.from_ms,
                    valid.until_ms,
                    ctx.collection,
                )
            } else {
                strict_format::value_to_binary_tuple(&merged, schema, ctx.collection)
            }
        } else {
            // The plain map when it keeps every field's type, else the native
            // object.
            let body = doc_format::encode_typed_resolved_body(&merged)?;
            // A declared numeric column holds the value its type stores, as
            // on the durable path.
            strict_format::coerce_declared_body(body, self.declared_columns(&config_key)?)
        }
    }

    /// Decode a stored body to `nodedb_types::Value`, strict (Binary Tuple,
    /// with a msgpack migration fallback) or schemaless (a plain map or a
    /// native object) -- mirrors `execute_upsert`'s existing-document decode.
    fn decode_doc_value(
        &self,
        bytes: &[u8],
        strict_schema: Option<&StrictSchema>,
    ) -> crate::Result<nodedb_types::Value> {
        if let Some(schema) = strict_schema
            && let Some(v) = strict_format::binary_tuple_to_value(bytes, schema)
        {
            return Ok(v);
        }
        doc_format::decode_document_value(bytes)
    }
}
