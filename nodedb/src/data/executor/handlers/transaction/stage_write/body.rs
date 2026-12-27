// SPDX-License-Identifier: BUSL-1.1

//! Body encoding for staged point writes.
//!
//! Produces the stored-form bytes an in-transaction point write records in the
//! overlay, using the SAME encoders the durable apply path uses so a
//! same-transaction read-modify-write (and the eventual COMMIT replay)
//! observe a consistent representation. Schemaless documents are canonicalized
//! MessagePack; strict documents are Binary Tuples (with the auto `_rowid`
//! primary key injected from the surrogate and the bitemporal slot layout when
//! configured).

use nodedb_physical::physical_plan::{StorageMode, UpdateValue, ValidTimeBounds};
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{RowIdentity, StorageKey, Surrogate};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::handlers::identity_guard::IdentitySnapshot;
use crate::data::executor::handlers::merge_helpers::check_declared_pk_not_null;
use crate::data::executor::handlers::transaction::redo_apply::{assigns, rewrite_keeps_field};
use crate::data::executor::handlers::typed_post_image::{assign_typed, finish_post_image};
use crate::data::executor::handlers::write_body;
use crate::data::executor::{doc_format, strict_format};
use crate::types::TenantId;

/// The client identity of a stored row, by the rule INSERT mints it with.
///
/// A schemaless body is MessagePack and is read as is. A strict body is a
/// Binary Tuple and is decoded through `strict_schema` first. A strict body
/// that fails to decode carries no readable identity column and yields the
/// decimal surrogate.
pub(in crate::data::executor) fn stored_row_identity(
    body: &[u8],
    strict_schema: Option<&StrictSchema>,
    declared_primary_key: Option<&str>,
    key: StorageKey,
) -> RowIdentity {
    match strict_schema {
        Some(schema) => match strict_format::binary_tuple_to_msgpack(body, schema) {
            Some(msgpack) => RowIdentity::of_stored_row(&msgpack, declared_primary_key, key),
            None => key.to_identity(),
        },
        None => RowIdentity::of_stored_row(body, declared_primary_key, key),
    }
}

/// Inputs of [`CoreLoop::stage_apply_update`]: one row's update patch.
pub(in crate::data::executor) struct StagedUpdateInput<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    /// The overlay-or-base current body the patch applies to.
    pub current_bytes: &'a [u8],
    pub updates: &'a [(String, UpdateValue)],
    /// The declared `PRIMARY KEY` column of a schemaless collection.
    pub declared_primary_key: Option<&'a str>,
    /// The row's valid interval, encoded into a bitemporal strict tuple.
    pub valid: ValidTimeBounds,
}

impl CoreLoop {
    /// Encode a PointPut / PointInsert body into its stored form, mirroring
    /// `apply_point_put`'s encoding pipeline (generated columns, `_rowid`
    /// injection, schemaless canonicalization, strict Binary Tuple, bitemporal
    /// slots). A bitemporal strict tuple carries `valid` in its valid-time
    /// slots, so an in-transaction read of the staged row sees it.
    pub(in crate::data::executor) fn stage_encode_put_body(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        value: &[u8],
        valid: ValidTimeBounds,
    ) -> crate::Result<Vec<u8>> {
        self.stage_encode_put_body_with_guards(
            database_id,
            tid,
            collection,
            surrogate,
            value,
            valid,
            GuardScope::Document,
        )
    }

    /// Encode a staged put body under an explicit [`GuardScope`], allowing
    /// whole-row checks (`Document`) for inserts and assigned-field checks
    /// (`Assigned`) for `MERGE UPDATE` arms.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::data::executor) fn stage_encode_put_body_with_guards(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        surrogate: Surrogate,
        value: &[u8],
        valid: ValidTimeBounds,
        guards: GuardScope<'_>,
    ) -> crate::Result<Vec<u8>> {
        let config_key = (
            crate::types::DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );

        // Apply strict defaults, typeguards, and generated columns before
        // encoding, matching `freeze_document_body` on the durable path.
        let install = self.install_doc_config(&config_key)?;
        let crs = self.install_crs_context();
        let has_strict_defaults = install.is_some_and(|config| {
            matches!(
                &config.storage_mode,
                StorageMode::Strict { schema } if schema.columns.iter().any(|c| c.default.is_some())
            )
        });
        let value: Vec<u8> = if let Some(config) = install
            && (write_body::rewrites_body(config) || has_strict_defaults)
        {
            // Every body rewrites typed, as `freeze_document_body` rewrites it
            // on the durable path. A JSON round trip turns a decimal, a UUID
            // or an instant into text.
            if let Ok(mut doc) = doc_format::decode_document_value(value) {
                if let StorageMode::Strict { ref schema } = config.storage_mode
                    && let nodedb_types::Value::Object(ref mut fields) = doc
                {
                    crate::data::executor::handlers::point::apply_put::materialize_strict_defaults(
                        crate::data::executor::handlers::point::apply_put::StrictDefaults {
                            collection,
                            schema,
                            logged: self.apply_scope.applies_logged_record(),
                        },
                        fields,
                        &crs,
                    )?;
                }
                crate::data::executor::handlers::point::apply_put::materialize_native_write_body(
                    config, &mut doc, guards, &crs,
                )
                .map_err(crate::Error::DataPlane)?;
                if crate::data::executor::response_codec::is_native_row(value) {
                    zerompk::to_msgpack_vec(&doc).map_err(|e| crate::Error::Serialization {
                        format: "msgpack".into(),
                        detail: format!("staged native body: {e}"),
                    })?
                } else {
                    doc_format::encode_typed_resolved_body(&doc)?
                }
            } else {
                value.to_vec()
            }
        } else {
            doc_format::canonicalize_document_for_storage(value)
        };

        // A declared numeric column holds the value its type stores, as on
        // the durable path.
        let value =
            strict_format::coerce_declared_body(value, self.declared_columns(&config_key)?)?;

        let bitemporal = self.install_is_bitemporal(database_id, tid, collection)?;
        let sys_from = self.bitemporal_ordinal();

        // A put writes a fresh row, so it encodes under the install schema.
        if let Some(config) = install
            && let StorageMode::Strict { ref schema } = config.storage_mode
        {
            let mut decoded = doc_format::decode_document_value(&value)?;
            if let nodedb_types::Value::Object(ref mut fields) = decoded {
                strict_format::refuse_reserved_strict_field(
                    &config.storage_mode,
                    collection,
                    guards,
                    fields.keys(),
                )?;
                // Inject the auto-generated `_rowid` primary key from the
                // surrogate when the schema declares one and the client payload
                // omits it, mirroring `freeze_document_body`.
                if schema
                    .columns
                    .iter()
                    .find(|c| {
                        !nodedb_types::columnar::schema::is_reserved_bitemporal_column(&c.name)
                    })
                    .is_some_and(|c| c.name == "_rowid" && !c.nullable)
                    && !fields.contains_key("_rowid")
                {
                    fields.insert(
                        "_rowid".to_string(),
                        nodedb_types::Value::Integer(i64::from(surrogate.as_u32())),
                    );
                }
            }

            let stored = if bitemporal && schema.bitemporal {
                strict_format::value_to_binary_tuple_bitemporal(
                    &decoded,
                    schema,
                    sys_from,
                    valid.from_ms,
                    valid.until_ms,
                    collection,
                )
            } else {
                strict_format::value_to_binary_tuple(&decoded, schema, collection)
            }?;
            Ok(stored)
        } else {
            Ok(value)
        }
    }

    /// Apply an update patch to a current stored body and re-encode it,
    /// mirroring `execute_point_update`'s decode → mutate → re-encode path.
    ///
    /// `current_bytes` is the overlay-or-base current body; expressions in the
    /// patch are evaluated against it, so a same-transaction prior update is
    /// observed by a later `col = col + 1`. A bitemporal strict tuple carries
    /// `valid` in its valid-time slots.
    pub(in crate::data::executor) fn stage_apply_update(
        &self,
        input: StagedUpdateInput<'_>,
    ) -> crate::Result<Vec<u8>> {
        let StagedUpdateInput {
            database_id,
            tid,
            collection,
            current_bytes,
            updates,
            declared_primary_key,
            valid,
        } = input;
        let config_key = (
            crate::types::DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let bitemporal = self.install_is_bitemporal(database_id, tid, collection)?;
        let sys_from = if bitemporal {
            self.bitemporal_ordinal()
        } else {
            0
        };

        // The stored bytes are in the core's current storage mode, so they
        // decode under the current config.
        let strict_schema = self.doc_configs.get(&config_key).and_then(|c| {
            if let StorageMode::Strict { ref schema } = c.storage_mode {
                Some(schema.clone())
            } else {
                None
            }
        });

        // The typed row is the post-image's base, so a field the update does
        // not touch keeps its stored type. Its JSON copy drives typeguards,
        // generated columns and the identity checks.
        let tuple_undecodable = || crate::Error::Storage {
            engine: "binary_tuple".into(),
            detail: "failed to decode Binary Tuple for staged update".into(),
        };
        let (mut post, mut doc) = match strict_schema.as_ref() {
            Some(schema) => (
                strict_format::binary_tuple_to_row_value(current_bytes, schema)
                    .ok_or_else(tuple_undecodable)?,
                strict_format::binary_tuple_to_json(current_bytes, schema)
                    .ok_or_else(tuple_undecodable)?,
            ),
            None => {
                let undecodable = |e: crate::Error| crate::Error::Storage {
                    engine: "sparse".into(),
                    detail: format!("failed to decode document for staged update: {e}"),
                };
                (
                    doc_format::decode_document_value(current_bytes).map_err(undecodable)?,
                    doc_format::decode_document(current_bytes).map_err(undecodable)?,
                )
            }
        };

        let identity =
            IdentitySnapshot::capture(strict_schema.as_ref(), declared_primary_key, updates, &doc);

        // Expressions evaluate against the pre-update snapshot (PostgreSQL
        // semantics): a later assignment observing a column updated earlier in
        // the same statement still sees the pre-statement value.
        let eval_doc = post.clone();
        // The post-image is a row body: it derives under the install config
        // and its CRS set. A pinned stage's are its proposer's.
        let crs = self.install_crs_context();
        // The JSON each field holds before the JSON-only passes below, so the
        // reconcile step can tell which fields those passes changed.
        let mut baseline = doc.clone();
        for (field, update_val) in updates {
            // A literal decodes to its typed value, which keeps a UUID, an
            // instant, a decimal and bytes typed.
            let val: nodedb_types::Value =
                match update_val {
                    UpdateValue::Literal(bytes) => nodedb_types::value_from_msgpack(bytes)
                        .map_err(|e| crate::Error::Serialization {
                            format: "msgpack".into(),
                            detail: format!("staged update field '{field}': {e}"),
                        })?,
                    // Division/modulo by zero fails the staged write, same as the
                    // literal decode-failure arm above.
                    UpdateValue::Expr(expr) => {
                        expr.eval(&eval_doc, &crs).map_err(crate::Error::from)?
                    }
                };
            assign_typed(&mut post, &mut doc, &mut baseline, field, val);
        }

        // Only schemaless needs this check, and only here does a computed
        // RHS resolve to NULL — a strict collection already refuses one at
        // encode time.
        if strict_schema.is_none() {
            check_declared_pk_not_null(collection, &doc, declared_primary_key)?;
        }
        identity.check_unchanged(collection, &doc)?;

        if let Some(config) = self.install_doc_config(&config_key)? {
            let assigned = write_body::assigned_names(updates);
            strict_format::refuse_reserved_strict_field(
                &config.storage_mode,
                collection,
                GuardScope::Assigned(&assigned),
                std::iter::empty(),
            )?;
        }

        // Apply typeguards to the patched row, judging the assigned and
        // injected fields, then recompute generated columns.
        if let Some(config) = self.install_doc_config(&config_key)?
            && write_body::rewrites_body(config)
        {
            let assigned = write_body::assigned_names(updates);
            write_body::materialize_write_body(
                config,
                &mut doc,
                GuardScope::Assigned(&assigned),
                &crs,
            )
            .map_err(crate::Error::DataPlane)?;
        }

        // A declared numeric column holds the value its type stores, whether
        // the assignment was a literal or computed.
        let declared = self.declared_columns(&config_key)?;
        strict_format::coerce_declared_doc(&mut doc, declared)?;
        // Every field the JSON passes changed takes its new value. Every
        // other field keeps its typed value.
        finish_post_image(&mut post, &baseline, &doc, declared)?;

        if strict_schema.is_none() {
            return doc_format::encode_typed_resolved_body(&post);
        }
        // The tuple encodes under the install config's schema. A pinned
        // stage's is its proposer's, so every replica stages one tuple. A pin
        // older than the stored row's layout refuses the update.
        let Some(schema) = self.write_rewrite_schema(&config_key, current_bytes)? else {
            return Err(crate::Error::Internal {
                detail: "strict config missing during staged re-encode".into(),
            });
        };
        let mut ndb_val = post;
        // A column the current schema added after the install schema reads
        // as null, so it is dropped. A field the update assigns stays.
        if let nodedb_types::Value::Object(fields) = &mut ndb_val {
            fields.retain(|field, _| rewrite_keeps_field(schema, field, assigns(updates, field)));
        }
        let bytes = if bitemporal && schema.bitemporal {
            strict_format::value_to_binary_tuple_bitemporal(
                &ndb_val,
                schema,
                sys_from,
                valid.from_ms,
                valid.until_ms,
                collection,
            )
        } else {
            strict_format::value_to_binary_tuple(&ndb_val, schema, collection)
        }?;
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "body_tests.rs"]
mod tests;
