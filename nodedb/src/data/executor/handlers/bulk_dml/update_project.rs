// SPDX-License-Identifier: BUSL-1.1

//! Turning a bulk UPDATE's matched row set into the post-images it will store.
//!
//! Split from the apply loop so a statement-wide constraint can be judged
//! before the first row is written — the apply loop commits one transaction
//! per row, so a check running during iteration could only catch a violation
//! after earlier rows were already durable. Projecting a row is pure: it
//! reads the stored body and computes the new one, writing nothing.

use nodedb_physical::physical_plan::{UpdateValue, ValidTimeBounds, ValidTimeChange};
use nodedb_types::columnar::StrictSchema;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::valid_time::ValidTimeRow;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::period_lock::PeriodDocEncoding;
use crate::data::executor::handlers::identity_guard::IdentitySnapshot;
use crate::data::executor::handlers::transaction::redo_apply::{assigns, rewrite_keeps_field};
use crate::data::executor::handlers::typed_post_image::{
    assign_typed, finish_post_image, retain_fields,
};
use crate::engine::document::store::StorageKey;
use crate::types::{DatabaseId, TenantId};

/// One matched row and everything the apply loop needs to land it.
pub(in crate::data::executor) struct ProjectedUpdateRow {
    /// The row's storage key.
    pub(in crate::data::executor) key: StorageKey,
    /// The row as stored before the update — the `old_value` of the emitted
    /// event and the old side of the secondary-index diff.
    pub(in crate::data::executor) current_bytes: Vec<u8>,
    /// Pre-mutation image, captured before any field changed.
    pub(in crate::data::executor) old_doc: serde_json::Value,
    /// Post-update image, with assignments and regenerated columns applied.
    pub(in crate::data::executor) doc: serde_json::Value,
    /// Pre-mutation typed image, preserving native column tags.
    pub(in crate::data::executor) old_post: nodedb_types::Value,
    /// Post-update typed image, preserving native column tags.
    pub(in crate::data::executor) post: nodedb_types::Value,
    /// The post-update image encoded in the collection's storage mode.
    pub(in crate::data::executor) updated_bytes: Vec<u8>,
    /// The valid interval the new version takes: the row's current one,
    /// changed by the bounds the SET clause names.
    pub(in crate::data::executor) valid: ValidTimeBounds,
}

/// Inputs to [`CoreLoop::project_bulk_update_rows`].
pub(in crate::data::executor) struct ProjectUpdateRows<'a> {
    pub(in crate::data::executor) database_id: u64,
    pub(in crate::data::executor) tid: u64,
    pub(in crate::data::executor) collection: &'a str,
    /// The settled apply set, in statement order.
    pub(in crate::data::executor) rows: MatchedRows<'a>,
    pub(in crate::data::executor) updates: &'a [(String, UpdateValue)],
    /// `Some` for a strict collection, whose bodies are Binary Tuples.
    pub(in crate::data::executor) strict_schema: Option<&'a StrictSchema>,
    /// Declared `PRIMARY KEY` column of a schemaless collection, `None`
    /// otherwise. `Some` makes the post-image guard below run.
    pub(in crate::data::executor) declared_primary_key: Option<&'a str>,
    /// The system time of the new versions. A `bitemporal=true` strict
    /// tuple carries it in its reserved slot. Any other body ignores it.
    /// `None` when the caller projects images it does not write.
    pub(in crate::data::executor) bitemporal_sys_from: Option<i64>,
    /// The valid-time change of the SET clause, applied to each row's
    /// current interval.
    pub(in crate::data::executor) valid_time: ValidTimeChange,
}

/// What every row of one update projects under.
#[derive(Clone, Copy)]
struct RowShape<'a> {
    database_id: u64,
    tid: u64,
    collection: &'a str,
    updates: &'a [(String, UpdateValue)],
    strict_schema: Option<&'a StrictSchema>,
    declared_primary_key: Option<&'a str>,
    bitemporal_sys_from: Option<i64>,
    valid_time: ValidTimeChange,
    /// Resolves the SRIDs assignment expressions meet.
    crs: &'a nodedb_crs::CrsContext<'a>,
}

/// The rows an update projects.
pub(in crate::data::executor) enum MatchedRows<'a> {
    /// Row keys whose current bodies are read from the store, at the
    /// current version on a bitemporal collection. A key whose row is gone
    /// is skipped.
    Stored(&'a [StorageKey]),
    /// Rows with the current bodies the caller already read, such as a
    /// transaction's own staged writes merged over the store.
    Read(Vec<(StorageKey, Vec<u8>)>),
}

impl CoreLoop {
    /// Compute the post-image of every matched row. A row deleted between the
    /// match and this pass is skipped — it is no longer in the update set. A
    /// row the engine cannot decode, re-encode, or evaluate is an error.
    pub(in crate::data::executor) fn project_bulk_update_rows(
        &self,
        p: ProjectUpdateRows<'_>,
    ) -> crate::Result<Vec<ProjectedUpdateRow>> {
        let ProjectUpdateRows {
            database_id,
            tid,
            collection,
            rows,
            updates,
            strict_schema,
            declared_primary_key,
            bitemporal_sys_from,
            valid_time,
        } = p;
        // Each post-image is a row body: it derives under the install
        // config's CRS set. A pinned write's is its proposer's.
        let crs = self.install_crs_context();
        let shape = RowShape {
            database_id,
            tid,
            collection,
            updates,
            strict_schema,
            declared_primary_key,
            bitemporal_sys_from,
            valid_time,
            crs: &crs,
        };
        let rows = match rows {
            MatchedRows::Read(rows) => rows,
            MatchedRows::Stored(keys) => {
                let mut rows = Vec::with_capacity(keys.len());
                for key in keys {
                    if let Some(current) =
                        self.current_row_body(database_id, tid, collection, key)?
                    {
                        rows.push((*key, current));
                    }
                }
                rows
            }
        };
        let mut projected = Vec::with_capacity(rows.len());
        for (key, current_bytes) in rows {
            projected.push(self.project_update_row(shape, key, current_bytes)?);
        }
        Ok(projected)
    }

    /// The post-image of one matched row whose current body is
    /// `current_bytes`.
    fn project_update_row(
        &self,
        shape: RowShape<'_>,
        key: StorageKey,
        current_bytes: Vec<u8>,
    ) -> crate::Result<ProjectedUpdateRow> {
        let RowShape {
            database_id,
            tid,
            collection,
            updates,
            strict_schema,
            declared_primary_key,
            bitemporal_sys_from,
            valid_time,
            crs,
        } = shape;
        let config_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let doc_id_owned = key.to_string();
        let doc_id = doc_id_owned.as_str();

        // Decode current value — format depends on storage mode, with the
        // row identity attached under the collection's identity column for a
        // schemaless row whose body lacks it, so this image matches the one
        // DELETE's write-gate judges. A row the statement matched but cannot
        // decode fails the statement rather than under-reporting the
        // affected count.
        //
        // The typed row is the post-image's base, so a field the statement
        // does not touch keeps its stored type. Its JSON copy drives
        // typeguards, generated columns and the index diff.
        let undecodable = || {
            crate::diag::strict_row_undecodable(collection, doc_id, "bulk_update_project");
            let identity = key.to_identity();
            crate::data::executor::strict_format::undecodable_strict_row(
                collection,
                identity.as_str(),
            )
        };
        let (mut post, mut doc) = match strict_schema {
            Some(schema) => (
                crate::data::executor::strict_format::binary_tuple_to_row_value(
                    &current_bytes,
                    schema,
                )
                .ok_or_else(undecodable)?,
                crate::data::executor::strict_format::binary_tuple_to_json(&current_bytes, schema)
                    .ok_or_else(undecodable)?,
            ),
            None => {
                // `key` is the storage key from the apply set. The
                // decoded document's identity column holds the row's
                // client-visible identity, not the storage key.
                let identity = key.to_identity();
                let typed = crate::data::executor::handlers::returning_doc::from_stored(
                    &current_bytes,
                    &identity,
                    None,
                    &self.identity_column(database_id, tid, collection),
                )?;
                let json = serde_json::Value::from(typed.clone());
                (typed, json)
            }
        };

        let identity =
            IdentitySnapshot::capture(strict_schema, declared_primary_key, updates, &doc);
        // Feeds the secondary-index SET diff for values the UPDATE drops.
        let old_doc = doc.clone();
        // All assignments see this typed pre-update snapshot — they don't
        // observe each other, matching PostgreSQL semantics.
        let eval_doc = post.clone();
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
                            detail: format!(
                                "literal assigned to \"{field}\" for document \"{doc_id}\" \
                                 of collection \"{collection}\" does not decode: {e}"
                            ),
                        })?,
                    // Division or modulo by zero fails the statement.
                    UpdateValue::Expr(expr) => expr.eval(&eval_doc, crs)?,
                };
            assign_typed(&mut post, &mut doc, &mut baseline, field, val);
        }

        // Only schemaless needs this check, and only here does a computed
        // RHS resolve to NULL — a strict collection already refuses one
        // at encode time.
        if strict_schema.is_none() {
            super::super::merge_helpers::check_declared_pk_not_null(
                collection,
                &doc,
                declared_primary_key,
            )?;
        }
        identity.check_unchanged(collection, &doc)?;

        // The post-image derives under the install config: its typeguards,
        // generated columns, declared columns and tuple schema. A pinned
        // write's are its proposer's. `strict_schema` decodes the stored row
        // in the current storage mode.
        let install = self.install_doc_config(&config_key)?;

        // Apply typeguards to the post-image, judging the assigned and
        // injected fields. Then recompute generated columns if any
        // dependency changed. A column the engine cannot recompute fails the
        // statement.
        if let Some(config) = install {
            let assigned = super::super::write_body::assigned_names(updates);
            crate::data::executor::strict_format::refuse_reserved_strict_field(
                &config.storage_mode,
                &config.name,
                crate::data::executor::enforcement::typeguard::GuardScope::Assigned(&assigned),
                std::iter::empty(),
            )?;
            if !config.crdt_enabled && !config.type_guards.is_empty() {
                crate::data::executor::enforcement::typeguard::enforce_type_guards(
                    &config.type_guards,
                    &mut doc,
                    crate::data::executor::enforcement::typeguard::GuardScope::Assigned(&assigned),
                    crs,
                )
                .map_err(crate::Error::DataPlane)?;
            }
            if !config.enforcement.generated_columns.is_empty()
                && super::super::generated::needs_recomputation(
                    updates,
                    &config.enforcement.generated_columns,
                )
            {
                super::super::generated::evaluate_generated_columns(
                    &mut doc,
                    &config.enforcement.generated_columns,
                    crs,
                )
                .map_err(crate::Error::DataPlane)?;
            }
        }

        // A declared numeric column holds the value its type stores, whether
        // the assignment was a literal or computed.
        let declared = install.map_or(&[][..], |config| config.declared_columns.as_slice());
        crate::data::executor::strict_format::coerce_declared_doc(&mut doc, declared)?;
        // Every field the JSON passes changed takes its new value. Every
        // other field keeps its typed value.
        finish_post_image(&mut post, &baseline, &doc, declared)?;
        // A strict row encodes under the install config's schema. A pin
        // older than the stored row's layout refuses the statement. The row
        // decoded under the current schema, so a column it added after the
        // install schema reads as null and is dropped.
        let rewrite = match strict_schema {
            Some(_) => self.write_rewrite_schema(&config_key, &current_bytes)?,
            None => None,
        };
        if let Some(schema) = rewrite {
            retain_fields(&mut post, &mut doc, |field| {
                rewrite_keeps_field(schema, field, assigns(updates, field))
            });
        }
        let encode_schema = rewrite.or(strict_schema);

        // The new version keeps the row's current interval except for the
        // bounds the SET clause names.
        let valid = self.resolve_valid_time(
            ValidTimeRow {
                database_id,
                tid,
                collection,
                key: &key,
            },
            self.install_is_bitemporal(database_id, tid, collection)?,
            valid_time,
        )?;

        // Re-encode — format depends on storage mode. An encode error
        // carries its own typed cause, such as a field the strict schema
        // does not declare.
        // A bitemporal strict tuple stamps the version's system time and
        // valid interval, as the point update encodes it.
        let updated_bytes = match (encode_schema, bitemporal_sys_from) {
            (Some(schema), Some(sys_from)) if schema.bitemporal => {
                crate::data::executor::strict_format::value_to_binary_tuple_bitemporal(
                    &post,
                    schema,
                    sys_from,
                    valid.from_ms,
                    valid.until_ms,
                    collection,
                )?
            }
            (Some(schema), _) => crate::data::executor::strict_format::value_to_binary_tuple(
                &post, schema, collection,
            )?,
            (None, _) => doc_format::encode_typed_resolved_body(&post)?,
        };

        // Evaluate table CHECK constraints against the fully coerced/generated
        // post-image BEFORE any row in the bulk update is persisted.
        self.check_row_constraints(&config_key, &post)
            .map_err(crate::Error::DataPlane)?;

        Ok(ProjectedUpdateRow {
            key,
            current_bytes,
            old_doc,
            doc,
            old_post: eval_doc,
            post,
            updated_bytes,
            valid,
        })
    }
}

impl CoreLoop {
    /// Run every per-row gate over the whole projected set: the state and
    /// transition rules, the period lock on both images and the write policy
    /// on the post-image. The apply loop
    /// commits one row at a time, so a gate judged there refuses after the
    /// rows ahead of it landed.
    pub(in crate::data::executor) fn gate_bulk_update_rows(
        &self,
        task: &crate::data::executor::task::ExecutionTask,
        tid: u64,
        collection: &str,
        rows: &[ProjectedUpdateRow],
        rls_write_check: &nodedb_types::RlsWriteCheck,
        resolved_sum_targets: &[nodedb_physical::physical_plan::ResolvedSumTarget],
    ) -> Result<(), crate::bridge::envelope::ErrorCode> {
        let database_id = task.request.database_id.as_u64();
        let config_key = (
            task.request.database_id,
            TenantId::new(tid),
            collection.to_string(),
        );
        // The judged config: a pinned write judges by its proposer's rules.
        let enforcement = self
            .judged_doc_config(&config_key)
            .map(|config| &config.enforcement);
        let period_lock = enforcement.and_then(|enforcement| enforcement.period_lock.as_ref());
        for row in rows {
            // The collection's state and transition rules judge the change
            // from the stored row to its post-image.
            if let Some(enforcement) = enforcement {
                use crate::data::executor::enforcement::update_transitions::{
                    UpdateTransitionRules, check_update_transitions,
                };
                check_update_transitions(
                    collection,
                    UpdateTransitionRules::of(enforcement),
                    &row.old_post,
                    &row.post,
                    &task.request.user_roles,
                    &self.crs_context(),
                )?;
            }
            // A closed period refuses an edit to a row it holds, and an edit
            // that assigns the period column into it.
            if let Some(lock) = period_lock {
                for (image, encoding) in [
                    (&row.current_bytes, PeriodDocEncoding::Stored),
                    (&row.updated_bytes, PeriodDocEncoding::Installed),
                ] {
                    self.check_period_lock_at(
                        database_id,
                        tid,
                        collection,
                        image,
                        encoding,
                        lock,
                        resolved_sum_targets,
                    )?;
                }
            }
            crate::data::executor::handlers::rls_write_gate::admit_row(
                rls_write_check,
                &row.old_doc,
                tid,
                collection,
                &self.crs_context(),
            )?;
            crate::data::executor::handlers::rls_write_gate::admit_row(
                rls_write_check,
                &row.doc,
                tid,
                collection,
                &self.crs_context(),
            )?;
        }
        Ok(())
    }
}
