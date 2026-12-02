// SPDX-License-Identifier: BUSL-1.1

//! Shared match-and-resolve pass for `DocumentOp::UpdateFromJoin`.
//!
//! Split out of `update_from_join.rs` to keep each file within the size limit.
//! Scans the target collection, joins each row against the pre-built source
//! join-map, evaluates the `SET` assignments against the merged document,
//! recomputes generated columns, and encodes each matched row's post-image —
//! WITHOUT touching storage. Both the write path and the COMMIT-time RESOLVE
//! pass consume the resulting [`ResolvedUpdateRow`]s, so the two can never
//! diverge on which rows match or what post-image each carries (mirrors how
//! `collect_merge_plan` is shared between the MERGE resolve and apply passes).

use nodedb_types::columnar::StrictSchema;

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::join_source_map::JoinSource;
use crate::data::executor::handlers::transaction::redo_apply::{assigns, rewrite_keeps_field};
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::{UpdateValue, ValidTimeBounds};
use nodedb_types::{StorageKey, Value};

use super::typed_post_image::{assign_typed, finish_post_image, retain_fields};
use super::update_from_join::ResolvedUpdateRow;

/// Shared per-row context for [`CoreLoop::classify_update_from_join_row`],
/// avoiding redundant config/CRS lookups across target rows.
pub(in crate::data::executor) struct UpdateFromJoinRowCtx<'a> {
    pub target_collection: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub updates: &'a [(String, UpdateValue)],
    pub source_map: &'a JoinSource,
    pub strict_schema: Option<&'a StrictSchema>,
    pub install: Option<&'a crate::engine::document::store::CollectionConfig>,
    pub crs: &'a nodedb_crs::CrsContext<'a>,
    pub config_key: &'a (DatabaseId, TenantId, String),
    pub declared_primary_key: Option<&'a str>,
    pub sys_from: i64,
}

/// Extract `column` from a decoded target document, falling back to the
/// trailing segment of a dotted column name (`alias.field`).
fn target_join_key<'a>(row: &'a Value, column: &str) -> Option<&'a Value> {
    if let Some(v) = row.get(column) {
        return Some(v);
    }
    column.rsplit_once('.').and_then(|(_, bare)| row.get(bare))
}

/// Borrowed inputs for [`CoreLoop::collect_update_from_join_rows`], bundled to
/// keep the shared classifier's signature within argument limits.
pub(in crate::data::executor) struct CollectUpdateRows<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub target_collection: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub updates: &'a [(String, UpdateValue)],
    pub source_map: &'a JoinSource,
    pub target_filters: &'a [ScanFilter],
    pub strict_schema: Option<&'a StrictSchema>,
    pub config_key: &'a (DatabaseId, TenantId, String),
    /// Declared `PRIMARY KEY` column of a schemaless target, `None`
    /// otherwise. `Some` makes the post-image guard below run.
    pub declared_primary_key: Option<&'a str>,
    /// The system time the statement's new versions land at. A
    /// `bitemporal=true` strict target encodes it into each tuple.
    pub sys_from: i64,
    /// The ordinal the target rows are matched at: `None` for each row's
    /// current version, `Some` for a transaction block's snapshot.
    pub target_cut: Option<i64>,
}

impl CoreLoop {
    /// Resolve every target row matched by the join into its post-image without
    /// writing. Shared by the write path and the RESOLVE pass.
    pub(in crate::data::executor) fn collect_update_from_join_rows(
        &self,
        ctx: CollectUpdateRows<'_>,
    ) -> crate::Result<Vec<ResolvedUpdateRow>> {
        let CollectUpdateRows {
            task,
            tid,
            target_collection,
            source_alias,
            target_join_col,
            updates,
            source_map,
            target_filters,
            strict_schema,
            config_key,
            declared_primary_key,
            sys_from,
            target_cut,
        } = ctx;
        let database_id = task.request.database_id.as_u64();
        let txn_id = task.request.txn_id;
        let target_coll_key: (DatabaseId, TenantId, String) = (
            task.request.database_id,
            TenantId::new(tid),
            target_collection.to_string(),
        );

        let target_rows = match txn_id {
            Some(txn_id) => {
                self.txn_matching_rows(txn_id, &target_coll_key, target_filters, target_cut)?
            }
            None => self.matching_rows_at(
                database_id,
                tid,
                target_collection,
                target_filters,
                target_cut,
            )?,
        };

        let mut rows: Vec<ResolvedUpdateRow> = Vec::new();
        let crs = self.install_crs_context();
        let install = self.install_doc_config(config_key)?;
        let row_ctx = UpdateFromJoinRowCtx {
            target_collection,
            source_alias,
            target_join_col,
            updates,
            source_map,
            strict_schema,
            install,
            crs: &crs,
            config_key,
            declared_primary_key,
            sys_from,
        };
        for (key, current_bytes) in target_rows {
            if let Some(resolved) = self.classify_update_from_join_row(
                &row_ctx,
                key,
                current_bytes,
                ValidTimeBounds::ALL_TIME,
            )? {
                rows.push(resolved);
            }
        }
        Ok(rows)
    }

    /// Classify and resolve one target row for `UPDATE ... FROM`. Returns
    /// `Ok(None)` when the row's join key matches no source row.
    pub(in crate::data::executor) fn classify_update_from_join_row(
        &self,
        ctx: &UpdateFromJoinRowCtx<'_>,
        key: StorageKey,
        current_bytes: Vec<u8>,
        valid: ValidTimeBounds,
    ) -> crate::Result<Option<ResolvedUpdateRow>> {
        let UpdateFromJoinRowCtx {
            target_collection,
            source_alias,
            target_join_col,
            updates,
            source_map,
            strict_schema,
            install,
            crs,
            config_key,
            declared_primary_key,
            sys_from,
        } = *ctx;

        let undecodable = || {
            crate::diag::strict_row_undecodable(
                target_collection,
                &key.to_string(),
                "update_from_join_collect",
            );
            let identity = key.to_identity();
            super::super::strict_format::undecodable_strict_row(
                target_collection,
                identity.as_str(),
            )
        };
        let (mut post, mut target_doc) = if let Some(schema) = strict_schema {
            (
                super::super::strict_format::binary_tuple_to_row_value(&current_bytes, schema)
                    .ok_or_else(undecodable)?,
                super::super::strict_format::binary_tuple_to_json(&current_bytes, schema)
                    .ok_or_else(undecodable)?,
            )
        } else {
            (
                doc_format::decode_document_value(&current_bytes)?,
                doc_format::decode_document(&current_bytes)?,
            )
        };
        let mut baseline = target_doc.clone();

        let source_doc = match source_map.probe(target_join_key(&post, target_join_col))? {
            Some(row) => &row.doc,
            None => return Ok(None),
        };

        let mut merged = target_doc.clone();
        if let (Some(merged_obj), Some(src_obj)) = (merged.as_object_mut(), source_doc.as_object())
        {
            for (k, v) in src_obj {
                merged_obj.insert(format!("{source_alias}.{k}"), v.clone());
            }
        }
        let merged_ndb: nodedb_types::Value = merged.clone().into();
        let identity = super::identity_guard::IdentitySnapshot::capture(
            strict_schema,
            declared_primary_key,
            updates,
            &target_doc,
        );

        for (field, update_val) in updates {
            let val: nodedb_types::Value =
                match update_val {
                    UpdateValue::Literal(bytes) => nodedb_types::value_from_msgpack(bytes)
                        .map_err(|e| crate::Error::Serialization {
                            format: "msgpack".into(),
                            detail: format!(
                                "literal assigned to \"{field}\" for document \"{key}\" \
                             of collection \"{target_collection}\" does not decode: {e}"
                            ),
                        })?,
                    UpdateValue::Expr(expr) => {
                        expr.eval(&merged_ndb, crs).map_err(crate::Error::from)?
                    }
                };
            assign_typed(&mut post, &mut target_doc, &mut baseline, field, val);
        }

        if strict_schema.is_none() {
            super::merge_helpers::check_declared_pk_not_null(
                target_collection,
                &target_doc,
                declared_primary_key,
            )?;
        }
        identity.check_unchanged(target_collection, &target_doc)?;

        if let Some(config) = install {
            let assigned = super::write_body::assigned_names(updates);
            crate::data::executor::strict_format::refuse_reserved_strict_field(
                &config.storage_mode,
                &config.name,
                crate::data::executor::enforcement::typeguard::GuardScope::Assigned(&assigned),
                std::iter::empty(),
            )?;
            if !config.crdt_enabled && !config.type_guards.is_empty() {
                crate::data::executor::enforcement::typeguard::enforce_type_guards(
                    &config.type_guards,
                    &mut target_doc,
                    crate::data::executor::enforcement::typeguard::GuardScope::Assigned(&assigned),
                    crs,
                )
                .map_err(crate::Error::DataPlane)?;
            }
            if !config.enforcement.generated_columns.is_empty()
                && super::generated::needs_recomputation(
                    updates,
                    &config.enforcement.generated_columns,
                )
            {
                super::generated::evaluate_generated_columns(
                    &mut target_doc,
                    &config.enforcement.generated_columns,
                    crs,
                )
                .map_err(crate::Error::DataPlane)?;
            }
        }

        super::super::strict_format::coerce_declared_doc(
            &mut target_doc,
            install.map_or(&[][..], |config| config.declared_columns.as_slice()),
        )?;

        finish_post_image(
            &mut post,
            &baseline,
            &target_doc,
            install.map_or(&[][..], |config| config.declared_columns.as_slice()),
        )?;

        let rewrite = match strict_schema {
            Some(_) => self.write_rewrite_schema(config_key, &current_bytes)?,
            None => None,
        };
        if let Some(schema) = rewrite {
            retain_fields(&mut post, &mut target_doc, |field| {
                rewrite_keeps_field(schema, field, assigns(updates, field))
            });
        }
        let encode_schema = rewrite.or(strict_schema);

        let updated_bytes = if let Some(schema) = encode_schema {
            let ndb_val = &post;
            if schema.bitemporal {
                super::super::strict_format::value_to_binary_tuple_bitemporal(
                    ndb_val,
                    schema,
                    sys_from,
                    valid.from_ms,
                    valid.until_ms,
                    target_collection,
                )?
            } else {
                super::super::strict_format::value_to_binary_tuple(
                    ndb_val,
                    schema,
                    target_collection,
                )?
            }
        } else {
            doc_format::encode_typed_resolved_body(&post)?
        };

        Ok(Some(ResolvedUpdateRow {
            key,
            body: updated_bytes,
            old_body: current_bytes,
            doc: target_doc,
        }))
    }
}
