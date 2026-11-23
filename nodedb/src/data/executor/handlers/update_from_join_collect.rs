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
use nodedb_physical::physical_plan::UpdateValue;

use super::update_from_join::ResolvedUpdateRow;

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
        // Read the TARGET at `target_cut`. An autocommit read takes committed
        // storage only. A block's statement-time RESOLVE carries its
        // transaction and folds the rows staged earlier in it.
        let txn_id = task.request.txn_id;
        let target_coll_key: (DatabaseId, TenantId, String) = (
            task.request.database_id,
            TenantId::new(tid),
            target_collection.to_string(),
        );

        // Scan the target collection for rows passing the target-only filters,
        // folded with the transaction's staging overlay. The scan yields each
        // matched row's body at the cut (overlay put superseding base, staged
        // insert appended), so the body is used directly — a base `sparse.get`
        // would miss a row this transaction only staged.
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
        // Each post-image is a row body: it derives under the install
        // config and its CRS set. A pinned write's are its proposer's.
        // `strict_schema` decodes the stored rows in the current storage mode.
        let crs = self.install_crs_context();
        let install = self.install_doc_config(config_key)?;
        for (key, current_bytes) in target_rows {
            // A row the statement matched but cannot decode fails the
            // statement. Skipping it leaves the row untouched under a smaller
            // affected count that reports success.
            // The typed row is the post-image's base, so a field the statement
            // does not touch keeps its stored type. Its JSON copy drives the
            // join probe, expressions, typeguards and generated columns.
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
            // The JSON each field holds before the JSON-only passes below,
            // so the reconcile step can tell which fields those passes changed.
            let mut baseline = target_doc.clone();

            // Extract the join key from the target document.
            // The source row whose join key a WHERE `=` would match. A
            // target row with no such row is not updated.
            let source_doc = match source_map.probe(target_doc.get(target_join_col)) {
                Some(row) => &row.doc,
                None => continue,
            };

            // Build a merged document for expression evaluation:
            // target fields are bare; source fields are qualified as "alias.field".
            let mut merged = target_doc.clone();
            if let (Some(merged_obj), Some(src_obj)) =
                (merged.as_object_mut(), source_doc.as_object())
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

            // Apply SET assignments evaluated against the merged document. A
            // literal decodes to its typed value, which keeps a UUID, an
            // instant, a decimal and bytes typed; the JSON copy takes its JSON.
            for (field, update_val) in updates {
                let val: nodedb_types::Value = match update_val {
                    UpdateValue::Literal(bytes) => nodedb_types::value_from_msgpack(bytes)
                        .map_err(|e| crate::Error::Serialization {
                            format: "msgpack".into(),
                            detail: format!(
                                "literal assigned to \"{field}\" for document \"{key}\" \
                                 of collection \"{target_collection}\" does not decode: {e}"
                            ),
                        })?,
                    // Division or modulo by zero fails the statement.
                    UpdateValue::Expr(expr) => {
                        expr.eval(&merged_ndb, &crs).map_err(crate::Error::from)?
                    }
                };
                let json = serde_json::Value::from(val.clone());
                if let Some(baseline_obj) = baseline.as_object_mut() {
                    baseline_obj.insert(field.clone(), json.clone());
                }
                if let Some(target_obj) = target_doc.as_object_mut() {
                    target_obj.insert(field.clone(), json);
                }
                if let nodedb_types::Value::Object(post_obj) = &mut post {
                    post_obj.insert(field.clone(), val);
                }
            }

            // Only schemaless needs this check, and only here does a computed
            // RHS resolve to NULL — a strict collection already refuses one
            // at encode time.
            if strict_schema.is_none() {
                super::merge_helpers::check_declared_pk_not_null(
                    target_collection,
                    &target_doc,
                    declared_primary_key,
                )?;
            }
            identity.check_unchanged(target_collection, &target_doc)?;

            // Apply typeguards to the post-image, judging the assigned and
            // injected fields. Then recompute generated columns if any
            // dependency changed. A column the engine cannot recompute fails
            // the statement.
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
                        crate::data::executor::enforcement::typeguard::GuardScope::Assigned(
                            &assigned,
                        ),
                        &crs,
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
                        &crs,
                    )
                    .map_err(crate::Error::DataPlane)?;
                }
            }

            // A declared numeric column holds the value its type stores,
            // whether the assignment was a literal or computed.
            super::super::strict_format::coerce_declared_doc(
                &mut target_doc,
                install.map_or(&[][..], |config| config.declared_columns.as_slice()),
            )?;

            // Every field the JSON passes above changed (an injected default, a
            // generated column, a coerced declared number) takes its new value;
            // every other field keeps its typed value.
            reconcile_post_image(&mut post, &baseline, &target_doc);

            // A strict row encodes under the install config's schema. A pin
            // older than the stored row's layout refuses the statement. The
            // row decoded under the current schema, so a column it added
            // after the install schema reads as null and is dropped.
            let rewrite = match strict_schema {
                Some(_) => self.write_rewrite_schema(config_key, &current_bytes)?,
                None => None,
            };
            if let Some(schema) = rewrite {
                let keeps =
                    |field: &String| rewrite_keeps_field(schema, field, assigns(updates, field));
                if let nodedb_types::Value::Object(fields) = &mut post {
                    fields.retain(|field, _| keeps(field));
                }
                if let Some(fields) = target_doc.as_object_mut() {
                    fields.retain(|field, _| keeps(field));
                }
            }
            let encode_schema = rewrite.or(strict_schema);

            // Re-encode the post-image (strict Binary Tuple or MessagePack).
            // An encode error carries its own typed cause, such as a field the
            // strict schema does not declare.
            let updated_bytes = if let Some(schema) = encode_schema {
                let ndb_val = &post;
                if schema.bitemporal {
                    // The version's system time lives in a bitemporal tuple,
                    // valid for all time, as a point update encodes it.
                    super::super::strict_format::value_to_binary_tuple_bitemporal(
                        ndb_val,
                        schema,
                        sys_from,
                        i64::MIN,
                        i64::MAX,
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

            // The storage key came typed off the target scan; the write-set
            // reindex and the expanded `PointPut`'s identity (RESOLVE path)
            // both need it, so it's carried through rather than re-parsed.
            rows.push(ResolvedUpdateRow {
                key,
                body: updated_bytes,
                old_body: current_bytes,
                doc: target_doc,
            });
        }
        Ok(rows)
    }
}

/// Bring the typed post-image in line with its JSON copy after the JSON-only
/// passes. `baseline` is the JSON each field held before those passes. A
/// field whose JSON the passes changed, or added, takes the JSON's value; a
/// field the JSON dropped is dropped. A field the passes left alone keeps
/// its typed value.
fn reconcile_post_image(
    post: &mut nodedb_types::Value,
    baseline: &serde_json::Value,
    json: &serde_json::Value,
) {
    let (nodedb_types::Value::Object(typed), Some(json)) = (post, json.as_object()) else {
        return;
    };
    typed.retain(|field, _| json.contains_key(field));
    for (field, value) in json {
        let unchanged =
            typed.contains_key(field) && baseline.get(field).is_some_and(|before| before == value);
        if !unchanged {
            typed.insert(field.clone(), nodedb_types::Value::from(value.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_untouched_typed_field_keeps_its_type_and_a_changed_one_follows_json() {
        let uuid = nodedb_types::Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
        let mut post = nodedb_types::Value::Object(
            [
                ("u".to_string(), uuid.clone()),
                ("n".to_string(), nodedb_types::Value::Integer(1)),
                ("gone".to_string(), nodedb_types::Value::Integer(2)),
            ]
            .into(),
        );
        let baseline = serde_json::json!({
            "u": "550e8400-e29b-41d4-a716-446655440000",
            "n": 1,
            "gone": 2,
        });
        let json = serde_json::json!({
            "u": "550e8400-e29b-41d4-a716-446655440000",
            "n": 5,
            "added": true,
        });
        reconcile_post_image(&mut post, &baseline, &json);
        assert_eq!(post.get("u"), Some(&uuid));
        assert_eq!(post.get("n"), Some(&nodedb_types::Value::Integer(5)));
        assert_eq!(post.get("added"), Some(&nodedb_types::Value::Bool(true)));
        assert_eq!(post.get("gone"), None);
    }
}
