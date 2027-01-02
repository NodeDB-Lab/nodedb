// SPDX-License-Identifier: BUSL-1.1

//! The leader-side check that a plan's materialized-sum resolution still covers
//! the rows the write actually matched.
//!
//! A predicate-driven write (`BulkUpdate`, `BulkDelete`, `TRUNCATE`,
//! `UPDATE ... FROM`) carries a resolution the Control Plane derived from a
//! reconnaissance scan taken BEFORE execution. Between that scan and this apply,
//! a concurrent write can add a row with a join value the scan never saw, or
//! rewrite a matched row's join key. Folding such a row would address a target
//! the plan carries no surrogate for — and the fold's own
//! `MaterializedSumTargetNotFound` fires only once the statement is already
//! part-written, leaving a stored total that disagrees with the `SUM(...)` over
//! the source rows.
//!
//! So the leader re-derives the join-key set from the rows it matched and
//! answers `ErrorCode::OllpRetryRequired` BEFORE any write, exactly as the
//! surrogate-set and implicit-edge OLLP verifications in
//! [`crate::data::executor::handlers::bulk_dml`] do — same leader-only gate,
//! same "return without writing" contract, same retry code the coordinator
//! re-recons on. Followers accept the leader's decision: a follower whose redb
//! snapshot lags would re-derive a different set and poison an attempt that is
//! valid on the leader.
//!
//! # Coverage, not equality
//!
//! The surrogate-set check compares for EQUALITY because the predicted set IS
//! the set every replica applies to. This resolution is a lookup TABLE, not an
//! apply set: an entry the write turns out not to need costs one unused
//! surrogate, while an entry it needs and does not have is the wrong total. So
//! the guard is coverage — every join value the matched rows require must be
//! present — which fires on exactly the drift that corrupts a total and never on
//! drift that cannot.
//!
//! # Coverage is demanded only of the bindings THIS core applies
//!
//! A binding whose target does not share the source's vShard is applied by a
//! sibling `ApplyBalanceDelta` task, and the Control Plane records that by
//! REMOVING its join values from the resolution. Those values are missing on
//! purpose, so checking them would report a divergence every single time and
//! the coordinator would re-recon, resolve, remove them again, and resubmit
//! forever. They are covered instead by the settlement's own read-set entry,
//! which this core validates through the ordinary Calvin OCC path — same
//! "abort before any mutation" contract, on the images the shipped deltas were
//! actually folded from.

use nodedb_physical::physical_plan::{ResolvedSumTarget, UpdateValue};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::document::read::decode::decode_scanned_value;
use crate::types::{DatabaseId, TenantId};

/// Scope of one divergence check.
pub(in crate::data::executor) struct SumTargetCheck<'a> {
    pub database_id: u64,
    pub tid: u64,
    /// The SOURCE collection the statement writes — the one whose bindings
    /// decide which join column each matched row is read on.
    pub collection: &'a str,
    /// The statement's `SET` assignments, so an update that rewrites a join
    /// column is checked against the target it moves rows ONTO as well. Empty
    /// for a delete-shaped statement, and for a caller that hands in the
    /// post-images itself.
    pub updates: &'a [(String, UpdateValue)],
    /// The resolution the plan carried.
    pub resolved: &'a [ResolvedSumTarget],
}

impl CoreLoop {
    /// Whether the carried resolution fails to cover the join values `rows`
    /// require.
    ///
    /// `rows` are already-decoded row images. A collection that declares no
    /// materialized-sum binding diverges vacuously: it returns `false` without
    /// reading anything.
    pub(in crate::data::executor) fn sum_targets_diverged(
        &self,
        check: &SumTargetCheck<'_>,
        rows: &[nodedb_types::Value],
    ) -> bool {
        let crs = self.crs_context();
        let key = (
            DatabaseId::new(check.database_id),
            TenantId::new(check.tid),
            check.collection.to_string(),
        );
        // The bindings read the judged config: a pinned write folds by its
        // proposer's bindings.
        let Some(config) = self.judged_doc_config(&key) else {
            return false;
        };
        // A name that will not de-qualify fails the statement in the write
        // path with the same typed error. That is not a prediction drift, and
        // reporting it as one would retry the same failing statement forever.
        let Ok(source) = nodedb_types::CollectionKey::from_qualified_str(
            DatabaseId::new(check.database_id),
            check.collection,
        ) else {
            return false;
        };
        let has_co_resident = config
            .enforcement
            .materialized_sum_sources
            .iter()
            .any(|b| crate::query::sum_target_is_co_resident(source, &b.target_collection));
        if !has_co_resident {
            return false;
        }
        // When `updates` is non-empty, derive coerced post-images (including
        // generated columns and declared-type rounding) matching Control-Plane
        // `predicate_images` so rounded join keys (`1.05 * 1.1 -> 1.16` under
        // `DECIMAL(10,2)`) and generated join columns agree across both planes.
        // An assignment that fails to evaluate or coerce fails in the write
        // path itself — not a prediction drift.
        let combined_rows = if check.updates.is_empty() {
            None
        } else {
            let mut combined = Vec::with_capacity(rows.len() * 2);
            for row in rows {
                combined.push(row.clone());
                let Ok(mut post) =
                    crate::query::apply_update_assignments_value(row, check.updates, &crs)
                else {
                    return false;
                };
                if materialize_and_coerce_for_divergence(config, &mut post, &crs).is_err() {
                    return false;
                }
                combined.push(post);
            }
            Some(combined)
        };
        let (eval_updates, eval_rows) = match combined_rows.as_deref() {
            Some(combined) => (&[][..], combined),
            None => (check.updates, rows),
        };
        for binding in &config.enforcement.materialized_sum_sources {
            // A CROSS-SHARD binding's join values are deliberately ABSENT from
            // the resolution: the Control Plane settled their deltas at plan
            // time and removed them, which is how this core knows not to apply
            // them itself. Demanding coverage for them would report every such
            // statement as diverged, and the coordinator would re-recon and
            // resubmit a plan that omits them again — a livelock, not a retry.
            //
            // Their drift is caught by the settlement's own OCC read-set entry
            // instead: the images the shipped deltas were folded from are
            // stamped as a read, and this core votes ABORT before any mutation
            // if they have moved.
            if !crate::query::sum_target_is_co_resident(source, &binding.target_collection) {
                continue;
            }
            // An assignment that will not evaluate fails the statement in the
            // write path, on the same row and with the same typed error. It is
            // not a prediction drift, so it must not be reported as one — a
            // retry would re-run the same failing expression forever.
            let Ok(required) =
                crate::query::binding_join_keys_value(binding, eval_updates, eval_rows, &crs)
            else {
                continue;
            };
            if let Some(missing) = crate::query::missing_join_key(
                &binding.target_collection,
                &required,
                check.resolved,
            ) {
                tracing::debug!(
                    core = self.core_id,
                    collection = %check.collection,
                    target = %binding.target_collection,
                    join_column = %binding.join_column,
                    %missing,
                    "materialized-sum resolution no longer covers the matched rows"
                );
                return true;
            }
        }
        false
    }

    /// Same check, over rows named by their storage keys.
    ///
    /// Each row is read and decoded in the collection's own encoding — a strict
    /// collection stores Binary Tuples the schemaless decoder cannot read. A row
    /// that is already gone, or whose body will not decode, carries no join
    /// value: the write path reaches the same conclusion about it, and a body
    /// that is genuinely corrupt fails there rather than being laundered into a
    /// retry here.
    pub(in crate::data::executor) fn sum_targets_diverged_for_ids(
        &self,
        check: &SumTargetCheck<'_>,
        doc_ids: &[nodedb_types::StorageKey],
    ) -> bool {
        if !self.declares_materialized_sums(check) {
            return false;
        }
        let mut rows: Vec<nodedb_types::Value> = Vec::with_capacity(doc_ids.len());
        for key in doc_ids {
            let Ok(Some(bytes)) =
                self.current_row_body(check.database_id, check.tid, check.collection, key)
            else {
                continue;
            };
            if let Some(row) = self.decode_source_row(check, &bytes) {
                rows.push(row);
            }
        }
        self.sum_targets_diverged(check, &rows)
    }

    /// Decode one stored row of the checked collection into a document.
    ///
    /// Public to the executor so a handler that already holds a row's stored
    /// bytes — a matched pre-image it read for its own reasons — can feed the
    /// check without a second read.
    pub(in crate::data::executor) fn decode_source_row(
        &self,
        check: &SumTargetCheck<'_>,
        body: &[u8],
    ) -> Option<nodedb_types::Value> {
        let format = self.sparse_body_format(
            DatabaseId::new(check.database_id),
            TenantId::new(check.tid),
            check.collection,
        );
        decode_scanned_value(body, format.as_format_ref()).ok()
    }

    /// Whether the checked collection drives any materialized-sum binding.
    ///
    /// The gate that keeps this whole path free for the collections — nearly all
    /// of them — that declare nothing: no read, no decode, no fold.
    pub(in crate::data::executor) fn declares_materialized_sums(
        &self,
        check: &SumTargetCheck<'_>,
    ) -> bool {
        let key = (
            DatabaseId::new(check.database_id),
            TenantId::new(check.tid),
            check.collection.to_string(),
        );
        self.judged_doc_config(&key)
            .is_some_and(|config| !config.enforcement.materialized_sum_sources.is_empty())
    }
}

/// Evaluate generated columns and apply declared-type coercion to a predicted
/// post-image, matching Control-Plane `SourceCoercer::coerce_row` and the
/// Data-Plane write path.
fn materialize_and_coerce_for_divergence(
    config: &crate::engine::document::store::CollectionConfig,
    row: &mut nodedb_types::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if !matches!(row, nodedb_types::Value::Object(_)) {
        return Ok(());
    }
    let specs = &config.enforcement.generated_columns;
    if !specs.is_empty() {
        let order = crate::data::executor::handlers::generated::topological_sort(specs)
            .map_err(crate::Error::DataPlane)?;
        for idx in order {
            let spec = &specs[idx];
            let value = spec.expr.eval(row, crs).map_err(crate::Error::from)?;
            if let nodedb_types::Value::Object(fields) = row {
                fields.insert(spec.name.clone(), value);
            }
        }
    }
    let nodedb_types::Value::Object(fields) = row else {
        return Ok(());
    };
    if let nodedb_physical::physical_plan::StorageMode::Strict { schema } = &config.storage_mode {
        crate::data::executor::strict_format::coerce_strict_row(fields, schema)?;
    }
    crate::data::executor::strict_format::coerce_declared_row(fields, &config.declared_columns)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::document::store::CollectionConfig;
    use nodedb_physical::physical_plan::{
        GeneratedColumnSpec, MaterializedSumBinding, StorageMode,
    };
    use nodedb_query::expr::{BinaryOp, SqlExpr};
    use nodedb_types::columnar::{ColumnDef, ColumnType, DecimalTypmod, StrictSchema};
    use nodedb_types::{CollectionKey, Surrogate, Value};
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    use std::str::FromStr;

    fn coresident_source(target: &str) -> String {
        let tv = CollectionKey::from_bare(DatabaseId::DEFAULT, target).vshard();
        (0..10_000)
            .map(|i| format!("div_src_{i}"))
            .find(|c| CollectionKey::from_bare(DatabaseId::DEFAULT, c).vshard() == tv)
            .expect("co-resident source")
    }

    #[test]
    fn co_resident_divergence_check_coerces_decimal_join_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) =
            crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
        let target = "div_tgt";
        let source = coresident_source(target);
        let typmod = DecimalTypmod::new(10, 2).expect("typmod");
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("k", ColumnType::Decimal(Some(typmod))),
            ColumnDef::nullable("amt", ColumnType::Decimal(Some(typmod))),
        ])
        .expect("schema");
        let mut cfg = CollectionConfig::new(&source);
        cfg.storage_mode = StorageMode::Strict { schema };
        cfg.enforcement
            .materialized_sum_sources
            .push(MaterializedSumBinding {
                target_collection: target.to_string(),
                target_column: "balance".to_string(),
                join_column: "k".to_string(),
                value_expr: SqlExpr::Column("amt".to_string()),
                declared_primary_key: Some("k".to_string()),
            });
        core.doc_configs
            .insert((DatabaseId::DEFAULT, TenantId::new(1), source.clone()), cfg);

        let updates = vec![(
            "k".to_string(),
            UpdateValue::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("k".to_string())),
                op: BinaryOp::Mul,
                right: Box::new(SqlExpr::Literal(Value::Decimal(
                    Decimal::from_str("1.1").expect("1.1"),
                ))),
            }),
        )];
        let row = Value::Object(HashMap::from([
            ("id".to_string(), Value::Integer(1)),
            (
                "k".to_string(),
                Value::Decimal(Decimal::from_str("1.05").expect("1.05")),
            ),
            (
                "amt".to_string(),
                Value::Decimal(Decimal::from_str("10.00").expect("10.00")),
            ),
        ]));
        let resolved_coerced = vec![
            ResolvedSumTarget::new(target, "1.05", Surrogate::new(1)),
            ResolvedSumTarget::new(target, "1.16", Surrogate::new(2)),
        ];
        let check = SumTargetCheck {
            database_id: 0,
            tid: 1,
            collection: &source,
            updates: &updates,
            resolved: &resolved_coerced,
        };
        assert!(
            !core.sum_targets_diverged(&check, std::slice::from_ref(&row)),
            "1.05 * 1.1 rounds to 1.16 under DECIMAL(10,2), matching plan resolution"
        );

        let missing = SumTargetCheck {
            resolved: &resolved_coerced[..1],
            ..check
        };
        assert!(
            core.sum_targets_diverged(&missing, std::slice::from_ref(&row)),
            "missing coerced target 1.16 must report divergence"
        );
    }

    #[test]
    fn co_resident_divergence_check_evaluates_generated_join_column() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) =
            crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
        let target = "div_gen_tgt";
        let source = coresident_source(target);
        let mut cfg = CollectionConfig::new(&source);
        cfg.enforcement.generated_columns.push(GeneratedColumnSpec {
            name: "acct".to_string(),
            expr: SqlExpr::Function {
                name: "lower".to_string(),
                args: vec![SqlExpr::Column("raw_acct".to_string())],
            },
            depends_on: vec!["raw_acct".to_string()],
        });
        cfg.enforcement
            .materialized_sum_sources
            .push(MaterializedSumBinding {
                target_collection: target.to_string(),
                target_column: "balance".to_string(),
                join_column: "acct".to_string(),
                value_expr: SqlExpr::Column("amt".to_string()),
                declared_primary_key: Some("id".to_string()),
            });
        core.doc_configs
            .insert((DatabaseId::DEFAULT, TenantId::new(1), source.clone()), cfg);

        let updates = vec![(
            "raw_acct".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_typed_msgpack(&Value::String("B".into())).expect("encode"),
            ),
        )];
        let row = Value::Object(HashMap::from([
            ("raw_acct".to_string(), Value::String("A".into())),
            ("acct".to_string(), Value::String("a".into())),
            ("amt".to_string(), Value::Integer(10)),
        ]));
        let only_a = vec![ResolvedSumTarget::new(target, "a", Surrogate::new(1))];
        let both = vec![
            ResolvedSumTarget::new(target, "a", Surrogate::new(1)),
            ResolvedSumTarget::new(target, "b", Surrogate::new(2)),
        ];
        assert!(core.sum_targets_diverged(
            &SumTargetCheck {
                database_id: 0,
                tid: 1,
                collection: &source,
                updates: &updates,
                resolved: &only_a,
            },
            std::slice::from_ref(&row),
        ));
        assert!(!core.sum_targets_diverged(
            &SumTargetCheck {
                database_id: 0,
                tid: 1,
                collection: &source,
                updates: &updates,
                resolved: &both,
            },
            std::slice::from_ref(&row),
        ));
    }
}
