// SPDX-License-Identifier: BUSL-1.1

//! Fold a transaction's staging overlay into a base vector search result, so
//! an in-transaction `vector_search(...)` / kNN query observes the
//! transaction's own uncommitted document writes (read-your-own-writes for
//! Vector).
//!
//! On a document collection a vector is a FIELD on the document, not a
//! standalone stageable write: the HNSW/IVF index update is an inline side
//! effect of the document write
//! (`apply_point_put_vector_indexes`, called from
//! `handlers/point/apply_put/core.rs::apply_point_put`), the same shape as
//! FTS indexing (see `fts_merge.rs`). There is therefore no staged vector
//! insert to read at query time -- instead this merge re-reads the
//! transaction's already-staged DOCUMENT BODIES (held in [`TxnOverlay`] by
//! the ordinary document `PointInsert`/`PointPut` staging path), extracts
//! the named vector field, and re-scores it against the query vector with
//! the exact same distance function (`nodedb_vector::distance::distance`)
//! and metric the base HNSW/IVF search used, so a staged hit's distance is
//! directly comparable to base-search distances -- the merge is a plain
//! ascending sort + truncate (see `nodedb_vector::distance::distance`:
//! `InnerProduct` is pre-negated so smaller-is-better holds for every
//! metric).
//!
//! A vector-primary collection stages the vector itself with its sidecar
//! (`StagedVectorRow`); [`CoreLoop::merge_vector_overlay_into_search`]
//! routes such a collection to `vector_primary_merge.rs`.

use std::collections::HashMap;

use nodedb_query::truth::{Edge, sql_eq, sql_in};
use nodedb_types::{PayloadAtom, Surrogate, SurrogateBitmap, value::Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::hybrid_key::HybridFusionKey;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::response_codec::VectorSearchHit;
use crate::engine::vector::distance::DistanceMetric;
use crate::types::{DatabaseId, TenantId, TxnId};

/// Inputs for [`CoreLoop::merge_vector_overlay_into_search`]. Bundled to
/// stay within the project's too-many-arguments bound.
pub(in crate::data::executor) struct VectorMergeParams<'a> {
    pub txn_id: TxnId,
    pub database_id: DatabaseId,
    pub tid: TenantId,
    pub collection: &'a str,
    pub field_name: &'a str,
    pub query_vector: &'a [f32],
    pub metric: DistanceMetric,
    pub top_k: usize,
    pub filter_bitmap: Option<&'a SurrogateBitmap>,
    pub payload_filters: &'a [PayloadAtom],
}

/// Extract `field` from a decoded staged document as a numeric vector.
/// Accepts native JSON arrays as well as string-encoded vector literals
/// (`"[1, 2]"`, `"ARRAY[1, 2]"`). Returns `None` when absent, empty, or
/// malformed/non-finite so such a row is skipped rather than fabricated.
fn extract_vector_field(doc: &serde_json::Value, field: &str) -> Option<Vec<f32>> {
    match doc.get(field)? {
        serde_json::Value::Array(arr) if !arr.is_empty() => {
            arr.iter().map(json_number_as_f32).collect()
        }
        serde_json::Value::String(s) => {
            crate::data::executor::vector_string::parse_vector_string(s.trim())
                .filter(|v| !v.is_empty())
        }
        _ => None,
    }
}

/// Coerce one array element to a finite `f32`. Document storage round-trips a
/// vector component as a JSON number when it is integral (e.g. `0.0` -> `0`)
/// but as a JSON string when it carries a fractional part (e.g. `0.1` -> `"0.1"`),
/// so both encodings must be accepted or a staged vector silently fails to merge.
fn json_number_as_f32(v: &serde_json::Value) -> Option<f32> {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse::<f64>().ok()))
        .map(|f| f as f32)
        .filter(|f| f.is_finite())
}

/// Evaluate a single [`PayloadAtom`] against a staged row's decoded JSON
/// fields using SQL 3VL (`NULL` never satisfies `Eq`, `In`, or `Range`).
/// `field` resolves an atom's field name to the row's value: a document body
/// is read by the name as written, a vector-primary sidecar by its lower-cased
/// name.
pub(super) fn payload_atom_matches<'d>(
    atom: &PayloadAtom,
    field: &dyn Fn(&str) -> Option<&'d serde_json::Value>,
) -> bool {
    match atom {
        PayloadAtom::Eq(name, expected) => field(name).is_some_and(|actual| {
            let actual_val = Value::from(actual.clone());
            Edge::Filter.admits(sql_eq(&actual_val, expected))
        }),
        PayloadAtom::In(name, values) => {
            let Some(actual) = field(name) else {
                return false;
            };
            let actual_val = Value::from(actual.clone());
            Edge::Filter.admits(sql_in(&actual_val, values))
        }
        PayloadAtom::Range {
            field: name,
            low,
            low_inclusive,
            high,
            high_inclusive,
        } => {
            let Some(actual) = field(name) else {
                return false;
            };
            let actual_val = Value::from(actual.clone());
            if actual_val.is_null() {
                return false;
            }
            let above_low = match low {
                None => true,
                Some(low) => actual_val
                    .sql_order(low)
                    .is_some_and(|order| order.is_gt() || (order.is_eq() && *low_inclusive)),
            };
            let below_high = match high {
                None => true,
                Some(high) => actual_val
                    .sql_order(high)
                    .is_some_and(|order| order.is_lt() || (order.is_eq() && *high_inclusive)),
            };
            above_low && below_high
        }
        // `PayloadAtom` is `#[non_exhaustive]`: an unknown atom kind excludes
        // staged candidates conservatively.
        _ => false,
    }
}

/// After a `Vec::remove(idx)` shifts every later element left by one, shift
/// every recorded index greater than `idx` in `seen` to match.
pub(super) fn reindex_after_removal(
    seen: &mut HashMap<HybridFusionKey, usize>,
    removed_idx: usize,
) {
    for idx in seen.values_mut() {
        if *idx > removed_idx {
            *idx -= 1;
        }
    }
}

impl CoreLoop {
    /// Merge staged document writes described by `params` into `hits` (base
    /// HNSW/IVF search hits, `id` already resolved to surrogate where
    /// possible), re-scoring staged puts that carry the queried vector field
    /// against `params.query_vector` and removing staged tombstones, then
    /// re-sorting ascending by distance (smaller = closer for every metric
    /// -- see module doc) and truncating to `params.top_k`.
    ///
    /// A staged put is skipped (contributes no entry, and is removed if
    /// already present from base) when: the collection is unregistered, it has
    /// no `field_name` field or that field is not a numeric array, its
    /// dimensionality does not match `params.query_vector`, it is excluded by
    /// `params.filter_bitmap`, or it fails `params.payload_filters`. A
    /// staged put that also appears in `hits` (from base) is re-scored and
    /// replaces the base entry's distance/body (an in-transaction re-insert
    /// should reflect the latest write).
    ///
    /// A staged body that will not decode is NOT in that list: the merge exists
    /// so a transaction sees its own writes, so a staged row that would
    /// silently drop out of the result fails the search instead.
    pub(in crate::data::executor) fn merge_vector_overlay_into_search(
        &self,
        params: VectorMergeParams<'_>,
        hits: &mut Vec<VectorSearchHit>,
    ) -> crate::Result<()> {
        let VectorMergeParams {
            txn_id,
            database_id,
            tid,
            collection,
            field_name,
            query_vector,
            metric,
            top_k,
            filter_bitmap,
            payload_filters,
        } = params;
        let coll_key = (database_id, tid, collection.to_string());
        let config_key = (database_id, tid, collection.to_string());

        // A vector-primary row stages its vector and sidecar together, not a
        // document body: its merge reads that staged shape instead.
        if self
            .doc_configs
            .get(&config_key)
            .is_some_and(|config| config.vector_primary.is_some())
        {
            return self.merge_vector_primary_overlay_into_search(
                VectorMergeParams {
                    txn_id,
                    database_id,
                    tid,
                    collection,
                    field_name,
                    query_vector,
                    metric,
                    top_k,
                    filter_bitmap,
                    payload_filters,
                },
                hits,
            );
        }

        // Read-your-own-writes refreshes the lease (see the reaper).
        self.touch_overlay(txn_id);
        if let Some(overlay) = self.txn_overlays.get(&txn_id) {
            // A staged TRUNCATE hides every base hit; staged puts re-enter below.
            if overlay.is_truncated(&coll_key) {
                hits.clear();
            }
            let mut seen: HashMap<HybridFusionKey, usize> = hits
                .iter()
                .enumerate()
                .map(|(idx, h)| (h.id, idx))
                .collect();

            for item in overlay.iter_for_collection(&coll_key) {
                let (surrogate, staged) = item?;
                let key = HybridFusionKey::for_surrogate(Surrogate::new(surrogate));
                match &*staged {
                    Staged::Tombstone => {
                        if let Some(idx) = seen.remove(&key) {
                            hits.remove(idx);
                            reindex_after_removal(&mut seen, idx);
                        }
                    }
                    Staged::Put(body) => {
                        let Some(doc) = self.decode_indexed_body(&config_key, body)? else {
                            continue;
                        };
                        let Some(vector) = extract_vector_field(&doc, field_name) else {
                            continue;
                        };
                        if vector.len() != query_vector.len() {
                            continue;
                        }
                        let passes_filter_bitmap =
                            filter_bitmap.is_none_or(|fb| fb.contains(Surrogate::new(surrogate)));
                        let passes_payload = payload_filters.is_empty()
                            || payload_filters
                                .iter()
                                .all(|atom| payload_atom_matches(atom, &|name| doc.get(name)));
                        if !passes_filter_bitmap || !passes_payload {
                            if let Some(idx) = seen.remove(&key) {
                                hits.remove(idx);
                                reindex_after_removal(&mut seen, idx);
                            }
                            continue;
                        }

                        let dist = nodedb_vector::distance::distance(query_vector, &vector, metric);
                        match seen.get(&key).copied() {
                            Some(idx) => {
                                hits[idx].distance = dist;
                                hits[idx].body = Some(body.clone());
                            }
                            None => {
                                seen.insert(key, hits.len());
                                hits.push(VectorSearchHit {
                                    id: key,
                                    distance: dist,
                                    doc_id: None,
                                    body: Some(body.clone()),
                                });
                            }
                        }
                    }
                }
            }
        }

        hits.sort_by(|a, b| {
            a.distance
                .partial_cmp(&b.distance)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        hits.truncate(top_k);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_atom_matches_follows_sql_3vl() {
        let mut doc = serde_json::Map::new();
        doc.insert("score".into(), serde_json::json!(10));
        doc.insert("null_field".into(), serde_json::Value::Null);
        doc.insert("label".into(), serde_json::json!("alpha"));
        let lookup = |name: &str| doc.get(name);

        // NULL never matches = NULL, IN (..., NULL), or Range.
        assert!(!payload_atom_matches(
            &PayloadAtom::Eq("null_field".into(), Value::Null),
            &lookup
        ));
        assert!(!payload_atom_matches(
            &PayloadAtom::In("null_field".into(), vec![Value::Null, Value::Integer(1)]),
            &lookup
        ));
        assert!(!payload_atom_matches(
            &PayloadAtom::Range {
                field: "null_field".into(),
                low: None,
                low_inclusive: true,
                high: None,
                high_inclusive: true,
            },
            &lookup
        ));
        assert!(!payload_atom_matches(
            &PayloadAtom::Range {
                field: "score".into(),
                low: Some(Value::Null),
                low_inclusive: true,
                high: Some(Value::Integer(20)),
                high_inclusive: true,
            },
            &lookup
        ));

        // Cross-type numeric equality & range work via SQL 3VL.
        assert!(payload_atom_matches(
            &PayloadAtom::Eq("score".into(), Value::Float(10.0)),
            &lookup
        ));
        assert!(payload_atom_matches(
            &PayloadAtom::Range {
                field: "score".into(),
                low: Some(Value::Float(9.5)),
                low_inclusive: false,
                high: Some(Value::Float(10.0)),
                high_inclusive: true,
            },
            &lookup
        ));
        assert!(!payload_atom_matches(
            &PayloadAtom::Range {
                field: "score".into(),
                low: Some(Value::Integer(1)),
                low_inclusive: true,
                high: Some(Value::Integer(10)),
                high_inclusive: false,
            },
            &lookup
        ));
        assert!(payload_atom_matches(
            &PayloadAtom::Range {
                field: "label".into(),
                low: Some(Value::String("a".into())),
                low_inclusive: true,
                high: Some(Value::String("b".into())),
                high_inclusive: false,
            },
            &lookup
        ));
    }

    #[test]
    fn extract_vector_field_handles_arrays_and_vector_strings() {
        let arr_doc = serde_json::json!({"emb": [1, "0.5", -0.25]});
        assert_eq!(
            extract_vector_field(&arr_doc, "emb"),
            Some(vec![1.0, 0.5, -0.25])
        );

        let json_str = serde_json::json!({"emb": "[1, 2.5]"});
        assert_eq!(extract_vector_field(&json_str, "emb"), Some(vec![1.0, 2.5]));

        let array_lit = serde_json::json!({"emb": "  ARRAY[0.1, 0.2]  "});
        assert_eq!(
            extract_vector_field(&array_lit, "emb"),
            Some(vec![0.1, 0.2])
        );

        for bad in [
            serde_json::json!({"emb": "[]"}),
            serde_json::json!({"emb": "not-a-vector"}),
            serde_json::json!({"emb": "[nan, 1]"}),
            serde_json::json!({"emb": ["inf", 1]}),
            serde_json::json!({"emb": []}),
            serde_json::json!({}),
        ] {
            assert_eq!(extract_vector_field(&bad, "emb"), None, "bad={bad}");
        }
    }
}
