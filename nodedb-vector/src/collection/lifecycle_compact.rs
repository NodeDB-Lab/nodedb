// SPDX-License-Identifier: Apache-2.0

//! Truncate, compact, and snapshot operations for `VectorCollection`.

use nodedb_types::Surrogate;

use super::lifecycle::VectorCollection;
use crate::flat::FlatIndex;

/// One exported vector: global node id, full-precision data, optional surrogate.
pub type ExportedVector = (u32, Vec<f32>, Option<Surrogate>);

impl VectorCollection {
    /// Drop every vector, sealed segment, in-flight build, surrogate binding,
    /// and payload bitmap row. Returns the number of live vectors dropped.
    ///
    /// Configuration survives: dimension, HNSW params, index config,
    /// quantization, seal threshold, memory budget, and the registered
    /// payload index fields. `next_id` and `next_segment_id` keep counting
    /// so a build completion for a segment sealed before the truncate finds
    /// no matching entry in `building` and is ignored, and an mmap file name
    /// is never reused. The mmap file of each dropped sealed segment is
    /// removed from disk.
    ///
    /// An `IvfPq` collection drops its trained index too and buffers again:
    /// its next training reads the vectors inserted after the truncate.
    pub fn truncate(&mut self) -> usize {
        let dropped = self.live_count();
        self.clear_segments();
        self.ivf = None;
        self.surrogate_map.clear();
        self.surrogate_to_local.clear();
        self.multi_doc_map.clear();
        self.payload.clear_rows();
        self.versions.clear();
        dropped
    }

    /// Empty the growing segment and drop every sealed segment and in-flight
    /// build. The next insert keeps the id counter.
    /// The mmap file of each dropped sealed segment is removed from disk.
    pub(super) fn clear_segments(&mut self) {
        self.growing = FlatIndex::new(self.dim, self.params.metric);
        self.growing_base_id = self.next_id;
        for seg in self.sealed.drain(..) {
            let mmap_path = seg.mmap_vectors.as_ref().map(|m| m.path().to_path_buf());
            // Unmap before the file goes.
            drop(seg);
            if let Some(path) = mmap_path
                && let Err(e) = std::fs::remove_file(&path)
            {
                tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "vector truncate: mmap segment file not removed"
                );
            }
        }
        self.building.clear();
        self.codec_refused.clear();
        self.mmap_segment_count = 0;
    }

    /// Tombstoned nodes that [`Self::compact`] removes: every tombstone of
    /// the sealed segments and the IVF-PQ index but the ended nodes a
    /// retained cut still reads. A history purge raises it.
    pub fn removable_tombstone_count(&self) -> usize {
        let ivf = self.ivf.as_ref().map_or(0, |ivf| {
            let retained = self.versions.retained_in(0, u32::MAX as usize).len();
            ivf.tombstone_count()
                .saturating_sub(usize::try_from(retained).unwrap_or(usize::MAX))
        });
        let sealed: usize = self
            .sealed
            .iter()
            .map(|seg| {
                let retained = self
                    .versions
                    .retained_in(seg.base_id, seg.index.len())
                    .len();
                seg.index
                    .tombstone_count()
                    .saturating_sub(usize::try_from(retained).unwrap_or(usize::MAX))
            })
            .sum();
        ivf + sealed
    }

    /// Compact sealed segments and the IVF-PQ index by removing tombstoned
    /// nodes. An ended node a past cut still reads stays (see `versions`).
    ///
    /// Rewrites `surrogate_map`, `multi_doc_map` and the node spans for every
    /// sealed segment so that global ids continue to resolve to the correct
    /// surrogate after local-id renumbering. IVF-PQ entries keep their ids.
    /// A graph codec whose stale nodes outnumber the rest is dropped; the
    /// owning core queues the rebuilds `sealed_ids_missing_codec` names.
    pub fn compact(&mut self) -> usize {
        let mut total_removed = match self.ivf.as_mut() {
            Some(ivf) => {
                let retain = self.versions.retained_in(0, u32::MAX as usize);
                ivf.compact_retaining(&retain)
            }
            None => 0,
        };
        for seg in &mut self.sealed {
            let base_id = seg.base_id;
            let retain = self.versions.retained_in(base_id, seg.index.len());
            let (removed, id_map) = seg.index.compact_with_map_retaining(&retain);
            total_removed += removed;
            if removed == 0 {
                continue;
            }
            // A dropped graph codec leaves the segment answering exactly;
            // `sealed_ids_missing_codec` names it for a rebuild.
            if seg.codec.remap(&id_map, seg.index.len()) {
                tracing::debug!(
                    base_id,
                    "vector compaction: stale nodes outnumber the graph codec; codec dropped"
                );
            }
            seg.remeasure();
            // The mmap copy is laid out by the old local ids. The HNSW nodes
            // still hold every vector, so the segment reads them instead.
            if let Some(mmap) = seg.mmap_vectors.take() {
                let path = mmap.path().to_path_buf();
                drop(mmap);
                seg.tier = super::tier::StorageTier::L0Ram;
                self.mmap_segment_count = self.mmap_segment_count.saturating_sub(1);
                if let Err(e) = std::fs::remove_file(&path) {
                    tracing::warn!(
                        path = %path.display(),
                        error = %e,
                        "vector compaction: stale mmap segment file not removed"
                    );
                }
            }

            let segment_end = base_id as u64 + id_map.len() as u64;
            self.versions.remap(|old| {
                if (old as u64) >= base_id as u64 && (old as u64) < segment_end {
                    match id_map[(old - base_id) as usize] {
                        u32::MAX => None,
                        new_local => Some(base_id + new_local),
                    }
                } else {
                    Some(old)
                }
            });
            self.payload.remap(base_id, &id_map);
            let global_keys: Vec<u32> = self
                .surrogate_map
                .keys()
                .copied()
                .filter(|&k| (k as u64) >= base_id as u64 && (k as u64) < segment_end)
                .collect();
            // Two-phase: remove old entries first, then insert new ones
            // so we don't clobber a freshly-remapped entry with a later
            // tombstone removal.
            let mut new_entries: Vec<(u32, Surrogate)> = Vec::with_capacity(global_keys.len());
            for old_global in &global_keys {
                let surrogate = self.surrogate_map.remove(old_global);
                let old_local = (old_global - base_id) as usize;
                let new_local = id_map[old_local];
                if new_local != u32::MAX
                    && let Some(s) = surrogate
                {
                    new_entries.push((base_id + new_local, s));
                } else if let Some(s) = surrogate {
                    // Tombstoned — drop reverse mapping too.
                    self.surrogate_to_local.remove(&s);
                }
            }
            for (k, s) in new_entries {
                self.surrogate_map.insert(k, s);
                self.surrogate_to_local.insert(s, k);
            }

            // Rewrite multi_doc_map entries for this segment.
            for ids in self.multi_doc_map.values_mut() {
                ids.retain_mut(|vid| {
                    let v = *vid;
                    if (v as u64) >= base_id as u64 && (v as u64) < segment_end {
                        let old_local = (v - base_id) as usize;
                        let new_local = id_map[old_local];
                        if new_local == u32::MAX {
                            false
                        } else {
                            *vid = base_id + new_local;
                            true
                        }
                    } else {
                        true
                    }
                });
            }
        }
        total_removed
    }

    /// The multi-vector documents of this index, by document surrogate, in
    /// ascending order. `export_snapshot` rows carry no membership, so a
    /// snapshot records it here: a one-vector document is otherwise
    /// indistinguishable from a single-vector row.
    pub fn multi_vector_documents(&self) -> Vec<Surrogate> {
        let mut documents: Vec<Surrogate> = self.multi_doc_map.keys().copied().collect();
        documents.sort_unstable();
        documents
    }

    /// Export all live vectors for snapshot.
    ///
    /// # Errors
    ///
    /// Propagates [`crate::HnswIndex::export_vectors`] if a sealed segment's
    /// vectors cannot be materialized. A snapshot that silently dropped or
    /// zeroed those vectors would restore an index with missing data.
    pub fn export_snapshot(&self) -> Result<Vec<ExportedVector>, crate::error::VectorError> {
        let mut result = Vec::new();

        if let Some(ivf) = &self.ivf {
            for (vid, data) in ivf.live_vectors() {
                let surrogate = self.surrogate_map.get(&vid).copied();
                result.push((vid, data, surrogate));
            }
        }

        for i in 0..self.growing.len() as u32 {
            let vid = self.growing_base_id + i;
            if let Some(data) = self.growing.get_vector(i) {
                let surrogate = self.surrogate_map.get(&vid).copied();
                result.push((vid, data.to_vec(), surrogate));
            }
        }

        for seg in &self.sealed {
            let vectors = seg.index.export_vectors()?;
            for (i, vec_data) in vectors.into_iter().enumerate() {
                // A soft-deleted node is no live vector: an ended version
                // travels with its span (`export_ended_nodes`), and a dropped
                // one is gone.
                if seg.index.is_deleted(i as u32) {
                    continue;
                }
                let vid = seg.base_id + i as u32;
                let surrogate = self.surrogate_map.get(&vid).copied();
                result.push((vid, vec_data, surrogate));
            }
        }

        for seg in &self.building {
            for i in 0..seg.flat.len() as u32 {
                let vid = seg.base_id + i;
                if let Some(data) = seg.flat.get_vector(i) {
                    let surrogate = self.surrogate_map.get(&vid).copied();
                    result.push((vid, data.to_vec(), surrogate));
                }
            }
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hnsw::HnswParams;
    use nodedb_types::{PayloadIndexKind, Value};
    use std::collections::HashMap;

    #[test]
    fn truncate_drops_every_row_and_keeps_config() {
        let mut coll = VectorCollection::with_seal_threshold(2, HnswParams::default(), 2);
        coll.payload.add_index("owner", PayloadIndexKind::Equality);
        let mut fields = HashMap::new();
        fields.insert("owner".to_string(), Value::String("a".into()));
        for (i, v) in [[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]].into_iter().enumerate() {
            let s = Surrogate::new(i as u32 + 1);
            let id = coll.insert_with_surrogate(v.to_vec(), s).unwrap();
            coll.payload.insert_row(id, &fields);
        }
        assert!(
            coll.seal("k", crate::test_support::test_memory()).is_some(),
            "threshold reached, growing sealed"
        );
        assert_eq!(coll.live_count(), 3);
        let next_before = coll.next_id;

        assert_eq!(coll.truncate(), 3);
        assert_eq!(coll.live_count(), 0);
        assert!(coll.surrogate_to_local.is_empty());
        assert!(coll.surrogate_map.is_empty());
        assert!(coll.building.is_empty());
        assert!(coll.sealed.is_empty());
        assert_eq!(coll.dim(), 2);
        assert_eq!(coll.next_id, next_before, "ids stay monotonic");
        assert_eq!(coll.growing_base_id, next_before);
        assert!(
            coll.payload.field_names().any(|f| f == "owner"),
            "registered payload index survives"
        );
        let hits = coll
            .payload
            .pre_filter(&super::super::payload_index::FilterPredicate::Eq {
                field: "owner".to_string(),
                value: Value::String("a".into()),
            })
            .expect("owner is indexed");
        assert!(hits.is_empty(), "payload rows cleared");

        let s = Surrogate::new(42);
        let id = coll.insert_with_surrogate(vec![0.5, 0.5], s).unwrap();
        assert_eq!(coll.local_for_surrogate(s), Some(id));
        assert_eq!(coll.live_count(), 1);
    }

    #[test]
    fn a_one_vector_multi_vector_document_is_listed() {
        let mut coll = VectorCollection::with_seal_threshold(2, HnswParams::default(), 64);
        coll.insert_with_surrogate(vec![1.0, 0.0], Surrogate::new(1))
            .unwrap();
        let one: [&[f32]; 1] = [&[0.0, 1.0]];
        coll.insert_multi_vector(&one, Surrogate::new(9)).unwrap();
        let two: [&[f32]; 2] = [&[0.5, 0.5], &[0.2, 0.8]];
        coll.insert_multi_vector(&two, Surrogate::new(5)).unwrap();

        assert_eq!(
            coll.multi_vector_documents(),
            vec![Surrogate::new(5), Surrogate::new(9)],
            "every multi-vector document is listed, the one-vector one included; \
             the single-vector row is not"
        );
    }

    #[test]
    fn compact_remaps_payload_indexes_for_filtered_search() {
        use super::super::payload_index::FilterPredicate;
        use crate::distance::DistanceMetric;
        use crate::test_support::{build_now, test_memory};

        let params = HnswParams {
            metric: DistanceMetric::L2,
            ..HnswParams::default()
        };
        let mut coll = VectorCollection::with_seal_threshold(2, params, 4);
        coll.payload.add_index("tag", PayloadIndexKind::Equality);
        coll.payload.add_index("score", PayloadIndexKind::Range);

        let sealed_rows = [
            ([10.0_f32, 0.0], 101_u32, "drop_only", -5.0_f64),
            ([0.1, 0.0], 102, "keep", -1.0),
            ([5.0, 0.0], 103, "drop_shared", 2.0),
            ([0.2, 0.0], 104, "keep", 3.0),
        ];
        for (vec, surr, tag, score) in sealed_rows {
            let id = coll
                .insert_with_surrogate(vec.to_vec(), Surrogate::new(surr))
                .unwrap();
            let fields = HashMap::from([
                ("tag".to_string(), Value::String(tag.to_string())),
                ("score".to_string(), Value::Float(score)),
            ]);
            coll.payload.insert_row(id, &fields);
        }

        let req = coll
            .seal("k", test_memory())
            .expect("seal threshold reached");
        assert!(
            coll.complete_build(req.segment_id, build_now(&req))
                .installed()
        );

        // Growing segment vector (global id = 4) must remain unaffected by sealed remap.
        let g_id = coll
            .insert_with_surrogate(vec![0.3, 0.0], Surrogate::new(105))
            .unwrap();
        coll.payload.insert_row(
            g_id,
            &HashMap::from([
                ("tag".to_string(), Value::String("keep".to_string())),
                ("score".to_string(), Value::Float(4.0)),
            ]),
        );

        // Delete sealed nodes 0 and 2 so surviving sealed nodes shift from local 1,3 -> 0,1.
        assert!(coll.delete(0));
        assert!(coll.delete(2));
        assert_eq!(coll.compact(), 2);

        // Deleted key with no remaining nodes was pruned.
        let (dropped_hits, applied) = coll
            .search_with_payload_filter(
                &[0.0, 0.0],
                10,
                64,
                &FilterPredicate::Eq {
                    field: "tag".to_string(),
                    value: Value::String("drop_only".to_string()),
                },
            )
            .unwrap();
        assert!(applied);
        assert!(dropped_hits.is_empty());

        // Equality filter finds remapped sealed nodes (102, 104) and untouched growing node (105).
        let (keep_hits, applied) = coll
            .search_with_payload_filter(
                &[0.0, 0.0],
                10,
                64,
                &FilterPredicate::Eq {
                    field: "tag".to_string(),
                    value: Value::String("keep".to_string()),
                },
            )
            .unwrap();
        assert!(applied);
        let mut keep_surrogates: Vec<u32> = keep_hits
            .iter()
            .map(|r| coll.get_surrogate(r.id).unwrap().as_u32())
            .collect();
        keep_surrogates.sort_unstable();
        assert_eq!(keep_surrogates, vec![102, 104, 105]);

        // Cross-zero range filter [-2.0, 3.5] hits remapped sealed nodes (102 @ -1.0, 104 @ 3.0) only.
        let (range_hits, applied) = coll
            .search_with_payload_filter(
                &[0.0, 0.0],
                10,
                64,
                &FilterPredicate::Range {
                    field: "score".to_string(),
                    low: Some(Value::Float(-2.0)),
                    low_inclusive: true,
                    high: Some(Value::Float(3.5)),
                    high_inclusive: true,
                },
            )
            .unwrap();
        assert!(applied);
        let mut range_surrogates: Vec<u32> = range_hits
            .iter()
            .map(|r| coll.get_surrogate(r.id).unwrap().as_u32())
            .collect();
        range_surrogates.sort_unstable();
        assert_eq!(range_surrogates, vec![102, 104]);
    }
}
