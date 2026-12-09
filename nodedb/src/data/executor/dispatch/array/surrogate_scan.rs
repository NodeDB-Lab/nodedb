// SPDX-License-Identifier: BUSL-1.1

//! `ArrayOp::SurrogateBitmapScan` handler.
//!
//! Reads each live cell of this core once at the scan's system-time cut,
//! applies the slice predicate, and emits one row per matching cell where
//! `id` is the cell's bound `Surrogate` formatted as 8-char zero-padded
//! lowercase hex (substrate row-key format). The cut is the scope of the
//! vector search the scan prefilters, so the candidates and the ranked rows
//! read one cut. The cluster coordinator unions the shard answers into the
//! prefilter bitmap of a vector search. A vector search that still carries
//! this scan as its `inline_prefilter_plan` reads it through
//! `collect_surrogates`.

use nodedb_array::query::region::ArrayRegion;
use nodedb_array::query::slice::{Slice, slice_sparse, tile_overlaps_slice};
use nodedb_array::types::ArrayId;
use nodedb_types::SystemTimeScope;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeParams;
use crate::data::executor::response_codec::encode_raw_document_rows;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::StorageKey;

impl CoreLoop {
    /// The surrogates of the cells inside `slice_msgpack` at the cut of
    /// `system_time`. A current read and a transaction snapshot read merge
    /// the transaction's staged cells, as `ARRAY_SLICE` does at the same
    /// scope. A historical read sees committed cells only. `AllVersions`
    /// has no single cut and is refused.
    pub(in crate::data::executor) fn dispatch_array_surrogate_bitmap_scan(
        &mut self,
        task: &ExecutionTask,
        array_id: &ArrayId,
        slice_msgpack: &[u8],
        system_time: SystemTimeScope,
    ) -> Response {
        if matches!(system_time, SystemTimeScope::AllVersions) {
            return self.response_error(
                task,
                ErrorCode::Unsupported {
                    detail: "AS OF SYSTEM TIME NULL (all-versions) is not supported on an \
                             array prefilter; use AS OF SYSTEM TIME <ms>"
                        .into(),
                },
            );
        }
        if let Err(resp) = self.ensure_array_open(task, array_id) {
            return resp;
        }
        let slice: Slice = match zerompk::from_msgpack(slice_msgpack) {
            Ok(s) => s,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array surrogate-scan slice decode: {e}"),
                    },
                );
            }
        };

        // Each cell once at its version as of the cut: a cell deleted or
        // overwritten before the cut admits no older surrogate. The slice
        // prunes whole prefixes by footer MBR before decode.
        let cutoff = system_time.as_of_ordinal().unwrap_or(i64::MAX);
        let region = ArrayRegion::new(slice.clone(), None);
        let (schema, scanned) = match self.array_engine.store(array_id) {
            Ok(store) => (
                store.schema().clone(),
                store.scan_shard_tiles_at(cutoff, None, None, Some(&region)),
            ),
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Unsupported {
                        detail: format!("array '{}' not open: {e}", array_id.name),
                    },
                );
            }
        };
        let mut tiles = match scanned {
            Ok((tiles, _)) => tiles,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("array surrogate-scan: {e}"),
                    },
                );
            }
        };
        // Read-your-own-writes: a current read and a transaction snapshot
        // read see the transaction's staged cells. `AsOf` and `Pinned` read
        // committed history and skip the overlay.
        if system_time.merges_txn_overlay()
            && let Err(e) = self.merge_array_overlay_tiles(
                ArrayOverlayMergeParams {
                    txn_id: task.request.txn_id,
                    array_id,
                    schema: &schema,
                    valid_at_ms: None,
                },
                &mut tiles,
            )
        {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("array surrogate-scan overlay merge: {e}"),
                },
            );
        }

        let mut rows: Vec<(String, Vec<u8>)> = Vec::new();
        for (_, sparse) in tiles {
            if !tile_overlaps_slice(&sparse.mbr.dim_mins, &sparse.mbr.dim_maxs, &slice) {
                continue;
            }
            let filtered = match slice_sparse(&schema, &sparse, &slice) {
                Ok(t) => t,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("array surrogate-scan filter: {e}"),
                        },
                    );
                }
            };
            // A slice holds live rows only, and a stored live row always holds
            // its bound surrogate.
            for row in 0..filtered.row_count() {
                let sur = match filtered.live_surrogate(row) {
                    Ok(sur) => sur,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!("array surrogate-scan: {e}"),
                            },
                        );
                    }
                };
                let hex = StorageKey::for_surrogate(sur).to_string();
                // Empty msgpack map as the row body — the consumer
                // (`collect_surrogates`) only reads `id`.
                rows.push((hex, vec![0x80]));
            }
        }

        match encode_raw_document_rows(&rows) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("surrogate-scan encode: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use nodedb_array::query::slice::{DimRange, Slice as ArraySlice};
    use nodedb_array::schema::ArraySchema;
    use nodedb_array::schema::ArraySchemaBuilder;
    use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
    use nodedb_array::schema::dim_spec::{DimSpec, DimType};
    use nodedb_array::types::cell_value::value::CellValue;
    use nodedb_array::types::coord::value::CoordValue;
    use nodedb_array::types::domain::{Domain, DomainBound};
    use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
    use nodedb_types::{QualifiedCollection, Surrogate};

    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use crate::engine::array::wal::ArrayPutCell;
    use crate::types::*;
    use nodedb_physical::physical_plan::ArrayOp;

    use super::*;

    fn make_request(plan: PhysicalPlan, id: u64) -> Request {
        Request {
            request_id: RequestId::new(id),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan,
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: crate::event::EventSource::User,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: None,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: crate::bridge::envelope::Admission::Admitted,
        }
    }

    fn schema_2d_f64(name: &str) -> ArraySchema {
        ArraySchemaBuilder::new(name)
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .dim(DimSpec::new(
                "y",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .attr(AttrSpec::new("v", AttrType::Float64, true))
            .tile_extents(vec![4, 4])
            .build()
            .unwrap()
    }

    struct Harness {
        core: CoreLoop,
        req_tx: Producer<BridgeRequest>,
        resp_rx: Consumer<BridgeResponse>,
        next_id: u64,
        _dir: tempfile::TempDir,
    }

    impl Harness {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
            let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
            let core = CoreLoop::open(
                crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                    0,
                    req_rx,
                    resp_tx,
                    dir.path(),
                    Arc::new(nodedb_types::OrdinalClock::new()),
                    crate::data::executor::core_loop::test_governor(),
                ),
            )
            .unwrap();
            Harness {
                core,
                req_tx,
                resp_rx,
                next_id: 1,
                _dir: dir,
            }
        }

        fn send(&mut self, op: ArrayOp) -> crate::bridge::envelope::Response {
            self.send_plan(PhysicalPlan::Array(op))
        }

        fn send_plan(&mut self, plan: PhysicalPlan) -> crate::bridge::envelope::Response {
            self.send_request(plan, None)
        }

        /// Send `plan` as a write that stamps `system_ordinal`, or as a
        /// local request that stamps a fresh ordinal when it is `None`.
        fn send_request(
            &mut self,
            plan: PhysicalPlan,
            system_ordinal: Option<i64>,
        ) -> crate::bridge::envelope::Response {
            let id = self.next_id;
            self.next_id += 1;
            let mut request = make_request(plan, id);
            request.system_ordinal = system_ordinal;
            self.req_tx
                .try_push(BridgeRequest::unfloored(request))
                .unwrap();
            self.core.tick();
            let resp = self.resp_rx.try_pop().unwrap();
            resp.inner
        }

        fn open(&mut self, aid: &ArrayId, schema: &ArraySchema, schema_hash: u64) {
            let bytes = zerompk::to_msgpack_vec(schema).unwrap();
            let r = self.send(ArrayOp::OpenArray {
                array_id: aid.clone(),
                schema_msgpack: bytes,
                schema_hash,
                prefix_bits: 8,
                audit_retain_ms: None,
                minimum_audit_retain_ms: None,
            });
            assert_eq!(r.status, Status::Ok, "open failed: {r:?}");
        }

        /// The apply stamps the write's ordinal. A test cell's nonzero
        /// `system_from_ms` names a millisecond: the put stamps that
        /// millisecond's first ordinal, as a replicated entry's leader
        /// assigns it, so `AS OF` reads and audit rows see that millisecond. A zero `system_from_ms` applies as a local
        /// write that stamps a fresh ordinal.
        fn put(&mut self, aid: &ArrayId, cells: Vec<ArrayPutCell>, lsn: u64) {
            let stamp_ms = cells.first().map_or(0, |c| c.system_from_ms);
            let system_ordinal = (stamp_ms != 0).then(|| stamp_ms * nodedb_types::NANOS_PER_MS);
            let bytes = zerompk::to_msgpack_vec(&cells).unwrap();
            let r = self.send_request(
                PhysicalPlan::Array(ArrayOp::Put {
                    array_id: aid.clone(),
                    cells_msgpack: bytes,
                    wal_lsn: lsn,
                    provenance: None,
                    vshard_id: 0,
                }),
                system_ordinal,
            );
            assert_eq!(r.status, Status::Ok, "put failed: {r:?}");
        }

        fn flush(&mut self, aid: &ArrayId) {
            let r = self.send(ArrayOp::Flush {
                array_id: aid.clone(),
                wal_lsn: 0,
            });
            assert_eq!(r.status, Status::Ok, "flush failed: {r:?}");
        }
    }

    fn cell_sur(x: i64, y: i64, v: f64, sur: u32) -> ArrayPutCell {
        ArrayPutCell {
            coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
            attrs: vec![CellValue::Float64(v)],
            surrogate: Surrogate(sur),
            system_from_ms: 0,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
        }
    }

    #[test]
    fn vector_search_with_array_surrogate_prefilter() {
        use nodedb_physical::physical_plan::VectorOp;
        use nodedb_types::vector_distance::DistanceMetric;

        // 2D array tiling chr × pos, cells bound to surrogates 1..=10.
        // Row "chr=0" carries surrogates 1..=5; row "chr=1" carries 6..=10.
        let mut h = Harness::new();
        let s = schema_2d_f64("genome");
        let aid = ArrayId::new(TenantId::new(1), "genome");
        h.open(&aid, &s, 0xC1);
        let mut cells = Vec::new();
        for i in 0u32..10 {
            let chr = (i / 5) as i64;
            let pos = (i % 5) as i64;
            cells.push(cell_sur(chr, pos, i as f64, i + 1));
        }
        h.put(&aid, cells, 1);
        h.flush(&aid);

        // Insert 10 vectors with matching surrogates 1..=10.
        for i in 0u32..10 {
            let r = h.send_plan(PhysicalPlan::Vector(VectorOp::Insert {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "embeddings"),
                vector: vec![(i + 1) as f32, 0.0, 0.0],
                dim: 3,
                field_name: String::new(),
                surrogate: Surrogate(i + 1),
                pk_bytes: None,
                provenance: None,
            }));
            assert_eq!(r.status, Status::Ok, "vector insert {i} failed: {r:?}");
        }

        // Slice: chr=0 only (matches surrogates 1..=5).
        let slice = ArraySlice::new(vec![
            Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(0))),
            None,
        ]);
        let slice_msgpack = zerompk::to_msgpack_vec(&slice).unwrap();

        // Vector search with inline prefilter sub-plan.
        let r = h.send_plan(PhysicalPlan::Vector(VectorOp::Search {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "embeddings"),
            query_vector: vec![5.5f32, 0.0, 0.0],
            top_k: Some(10),
            ef_search: 0,
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: Some(Box::new(PhysicalPlan::Array(
                ArrayOp::SurrogateBitmapScan {
                    array_id: aid.clone(),
                    slice_msgpack,
                    system_time: nodedb_types::SystemTimeScope::Current,
                },
            ))),
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            metric: Some(DistanceMetric::L2),
            system_time: nodedb_types::SystemTimeScope::Current,
        }));
        assert_eq!(r.status, Status::Ok, "vector+prefilter failed: {r:?}");

        // Result hits MUST all carry storage keys whose surrogate is in 1..=5.
        let json =
            nodedb_types::msgpack_to_json_string(r.payload.as_ref()).expect("hits msgpack→json");
        let hits: Vec<serde_json::Value> = serde_json::from_str(&json).expect("hits json parse");
        assert!(!hits.is_empty(), "expected at least one hit, got none");
        for hit in &hits {
            let key = hit["id"].as_str().expect("hit.id present");
            let id = nodedb_types::StorageKey::parse(key)
                .expect("hit.id is a storage key")
                .surrogate()
                .as_u32();
            assert!(
                (1..=5).contains(&id),
                "hit surrogate {id} outside slice prefilter range 1..=5"
            );
        }
    }

    /// The response of a scan of the whole array at `system_time`.
    fn scan_at(
        h: &mut Harness,
        aid: &ArrayId,
        system_time: nodedb_types::SystemTimeScope,
    ) -> crate::bridge::envelope::Response {
        let slice = ArraySlice::new(vec![None, None]);
        h.send(ArrayOp::SurrogateBitmapScan {
            array_id: aid.clone(),
            slice_msgpack: zerompk::to_msgpack_vec(&slice).unwrap(),
            system_time,
        })
    }

    fn surrogate_ids(resp: &crate::bridge::envelope::Response) -> Vec<u32> {
        assert_eq!(resp.status, Status::Ok, "surrogate scan failed: {resp:?}");
        let json = nodedb_types::msgpack_to_json_string(resp.payload.as_ref())
            .expect("rows msgpack to json");
        let rows: Vec<serde_json::Value> = serde_json::from_str(&json).expect("rows json");
        let mut ids: Vec<u32> = rows
            .iter()
            .map(|row| {
                let key = row["id"].as_str().expect("row id");
                nodedb_types::StorageKey::parse(key)
                    .expect("row id is a storage key")
                    .surrogate()
                    .as_u32()
            })
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The scan reads each cell at its version as of the cut. A cell
    /// overwritten after the cut admits the surrogate it held at the cut.
    #[test]
    fn the_scan_reads_at_its_cut() {
        use nodedb_types::SystemTimeScope;

        let mut h = Harness::new();
        let s = schema_2d_f64("sbs_cut");
        let aid = ArrayId::new(TenantId::new(1), "sbs_cut");
        h.open(&aid, &s, 0xC2);
        let at = |x: i64, sur: u32, sys: i64| ArrayPutCell {
            system_from_ms: sys,
            ..cell_sur(x, 0, 0.0, sur)
        };
        h.put(&aid, vec![at(0, 1, 100), at(1, 2, 100)], 1);
        h.flush(&aid);
        h.put(&aid, vec![at(0, 3, 200)], 2);
        h.flush(&aid);

        let current = scan_at(&mut h, &aid, SystemTimeScope::Current);
        assert_eq!(surrogate_ids(&current), vec![2, 3]);
        let before = scan_at(&mut h, &aid, SystemTimeScope::AsOf(150));
        assert_eq!(surrogate_ids(&before), vec![1, 2]);
        let pinned = scan_at(
            &mut h,
            &aid,
            SystemTimeScope::Pinned {
                ordinal: 150 * nodedb_types::NANOS_PER_MS,
                cut_marker: 0,
            },
        );
        assert_eq!(surrogate_ids(&pinned), vec![1, 2]);
    }

    /// Every version has no single cut, so the scan refuses it.
    #[test]
    fn the_scan_refuses_all_versions() {
        let mut h = Harness::new();
        let s = schema_2d_f64("sbs_all");
        let aid = ArrayId::new(TenantId::new(1), "sbs_all");
        h.open(&aid, &s, 0xC3);
        let resp = scan_at(&mut h, &aid, nodedb_types::SystemTimeScope::AllVersions);
        assert_eq!(resp.status, Status::Error, "all-versions must be refused");
    }
}
