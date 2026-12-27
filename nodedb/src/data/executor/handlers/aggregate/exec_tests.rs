use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::VectorOp;

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec::{RowContext, decode_row_payload_to_json};
use crate::engine::kv::KvPutParams;
use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

fn open_core() -> (CoreLoop, tempfile::TempDir) {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

    let dir = tempfile::tempdir().expect("tempdir");
    let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    (core, dir)
}

/// Plan content is irrelevant to `execute_aggregate` — only
/// `task.request.database_id` is read from it, and `tid`/`collection`
/// are passed separately via `AggregateExecInputs`.
fn make_task() -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Vector(VectorOp::Search {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "kvcoll"),
            query_vector: Vec::new(),
            top_k: Some(0),
            ef_search: 0,
            metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: None,
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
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
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

fn count_star() -> AggregateSpec {
    AggregateSpec {
        function: "count".to_string(),
        alias: "count".to_string(),
        user_alias: None,
        field: "*".to_string(),
        expr: None,
        param: None,
    }
}

fn count_star_inputs<'a>(
    task: &'a ExecutionTask,
    aggregates: &'a [AggregateSpec],
) -> AggregateExecInputs<'a> {
    AggregateExecInputs {
        task,
        tid: 1,
        collection: "kvcoll",
        input: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        group_by: &[],
        aggregates,
        filters: &[],
        rls_filters: &[],
        having: &[],
        limit: usize::MAX,
        sub_group_by: &[],
        sub_aggregates: &[],
        grouping_sets: &[],
        sort_keys: &[],
    }
}

fn put_kv_row(core: &mut CoreLoop, key: &[u8]) {
    core.kv_engine
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "kvcoll",
            key,
            value: b"v",
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: crate::engine::kv::test_support::row_surrogate(key),
        })
        .expect("a bound row writes");
}

/// An aggregate cache entry stamped with an older KV write epoch is a
/// miss once the collection's write epoch has moved on — this is the fix
/// for `SELECT COUNT(*)` over a `WITH (engine='kv')` collection serving a
/// stale count after a KV write the cache had no explicit invalidation
/// hook for.
#[test]
fn stale_kv_epoch_cache_entry_is_a_miss() {
    let (mut core, _dir) = open_core();
    let task = make_task();
    put_kv_row(&mut core, b"k1");

    let aggregates = vec![count_star()];

    let first = core.execute_aggregate(count_star_inputs(&task, &aggregates));
    assert_eq!(first.status, Status::Ok);
    assert_eq!(core.aggregate_cache.len(), 1);
    let cache_key = core.aggregate_cache.keys().next().unwrap().clone();
    let epoch_at_insert = core.aggregate_cache.get(&cache_key).unwrap().kv_epoch;
    assert_eq!(epoch_at_insert, core.kv_engine.write_epoch(0, 1, "kvcoll"));

    // A further KV write bumps the table's write epoch without going
    // through `invalidate_aggregate_cache_for_collection` — the epoch
    // stamp is the only thing that can catch this.
    put_kv_row(&mut core, b"k2");
    assert!(core.kv_engine.write_epoch(0, 1, "kvcoll") > epoch_at_insert);

    let second = core.execute_aggregate(count_star_inputs(&task, &aggregates));
    assert_eq!(second.status, Status::Ok);
    let refreshed_epoch = core.aggregate_cache.get(&cache_key).unwrap().kv_epoch;
    assert_eq!(
        refreshed_epoch,
        core.kv_engine.write_epoch(0, 1, "kvcoll"),
        "the stale entry must be evicted and recomputed at the current epoch"
    );
    assert_ne!(
        refreshed_epoch, epoch_at_insert,
        "serving the stale entry unchanged would reproduce the bug"
    );
}

/// HAVING bytes that do not decode fail the aggregate. Dropping the
/// predicate would return every group.
#[test]
fn undecodable_having_errors() {
    let (mut core, _dir) = open_core();
    let task = make_task();
    put_kv_row(&mut core, b"k1");

    let aggregates = vec![count_star()];
    let garbage = [0xc1u8, 0xff, 0x00];
    let mut inputs = count_star_inputs(&task, &aggregates);
    inputs.having = &garbage;

    let response = core.execute_aggregate(inputs);
    assert_eq!(response.status, Status::Error);
    assert!(
        core.aggregate_cache.is_empty(),
        "a refused aggregate is never cached"
    );
}

/// WHERE bytes that do not decode fail the aggregate. Dropping the
/// predicate would aggregate every row.
#[test]
fn undecodable_filter_errors() {
    let (mut core, _dir) = open_core();
    let task = make_task();
    put_kv_row(&mut core, b"k1");

    let aggregates = vec![count_star()];
    let garbage = [0xc1u8, 0xff, 0x00];
    let mut inputs = count_star_inputs(&task, &aggregates);
    inputs.filters = &garbage;

    let response = core.execute_aggregate(inputs);
    assert_eq!(response.status, Status::Error);
}

/// A grouping-set aggregate with undecodable HAVING bytes fails.
#[test]
fn undecodable_grouping_set_having_errors() {
    let (mut core, _dir) = open_core();
    let task = make_task();
    put_kv_row(&mut core, b"k1");

    let aggregates = vec![count_star()];
    let garbage = [0xc1u8, 0xff, 0x00];
    let sets = vec![Vec::<u32>::new()];
    let mut inputs = count_star_inputs(&task, &aggregates);
    inputs.having = &garbage;
    inputs.grouping_sets = &sets;

    let response = core.execute_aggregate(inputs);
    assert_eq!(response.status, Status::Error);
}

/// A per-shard aggregate at a transaction snapshot folds the KV scan at
/// the snapshot, never the cached current-state count.
#[test]
fn a_snapshot_aggregate_reads_the_engine_scan_at_its_scope() {
    let (mut core, _dir) = open_core();
    put_kv_row(&mut core, b"k1");
    let scope = nodedb_types::SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 0,
    };
    let plan = core.scoped_aggregate_scan(0, 1, "kvcoll", scope).unwrap();
    let PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::Scan { system_time, .. }) = plan
    else {
        panic!("a KV collection reads a KV scan");
    };
    assert_eq!(system_time, scope);
    let unknown = core.scoped_aggregate_scan(0, 1, "docs", scope).unwrap();
    assert!(matches!(
        unknown,
        PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::Scan { .. })
    ));

    let task = make_task();
    let aggregates = vec![count_star()];
    let mut inputs = count_star_inputs(&task, &aggregates);
    inputs.system_time = scope;
    let response = core.execute_aggregate(inputs);
    assert_eq!(response.status, Status::Ok);
    assert!(
        core.aggregate_cache.is_empty(),
        "a snapshot aggregate never fills the current-state cache"
    );
}

/// Two `oslo` rows, one with no `notes`, and one `rome` row, with an index on
/// `city`.
fn seed_indexed_docs(core: &mut CoreLoop) {
    use nodedb_types::{StorageKey, Surrogate};

    use crate::engine::sparse::btree_versioned::VersionedIndexEntry;

    for (id, city, body) in [
        (
            1,
            "oslo",
            serde_json::json!({ "city": "oslo", "notes": "a" }),
        ),
        (
            2,
            "oslo",
            serde_json::json!({ "city": "oslo", "notes": null }),
        ),
        (
            3,
            "rome",
            serde_json::json!({ "city": "rome", "notes": "b" }),
        ),
    ] {
        let key = StorageKey::for_surrogate(Surrogate::new(id));
        let body = nodedb_types::json_to_msgpack(&body).expect("encode");
        core.sparse
            .put(0, 1, "docs", &key, &body, 10)
            .expect("store the row");
        core.sparse
            .versioned_index_put(VersionedIndexEntry {
                database_id: 0,
                tenant: 1,
                coll: "docs",
                field: "city",
                value: city,
                doc_id: &key,
                sys_from: 10,
            })
            .expect("index the row");
    }
}

/// `(city, n)` of each answered group, in answer order.
fn city_counts(response: &Response) -> Vec<(String, i64)> {
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let text = decode_row_payload_to_json(response.payload.as_ref(), RowContext::Flat)
        .expect("decode the rows");
    let rows: Vec<serde_json::Value> = serde_json::from_str(&text).expect("rows");
    rows.iter()
        .map(|row| {
            (
                row["city"].as_str().expect("city").to_string(),
                row["n"].as_i64().expect("count"),
            )
        })
        .collect()
}

fn count_of(field: &str) -> AggregateSpec {
    AggregateSpec {
        user_alias: Some("n".to_string()),
        field: field.to_string(),
        ..count_star()
    }
}

/// `COUNT(column)` over an indexed group key skips the row whose column is
/// NULL. The index holds that row, so it answers `COUNT(*)` only.
#[test]
fn a_grouped_count_of_a_column_skips_nulls() {
    let (mut core, _dir) = open_core();
    seed_indexed_docs(&mut core);
    let task = make_task();
    let group_by = [GroupKeySpec::column("city")];
    for (field, oslo) in [("*", 2), ("notes", 1)] {
        let aggregates = vec![count_of(field)];
        let mut inputs = count_star_inputs(&task, &aggregates);
        inputs.collection = "docs";
        inputs.group_by = &group_by;
        let mut groups = city_counts(&core.execute_aggregate(inputs));
        groups.sort();
        assert_eq!(
            groups,
            [("oslo".to_string(), oslo), ("rome".to_string(), 1)],
            "COUNT({field})"
        );
    }
}

/// A plan that sorts its groups answers them in that order, with the limit
/// taken after the sort.
#[test]
fn a_sorted_grouped_count_keeps_the_order_of_the_plan() {
    let (mut core, _dir) = open_core();
    seed_indexed_docs(&mut core);
    let task = make_task();
    let group_by = [GroupKeySpec::column("city")];
    let sort_keys = [nodedb_physical::physical_plan::SortKeySpec {
        expr: nodedb_query::expr::SqlExpr::Column("city".into()),
        ascending: false,
        nulls_first: false,
    }];
    let aggregates = vec![count_of("*")];
    let mut inputs = count_star_inputs(&task, &aggregates);
    inputs.collection = "docs";
    inputs.group_by = &group_by;
    inputs.sort_keys = &sort_keys;
    inputs.limit = 1;
    assert_eq!(
        city_counts(&core.execute_aggregate(inputs)),
        [("rome".to_string(), 1)]
    );
}
