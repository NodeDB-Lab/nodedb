use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::handlers::point::insert::PointInsertParams;
use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};

const DB: u64 = 0;
const TID: u64 = 1;
const SOURCE: &str = "point_txns";
const TARGET: &str = "point_holders";

/// The premise every test below rests on.
#[test]
fn the_fixture_is_co_resident() {
    assert!(
        crate::query::sum_target_is_co_resident(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
            TARGET,
        ),
        "'{SOURCE}' and '{TARGET}' must share a vShard: a cross-shard binding's balance \
         travels on its own task and is never folded into the source write's transaction"
    );
}
const A1: &str = "a1";
const T1: Surrogate = Surrogate(4001);

fn binding() -> nodedb_physical::physical_plan::MaterializedSumBinding {
    nodedb_physical::physical_plan::MaterializedSumBinding {
        target_collection: TARGET.to_string(),
        target_column: "balance".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        declared_primary_key: None,
    }
}

fn resolved() -> Vec<ResolvedSumTarget> {
    vec![ResolvedSumTarget::new(TARGET, A1, T1)]
}

fn config_key(collection: &str) -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        collection.to_string(),
    )
}

/// A source collection bound to the sum, and a target row starting at zero.
fn seeded_core(dir: &std::path::Path) -> CoreLoop {
    let (mut core, _req, _resp) = make_core_with_dir(dir);

    let mut source = CollectionConfig::new(SOURCE);
    source.enforcement.materialized_sum_sources = vec![binding()];
    core.doc_configs.insert(config_key(SOURCE), source);
    core.doc_configs
        .insert(config_key(TARGET), CollectionConfig::new(TARGET));

    let seed = serde_json::json!({"id": A1, "balance": "0"});
    core.sparse
        .put(
            DB,
            TID,
            TARGET,
            &nodedb_types::StorageKey::for_surrogate(T1),
            &doc_format::encode_to_msgpack(&seed),
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");
    core
}

/// A source row body, in the MessagePack every handler receives.
fn entry(account: &str, amount: i64) -> Vec<u8> {
    doc_format::encode_to_msgpack(&serde_json::json!({
        "account_id": account,
        "amount": amount,
    }))
}

/// The balance the target row currently holds.
fn balance(core: &CoreLoop, surrogate: Surrogate) -> String {
    let stored = core
        .sparse
        .get(
            DB,
            TID,
            TARGET,
            &nodedb_types::StorageKey::for_surrogate(surrogate),
        )
        .expect("read target")
        .expect("target row must exist");
    doc_format::decode_document(&stored)
        .expect("target row must decode")
        .get("balance")
        .and_then(|v| v.as_str())
        .expect("target row must carry a balance")
        .to_string()
}

fn insert(core: &mut CoreLoop, task: &ExecutionTask, surrogate: Surrogate, body: &[u8]) -> Status {
    let targets = resolved();
    let document_id = format!("e{}", surrogate.as_u32());
    core.execute_point_insert(PointInsertParams {
        task,
        tid: TID,
        collection: SOURCE,
        document_id: &document_id,
        surrogate,
        value: body,
        if_absent: false,
        returning: None,
        rls_filters: &[],
        resolved_sum_targets: &targets,
        deferred_sum_targets: &[],
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
    .status
}

#[test]
fn point_delete_takes_the_row_back_off_the_total() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = seeded_core(dir.path());
    let task = make_default_task();
    let targets = resolved();

    assert_eq!(
        insert(&mut core, &task, Surrogate(31), &entry(A1, 40)),
        Status::Ok
    );
    assert_eq!(balance(&core, T1), "40");

    let resp = core.execute_point_delete(
        &task,
        PointDeleteExec {
            tid: TID,
            collection: SOURCE,
            document_id: "e31",
            surrogate: Some(Surrogate(31)),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &targets,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        balance(&core, T1),
        "0",
        "a deleted row's contribution must come back off the total"
    );
}

/// A hash-chained collection, exactly as DDL builds one: `HASH_CHAIN` implies
/// `APPEND_ONLY`.
fn chained_core(dir: &std::path::Path) -> CoreLoop {
    let (mut core, _req, _resp) = make_core_with_dir(dir);
    let mut config = CollectionConfig::new(SOURCE);
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    core.doc_configs.insert(config_key(SOURCE), config);
    core
}

fn insert_chained(core: &mut CoreLoop, task: &ExecutionTask) -> Status {
    core.execute_point_insert(PointInsertParams {
        task,
        tid: TID,
        collection: SOURCE,
        document_id: "e1",
        surrogate: Surrogate(91),
        value: &entry(A1, 10),
        if_absent: false,
        returning: None,
        rls_filters: &[],
        resolved_sum_targets: &[],
        deferred_sum_targets: &[],
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
    .status
}

/// A removed row reads as tampering to `VERIFY_HASH_CHAIN`, so the delete is
/// refused.
#[test]
fn a_delete_on_a_hash_chained_collection_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = chained_core(dir.path());
    let task = make_default_task();
    assert_eq!(insert_chained(&mut core, &task), Status::Ok);

    let resp = core.execute_point_delete(
        &task,
        PointDeleteExec {
            tid: TID,
            collection: SOURCE,
            document_id: "e1",
            surrogate: Some(Surrogate(91)),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
        },
    );
    assert_eq!(resp.status, Status::Error);
    assert!(
        core.sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(Surrogate(91))
            )
            .expect("read back")
            .is_some(),
        "a refused delete must leave the chained row in place"
    );
}

/// The in-memory index state of one source row.
#[derive(Debug, PartialEq)]
struct RowIndexes {
    rtree: Vec<(u64, nodedb_types::BoundingBox)>,
    spatial_doc: Option<String>,
    live_vectors: usize,
    bound_vector: Option<u32>,
    recorded_vector: Option<u32>,
    node_deleted: bool,
}

fn row_indexes(core: &CoreLoop, surrogate: Surrogate, document_id: &str) -> RowIndexes {
    let storage_key = nodedb_types::StorageKey::for_surrogate(surrogate);
    let entry_id =
        crate::data::executor::handlers::point::apply_put::SpatialEntryId::from_storage_key(
            storage_key,
        )
        .as_u64();
    let db = DatabaseId::DEFAULT;
    let tenant = TenantId::new(TID);
    let rtree: Vec<(u64, nodedb_types::BoundingBox)> = core
        .spatial_indexes
        .get(&(db, tenant, SOURCE.to_string(), "loc".to_string()))
        .map(|rt| rt.entries().into_iter().map(|e| (e.id, e.bbox)).collect())
        .unwrap_or_default();
    let spatial_doc = core
        .spatial_doc_map
        .get(&(db, tenant, SOURCE.to_string(), "loc".to_string(), entry_id))
        .cloned();
    let vector_key = CoreLoop::vector_index_key(DB, TID, SOURCE, "embedding");
    let vectors = core.vector_collections.get(&vector_key);
    RowIndexes {
        rtree,
        spatial_doc,
        live_vectors: vectors.map(|c| c.live_count()).unwrap_or(0),
        bound_vector: vectors.and_then(|c| c.local_for_surrogate(surrogate)),
        recorded_vector: core
            .vector_doc_map
            .get(&(
                db,
                tenant,
                SOURCE.to_string(),
                "embedding".to_string(),
                storage_key,
            ))
            .copied(),
        node_deleted: core.is_node_deleted(DB, TID, SOURCE, document_id),
    }
}

/// A delete refused after `apply_point_delete` ran leaves the row's
/// R-tree entry, vector node, reverse maps and node mark as they were.
/// The refusal here is the fold's: the target row it debits is gone.
#[test]
fn a_delete_refused_after_apply_leaves_every_index() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = seeded_core(dir.path());
    let task = make_default_task();
    let targets = resolved();
    core.vector_params.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), SOURCE.to_string()),
        crate::engine::vector::hnsw::HnswParams::default(),
    );

    let surrogate = Surrogate(31);
    let body = doc_format::encode_to_msgpack(&serde_json::json!({
        "account_id": A1,
        "amount": 40,
        "loc": {"type": "Point", "coordinates": [1.0, 2.0]},
        "embedding": [1.0, 0.0, 0.0],
    }));
    assert_eq!(insert(&mut core, &task, surrogate, &body), Status::Ok);
    let before = row_indexes(&core, surrogate, "e31");
    assert_eq!(before.rtree.len(), 1, "the insert indexed the geometry");
    assert!(before.spatial_doc.is_some());
    assert_eq!(before.live_vectors, 1, "the insert indexed the vector");
    assert!(before.bound_vector.is_some());
    assert_eq!(before.recorded_vector, before.bound_vector);
    assert!(!before.node_deleted);

    let target_key = nodedb_types::StorageKey::for_surrogate(T1);
    core.sparse
        .delete(DB, TID, TARGET, &target_key, core.bitemporal_ordinal())
        .expect("drop the target row");
    core.doc_cache.invalidate(DB, TID, TARGET, &target_key);

    let resp = core.execute_point_delete(
        &task,
        PointDeleteExec {
            tid: TID,
            collection: SOURCE,
            document_id: "e31",
            surrogate: Some(surrogate),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &targets,
        },
    );
    assert_eq!(
        resp.status,
        Status::Error,
        "the fold must refuse the delete"
    );
    assert!(
        !matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RollbackFailed { .. })
        ),
        "every in-memory entry must reverse, got {:?}",
        resp.error_code
    );
    assert!(
        core.sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(surrogate)
            )
            .expect("read back")
            .is_some(),
        "the refused delete leaves the row"
    );
    assert_eq!(
        row_indexes(&core, surrogate, "e31"),
        before,
        "the refused delete leaves every in-memory index as it was"
    );
}

/// [`seeded_core`] with a strict source that declares a `SparseVector`
/// column.
fn strict_sparse_core(dir: &std::path::Path) -> CoreLoop {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    let mut core = seeded_core(dir);
    let schema = StrictSchema::new(vec![
        ColumnDef::required("_rowid", ColumnType::Int64),
        ColumnDef::nullable("account_id", ColumnType::String),
        ColumnDef::nullable("amount", ColumnType::Int64),
        ColumnDef::nullable("terms", ColumnType::SparseVector),
    ])
    .expect("schema");
    let mut source = CollectionConfig::new(SOURCE)
        .with_storage_mode(nodedb_physical::physical_plan::StorageMode::Strict { schema });
    source.enforcement.materialized_sum_sources = vec![binding()];
    core.doc_configs.insert(config_key(SOURCE), source);
    core
}

/// A delete refused after `apply_point_delete` ran leaves the row's
/// sparse-vector postings on a strict collection. The refusal here is the
/// fold's: the target row it debits is gone.
#[test]
fn a_delete_refused_after_apply_leaves_the_sparse_postings() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = strict_sparse_core(dir.path());
    let task = make_default_task();
    let targets = resolved();

    let surrogate = Surrogate(32);
    let body = doc_format::encode_to_msgpack(&serde_json::json!({
        "account_id": A1,
        "amount": 40,
        "terms": "{3:0.5, 7:1.5}",
    }));
    assert_eq!(insert(&mut core, &task, surrogate, &body), Status::Ok);
    let sparse_key = CoreLoop::sparse_index_key(DB, TID, SOURCE, "terms");
    let row_key = nodedb_types::StorageKey::for_surrogate(surrogate).to_string();
    let postings = |core: &CoreLoop| {
        core.sparse_vector_indexes.get(&sparse_key).map(|index| {
            (
                index.doc_count(),
                index.doc_image(&row_key),
                index.next_internal_id(),
            )
        })
    };
    let before = postings(&core);
    let Some((doc_count, image, _)) = &before else {
        panic!("the insert must create the sparse index");
    };
    assert_eq!(*doc_count, 1, "the insert indexed the sparse vector");
    assert!(image.is_some(), "the row holds sparse postings");

    let target_key = nodedb_types::StorageKey::for_surrogate(T1);
    core.sparse
        .delete(DB, TID, TARGET, &target_key, core.bitemporal_ordinal())
        .expect("drop the target row");
    core.doc_cache.invalidate(DB, TID, TARGET, &target_key);

    let resp = core.execute_point_delete(
        &task,
        PointDeleteExec {
            tid: TID,
            collection: SOURCE,
            document_id: "e32",
            surrogate: Some(surrogate),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &targets,
        },
    );
    assert_eq!(
        resp.status,
        Status::Error,
        "the fold must refuse the delete"
    );
    assert!(
        !matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RollbackFailed { .. })
        ),
        "every in-memory entry must reverse, got {:?}",
        resp.error_code
    );
    assert!(
        core.sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(surrogate)
            )
            .expect("read back")
            .is_some(),
        "the refused delete leaves the row"
    );
    assert_eq!(
        postings(&core),
        before,
        "the refused delete leaves the sparse postings as they were"
    );
}

/// A commit whose outcome is unknown stops the core, as the insert and
/// put paths do.
#[cfg(feature = "failpoints")]
#[test]
fn a_failed_delete_commit_stops_the_core() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = seeded_core(dir.path());
    let _fail = crate::fail_point::FailGuard::fail("point_delete::commit", "injected");

    let task = make_default_task();
    let resp = core.execute_point_delete(
        &task,
        PointDeleteExec {
            tid: TID,
            collection: TARGET,
            document_id: A1,
            surrogate: Some(T1),
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
        },
    );

    assert_eq!(resp.status, Status::Error);
    assert!(core.is_fail_stopped(), "the core kept serving");
}
