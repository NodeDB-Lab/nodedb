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

/// One UPSERT of `body` onto the same source row.
fn upsert(core: &mut CoreLoop, task: &ExecutionTask, body: &[u8]) -> Status {
    let targets = resolved();
    core.execute_upsert(
        task,
        UpsertParams {
            tid: TID,
            collection: SOURCE,
            document_id: "e61",
            surrogate: Surrogate(61),
            value: body,
            on_conflict_updates: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            resolved_sum_targets: &targets,
            valid_time: Default::default(),
        },
    )
    .status
}

#[test]
fn upsert_credits_on_insert_and_deltas_on_conflict() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = seeded_core(dir.path());
    let task = make_default_task();

    assert_eq!(upsert(&mut core, &task, &entry(A1, 20)), Status::Ok);
    assert_eq!(balance(&core, T1), "20", "the insert arm must credit");

    assert_eq!(upsert(&mut core, &task, &entry(A1, 50)), Status::Ok);
    assert_eq!(
        balance(&core, T1),
        "50",
        "the conflict arm must delta the total against the pre-merge row"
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

/// An UPSERT that lands on an existing chained row is an update, and must be
/// refused on the same terms — an arm that writes with a bare `sparse.put`
/// runs no admission at all.
#[test]
fn an_upsert_onto_an_existing_hash_chained_row_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = chained_core(dir.path());
    let task = make_default_task();
    assert_eq!(insert_chained(&mut core, &task), Status::Ok);

    let resp = core.execute_upsert(
        &task,
        UpsertParams {
            tid: TID,
            collection: SOURCE,
            document_id: "e1",
            surrogate: Surrogate(91),
            value: &entry(A1, 999),
            on_conflict_updates: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            resolved_sum_targets: &[],
            valid_time: Default::default(),
        },
    );
    assert_eq!(resp.status, Status::Error);
}
