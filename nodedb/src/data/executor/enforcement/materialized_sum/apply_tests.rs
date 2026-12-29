use super::*;

use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::funnel::{WriteEnforcementOutcome, run_write_enforcement};
use crate::data::executor::handlers::bulk_dml::{
    BulkDeleteParams, BulkUpdateParams, OllpPrediction,
};
use crate::data::executor::handlers::document::write::DocumentBatchInsertParams;
use crate::data::executor::handlers::update_from_join::UpdateFromJoinParams;
use crate::data::executor::strict_format;
use crate::engine::document::store::CollectionConfig;
use crate::types::TenantId;
use nodedb_physical::physical_plan::{ResolvedSumTarget, StorageMode, UpdateValue};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{QualifiedCollection, Value};

const DB: u64 = 0;
const TID: u64 = 1;
/// The source collection. Every test below drives the INLINE fold, whose
/// entire premise is that one core owns both rows: the target is seeded into
/// and read back out of THIS core's own store, which is only a meaningful
/// assertion when the two collections are co-resident.
const SOURCE: &str = "local_charges";
/// A target that shares `SOURCE`'s vShard — asserted by
/// [`the_local_fixture_is_co_resident`], not assumed.
const TARGET: &str = "local_balances";
/// A target that does NOT share `SOURCE`'s vShard, for the one test that
/// pins the opposite rule.
const REMOTE_TARGET: &str = "remote_balances";
const ACCOUNT: &str = "a1";
const TARGET_SURROGATE: Surrogate = Surrogate(4242);

/// A strict target: `owner` is untouched by the sum and exists purely to
/// prove the whole row survived the write-back.
fn strict_target_schema() -> StrictSchema {
    StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("owner", ColumnType::String),
        ColumnDef::required("balance", ColumnType::String),
    ])
    .expect("schema")
}

fn binding_onto(target: &str) -> MaterializedSumBinding {
    MaterializedSumBinding {
        target_collection: target.to_string(),
        target_column: "balance".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        declared_primary_key: None,
    }
}

/// Register the source collection so the funnel finds the binding on it.
fn register_source(core: &mut CoreLoop) {
    register_source_onto(core, TARGET);
}

/// Register the source collection with a binding onto `target`.
fn register_source_onto(core: &mut CoreLoop, target: &str) {
    let mut config = CollectionConfig::new(SOURCE);
    config.enforcement.materialized_sum_sources = vec![binding_onto(target)];
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), SOURCE.to_string()),
        config,
    );
}

/// The premise every other test in this module rests on.
///
/// The inline fold writes the target row inside the SOURCE write's
/// transaction, on the source's core — and each core opens its own document
/// store, so that write is only visible to a reader of the target collection
/// when both collections home to the same vShard. Asserted rather than
/// assumed: a change to the collection hash that silently made this pair
/// cross-shard would otherwise turn every assertion below into a test of the
/// DEFERRED path wearing the inline path's name.
#[test]
fn the_local_fixture_is_co_resident() {
    assert!(
        crate::query::sum_target_is_co_resident(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
            TARGET,
        ),
        "'{SOURCE}' and '{TARGET}' must share a vShard for the inline fold to be observable"
    );
    assert!(
        !crate::query::sum_target_is_co_resident(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
            REMOTE_TARGET,
        ),
        "'{REMOTE_TARGET}' must NOT share '{SOURCE}'s vShard; it pins the deferred path"
    );
}

/// Drive one source INSERT through the funnel and commit its transaction.
fn insert_source_row(core: &mut CoreLoop, new_doc: &serde_json::Value) {
    let new_val = nodedb_types::Value::from(new_doc.clone());
    let txn = core.sparse.begin_write().expect("begin write");
    let outcome: WriteEnforcementOutcome = run_write_enforcement(
        core,
        &txn,
        EnforcementCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: DB,
            tid: TID,
            collection: SOURCE,
            resolved_targets: &[ResolvedSumTarget::new(TARGET, ACCOUNT, TARGET_SURROGATE)],
            deferred_sum_targets: &[],
            wal_lsn: None,
        },
        RowImages::Insert { new_doc: &new_val },
    )
    .expect("enforcement must apply the materialized sum");
    assert_eq!(
        outcome.target_writes.len(),
        1,
        "the source row credits exactly one target"
    );
    assert_eq!(outcome.target_writes[0].surrogate, TARGET_SURROGATE);
    txn.commit().expect("commit");
}

/// MATERIALIZED SUM over a `document_strict` target must total correctly AND
/// leave the row a Binary Tuple.
///
/// The target is a different collection from the source, so its encoding has
/// to be resolved from `doc_configs` on BOTH halves of the read-modify-write.
/// Reading with the schemaless decoder failed on every strict row (the
/// feature was simply broken there); writing msgpack back would have been
/// worse — the row survives the statement and is unreadable to every strict
/// reader afterwards.
///
/// The target row is seeded under its `StorageKey`, the key every
/// reader of that collection uses. Seeding under the raw join VALUE would
/// only prove that a lookup keyed by the same wrong value finds it.
#[test]
fn a_strict_target_totals_correctly_and_stays_a_binary_tuple() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());

    let schema = strict_target_schema();
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), TARGET.to_string()),
        CollectionConfig::new(TARGET).with_storage_mode(StorageMode::Strict {
            schema: schema.clone(),
        }),
    );
    register_source(&mut core);

    // Seed the target row in the encoding a strict collection actually
    // stores: a Binary Tuple, not msgpack.
    let mut row = std::collections::HashMap::new();
    row.insert("id".to_string(), Value::String(ACCOUNT.into()));
    row.insert("owner".to_string(), Value::String("alice".into()));
    row.insert("balance".to_string(), Value::String("100".into()));
    let tuple = strict_format::value_to_binary_tuple(&Value::Object(row), &schema, TARGET)
        .expect("encode seed tuple");
    let target_key = nodedb_types::StorageKey::for_surrogate(TARGET_SURROGATE);
    core.sparse
        .put(
            DB,
            TID,
            TARGET,
            &target_key,
            &tuple,
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");

    insert_source_row(
        &mut core,
        &serde_json::json!({"account_id": ACCOUNT, "amount": 25}),
    );
    insert_source_row(
        &mut core,
        &serde_json::json!({"account_id": ACCOUNT, "amount": 75}),
    );

    let stored = core
        .sparse
        .get(DB, TID, TARGET, &target_key)
        .expect("read back")
        .expect("row must still exist");

    // The stored bytes must still be a Binary Tuple. `binary_tuple_to_json`
    // is what every reader of this collection uses; if the write-back had
    // emitted msgpack this returns `None` and the row is lost.
    let decoded = strict_format::binary_tuple_to_json(&stored, &schema)
        .expect("the stored row must still be a readable Binary Tuple");

    assert_eq!(
        decoded.get("balance").and_then(|v| v.as_str()),
        Some("200"),
        "100 + 25 + 75 must be totalled onto the strict row: {decoded:?}"
    );
    assert_eq!(
        decoded.get("owner").and_then(|v| v.as_str()),
        Some("alice"),
        "columns the sum does not touch must survive the re-encode"
    );
    assert_eq!(decoded.get("id").and_then(|v| v.as_str()), Some(ACCOUNT));
}

/// The schemaless target keeps working — the encoding is chosen per
/// collection, so fixing strict must not have moved schemaless onto the
/// strict encoder.
#[test]
fn a_schemaless_target_still_totals_and_stays_msgpack() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());

    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), TARGET.to_string()),
        CollectionConfig::new(TARGET),
    );
    register_source(&mut core);

    let seed = serde_json::json!({"id": ACCOUNT, "owner": "alice", "balance": "100"});
    let body = doc_format::encode_to_msgpack(&seed);
    let target_key = nodedb_types::StorageKey::for_surrogate(TARGET_SURROGATE);
    core.sparse
        .put(
            DB,
            TID,
            TARGET,
            &target_key,
            &body,
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");

    insert_source_row(
        &mut core,
        &serde_json::json!({"account_id": ACCOUNT, "amount": 50}),
    );

    let stored = core
        .sparse
        .get(DB, TID, TARGET, &target_key)
        .expect("read back")
        .expect("row must still exist");
    let decoded = doc_format::decode_document(&stored).expect("a schemaless row must stay msgpack");
    assert_eq!(decoded.get("balance").and_then(|v| v.as_str()), Some("150"));
    assert_eq!(decoded.get("owner").and_then(|v| v.as_str()), Some("alice"));
}

/// A DELETE subtracts, against the SAME storage key an insert credited.
#[test]
fn a_delete_subtracts_from_the_target() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), TARGET.to_string()),
        CollectionConfig::new(TARGET),
    );
    register_source(&mut core);

    let target_key = nodedb_types::StorageKey::for_surrogate(TARGET_SURROGATE);
    let seed = serde_json::json!({"id": ACCOUNT, "balance": "100"});
    core.sparse
        .put(
            DB,
            TID,
            TARGET,
            &target_key,
            &doc_format::encode_to_msgpack(&seed),
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");

    let old_doc =
        nodedb_types::Value::from(serde_json::json!({"account_id": ACCOUNT, "amount": 30}));
    let txn = core.sparse.begin_write().expect("begin write");
    run_write_enforcement(
        &mut core,
        &txn,
        EnforcementCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: DB,
            tid: TID,
            collection: SOURCE,
            resolved_targets: &[ResolvedSumTarget::new(TARGET, ACCOUNT, TARGET_SURROGATE)],
            deferred_sum_targets: &[],
            wal_lsn: None,
        },
        RowImages::Delete { old_doc: &old_doc },
    )
    .expect("a delete must be applied, not ignored");
    txn.commit().expect("commit");

    let stored = core
        .sparse
        .get(DB, TID, TARGET, &target_key)
        .expect("read back")
        .expect("row must still exist");
    let decoded = doc_format::decode_document(&stored).expect("decode");
    assert_eq!(
        decoded.get("balance").and_then(|v| v.as_str()),
        Some("70"),
        "a deleted row's contribution must come back off the total"
    );
}

/// A join value the plan carries no resolution for fails the write with the
/// INTERNAL error, not the user-facing "target not found".
///
/// CO-RESIDENT, and that is load-bearing: a co-resident binding is one this
/// core applies itself, so nothing ever removes its join values from the
/// resolution and an absent one can only mean the plan is short. The
/// cross-shard half of the rule is
/// [`an_unresolved_cross_shard_target_is_deferred_rather_than_refused`].
///
/// Nothing here says the target row is missing — the plan simply never
/// carried its identity. A replica re-executing a write the leader accepted
/// hits exactly this shape when the resolution fails to reach it, and
/// reporting it as `MaterializedSumTargetNotFound` would tell an operator
/// the application referenced an account that does not exist.
#[test]
fn an_unresolved_target_fails_as_an_internal_shortfall() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), TARGET.to_string()),
        CollectionConfig::new(TARGET),
    );
    register_source(&mut core);

    let new_doc =
        nodedb_types::Value::from(serde_json::json!({"account_id": "a-missing", "amount": 5}));
    let txn = core.sparse.begin_write().expect("begin write");
    let error = run_write_enforcement(
        &mut core,
        &txn,
        EnforcementCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: DB,
            tid: TID,
            collection: SOURCE,
            resolved_targets: &[],
            deferred_sum_targets: &[],
            wal_lsn: None,
        },
        RowImages::Insert { new_doc: &new_doc },
    )
    .err()
    .unwrap_or_else(|| panic!("an unresolvable target must fail the write"));

    match error {
        crate::Error::MaterializedSumResolutionMissing {
            target_collection,
            join_column,
            join_value,
        } => {
            assert_eq!(target_collection, TARGET);
            assert_eq!(join_column, "account_id");
            assert_eq!(join_value, "a-missing");
        }
        other => panic!(
            "an absent resolution must surface as MaterializedSumResolutionMissing — \
             'target not found' is the Control Plane's verdict on the user's statement, \
             got {other:?}"
        ),
    }
}

/// The MIRROR of the test above, and the rule that makes it precise: for a
/// CROSS-SHARD binding an absent resolution is not a shortfall at all — it
/// is how the Control Plane says "this one travels on its own task".
///
/// Residency is what separates the two, and it separates them totally. A
/// co-resident binding is never omitted from the resolution, so absent means
/// the plan is short and the write must refuse. A cross-shard binding is
/// always omitted once it has been settled, so absent means somebody else is
/// applying it and this core must stand down. There is no third state for
/// the check to guess at.
///
/// Standing down has to be silent AND total: refusing would fail a write the
/// Control Plane deliberately split, and applying would put the balance in
/// this core's store — which no reader of the target collection opens — and
/// then count it a second time when the sibling task ran.
#[test]
fn an_unresolved_cross_shard_target_is_deferred_rather_than_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    core.doc_configs.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            REMOTE_TARGET.to_string(),
        ),
        CollectionConfig::new(REMOTE_TARGET),
    );
    register_source_onto(&mut core, REMOTE_TARGET);

    // Seeded so that an accidental apply would be VISIBLE as a moved total
    // rather than failing on an absent row and looking like a refusal.
    let target_key = nodedb_types::StorageKey::for_surrogate(TARGET_SURROGATE);
    let seed = serde_json::json!({"id": ACCOUNT, "balance": "100"});
    core.sparse
        .put(
            DB,
            TID,
            REMOTE_TARGET,
            &target_key,
            &doc_format::encode_to_msgpack(&seed),
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");

    let new_doc =
        nodedb_types::Value::from(serde_json::json!({"account_id": ACCOUNT, "amount": 5}));
    let txn = core.sparse.begin_write().expect("begin write");
    let outcome: WriteEnforcementOutcome = run_write_enforcement(
        &mut core,
        &txn,
        EnforcementCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: DB,
            tid: TID,
            collection: SOURCE,
            // Empty: the Control Plane settled this binding and removed the
            // join value when it appended the sibling balance task.
            resolved_targets: &[],
            deferred_sum_targets: &[],
            wal_lsn: None,
        },
        RowImages::Insert { new_doc: &new_doc },
    )
    .expect("a settled cross-shard binding must not fail the source write");
    assert!(
        outcome.target_writes.is_empty(),
        "the balance travels on its own task; this core must write no target row"
    );
    txn.commit().expect("commit");

    let stored = core
        .sparse
        .get(DB, TID, REMOTE_TARGET, &target_key)
        .expect("read back")
        .expect("row must still exist");
    let decoded = doc_format::decode_document(&stored).expect("decode");
    assert_eq!(
        decoded.get("balance").and_then(|v| v.as_str()),
        Some("100"),
        "the total must be untouched here — the sibling task owns it"
    );
}

// ── Every write path that folds materialized sums, driven end to end
// through its own handler ───────────────────────────────────────────────
//
// The tests above prove the arithmetic and the write-back; these prove
// that each PATH reaches them: a bulk update, a bulk delete, a `TRUNCATE`,
// an `UPDATE ... FROM` and a batch insert each match their rows
// differently, and a path that folds nothing leaves a stored total that
// silently disagrees with the `SUM(...)` over the source rows.

/// The collection whose `balance` column a second, path-level fixture set
/// maintains, sharing `SOURCE`'s vShard — see `TARGET` for the identical
/// premise these tests share with the ones above.
const ACCOUNT_A: &str = "a1";
const ACCOUNT_B: &str = "a2";
const SURROGATE_A: Surrogate = Surrogate(4242);
const SURROGATE_B: Surrogate = Surrogate(4343);
/// A third collection, read-only, standing in as the FROM side of a joined
/// update.
const JOIN_SOURCE: &str = "local_rates";

fn config_key(collection: &str) -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        collection.to_string(),
    )
}

/// Register the three collections: the binding-driving source, its target, and
/// the read-only join side.
fn register_collections(core: &mut CoreLoop) {
    register_collections_onto(core, TARGET);
}

/// Register the three collections with the source's binding pointed at
/// `target`.
fn register_collections_onto(core: &mut CoreLoop, target: &str) {
    let mut source = CollectionConfig::new(SOURCE);
    source.enforcement.materialized_sum_sources = vec![binding_onto(target)];
    core.doc_configs.insert(config_key(SOURCE), source);
    core.doc_configs
        .insert(config_key(target), CollectionConfig::new(target));
    core.doc_configs
        .insert(config_key(JOIN_SOURCE), CollectionConfig::new(JOIN_SOURCE));
}

/// The premise every path-level test in this section rests on. Identical
/// to [`the_local_fixture_is_co_resident`]'s premise; kept as its own test
/// (rather than folded into that one) because it was moved here from a
/// separate file whose own fixtures depend on it independently.
#[test]
fn the_local_fixture_is_co_resident_for_path_level_tests() {
    assert!(
        crate::query::sum_target_is_co_resident(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
            TARGET,
        ),
        "'{SOURCE}' and '{TARGET}' must share a vShard: the inline fold writes the target \
         inside the source's transaction, on the source's core, and each core opens its own \
         document store"
    );
    assert!(
        !crate::query::sum_target_is_co_resident(
            nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
            REMOTE_TARGET,
        ),
        "'{REMOTE_TARGET}' must NOT share '{SOURCE}'s vShard; it pins the deferred rule"
    );
}

fn seed_target(core: &mut CoreLoop, surrogate: Surrogate, id: &str, balance: &str) {
    seed_target_in(core, TARGET, surrogate, id, balance);
}

fn seed_target_in(
    core: &mut CoreLoop,
    collection: &str,
    surrogate: Surrogate,
    id: &str,
    balance: &str,
) {
    let row = serde_json::json!({"id": id, "balance": balance});
    core.sparse
        .put(
            DB,
            TID,
            collection,
            &nodedb_types::StorageKey::for_surrogate(surrogate),
            &doc_format::encode_to_msgpack(&row),
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");
}

fn seed_source(core: &mut CoreLoop, surrogate: Surrogate, account: &str, amount: i64) {
    let row = serde_json::json!({"account_id": account, "amount": amount});
    core.sparse
        .put(
            DB,
            TID,
            SOURCE,
            &nodedb_types::StorageKey::for_surrogate(surrogate),
            &doc_format::encode_to_msgpack(&row),
            core.bitemporal_ordinal(),
        )
        .expect("seed source row");
}

fn balance_of(core: &CoreLoop, surrogate: Surrogate) -> String {
    balance_in(core, TARGET, surrogate)
}

fn balance_in(core: &CoreLoop, collection: &str, surrogate: Surrogate) -> String {
    let stored = core
        .sparse
        .get(
            DB,
            TID,
            collection,
            &nodedb_types::StorageKey::for_surrogate(surrogate),
        )
        .expect("read target row")
        .expect("target row must still exist");
    doc_format::decode_document(&stored)
        .expect("target row must decode")
        .get("balance")
        .and_then(|v| v.as_str())
        .expect("target row must carry a balance")
        .to_string()
}

/// The resolution the Control Plane produces for the local binding: every entry
/// names `TARGET`, the collection it was resolved against.
fn resolved_onto_target(entries: &[(&str, Surrogate)]) -> Vec<ResolvedSumTarget> {
    entries
        .iter()
        .map(|(join_value, surrogate)| ResolvedSumTarget::new(TARGET, *join_value, *surrogate))
        .collect()
}

fn literal(value: serde_json::Value) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::json_to_msgpack(&value).expect("encode literal"))
}

/// A bulk UPDATE contributes each matched row's DIFFERENCE, not its whole new
/// value: two rows moved from 30 and 20 to 50 add 20 + 30 to the total, never
/// 100.
#[test]
fn bulk_update_moves_the_total_by_the_difference() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");
    seed_source(&mut core, Surrogate(1), ACCOUNT_A, 30);
    seed_source(&mut core, Surrogate(2), ACCOUNT_A, 20);

    let updates = vec![("amount".to_string(), literal(serde_json::json!(50)))];
    let resolved = resolved_onto_target(&[(ACCOUNT_A, SURROGATE_A)]);
    let task = make_default_task();
    let response = core.execute_bulk_update(
        &task,
        TID,
        BulkUpdateParams {
            collection: SOURCE,
            filter_bytes: &[],
            updates: &updates,
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &resolved,
            declared_primary_key: None,
            valid_time: Default::default(),
        },
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(balance_of(&core, SURROGATE_A), "150");
}

/// A bulk DELETE takes every removed row's contribution back off the total.
#[test]
fn bulk_delete_subtracts_every_removed_rows_contribution() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");
    seed_source(&mut core, Surrogate(1), ACCOUNT_A, 30);
    seed_source(&mut core, Surrogate(2), ACCOUNT_A, 20);

    let resolved = resolved_onto_target(&[(ACCOUNT_A, SURROGATE_A)]);
    let task = make_default_task();
    let response = core.execute_bulk_delete(
        &task,
        TID,
        BulkDeleteParams {
            collection: SOURCE,
            filter_bytes: &[],
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &resolved,
            ollp: OllpPrediction {
                surrogates: None,
                edges: None,
            },
            declared_primary_key: None,
        },
        None,
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(balance_of(&core, SURROGATE_A), "50");
}

/// `TRUNCATE` on the source zeroes EVERY target the collection's rows
/// contributed to — it must leave the totals exactly where N individual deletes
/// would.
#[test]
fn truncate_zeroes_every_target_balance() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "30");
    seed_target(&mut core, SURROGATE_B, ACCOUNT_B, "50");
    seed_source(&mut core, Surrogate(1), ACCOUNT_A, 30);
    seed_source(&mut core, Surrogate(2), ACCOUNT_B, 50);

    let resolved = resolved_onto_target(&[(ACCOUNT_A, SURROGATE_A), (ACCOUNT_B, SURROGATE_B)]);
    let task = make_default_task();
    let response = core.execute_truncate(
        &task,
        TID,
        crate::data::executor::handlers::truncate::TruncateParams {
            collection: SOURCE,
            resolved_sum_targets: &resolved,
            declared_primary_key: None,
        },
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(balance_of(&core, SURROGATE_A), "0");
    assert_eq!(
        balance_of(&core, SURROGATE_B),
        "0",
        "a target only the SECOND removed row contributed to must be zeroed too"
    );
}

/// `UPDATE ... FROM` folds the difference of every row the join matched.
#[test]
fn update_from_join_moves_the_total_by_the_difference() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");
    // The written row carries the join column of the FROM side as well.
    let entry = serde_json::json!({"account_id": ACCOUNT_A, "amount": 30, "rate_id": "r1"});
    core.sparse
        .put(
            DB,
            TID,
            SOURCE,
            &nodedb_types::StorageKey::for_surrogate(Surrogate(1)),
            &doc_format::encode_to_msgpack(&entry),
            core.bitemporal_ordinal(),
        )
        .expect("seed written row");

    let rate = serde_json::json!({"rate_id": "r1", "amount": 80});
    let source_rows = vec![doc_format::encode_to_msgpack(&rate)];

    let updates = vec![("amount".to_string(), literal(serde_json::json!(80)))];
    let resolved = resolved_onto_target(&[(ACCOUNT_A, SURROGATE_A)]);
    let task = make_default_task();
    let response = core.execute_update_from_join(
        &task,
        TID,
        UpdateFromJoinParams {
            target_collection: SOURCE,
            source_label: JOIN_SOURCE,
            source_alias: "r",
            target_join_col: "rate_id",
            source_join_col: "rate_id",
            updates: &updates,
            target_filter_bytes: &[],
            returning: None,
            resolve_only: false,
            source_rows: source_rows.as_slice(),
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &resolved,
            declared_primary_key: None,
            target_cut: None,
        },
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(balance_of(&core, SURROGATE_A), "150");
}

/// The batch insert an `INSERT ... SELECT` page ships credits its targets.
///
/// The orchestrator re-issues the copy through `dispatch_local`, which never
/// passes through the statement-level resolution pass — so a page shipping an
/// empty resolution would leave the total short of the rows it inserted.
#[test]
fn insert_select_page_credits_its_targets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");

    let documents = vec![
        (
            nodedb_types::StorageKey::for_surrogate(Surrogate(1)).to_string(),
            doc_format::encode_to_msgpack(
                &serde_json::json!({"account_id": ACCOUNT_A, "amount": 25}),
            ),
        ),
        (
            nodedb_types::StorageKey::for_surrogate(Surrogate(2)).to_string(),
            doc_format::encode_to_msgpack(
                &serde_json::json!({"account_id": ACCOUNT_A, "amount": 75}),
            ),
        ),
    ];
    let surrogates = vec![Surrogate(1), Surrogate(2)];
    let resolved = resolved_onto_target(&[(ACCOUNT_A, SURROGATE_A)]);
    let task = make_default_task();
    let response = core.execute_document_batch_insert(
        &task,
        DocumentBatchInsertParams {
            tid: TID,
            collection: SOURCE,
            documents: &documents,
            surrogates: &surrogates,
            if_absent: false,
            returning: None,
            rls_filters: &[],
            resolved_sum_targets: &resolved,
            deferred_sum_targets: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_times: &vec![Default::default(); documents.len()],
        },
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(balance_of(&core, SURROGATE_A), "200");
}

/// A resolution that no longer covers the matched rows is REFUSED before
/// anything is written.
///
/// This is the drift the recon scan cannot rule out: a row that joined the match
/// set after the Control Plane resolved its targets. Folding it would fail
/// mid-statement with earlier rows already removed, leaving a stored total that
/// still counts rows the statement deleted. The leader answers
/// `OllpRetryRequired` instead, having removed nothing, and the coordinator
/// re-resolves.
///
/// CO-RESIDENT, and that is what makes an uncovered value a defect here: this
/// core applies the binding itself, so nothing ever removes a join value from
/// the resolution and a missing one can only mean the plan no longer covers the
/// rows. The cross-shard half of the rule, where a missing value is the
/// deliberate deferral signal, is
/// [`an_uncovered_cross_shard_join_value_is_deferred_rather_than_retried`].
#[test]
fn an_uncovered_join_value_retries_instead_of_writing_a_wrong_total() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");
    seed_target(&mut core, SURROGATE_B, ACCOUNT_B, "50");
    seed_source(&mut core, Surrogate(1), ACCOUNT_A, 30);
    // The row the resolution below does not know about — it arrived after the
    // Control Plane scanned.
    seed_source(&mut core, Surrogate(2), ACCOUNT_B, 20);

    let resolved = resolved_onto_target(&[(ACCOUNT_A, SURROGATE_A)]);
    let task = make_default_task();
    let response = core.execute_bulk_delete(
        &task,
        TID,
        BulkDeleteParams {
            collection: SOURCE,
            filter_bytes: &[],
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &resolved,
            ollp: OllpPrediction {
                surrogates: None,
                edges: None,
            },
            declared_primary_key: None,
        },
        None,
    );

    assert_eq!(
        response.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired),
        "an uncovered join value must ask for a retry, not write a partial total"
    );
    assert_eq!(
        balance_of(&core, SURROGATE_A),
        "100",
        "the covered target must be untouched: the statement wrote nothing"
    );
    assert_eq!(balance_of(&core, SURROGATE_B), "50");
    assert!(
        core.sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(Surrogate(1))
            )
            .expect("read source row")
            .is_some(),
        "no source row may be removed on a refused statement"
    );
}

/// The MIRROR of the retry test, and the rule that keeps the guard honest: for a
/// CROSS-SHARD binding an uncovered join value is not drift at all.
///
/// The Control Plane settles such a binding at plan time and REMOVES its join
/// values from the resolution — that removal is how this core is told to stand
/// down. Demanding coverage for them anyway would report a divergence on every
/// single cross-shard predicate write, and the coordinator would re-recon,
/// resolve, remove them again and resubmit: a livelock, not a retry, on a
/// dataset nobody else is touching.
///
/// Residency is the discriminator, and it is total. A co-resident binding is
/// never omitted, so an uncovered value there is a genuine shortfall and
/// `an_uncovered_join_value_retries_instead_of_writing_a_wrong_total` still
/// demands the retry. A cross-shard binding is always omitted once settled, so
/// an uncovered value there is the deferral. Drift on the cross-shard side is
/// caught by the settlement's own read-set entry over the images the shipped
/// deltas were folded from, which the Calvin OCC check validates on this core
/// before any mutation — a different guard, not a missing one.
///
/// The balance assertion is what makes "stood down" mean something: the
/// statement must proceed AND leave the total alone, because the sibling task
/// owns it.
#[test]
fn an_uncovered_cross_shard_join_value_is_deferred_rather_than_retried() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections_onto(&mut core, REMOTE_TARGET);
    seed_target_in(&mut core, REMOTE_TARGET, SURROGATE_A, ACCOUNT_A, "100");
    seed_target_in(&mut core, REMOTE_TARGET, SURROGATE_B, ACCOUNT_B, "50");
    seed_source(&mut core, Surrogate(1), ACCOUNT_A, 30);
    seed_source(&mut core, Surrogate(2), ACCOUNT_B, 20);

    // Empty, not partial: a settled cross-shard binding has every one of its
    // join values removed, so this is the ORDINARY shape of the plan, not a
    // damaged one.
    let task = make_default_task();
    let response = core.execute_bulk_delete(
        &task,
        TID,
        BulkDeleteParams {
            collection: SOURCE,
            filter_bytes: &[],
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &[],
            ollp: OllpPrediction {
                surrogates: None,
                edges: None,
            },
            declared_primary_key: None,
        },
        None,
    );

    assert_eq!(
        response.status,
        Status::Ok,
        "a settled cross-shard binding must not be reported as drift: {:?}",
        response.error_code
    );
    assert_ne!(
        response.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired),
        "demanding coverage for a deliberately-omitted join value livelocks the statement"
    );
    assert_eq!(
        balance_in(&core, REMOTE_TARGET, SURROGATE_A),
        "100",
        "the balance travels on its own task; this core must not move it"
    );
    assert_eq!(balance_in(&core, REMOTE_TARGET, SURROGATE_B), "50");
    assert!(
        core.sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(Surrogate(1))
            )
            .expect("read source row")
            .is_none(),
        "the statement itself must have run: the matched source rows are gone"
    );
}

/// A covered resolution is NOT treated as drift — the guard is coverage, so an
/// entry the statement turns out not to need costs one unused surrogate and
/// never a spurious retry.
#[test]
fn an_over_resolved_plan_is_not_a_divergence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");
    seed_target(&mut core, SURROGATE_B, ACCOUNT_B, "50");
    seed_source(&mut core, Surrogate(1), ACCOUNT_A, 30);

    let resolved = resolved_onto_target(&[
        (ACCOUNT_A, SURROGATE_A),
        // Resolved, then the row that needed it was removed by someone else.
        (ACCOUNT_B, SURROGATE_B),
    ]);
    let task = make_default_task();
    let response = core.execute_bulk_delete(
        &task,
        TID,
        BulkDeleteParams {
            collection: SOURCE,
            filter_bytes: &[],
            returning: None,
            rls_filters: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: &resolved,
            ollp: OllpPrediction {
                surrogates: None,
                edges: None,
            },
            declared_primary_key: None,
        },
        None,
    );

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(balance_of(&core, SURROGATE_A), "70");
    assert_eq!(
        balance_of(&core, SURROGATE_B),
        "50",
        "an unused resolution entry must move no total"
    );
}

/// The MERGE update arm that REWRITES the join key debits the target the row
/// leaves and credits the one it joins — one arm, two targets, opposite signs.
///
/// The insert and delete arms are covered above; this is the arm whose
/// two-sided split is derived rather than carried, and accounting it as a single
/// positive contribution leaves the abandoned target permanently overstated.
#[test]
fn a_merge_update_arm_that_moves_the_join_key_touches_both_targets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");
    seed_target(&mut core, SURROGATE_B, ACCOUNT_B, "50");

    let old_doc =
        nodedb_types::Value::from(serde_json::json!({"account_id": ACCOUNT_A, "amount": 30}));
    let new_doc =
        nodedb_types::Value::from(serde_json::json!({"account_id": ACCOUNT_B, "amount": 40}));
    let txn = core.sparse.begin_write().expect("begin write");
    run_write_enforcement(
        &mut core,
        &txn,
        EnforcementCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: DB,
            tid: TID,
            collection: SOURCE,
            resolved_targets: &resolved_onto_target(&[
                (ACCOUNT_A, SURROGATE_A),
                (ACCOUNT_B, SURROGATE_B),
            ]),
            deferred_sum_targets: &[],
            wal_lsn: None,
        },
        RowImages::Update {
            old_doc: &old_doc,
            new_doc: &new_doc,
        },
    )
    .expect("a join-key move must be applied to both targets");
    txn.commit().expect("commit");

    assert_eq!(
        balance_of(&core, SURROGATE_A),
        "70",
        "the target the row left loses its old value"
    );
    assert_eq!(
        balance_of(&core, SURROGATE_B),
        "90",
        "the target the row joined gains its new value"
    );
}

/// The surrogate of the SECOND target's row for `ACCOUNT_A`.
///
/// Deliberately not `SURROGATE_A`: the two bindings read the same join VALUE, so
/// the only thing that can tell their target rows apart is the collection each
/// was resolved against. Giving both targets the same surrogate would let a
/// resolution that lost the collection still land on the right row and hide the
/// defect this fixture exists to catch.
const SECOND_TARGET_SURROGATE: Surrogate = Surrogate(7777);

/// Letters the second target's generated suffix is drawn from.
///
/// LETTERS, not digits, and that is the whole point — see
/// [`co_resident_second_target`].
const SECOND_TARGET_ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz";

/// Name prefix the second target is generated under.
const SECOND_TARGET_PREFIX: &str = "local_audit_totals_";

/// A SECOND target collection that shares `SOURCE`'s vShard.
///
/// Solved for rather than named, for the same reason
/// [`the_local_fixture_is_co_resident_for_path_level_tests`] asserts rather
/// than assumes: every test in this section drives the INLINE fold and reads
/// the target row back out of the SOURCE core's own store, which only
/// observes the write when one core owns both rows.
///
/// # Why the suffix is letters and not a counter
///
/// vShard homing is a base-31 polynomial over the name's bytes reduced modulo
/// the vShard count, which is a power of two — so only the polynomial's low bits
/// survive. A fixed prefix with a short DECIMAL suffix varies just ten
/// contiguous byte values per position, which leaves that residue space only
/// partly covered, and WHICH part depends entirely on the prefix. Counting is
/// therefore not a widening: this prefix with a four-digit counter reaches
/// roughly seven tenths of the vShards and `SOURCE`'s own is not among them, so
/// a counter-based search finds nothing however far it counts.
///
/// A 26-letter alphabet over suffixes of length one to three reaches EVERY
/// vShard, with no fewer than thirteen names landing on each. So the search
/// terminates for any source collection, not just this one, and keeps a wide
/// margin if the hash is ever changed.
fn co_resident_second_target() -> String {
    let alphabet = SECOND_TARGET_ALPHABET.len();
    for width in 1..=3u32 {
        for code in 0..alphabet.pow(width) {
            let mut suffix = String::with_capacity(width as usize);
            let mut rest = code;
            for _ in 0..width {
                suffix.push(char::from(SECOND_TARGET_ALPHABET[rest % alphabet]));
                rest /= alphabet;
            }
            let candidate = format!("{SECOND_TARGET_PREFIX}{suffix}");
            // A name already registered by this fixture would collapse the two
            // bindings into one collection and prove nothing.
            if [SOURCE, TARGET, JOIN_SOURCE].contains(&candidate.as_str()) {
                continue;
            }
            if crate::query::sum_target_is_co_resident(
                nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
                &candidate,
            ) {
                return candidate;
            }
        }
    }
    panic!(
        "no '{SECOND_TARGET_PREFIX}*' name of up to three letters shares '{SOURCE}'s vShard. \
         That alphabet reaches every vShard under the current homing hash, so the hash has \
         changed and this fixture can no longer build the two-co-resident-target \
         configuration it exists to pin"
    )
}

/// Register `SOURCE` driving TWO bindings that read the SAME join column into
/// DIFFERENT target collections, plus both targets.
fn register_two_binding_source(core: &mut CoreLoop, second_target: &str) {
    let mut source = CollectionConfig::new(SOURCE);
    source.enforcement.materialized_sum_sources =
        vec![binding_onto(TARGET), binding_onto(second_target)];
    core.doc_configs.insert(config_key(SOURCE), source);
    core.doc_configs
        .insert(config_key(TARGET), CollectionConfig::new(TARGET));
    core.doc_configs.insert(
        config_key(second_target),
        CollectionConfig::new(second_target),
    );
}

/// Fold one write's images through the enforcement funnel and commit.
fn fold_images(core: &mut CoreLoop, resolved: &[ResolvedSumTarget], images: RowImages<'_>) {
    let txn = core.sparse.begin_write().expect("begin write");
    run_write_enforcement(
        core,
        &txn,
        EnforcementCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: DB,
            tid: TID,
            collection: SOURCE,
            resolved_targets: resolved,
            deferred_sum_targets: &[],
            wal_lsn: None,
        },
        images,
    )
    .expect("both bindings must fold");
    txn.commit().expect("commit");
}

/// Two materialized sums on ONE source, reading the SAME join column into
/// DIFFERENT target collections, each keep their own correct total — across an
/// insert, an update and a delete.
///
/// This is the configuration a value-keyed resolution cannot express. Resolving
/// by join value alone, the first binding claims `"a1"` and the second is
/// skipped as a duplicate; the fold then looks `"a1"` up, gets the FIRST
/// binding's target row surrogate, and applies the SECOND binding's delta to a
/// row of that surrogate inside the second target collection — a row nothing
/// else writes or reads. No error is raised on either plane. The first target
/// ends up correct by luck, the second permanently frozen at its seed value, and
/// a phantom row accumulates the deltas that should have landed on it.
///
/// The two target rows deliberately carry DIFFERENT surrogates and DIFFERENT
/// seed balances, so neither a lost collection nor a swapped row can pass.
#[test]
fn two_bindings_sharing_a_join_column_each_receive_their_own_total() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let second_target = co_resident_second_target();
    // Premise one: the two bindings really do point at two DIFFERENT
    // collections. A fixture that collapsed them would pass without ever
    // building the configuration under test.
    assert_ne!(
        second_target.as_str(),
        TARGET,
        "the two bindings must name different target collections"
    );
    // Premise two: BOTH targets are co-resident with the source, so both inline
    // folds land in this core's own store and are observable here. Asserted,
    // never assumed — a cross-shard target would silently exercise the DEFERRED
    // path instead and leave the collision this test exists for uncovered.
    for target in [TARGET, second_target.as_str()] {
        assert!(
            crate::query::sum_target_is_co_resident(
                nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
                target,
            ),
            "'{target}' must share '{SOURCE}'s vShard for its inline fold to be observable"
        );
    }

    register_two_binding_source(&mut core, &second_target);
    seed_target_in(&mut core, TARGET, SURROGATE_A, ACCOUNT_A, "100");
    seed_target_in(
        &mut core,
        &second_target,
        SECOND_TARGET_SURROGATE,
        ACCOUNT_A,
        "500",
    );

    // One join value, TWO resolutions — one per binding. Keyed on the value
    // alone only the first of these could exist.
    let resolved = vec![
        ResolvedSumTarget::new(TARGET, ACCOUNT_A, SURROGATE_A),
        ResolvedSumTarget::new(&second_target, ACCOUNT_A, SECOND_TARGET_SURROGATE),
    ];

    let inserted =
        nodedb_types::Value::from(serde_json::json!({"account_id": ACCOUNT_A, "amount": 30}));
    fold_images(
        &mut core,
        &resolved,
        RowImages::Insert { new_doc: &inserted },
    );
    assert_eq!(balance_in(&core, TARGET, SURROGATE_A), "130");
    assert_eq!(
        balance_in(&core, &second_target, SECOND_TARGET_SURROGATE),
        "530",
        "the second binding must credit its OWN target row, not the first binding's"
    );

    let updated =
        nodedb_types::Value::from(serde_json::json!({"account_id": ACCOUNT_A, "amount": 50}));
    fold_images(
        &mut core,
        &resolved,
        RowImages::Update {
            old_doc: &inserted,
            new_doc: &updated,
        },
    );
    assert_eq!(balance_in(&core, TARGET, SURROGATE_A), "150");
    assert_eq!(
        balance_in(&core, &second_target, SECOND_TARGET_SURROGATE),
        "550",
        "an update moves each target by the difference, on its own row"
    );

    fold_images(
        &mut core,
        &resolved,
        RowImages::Delete { old_doc: &updated },
    );
    assert_eq!(
        balance_in(&core, TARGET, SURROGATE_A),
        "100",
        "the first target returns to its seed"
    );
    assert_eq!(
        balance_in(&core, &second_target, SECOND_TARGET_SURROGATE),
        "500",
        "so does the second — a delete debits the row the credit landed on"
    );
}

/// The CALVIN apply path honours a deferral, and it is the only path that ever
/// sees one.
///
/// A committed Calvin transaction installs its redo record with the
/// transaction's resolved and deferred sum targets. Dropping the deferral
/// lets the source core fold a balance the Control Plane already shipped on
/// its own `ApplyBalanceDelta` task, moving the total twice.
///
/// A dropped marker is invisible under two compounding conditions: a deferral
/// is only ever set on a CROSS-SHARD statement, and a cross-shard statement
/// only ever commits through Calvin — so a bug here fires on every write that
/// carries the marker, and never on a write that could notice. The
/// direct-dispatch path forwards it correctly, which is why a regression here
/// leaves every single-shard test green.
#[test]
fn the_calvin_path_honours_a_deferred_binding() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections_onto(&mut core, REMOTE_TARGET);
    seed_target_in(&mut core, REMOTE_TARGET, SURROGATE_A, ACCOUNT_A, "100");

    let plans = vec![nodedb_physical::physical_plan::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, SOURCE),
            document_id: "e1".to_string(),
            value: doc_format::encode_to_msgpack(
                &serde_json::json!({"account_id": ACCOUNT_A, "amount": 25}),
            ),
            if_absent: false,
            surrogate: Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
            // Resolved AND deferred: an insert's balance is settled at plan
            // time, so the resolution stays on the plan and the deferral is
            // what stops this core applying it.
            resolved_sum_targets: vec![ResolvedSumTarget::new(
                REMOTE_TARGET,
                ACCOUNT_A,
                SURROGATE_A,
            )],
            deferred_sum_targets: vec![REMOTE_TARGET.to_string()],
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    )];

    let task = make_default_task();
    let response = core.calvin_commit_for_test(&task, TID, &plans, 1, 100);
    assert_eq!(
        response.status,
        Status::Ok,
        "the source write itself must succeed: {:?}",
        response.error_code
    );

    assert_eq!(
        balance_in(&core, REMOTE_TARGET, SURROGATE_A),
        "100",
        "the sibling ApplyBalanceDelta task owns this delta; folding it here too \
         is the double-count the deferral exists to prevent"
    );
    assert!(
        core.sparse
            .get(
                DB,
                TID,
                SOURCE,
                &nodedb_types::StorageKey::for_surrogate(Surrogate(1))
            )
            .expect("read source row")
            .is_some(),
        "the source row must still have been written"
    );
}

/// The same path, with the deferral ABSENT, must still apply the balance.
///
/// Without this the fix above could be "never fold on the Calvin path",
/// which would silently drop every CO-RESIDENT balance committed through
/// Calvin — a wrong total in the other direction, and one no cross-shard test
/// would catch.
#[test]
fn the_calvin_path_still_folds_an_undeferred_binding() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");

    let plans = vec![nodedb_physical::physical_plan::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, SOURCE),
            document_id: "e1".to_string(),
            value: doc_format::encode_to_msgpack(
                &serde_json::json!({"account_id": ACCOUNT_A, "amount": 25}),
            ),
            if_absent: false,
            surrogate: Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: vec![ResolvedSumTarget::new(TARGET, ACCOUNT_A, SURROGATE_A)],
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    )];

    let task = make_default_task();
    let response = core.calvin_commit_for_test(&task, TID, &plans, 2, 101);
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        balance_of(&core, SURROGATE_A),
        "125",
        "a co-resident binding is this core's to apply, on every path"
    );
}

/// A source write committed through Calvin reports its affected-row count.
///
/// The flush answers with the reply the transaction's last plan computed
/// when it staged. The scheduler deposits it, and the coordinator shapes
/// the statement's `INSERT <n>` tag from it — so a bare `Ok` leaves an
/// autocommit CROSS-SHARD insert with no count at all and the statement
/// fails with "write response carried no affected-row count".
///
/// The single-shard COMMIT answers with the `COMMIT` tag and discards the
/// count. The cross-shard materialized-sum pair is the shape that makes a
/// ONE-STATEMENT autocommit write commit through Calvin.
#[test]
fn the_calvin_path_reports_its_affected_count() {
    use crate::control::server::shared::sql::staging_predicates::require_affected_count;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_collections(&mut core);
    seed_target(&mut core, SURROGATE_A, ACCOUNT_A, "100");

    let plans = vec![nodedb_physical::physical_plan::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, SOURCE),
            document_id: "e1".to_string(),
            value: doc_format::encode_to_msgpack(
                &serde_json::json!({"account_id": ACCOUNT_A, "amount": 25}),
            ),
            if_absent: false,
            surrogate: Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: vec![ResolvedSumTarget::new(TARGET, ACCOUNT_A, SURROGATE_A)],
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    )];

    let task = make_default_task();
    let response = core.calvin_commit_for_test(&task, TID, &plans, 3, 102);
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(
        require_affected_count(response.payload.as_bytes())
            .expect("a flush whose last plan renders an INSERT tag must carry its count"),
        1,
        "one row was inserted, so the flush reports one"
    );
}

/// A schemaless target row with typed `Decimal` and `NaiveDateTime` fields
/// keeps every untouched column's native type and stores the updated balance
/// as a typed `Value::Decimal` rather than flattening the row through JSON.
#[test]
fn a_schemaless_target_preserves_decimal_and_timestamp_types() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());

    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), TARGET.to_string()),
        CollectionConfig::new(TARGET),
    );
    register_source(&mut core);

    let created_at =
        nodedb_types::NdbDateTime::parse("2024-01-01 02:00:00").expect("valid timestamp");
    let credit_limit: rust_decimal::Decimal =
        "123456789012345678.95".parse().expect("valid decimal");
    let initial_balance: rust_decimal::Decimal = "10.50".parse().expect("valid decimal");
    let mut seed_fields = std::collections::HashMap::new();
    seed_fields.insert("id".to_string(), Value::String(ACCOUNT.into()));
    seed_fields.insert("created_at".to_string(), Value::NaiveDateTime(created_at));
    seed_fields.insert("credit_limit".to_string(), Value::Decimal(credit_limit));
    seed_fields.insert("balance".to_string(), Value::Decimal(initial_balance));
    let body = doc_format::encode_typed_resolved_body(&Value::Object(seed_fields))
        .expect("encode typed schemaless seed");
    let target_key = nodedb_types::StorageKey::for_surrogate(TARGET_SURROGATE);
    core.sparse
        .put(
            DB,
            TID,
            TARGET,
            &target_key,
            &body,
            core.bitemporal_ordinal(),
        )
        .expect("seed target row");

    insert_source_row(
        &mut core,
        &serde_json::json!({"account_id": ACCOUNT, "amount": 50}),
    );

    let stored = core
        .sparse
        .get(DB, TID, TARGET, &target_key)
        .expect("read back")
        .expect("row must still exist");
    let decoded = doc_format::decode_document_value(&stored).expect("decode typed schemaless row");
    assert_eq!(
        decoded.get("balance"),
        Some(&Value::Decimal(
            "60.50".parse().expect("expected decimal balance")
        )),
        "schemaless balance must stay a typed Decimal"
    );
    assert_eq!(
        decoded.get("created_at"),
        Some(&Value::NaiveDateTime(created_at)),
        "untouched TIMESTAMP column must keep its NaiveDateTime type"
    );
    assert_eq!(
        decoded.get("credit_limit"),
        Some(&Value::Decimal(credit_limit)),
        "untouched DECIMAL column must keep its Decimal type"
    );
}
