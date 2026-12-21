use super::*;
use crate::bridge::envelope::ErrorCode;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::transaction::redo_apply::test_commit::doc_put_sub_record;
use crate::engine::document::store::CollectionConfig;
use nodedb_physical::physical_plan::RedoOrigin;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};

const TID: u64 = 1;
const COLL: &str = "ledger";

fn key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string())
}

fn register(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLL);
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    core.doc_configs.insert(key(), config);
}

fn body(amount: i64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({"amount": amount})).expect("encode")
}

fn mark(core: &mut CoreLoop, surrogate: u32, value: &[u8]) -> crate::Result<()> {
    let mut guard = ChainGuard::begin(core, DatabaseId::DEFAULT.as_u64(), TID, COLL);
    guard.chain_insert(core, Surrogate::new(surrogate), value)
}

fn put_plan(surrogate: u32, value: Vec<u8>) -> PhysicalPlan {
    let doc_id = format!("doc-{surrogate}");
    PhysicalPlan::Document(DocumentOp::PointPut {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
        document_id: doc_id.clone(),
        value,
        surrogate: Surrogate::new(surrogate),
        pk_bytes: doc_id.into_bytes(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    })
}

/// An unreadable body must fail the insert, never be hashed as an empty
/// document: a link over nothing the row contains switches off the
/// tamper evidence the chain exists for.
#[test]
fn an_undecodable_body_fails_the_insert_and_leaves_the_head() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core);
    let mut value = body(10);
    value.push(0xC0);
    assert!(mark(&mut core, 1, &value).is_err());
    assert!(
        core.chain.heads.is_empty(),
        "a failed insert must not advance the head"
    );
    assert!(
        core.chain.intents.is_empty(),
        "a failed insert must mark nothing"
    );
}

#[test]
fn a_supplied_chain_field_fails_the_insert() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core);
    let value =
        nodedb_types::json_to_msgpack(&serde_json::json!({"_chain_hash": "x"})).expect("encode");
    assert!(matches!(
        mark(&mut core, 1, &value),
        Err(crate::Error::RejectedConstraint { .. })
    ));
    assert!(core.chain.intents.is_empty());
}

/// Each committed row stores the link that became the head, one position
/// after the previous one, and no intent outlives its write.
#[test]
fn each_link_advances_the_head_one_position() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core);
    let task = make_default_task();
    for surrogate in 1..=2u32 {
        let resp = core.commit_plans_for_test(
            &task,
            TID,
            &[put_plan(surrogate, body(i64::from(surrogate)))],
            10 + u64::from(surrogate),
        );
        assert_eq!(resp.status, Status::Ok);
        let stored = core
            .sparse
            .get(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                COLL,
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
            )
            .expect("read")
            .expect("row");
        let view = doc_format::decode_document(&stored).expect("decode");
        let link = hash_chain::stored_link(&view).expect("the row stores its link");
        assert_eq!(link.seq, u64::from(surrogate));
        assert_eq!(
            core.chain.heads.get(&key()),
            Some(&link),
            "the link is the head"
        );
    }
    assert!(core.chain.intents.is_empty());
}

#[test]
fn a_disabled_chain_is_not_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    assert!(mark(&mut core, 1, b"anything at all").is_ok());
    assert!(core.chain.intents.is_empty());
}

/// The head is durable: a reopened core resumes the chain where the
/// previous process left it, and the chain verifies across the restart.
#[test]
fn the_chain_head_survives_a_restart() {
    let db = DatabaseId::DEFAULT;
    let dir = tempfile::tempdir().expect("tempdir");
    let task = make_default_task();

    let head_before_restart = {
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        register(&mut core);
        for surrogate in 1..=2u32 {
            let resp = core.commit_plans_for_test(
                &task,
                TID,
                &[put_plan(surrogate, body(i64::from(surrogate)))],
                10 + u64::from(surrogate),
            );
            assert_eq!(resp.status, Status::Ok, "pre-restart insert must succeed");
        }
        core.chain.heads.get(&key()).cloned()
    };
    assert_eq!(head_before_restart.as_ref().map(|head| head.seq), Some(2));

    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    assert_eq!(
        core.chain.heads.get(&key()).cloned(),
        head_before_restart,
        "the reopened core must rehydrate the persisted head"
    );
    register(&mut core);
    let resp = core.commit_plans_for_test(&task, TID, &[put_plan(3, body(3))], 13);
    assert_eq!(resp.status, Status::Ok, "post-restart insert must succeed");

    let verdict = core
        .walk_hash_chain(db.as_u64(), TID, COLL)
        .expect("walk the chain");
    assert_eq!(
        verdict.broken, None,
        "the chain must verify across the restart"
    );
    assert_eq!(verdict.entries, 3);
}

/// A bitemporal chained collection keeps its rows on the versioned table.
/// Append-only refuses UPDATE and DELETE, so every row holds exactly one
/// version, and walking the current versions walks the whole chain.
#[test]
fn a_bitemporal_chain_verifies() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let mut config = CollectionConfig::new(COLL);
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    config.bitemporal = true;
    core.doc_configs.insert(key(), config);
    let task = make_default_task();
    for surrogate in 1..=2u32 {
        let resp = core.commit_plans_for_test(
            &task,
            TID,
            &[put_plan(surrogate, body(i64::from(surrogate)))],
            10 + u64::from(surrogate),
        );
        assert_eq!(resp.status, Status::Ok);
    }
    let verdict = core
        .walk_hash_chain(DatabaseId::DEFAULT.as_u64(), TID, COLL)
        .expect("walk the chain");
    assert_eq!(verdict.broken, None);
    assert_eq!(verdict.entries, 2);
}

/// The link covers the row as stored, generated columns included, and
/// the verifier recomputes it from the stored bytes alone.
#[test]
fn the_link_covers_generated_columns_as_stored() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let (expr, depends_on) =
        nodedb_query::expr_parse::parse_generated_expr("amount * 2").expect("parse");
    let mut config = CollectionConfig::new(COLL);
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    config.enforcement.generated_columns =
        vec![nodedb_physical::physical_plan::GeneratedColumnSpec {
            name: "doubled".to_string(),
            expr,
            depends_on,
        }];
    core.doc_configs.insert(key(), config);
    let task = make_default_task();
    let resp = core.commit_plans_for_test(&task, TID, &[put_plan(1, body(21))], 11);
    assert_eq!(resp.status, Status::Ok);

    let stored = core
        .sparse
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            &nodedb_types::StorageKey::for_surrogate(Surrogate::new(1)),
        )
        .expect("read")
        .expect("row");
    let view = doc_format::decode_document(&stored).expect("decode");
    assert_eq!(view.get("doubled").and_then(|v| v.as_f64()), Some(42.0));
    let verdict = core
        .walk_hash_chain(DatabaseId::DEFAULT.as_u64(), TID, COLL)
        .expect("walk the chain");
    assert_eq!(verdict.broken, None);
    assert_eq!(verdict.entries, 1);
}

fn stored_row(core: &CoreLoop, surrogate: u32) -> Vec<u8> {
    core.sparse
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("read")
        .expect("row")
}

fn stored_link_of(core: &CoreLoop, surrogate: u32) -> Option<ChainHead> {
    hash_chain::stored_link(
        &doc_format::decode_document(&stored_row(core, surrogate)).expect("decode"),
    )
}

/// Chained rows committed on a source core, as a backup captures them:
/// `(stored body, link)` in position order.
fn source_rows(dir: &std::path::Path) -> Vec<(Vec<u8>, ChainHead)> {
    let (mut core, _req, _resp) = make_core_with_dir(dir);
    register(&mut core);
    let task = make_default_task();
    for surrogate in [3u32, 1, 2] {
        let resp = core.commit_plans_for_test(
            &task,
            TID,
            &[put_plan(surrogate, body(i64::from(surrogate) * 10))],
            10 + u64::from(surrogate),
        );
        assert_eq!(resp.status, Status::Ok);
    }
    let mut rows: Vec<(Vec<u8>, ChainHead)> = [3u32, 1, 2]
        .into_iter()
        .map(|s| {
            let link = stored_link_of(&core, s).expect("source link");
            (stored_row(&core, s), link)
        })
        .collect();
    rows.sort_by_key(|(_, link)| link.seq);
    rows
}

fn restore(core: &mut CoreLoop, lsn: u64, surrogate: u32, body: &[u8]) -> Option<ErrorCode> {
    let op = doc_put_sub_record(COLL, &format!("r{surrogate}"), body, surrogate);
    core.install_from_for_test(TID, lsn, vec![op], RedoOrigin::Restore)
        .1
}

/// A restore sends each row as stored, carrying its source link. Into an
/// empty collection in position order, every row relinks to its source
/// link under whatever surrogate it lands, and a re-delivered record
/// changes nothing.
#[test]
fn a_restored_row_relinks_to_its_source_link() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let rows = source_rows(source_dir.path());

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core);
    for pass in 0..2u64 {
        for (i, (row, link)) in rows.iter().enumerate() {
            let surrogate = 50 + i as u32;
            assert_eq!(
                restore(&mut core, 100 + pass * 10 + i as u64, surrogate, row),
                None
            );
            assert_eq!(stored_link_of(&core, surrogate).as_ref(), Some(link));
        }
    }
    let verdict = core
        .walk_hash_chain(DatabaseId::DEFAULT.as_u64(), TID, COLL)
        .expect("walk the chain");
    assert_eq!(verdict.broken, None);
    assert_eq!(verdict.entries, rows.len() as u64);
}

/// A restored row whose surrogate already holds a different row is a
/// conflict, never a silently dropped body.
#[test]
fn a_restore_onto_a_different_row_is_a_conflict() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let rows = source_rows(source_dir.path());

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core);
    assert_eq!(restore(&mut core, 100, 50, &rows[0].0), None);
    let conflict = restore(&mut core, 101, 50, &rows[1].0);
    assert!(
        conflict.is_some(),
        "a different body on a present row must refuse"
    );
    assert_eq!(stored_row(&core, 50), rows[0].0, "the present row stays");
}

/// A committed transaction never carries a link: only a restore relinks.
#[test]
fn a_commit_that_carries_a_link_is_refused() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let rows = source_rows(source_dir.path());

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register(&mut core);
    let op = doc_put_sub_record(COLL, "r50", &rows[0].0, 50);
    let (_, error) = core.install_from_for_test(TID, 100, vec![op], RedoOrigin::Commit);
    assert!(
        error.is_some(),
        "a commit's put carrying a chain link must refuse"
    );
    assert!(core.chain.intents.is_empty());
}

fn strict_schema() -> nodedb_types::columnar::StrictSchema {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    StrictSchema::new(vec![
        ColumnDef::required("_rowid", ColumnType::Int64),
        ColumnDef::nullable("amount", ColumnType::Int64),
        ColumnDef::nullable(hash_chain::CHAIN_HASH_FIELD, ColumnType::String),
        ColumnDef::nullable(hash_chain::CHAIN_SEQ_FIELD, ColumnType::Int64),
    ])
    .expect("schema")
}

fn register_strict(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLL).with_storage_mode(
        nodedb_physical::physical_plan::StorageMode::Strict {
            schema: strict_schema(),
        },
    );
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    core.doc_configs.insert(key(), config);
}

fn strict_link_of(core: &CoreLoop, surrogate: u32) -> Option<ChainHead> {
    let config = core.doc_configs.get(&key()).expect("config");
    let view = core
        .decode_stored_document(config, &stored_row(core, surrogate))
        .expect("decode strict row");
    hash_chain::stored_link(&view)
}

/// A strict source, backed up as re-issue sends it: each stored Binary
/// Tuple decoded back to MessagePack, `(body, link)` in position order.
fn strict_source_rows(dir: &std::path::Path) -> Vec<(Vec<u8>, ChainHead)> {
    let (mut core, _req, _resp) = make_core_with_dir(dir);
    register_strict(&mut core);
    let task = make_default_task();
    for surrogate in [3u32, 1, 2] {
        let resp = core.commit_plans_for_test(
            &task,
            TID,
            &[put_plan(surrogate, body(i64::from(surrogate) * 10))],
            10 + u64::from(surrogate),
        );
        assert_eq!(resp.status, Status::Ok);
    }
    let mut rows: Vec<(Vec<u8>, ChainHead)> = [3u32, 1, 2]
        .into_iter()
        .map(|s| {
            let body = crate::data::executor::strict_format::binary_tuple_to_msgpack(
                &stored_row(&core, s),
                &strict_schema(),
            )
            .expect("strict row decodes");
            (body, strict_link_of(&core, s).expect("source link"))
        })
        .collect();
    rows.sort_by_key(|(_, link)| link.seq);
    rows
}

#[test]
fn a_restored_strict_row_relinks_to_its_source_link() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let rows = strict_source_rows(source_dir.path());

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_strict(&mut core);
    for (i, (row, link)) in rows.iter().enumerate() {
        let surrogate = 50 + i as u32;
        assert_eq!(restore(&mut core, 100 + i as u64, surrogate, row), None);
        assert_eq!(strict_link_of(&core, surrogate).as_ref(), Some(link));
    }
    let verdict = core
        .walk_hash_chain(DatabaseId::DEFAULT.as_u64(), TID, COLL)
        .expect("walk the chain");
    assert_eq!(verdict.broken, None);
    assert_eq!(verdict.entries, rows.len() as u64);
}

#[test]
fn a_strict_restore_onto_a_different_row_is_a_conflict() {
    let source_dir = tempfile::tempdir().expect("tempdir");
    let rows = strict_source_rows(source_dir.path());

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    register_strict(&mut core);
    assert_eq!(restore(&mut core, 100, 50, &rows[0].0), None);
    let before = stored_row(&core, 50);
    assert_eq!(
        restore(&mut core, 101, 50, &rows[0].0),
        None,
        "the same row is kept"
    );
    assert!(
        restore(&mut core, 102, 50, &rows[1].0).is_some(),
        "a different body on a present strict row must refuse"
    );
    assert_eq!(stored_row(&core, 50), before, "the present row stays");
}
