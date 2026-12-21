use nodedb_types::{DatabaseId, StorageKey, Surrogate, TenantId};
use nodedb_wal::record::{RecordType, WalRecordArgs};
use nodedb_wal::{TombstoneSet, WalRecord};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::transaction::redo_apply::test_commit::doc_put_sub_record;
use crate::engine::document::store::CollectionConfig;
use crate::wal::RedoRecord;

const TID: u64 = 1;
const COLL: &str = "ledger";

/// `(surrogate, document_id, submitted body)` in insertion order.
type Row = (u32, String, Vec<u8>);

fn chain_key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string())
}

/// Seed the collection's config the way boot does before WAL replay.
fn seed(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLL);
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    core.seed_doc_configs(&[(chain_key(), config)]);
}

fn rows() -> Vec<Row> {
    (1..=3u32)
        .map(|i| {
            let body =
                nodedb_types::json_to_msgpack(&serde_json::json!({"amount": i64::from(i) * 10}))
                    .expect("encode body");
            (i, format!("doc-00{i}"), body)
        })
        .collect()
}

fn lsn_of(row: &Row) -> u64 {
    10 + u64::from(row.0)
}

/// The `TransactionRedo` record the commit of `row` appends to the WAL.
fn redo_record(row: &Row) -> WalRecord {
    let (surrogate, doc_id, body) = row;
    let payload = RedoRecord {
        version: 1,
        ops: vec![doc_put_sub_record(COLL, doc_id, body, *surrogate)],
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo");
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn: lsn_of(row),
        tenant_id: TID,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

/// Install `row`'s record the way a live commit does.
fn install(core: &mut CoreLoop, row: &Row) {
    let (surrogate, doc_id, body) = row;
    core.install_with_undo_for_test(
        TID,
        lsn_of(row),
        vec![doc_put_sub_record(COLL, doc_id, body, *surrogate)],
    );
}

fn replay(core: &mut CoreLoop, rows: &[Row]) {
    let records: Vec<WalRecord> = rows.iter().map(redo_record).collect();
    core.replay_transaction_redo_wal(&records, 1, &TombstoneSet::new())
        .expect("restart replay");
}

fn stored(core: &CoreLoop, surrogate: u32) -> Vec<u8> {
    core.sparse
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            &StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("read row")
        .expect("row must exist")
}

fn stored_rows(core: &CoreLoop, rows: &[Row]) -> Vec<Vec<u8>> {
    rows.iter().map(|(s, _, _)| stored(core, *s)).collect()
}

/// The head's hash.
fn head(core: &CoreLoop) -> Option<String> {
    core.chain
        .heads
        .get(&chain_key())
        .map(|head| head.hash.clone())
}

/// Walk the chain with the Data Plane verifier. Returns the last link.
fn verified_chain(core: &CoreLoop, rows: &[Row]) -> String {
    let verdict = core
        .walk_hash_chain(DatabaseId::DEFAULT.as_u64(), TID, COLL)
        .expect("walk the chain");
    assert_eq!(verdict.broken, None, "the chain must verify from genesis");
    assert_eq!(verdict.entries, rows.len() as u64);
    verdict.last_hash
}

/// Restart replay of installed chained rows keeps each row's link and
/// leaves the head where the installs put it.
///
/// The redo record carries the submitted body only. Writing it back
/// verbatim drops `_chain_hash` from every durable row.
#[test]
fn restart_replay_keeps_every_installed_link() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rows = rows();

    let (before, head_before) = {
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        seed(&mut core);
        for row in &rows {
            install(&mut core, row);
        }
        let last = verified_chain(&core, &rows);
        assert_eq!(head(&core), Some(last), "the head is the last link");
        (stored_rows(&core, &rows), head(&core))
    };

    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    seed(&mut core);
    for pass in 1..=2 {
        replay(&mut core, &rows);
        assert_eq!(
            stored_rows(&core, &rows),
            before,
            "replay pass {pass} must leave every installed chained row byte-identical"
        );
        assert_eq!(
            head(&core),
            head_before,
            "replay pass {pass} moved the head"
        );
        assert_eq!(Some(verified_chain(&core, &rows)), head_before);
    }
}

/// A crash after the WAL append and before the install leaves the row
/// absent. Replay links it from the durable head, persists the new head,
/// and a second replay changes nothing.
#[test]
fn restart_replay_links_rows_the_crash_kept_from_installing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rows = rows();

    let first_row = {
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        seed(&mut core);
        install(&mut core, &rows[0]);
        stored(&core, rows[0].0)
    };

    let (after, head_after) = {
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        seed(&mut core);
        replay(&mut core, &rows);
        assert_eq!(stored(&core, rows[0].0), first_row);
        let last = verified_chain(&core, &rows);
        assert_eq!(head(&core), Some(last), "replay advanced the head per link");
        (stored_rows(&core, &rows), head(&core))
    };

    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    assert_eq!(
        head(&core),
        head_after,
        "replay persisted the head it advanced"
    );
    seed(&mut core);
    replay(&mut core, &rows);
    assert_eq!(stored_rows(&core, &rows), after);
    assert_eq!(head(&core), head_after);
}

/// The committed-redo apply over a row it already installed keeps the
/// row's link and the head. A Calvin record takes this path in restart
/// replay.
#[test]
fn a_committed_reapply_keeps_the_installed_link() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rows = rows();
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    seed(&mut core);
    for row in &rows {
        install(&mut core, row);
    }
    let before = stored_rows(&core, &rows);
    let head_before = head(&core);

    install(&mut core, &rows[1]);

    assert_eq!(stored_rows(&core, &rows), before);
    assert_eq!(head(&core), head_before);
    assert_eq!(Some(verified_chain(&core, &rows)), head_before);
}

/// A stored row edited behind the chain's back is reported at its
/// install-order position.
#[test]
fn a_tampered_stored_row_breaks_verification() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rows = rows();
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    seed(&mut core);
    for row in &rows {
        install(&mut core, row);
    }
    verified_chain(&core, &rows);

    let mut doc = doc_format::decode_document(&stored(&core, rows[1].0)).expect("decode");
    doc["amount"] = serde_json::json!(999);
    core.sparse
        .put(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            &StorageKey::for_surrogate(Surrogate::new(rows[1].0)),
            &doc_format::encode_to_msgpack(&doc),
            core.bitemporal_ordinal(),
        )
        .expect("overwrite row");

    let verdict = core
        .walk_hash_chain(DatabaseId::DEFAULT.as_u64(), TID, COLL)
        .expect("walk the chain");
    let brk = verdict.broken.expect("a tampered row must break the chain");
    assert_eq!(brk.index, 1);
    assert_eq!(
        brk.document_id,
        Some(StorageKey::for_surrogate(Surrogate::new(rows[1].0)).to_string())
    );
    assert_eq!(verdict.entries, 1);
}
