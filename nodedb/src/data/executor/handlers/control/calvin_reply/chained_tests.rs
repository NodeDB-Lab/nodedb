use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, RlsWriteCheck, StorageKey, Surrogate, Value};

use super::super::fixtures::{TID, coll, object, returning, text};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::enforcement::hash_chain::{CHAIN_HASH_FIELD, CHAIN_SEQ_FIELD};
use crate::data::executor::response_codec::{RowsPayload, StagedReturningImages};
use crate::engine::document::store::CollectionConfig;
use crate::types::TenantId;

const LEDGER: &str = "ledger";

/// A link as `(seq, hash)`.
type Link = (u64, String);

/// Declare the ledger `HASH_CHAIN` on `core`.
fn chain_ledger(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(LEDGER);
    config.enforcement.append_only = true;
    config.enforcement.hash_chain = true;
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), LEDGER.to_string()),
        config,
    );
}

/// An insert of `id` into the chained ledger, returning its link.
fn insert(id: &str, surrogate: u32, memo: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: coll(LEDGER),
        document_id: id.to_string(),
        value: object(&[("memo", text(memo))]),
        if_absent: false,
        surrogate: Surrogate::new(surrogate),
        returning: returning(&["memo", CHAIN_HASH_FIELD, CHAIN_SEQ_FIELD]),
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

fn link_of(fields: &Value) -> Link {
    let seq = match fields.get(CHAIN_SEQ_FIELD) {
        Some(Value::Integer(seq)) => u64::try_from(*seq).expect("a positive seq"),
        other => panic!("a chain seq, got {other:?}"),
    };
    let hash = match fields.get(CHAIN_HASH_FIELD) {
        Some(Value::String(hash)) => hash.clone(),
        other => panic!("a chain hash, got {other:?}"),
    };
    (seq, hash)
}

/// The link base stores for the row at `surrogate`.
fn stored_link(core: &CoreLoop, surrogate: u32) -> Link {
    let bytes = core
        .current_row_body(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            LEDGER,
            &StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("read")
        .expect("the install stored the row");
    let config = core
        .doc_configs
        .get(&(DatabaseId::DEFAULT, TenantId::new(TID), LEDGER.to_string()))
        .expect("config");
    let view = core.decode_stored_document(config, &bytes).expect("decode");
    let link =
        crate::data::executor::enforcement::hash_chain::stored_link(&view).expect("a linked row");
    (link.seq, link.hash)
}

/// Commit `plans` as the slice at `epoch`. Returns the link of each
/// plan's staged image, in plan order, and the links of the rows the
/// install answered.
fn commit(core: &mut CoreLoop, plans: &[PhysicalPlan], epoch: u64) -> (Vec<Link>, Vec<Link>) {
    let (staged, installed) = core.calvin_commit_staged_for_test(
        &make_default_task(),
        TID,
        plans,
        (epoch, 0),
        epoch * 100,
    );
    assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);
    let installed = installed.expect("the stage admitted the slice");
    assert_eq!(installed.status, Status::Ok, "{:?}", installed.error_code);
    assert!(installed.error_code.is_none(), "{:?}", installed.error_code);
    let images: StagedReturningImages =
        zerompk::from_msgpack(staged.payload.as_bytes()).expect("stage images");
    let image_links = images
        .plans
        .iter()
        .flat_map(|plan| plan.rows.iter().map(|row| link_of(&row.fields)))
        .collect();
    let payload: RowsPayload =
        zerompk::from_msgpack(installed.payload.as_bytes()).expect("RETURNING rows");
    let reply_links = payload
        .rows
        .iter()
        .map(|row| {
            let fields = Value::Object(
                payload
                    .columns
                    .iter()
                    .cloned()
                    .zip(row.iter().map(|cell| cell.0.clone()))
                    .collect(),
            );
            link_of(&fields)
        })
        .collect();
    (image_links, reply_links)
}

/// The reply of a chained insert carries the link its install stores.
#[test]
fn a_chained_returning_carries_the_installed_link() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    chain_ledger(&mut core);

    let (images, reply) = commit(&mut core, &[insert("l1", 7, "first")], 1);

    let stored = stored_link(&core, 7);
    assert_eq!(stored.0, 1);
    assert_eq!(reply, vec![stored.clone()]);
    assert_eq!(images, vec![stored]);
}

/// Two chained inserts, one after the other in Calvin order, each answer
/// their own link: the second links after the first.
#[test]
fn two_chained_inserts_each_answer_their_own_link() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    chain_ledger(&mut core);

    let (_, first) = commit(&mut core, &[insert("l1", 7, "first")], 1);
    let (_, second) = commit(&mut core, &[insert("l2", 8, "second")], 2);

    let (stored_first, stored_second) = (stored_link(&core, 7), stored_link(&core, 8));
    assert_eq!(first, vec![stored_first.clone()]);
    assert_eq!(second, vec![stored_second.clone()]);
    assert_eq!(stored_second.0, stored_first.0 + 1);
    assert_ne!(stored_first.1, stored_second.1);
}

/// The install links a slice's puts in row-identity order. A later plan
/// that writes a row sorting first links first, and each plan's image
/// carries the link the install stores for its row.
#[test]
fn plans_of_one_slice_answer_the_links_of_the_install_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    chain_ledger(&mut core);

    let (images, reply) = commit(
        &mut core,
        &[
            insert("l2", 8, "written first"),
            insert("l1", 7, "sorts first"),
        ],
        1,
    );

    let (l1, l2) = (stored_link(&core, 7), stored_link(&core, 8));
    assert_eq!((l1.0, l2.0), (1, 2), "the install links l1 first");
    assert_eq!(images, vec![l2, l1.clone()], "each plan keeps its own row");
    assert_eq!(reply, vec![l1], "the last RETURNING plan answers");
}
