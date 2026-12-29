use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::enforcement::unique::UniqueJudge;
use crate::data::executor::handlers::point::apply_delete::PointDeleteParams;
use crate::data::executor::handlers::point::apply_put::PointPutParams;
use crate::data::executor::handlers::transaction::overlay::BitemporalStamp;
use crate::engine::document::store::{CollectionConfig, StorageKey};
use crate::types::{DatabaseId, TenantId};
use nodedb_types::Surrogate;

const TID: u64 = 1;
const COLL: &str = "places";
const SURROGATE: Surrogate = Surrogate(11);

fn db() -> u64 {
    DatabaseId::DEFAULT.as_u64()
}

fn key() -> StorageKey {
    StorageKey::for_surrogate(SURROGATE)
}

/// Register the collection with a secondary index and a full-text index
/// on `city`.
fn seed(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLL).with_index("city");
    config.text_fields =
        nodedb_physical::physical_plan::TextFieldSet::all_readable(vec!["city".to_string()]);
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
        config,
    );
    core.maintain_registered_paths_for_test();
}

fn stamp(sys_from: i64) -> BitemporalStamp {
    BitemporalStamp {
        sys_from,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
    }
}

/// Install a put the way a redo does: at the carried `sys_from`.
fn put_at(core: &mut CoreLoop, sys_from: i64, body: &[u8]) -> bool {
    core.apply_scope
        .bitemporal_stamps
        .insert(SURROGATE.as_u32(), stamp(sys_from));
    let txn = core.sparse.begin_write().unwrap();
    let outcome = core
        .apply_point_put(
            &txn,
            PointPutParams {
                database_id: db(),
                tid: TID,
                collection: COLL,
                storage_key: key(),
                surrogate: SURROGATE,
                value: body,
                index_text: true,
                user_roles: &[],
                enforce: false,
                unique: UniqueJudge::Unit,
                wal_lsn: None,
                resolved_targets: &[],
                guards: GuardScope::InjectOnly,
                valid_time: Default::default(),
            },
        )
        .unwrap();
    txn.commit().unwrap();
    core.apply_scope
        .bitemporal_stamps
        .remove(&SURROGATE.as_u32());
    assert_eq!(outcome.installed.version.sys_from, sys_from);
    outcome.history.is_some()
}

/// Install a delete the way a redo does: at the carried `sys_from`.
fn delete_at(core: &mut CoreLoop, sys_from: i64) -> bool {
    core.apply_scope
        .bitemporal_stamps
        .insert(SURROGATE.as_u32(), stamp(sys_from));
    let txn = core.sparse.begin_write().unwrap();
    let outcome = core
        .apply_point_delete(
            &txn,
            PointDeleteParams {
                database_id: db(),
                tid: TID,
                collection: COLL,
                document_id: "p",
                surrogate: SURROGATE,
                user_roles: &[],
                enforce: false,
                resolved_targets: &[],
            },
        )
        .unwrap();
    txn.commit().unwrap();
    core.apply_scope
        .bitemporal_stamps
        .remove(&SURROGATE.as_u32());
    outcome.history.is_some()
}

fn owners(core: &CoreLoop, city: &str, cut: Option<i64>) -> Vec<StorageKey> {
    let encoded = crate::engine::sparse::btree_versioned::encode_text(city);
    core.sparse
        .versioned_index_lookup_as_of(db(), TID, COLL, "city", &encoded, cut)
        .unwrap()
}

fn city_at(core: &CoreLoop, cut: Option<i64>) -> Option<String> {
    core.sparse
        .versioned_get_as_of(db(), TID, COLL, &key(), cut, None)
        .unwrap()
        .map(|body| {
            crate::data::executor::doc_format::decode_document(&body).unwrap()["city"]
                .as_str()
                .unwrap()
                .to_string()
        })
}

/// A put stamped below the row's newest version lands as history: the
/// stale value is found at its own cut only, and the current state, its
/// index, its text postings and the document cache stay on the newer
/// version.
#[test]
fn a_stale_put_installs_history_only() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    assert!(!put_at(&mut core, 100, br#"{"city":"oslo"}"#));
    assert!(!put_at(&mut core, 300, br#"{"city":"rome"}"#));
    let (docs_before, _) = core
        .inverted
        .corpus_stats(db(), TenantId::new(TID), COLL)
        .unwrap();

    assert!(put_at(&mut core, 200, br#"{"city":"paris"}"#));

    assert_eq!(city_at(&core, None).as_deref(), Some("rome"));
    assert_eq!(city_at(&core, Some(200)).as_deref(), Some("paris"));
    assert_eq!(city_at(&core, Some(150)).as_deref(), Some("oslo"));

    assert!(owners(&core, "paris", None).is_empty());
    assert!(owners(&core, "paris", Some(299)).contains(&key()));
    assert_eq!(owners(&core, "paris", Some(200)), vec![key()]);
    assert!(owners(&core, "paris", Some(199)).is_empty());
    assert!(owners(&core, "oslo", Some(200)).is_empty());
    assert_eq!(owners(&core, "oslo", Some(199)), vec![key()]);
    assert!(owners(&core, "rome", Some(200)).is_empty());
    assert_eq!(owners(&core, "rome", None), vec![key()]);

    let cached = core
        .doc_cache
        .get(db(), TID, COLL, &key())
        .map(<[u8]>::to_vec);
    if let Some(cached) = cached {
        let doc = crate::data::executor::doc_format::decode_document(&cached).unwrap();
        assert_eq!(doc["city"], "rome", "the cache holds the newest version");
    }
    let (docs_after, _) = core
        .inverted
        .corpus_stats(db(), TenantId::new(TID), COLL)
        .unwrap();
    assert_eq!(docs_before, docs_after, "text postings are current state");
}

/// A value the predecessor and the successor both hold stays findable at
/// the current cut when the stale version between them drops it.
#[test]
fn a_stale_put_keeps_a_value_the_successor_holds() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    put_at(&mut core, 100, br#"{"city":"oslo"}"#);
    put_at(&mut core, 300, br#"{"city":"oslo"}"#);

    assert!(put_at(&mut core, 200, br#"{"city":"rome"}"#));

    assert_eq!(owners(&core, "oslo", None), vec![key()]);
    assert!(owners(&core, "oslo", Some(200)).is_empty());
    assert_eq!(owners(&core, "rome", Some(200)), vec![key()]);
    assert!(owners(&core, "rome", None).is_empty());
    assert_eq!(city_at(&core, None).as_deref(), Some("oslo"));
}

/// A delete stamped below the row's newest version closes only the
/// version it deleted. The current row and its index stay.
#[test]
fn a_stale_delete_installs_history_only() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    put_at(&mut core, 100, br#"{"city":"oslo"}"#);
    put_at(&mut core, 300, br#"{"city":"oslo"}"#);

    assert!(delete_at(&mut core, 200));

    assert_eq!(city_at(&core, None).as_deref(), Some("oslo"));
    assert_eq!(city_at(&core, Some(200)), None);
    assert_eq!(city_at(&core, Some(199)).as_deref(), Some("oslo"));
    assert_eq!(owners(&core, "oslo", None), vec![key()]);
    assert!(owners(&core, "oslo", Some(200)).is_empty());
    assert_eq!(owners(&core, "oslo", Some(100)), vec![key()]);
    let (docs, _) = core
        .inverted
        .corpus_stats(db(), TenantId::new(TID), COLL)
        .unwrap();
    assert_eq!(docs, 1, "the current row keeps its text postings");
}

/// Rolling back a stale put removes the version and every entry it
/// wrote, at its own ordinal and at its successor's.
#[test]
fn a_stale_put_rolls_back_whole() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    put_at(&mut core, 100, br#"{"city":"oslo"}"#);
    put_at(&mut core, 300, br#"{"city":"oslo"}"#);

    core.apply_scope
        .bitemporal_stamps
        .insert(SURROGATE.as_u32(), stamp(200));
    let txn = core.sparse.begin_write().unwrap();
    let outcome = core
        .apply_point_put(
            &txn,
            PointPutParams {
                database_id: db(),
                tid: TID,
                collection: COLL,
                storage_key: key(),
                surrogate: SURROGATE,
                value: br#"{"city":"rome"}"#,
                index_text: true,
                user_roles: &[],
                enforce: false,
                unique: UniqueJudge::Unit,
                wal_lsn: None,
                resolved_targets: &[],
                guards: GuardScope::InjectOnly,
                valid_time: Default::default(),
            },
        )
        .unwrap();
    txn.commit().unwrap();
    core.apply_scope
        .bitemporal_stamps
        .remove(&SURROGATE.as_u32());

    let mut undo = Vec::new();
    crate::data::executor::handlers::transaction::undo::document_outcome::push_put_undo(
        &mut undo,
        crate::data::executor::handlers::transaction::undo::document_outcome::DocumentRow {
            collection: COLL,
            storage_key: key(),
        },
        outcome,
        None,
    );
    core.rollback_undo_log(db(), TID, undo).unwrap();

    assert_eq!(city_at(&core, Some(200)).as_deref(), Some("oslo"));
    assert_eq!(owners(&core, "oslo", Some(200)), vec![key()]);
    assert_eq!(owners(&core, "oslo", None), vec![key()]);
    assert!(owners(&core, "rome", Some(200)).is_empty());
    let txn = core.sparse.begin_write().unwrap();
    let live_at_300 = core
        .sparse
        .versioned_index_entry_exists_in_txn(
            &txn,
            crate::engine::sparse::btree_versioned::VersionedIndexEntry {
                database_id: db(),
                tenant: TID,
                coll: COLL,
                field: "city",
                value: "oslo",
                doc_id: &key(),
                sys_from: 300,
            },
        )
        .unwrap();
    assert!(
        !live_at_300,
        "the successor entry the install wrote is gone"
    );
}
