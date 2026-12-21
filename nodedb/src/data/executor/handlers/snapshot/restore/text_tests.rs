use super::*;

use nodedb_fts::FtsSearchParams;
use nodedb_fts::posting::QueryMode;

use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::doc_format;
use crate::engine::sparse::inverted::IndexDocScope;

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "restore_fts";

#[test]
fn plain_and_versioned_keys_name_their_document() {
    assert_eq!(
        document_of("0:7:docs:0000002a"),
        Some(((0, 7, "docs".to_string()), "0000002a"))
    );
    assert_eq!(
        document_of("3:7:docs:0000002a\x0000000000000000001234"),
        Some(((3, 7, "docs".to_string()), "0000002a"))
    );
    assert_eq!(document_of("not-a-key"), None);
}

/// The stored value of a live version holding `doc`.
fn live_value(doc: &serde_json::Value) -> Vec<u8> {
    crate::engine::sparse::btree_versioned::encode_value(
        crate::engine::sparse::btree_versioned::TAG_LIVE,
        i64::MIN,
        i64::MAX,
        &doc_format::encode_to_msgpack(doc),
    )
}

/// Register `COLL` with a full-text index on `body`, so the replay
/// indexes that field.
fn declare_body(core: &mut CoreLoop) {
    let mut config = crate::engine::document::store::CollectionConfig::new(COLL);
    config.text_fields =
        nodedb_physical::physical_plan::TextFieldSet::all_readable(vec!["body".to_string()]);
    core.doc_configs.insert(
        (DatabaseId::new(DB), TenantId::new(TID), COLL.to_string()),
        config,
    );
}

fn searchable(core: &CoreLoop, term: &str) -> bool {
    !core
        .inverted
        .search(
            DB,
            TenantId::new(TID),
            COLL,
            FtsSearchParams {
                query: term,
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .expect("search")
        .is_empty()
}

/// A snapshot install writes a row's body straight into the sparse
/// store, bypassing the write path that indexes text. This proves
/// `restore_text_index` catches the row up: the text an old index entry
/// named is gone, and the row's restored text is findable with no
/// manual `REINDEX`.
#[test]
fn restore_text_index_replaces_postings_a_direct_row_install_left_stale() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    declare_body(&mut core);
    let surrogate = nodedb_types::Surrogate::new(9);
    let key = StorageKey::for_surrogate(surrogate);

    // Index the row's OLD text through the normal indexing path, as a
    // live write would have before the snapshot install below replaced
    // the row underneath that index.
    let txn = core.sparse.begin_write().expect("begin write");
    core.inverted
        .index_document_in_txn(
            &txn,
            IndexDocScope {
                database_id: DB,
                tid: TenantId::new(TID),
                collection: COLL,
                surrogate,
                ordinal: crate::engine::sparse::inverted::UNVERSIONED,
            },
            &crate::data::executor::fts_text::extract_fts_fields(
                &serde_json::json!({ "body": "alpha original" }),
                &["body".to_string()],
            ),
        )
        .expect("index old text");
    txn.commit().expect("commit old index");
    assert!(searchable(&core, "alpha"), "the old text must be indexed");

    // The snapshot install writes the restored body straight into the
    // store, exactly as `restore_sparse` does, with no FTS side effect.
    let restored = serde_json::json!({"body": "beta replacement"});
    core.sparse
        .put(
            DB,
            TID,
            COLL,
            &key,
            &doc_format::encode_to_msgpack(&restored),
            1,
        )
        .expect("install the restored row");

    let snap = crate::types::TenantDataSnapshot {
        documents_versioned: vec![(
            crate::engine::sparse::btree_versioned::versioned_doc_key(DB, TID, COLL, &key, 1),
            live_value(&restored),
        )],
        ..Default::default()
    };
    let reindexed = core.restore_text_index(&snap).expect("restore text index");
    assert_eq!(reindexed, 1, "the one restored version must be replayed");

    assert!(
        !searchable(&core, "alpha"),
        "the pre-restore text must no longer match"
    );
    assert!(
        searchable(&core, "beta"),
        "the restored row's text must be findable with no manual REINDEX"
    );
}

/// The tokens a read of `COLL`'s whole-document index at `at` sees for
/// row `id`.
fn tokens_at(core: &CoreLoop, id: u32, at: i64) -> Vec<String> {
    core.inverted
        .text_cut_view(
            DB,
            TenantId::new(TID),
            nodedb_fts::IndexScope::document(COLL),
            at,
        )
        .expect("cut view")
        .docs
        .into_iter()
        .filter(|d| d.doc_id == Surrogate::new(id))
        .flat_map(|d| d.tokens)
        .collect()
}

/// Whether a read of `COLL`'s whole-document index at `at` hides the
/// live text of row `id`.
fn hidden_at(core: &CoreLoop, id: u32, at: i64) -> bool {
    core.inverted
        .text_cut_view(
            DB,
            TenantId::new(TID),
            nodedb_fts::IndexScope::document(COLL),
            at,
        )
        .expect("cut view")
        .hidden
        .contains(Surrogate::new(id))
}

/// A snapshot carries every stored sync-frame version. A restore on
/// another core installs them and re-indexes the declared fields of a
/// row with no restored body, each version at its own ordinal. A row
/// with a restored body takes its text from the body.
#[test]
fn snapshot_capture_and_restore_carry_frame_text() {
    let frame = |text: &str| -> Vec<(String, String)> {
        if text.is_empty() {
            Vec::new()
        } else {
            vec![("body".to_string(), text.to_string())]
        }
    };
    let source_dir = tempfile::tempdir().expect("tempdir");
    let (mut source, _req, _resp) = make_core_with_dir(source_dir.path());
    declare_body(&mut source);
    for (id, ordinal, text) in [
        (7, 10, "alpha"),
        (7, 20, "beta"),
        (8, 10, "gamma"),
        (8, 20, ""),
        (9, 10, "zulu"),
    ] {
        source
            .write_synced_text(DB, TID, COLL, Surrogate::new(id), &frame(text), ordinal)
            .expect("write frame");
    }
    let restored_body = serde_json::json!({"body": "delta"});
    let key = StorageKey::for_surrogate(Surrogate::new(9));
    let snap = crate::types::TenantDataSnapshot {
        synced_text: source.capture_synced_text(DB, TID).expect("capture frames"),
        documents_versioned: vec![(
            crate::engine::sparse::btree_versioned::versioned_doc_key(DB, TID, COLL, &key, 5),
            live_value(&restored_body),
        )],
        ..Default::default()
    };
    assert_eq!(snap.synced_text.len(), 5, "every frame version travels");
    let bytes = zerompk::to_msgpack_vec(&snap).expect("encode snapshot");
    let snap: crate::types::TenantDataSnapshot =
        zerompk::from_msgpack(&bytes).expect("decode snapshot");

    let target_dir = tempfile::tempdir().expect("tempdir");
    let (mut target, _req, _resp) = make_core_with_dir(target_dir.path());
    declare_body(&mut target);
    // The document install lands row 9's body, as `restore_sparse` does.
    target
        .sparse
        .put(
            DB,
            TID,
            COLL,
            &key,
            &doc_format::encode_to_msgpack(&restored_body),
            5,
        )
        .expect("install row 9's body");
    let replayed = target.restore_text_index(&snap).expect("restore");
    assert_eq!(
        replayed,
        1 + 4,
        "one restored version and four body-less frames"
    );

    assert!(
        tokens_at(&target, 7, 15)
            .iter()
            .any(|t| t.contains("alpha"))
    );
    // A cut lists ended versions only. Row 7's version at 20 is live, so
    // a cut at 25 hides nothing of it and the live index answers.
    assert!(tokens_at(&target, 7, 25).is_empty());
    assert!(!hidden_at(&target, 7, 25), "row 7's live text reads at 25");
    assert!(searchable(&target, "beta"));
    assert!(!searchable(&target, "gamma"), "row 8 ended at 20");
    assert!(
        tokens_at(&target, 8, 15)
            .iter()
            .any(|t| t.contains("gamma"))
    );
    assert!(searchable(&target, "delta"), "row 9 takes its body");
    assert!(
        !searchable(&target, "zulu"),
        "a restored body wins over a frame"
    );
    assert_eq!(
        target.capture_synced_text(DB, TID).expect("frames"),
        snap.synced_text,
        "the target stores the frames for its own later rebuild"
    );
}

/// A row whose body the local store holds, and the snapshot does not
/// carry, keeps its body's text. Its snapshot frames are only stored.
#[test]
fn a_locally_bodied_row_keeps_its_body_text_over_snapshot_frames() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    declare_body(&mut core);
    let surrogate = Surrogate::new(9);
    let key = StorageKey::for_surrogate(surrogate);
    let local = serde_json::json!({"body": "kilo local"});
    core.sparse
        .put(
            DB,
            TID,
            COLL,
            &key,
            &doc_format::encode_to_msgpack(&local),
            5,
        )
        .expect("store the local body");
    let txn = core.sparse.begin_write().expect("begin write");
    core.inverted
        .index_document_in_txn(
            &txn,
            IndexDocScope {
                database_id: DB,
                tid: TenantId::new(TID),
                collection: COLL,
                surrogate,
                ordinal: crate::engine::sparse::inverted::UNVERSIONED,
            },
            &crate::data::executor::fts_text::extract_fts_fields(&local, &["body".to_string()]),
        )
        .expect("index the local body");
    txn.commit().expect("commit local index");

    let snap = crate::types::TenantDataSnapshot {
        synced_text: vec![SyncedTextEntry {
            database_id: DB,
            tenant_id: TID,
            collection: COLL.to_string(),
            surrogate: surrogate.as_u32(),
            ordinal: 10,
            fields: vec![("body".to_string(), "lima frame".to_string())],
        }],
        ..Default::default()
    };
    assert_eq!(core.restore_text_index(&snap).expect("restore"), 0);
    assert!(searchable(&core, "kilo"), "the local body keeps its text");
    assert!(!searchable(&core, "lima"), "the frame is only stored");
    assert_eq!(
        core.capture_synced_text(DB, TID).expect("frames"),
        snap.synced_text,
        "the frame is stored"
    );
}

/// The replay keeps the text history: a read at a cut between two
/// restored versions matches the older text, and a read after the
/// restored delete matches nothing.
#[test]
fn restore_text_index_replays_every_version_at_its_ordinal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    declare_body(&mut core);
    let surrogate = nodedb_types::Surrogate::new(5);
    let key = StorageKey::for_surrogate(surrogate);
    let version = |sys_from: i64| {
        crate::engine::sparse::btree_versioned::versioned_doc_key(DB, TID, COLL, &key, sys_from)
    };
    let tombstone = crate::engine::sparse::btree_versioned::encode_value(
        crate::engine::sparse::btree_versioned::TAG_TOMBSTONE,
        i64::MIN,
        i64::MAX,
        &[],
    );
    let snap = crate::types::TenantDataSnapshot {
        documents_versioned: vec![
            (
                version(20),
                live_value(&serde_json::json!({"body": "beta"})),
            ),
            (
                version(10),
                live_value(&serde_json::json!({"body": "alpha"})),
            ),
            (version(30), tombstone),
        ],
        ..Default::default()
    };
    assert_eq!(core.restore_text_index(&snap).expect("replay"), 3);

    let view = |at: i64| {
        core.inverted
            .text_cut_view(
                DB,
                TenantId::new(TID),
                nodedb_fts::IndexScope::document(COLL),
                at,
            )
            .expect("cut view")
    };
    let tokens_at = |at: i64| -> Vec<String> {
        view(at)
            .docs
            .into_iter()
            .filter(|d| d.doc_id == surrogate)
            .flat_map(|d| d.tokens)
            .collect()
    };
    assert!(tokens_at(15).iter().any(|t| t.contains("alpha")));
    assert!(tokens_at(25).iter().any(|t| t.contains("beta")));
    assert!(tokens_at(35).is_empty(), "deleted at 30");
    assert!(
        !searchable(&core, "beta"),
        "the current read sees the delete"
    );
}
