use std::sync::Arc;

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

use super::super::TransactionRedoPayload;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::session::DpStagedMarker;
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::VShardId;
use crate::wal::{RedoRecord, WalManager};

fn state_with_catalog(collections: &[&str]) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("dp-staged-payload.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    for name in collections {
        let stored = StoredCollection::stamped_for_test(1, name, "owner");
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &stored)
            .expect("put collection");
    }
    (state, dir)
}

fn empty_redo() -> RedoRecord {
    RedoRecord {
        version: 1,
        ops: Vec::new(),
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

fn marker(
    collection: &str,
    kind: IncarnationKind,
    sum_targets: Vec<&str>,
    adds_storage: bool,
) -> DpStagedMarker {
    DpStagedMarker {
        vshard_id: VShardId::new(1),
        database_id: DatabaseId::DEFAULT,
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        incarnation_kind: kind,
        sum_targets: sum_targets.into_iter().map(str::to_owned).collect(),
        adds_storage,
        lease_scope: None,
    }
}

#[test]
fn dp_staged_markers_merge_into_payload_fields_and_require_sum_target_pins() {
    let (state, _dir) = state_with_catalog(&["orders", "accounts"]);

    let missing = vec![marker(
        "orders",
        IncarnationKind::Collection,
        vec!["missing_sum"],
        false,
    )];
    let err = TransactionRedoPayload::from_commit(
        &state,
        DatabaseId::DEFAULT,
        TenantId::new(1),
        empty_redo(),
        &[],
        &missing,
        EventSource::User,
    )
    .expect_err("missing sum target must refuse with CollectionNotFound");
    assert!(matches!(
        err,
        crate::Error::CollectionNotFound { collection, .. } if collection == "missing_sum"
    ));

    let valid = vec![
        marker(
            "orders",
            IncarnationKind::Collection,
            vec!["accounts"],
            false,
        ),
        marker("grid", IncarnationKind::Array, Vec::new(), true),
    ];
    let payload = TransactionRedoPayload::from_commit(
        &state,
        DatabaseId::DEFAULT,
        TenantId::new(1),
        empty_redo(),
        &[],
        &valid,
        EventSource::User,
    )
    .expect("payload");
    assert_eq!(payload.collections, vec!["grid", "orders"]);
    assert_eq!(
        payload.incarnation_names,
        vec![
            ("grid".to_owned(), IncarnationKind::Array),
            ("orders".to_owned(), IncarnationKind::Collection),
        ]
    );
    assert!(payload.adds_storage);
    let pinned: Vec<&str> = payload
        .pins
        .configs
        .iter()
        .map(|p| p.key.collection.as_str())
        .collect();
    assert_eq!(pinned, vec!["accounts", "orders"]);
}
