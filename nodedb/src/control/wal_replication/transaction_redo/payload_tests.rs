use super::*;
use crate::wal::CalvinStamp;
use nodedb_physical::physical_plan::CalvinReplySpec;

fn payload(stamp: Option<CalvinStamp>, calvin: Option<CalvinRedoMeta>) -> TransactionRedoPayload {
    TransactionRedoPayload {
        redo: RedoRecord {
            version: 1,
            ops: Vec::new(),
            calvin_stamp: stamp,
            cross_shard_applied: None,
            row_sources: Vec::new(),
            publishes: Vec::new(),
            row_changes: Vec::new(),
            user_roles: Vec::new(),
            sum_targets: Vec::new(),
            pins: RedoPins::default(),
        },
        collections: vec!["orders".into()],
        incarnation_names: Vec::new(),
        sum_targets: Vec::new(),
        identities: Vec::new(),
        event_source: EventSource::User,
        origin: RedoOrigin::Commit,
        calvin,
        reads: Vec::new(),
        snapshot_ordinal: None,
        adds_storage: false,
        pins: RedoPins::default(),
    }
}

fn meta() -> CalvinRedoMeta {
    CalvinRedoMeta {
        epoch_system_ms: 1_700,
        reply: CalvinReplySpec::Count(vec![7]),
        primary_write: true,
        user_write: true,
        returning: false,
    }
}

fn install_of(payload: &TransactionRedoPayload) -> crate::Result<Option<CalvinInstall>> {
    match payload.apply_plan()? {
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo { calvin, .. }) => Ok(calvin),
        other => panic!("apply plan must be ApplyTransactionRedo, got {other:?}"),
    }
}

#[test]
fn a_session_redo_installs_without_a_calvin_install() {
    let plain = payload(None, None);
    assert_eq!(install_of(&plain).expect("plan"), None);
}

#[test]
fn a_calvin_redo_installs_at_its_stamped_position() {
    let stamp = CalvinStamp {
        epoch: 9,
        position: 4,
        vshard_id: 2,
        mirror_database: None,
    };
    let calvin = payload(Some(stamp), Some(meta()));
    assert_eq!(
        install_of(&calvin).expect("plan"),
        Some(CalvinInstall {
            epoch: 9,
            position: 4,
            epoch_system_ms: 1_700,
            reply: CalvinReplySpec::Count(vec![7]),
            user_write: true,
            mirror: false,
        })
    );
}

/// A mirror's slice records under the mirror's ledger, installs as a
/// mirror install, and carries no trigger dedup key.
#[test]
fn a_mirrored_redo_names_its_mirror_and_drops_the_dedup_key() {
    let stamp = CalvinStamp {
        epoch: 9,
        position: 4,
        vshard_id: 2,
        mirror_database: None,
    };
    let mut calvin = payload(Some(stamp), Some(meta()));
    calvin.redo.cross_shard_applied = Some(crate::wal::CrossShardAppliedKey {
        source_vshard: 1,
        source_lsn: 2,
        source_sequence: 3,
        origin: "source".into(),
    });
    let mirrored = calvin.in_mirror(1024);
    assert_eq!(
        mirrored
            .redo
            .calvin_stamp
            .as_ref()
            .map(|s| s.mirror_database),
        Some(Some(1024))
    );
    assert!(mirrored.redo.cross_shard_applied.is_none());
    let install = install_of(&mirrored).expect("plan").expect("install");
    assert!(install.mirror);
}

#[test]
fn a_calvin_meta_without_a_stamp_is_refused() {
    let unstamped = payload(None, Some(meta()));
    assert!(install_of(&unstamped).is_err());
}

#[test]
fn a_snapshot_payload_hands_its_reads_to_the_apply() {
    let read = VersionedReadEntry {
        engine: nodedb_types::calvin::EngineTag::Document,
        collection: "orders".into(),
        key: nodedb_types::calvin::ReadKeyIdent::Predicate,
        home_vshard: None,
    };
    let plain = payload(None, None).with_snapshot(vec![read.clone()], 77);
    match plain.apply_plan().expect("plan") {
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            reads,
            snapshot_ordinal,
            ..
        }) => {
            assert_eq!(reads, vec![read]);
            assert_eq!(snapshot_ordinal, Some(77));
        }
        other => panic!("apply plan must be ApplyTransactionRedo, got {other:?}"),
    }
}

fn commit_state() -> (std::sync::Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&directory.path().join("pins.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, directory)
}

fn empty_redo() -> RedoRecord {
    payload(None, None).redo
}

fn commit_of(state: &SharedState, plans: &[PhysicalPlan]) -> crate::Result<TransactionRedoPayload> {
    TransactionRedoPayload::from_commit(
        state,
        DatabaseId::DEFAULT,
        TenantId::new(1),
        empty_redo(),
        plans,
        &[],
        EventSource::User,
    )
}

fn delete_from(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::PointDelete {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: "d1".into(),
        surrogate: None,
        pk_bytes: b"d1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    })
}

/// A commit that writes a collection with no catalog row cannot pin
/// it, so it is refused with `42P01`.
#[test]
fn a_commit_to_a_collection_with_no_row_is_refused() {
    let (state, _dir) = commit_state();
    let refused = commit_of(&state, &[delete_from("ghost")]).expect_err("refused");
    assert!(
        matches!(&refused, crate::Error::CollectionNotFound { collection, .. } if collection == "ghost"),
        "{refused:?}"
    );
}

/// An array has no document config. A commit that writes one with no
/// collection row of its name pins it nothing.
#[test]
fn a_commit_to_an_array_pins_no_config() {
    let (state, _dir) = commit_state();
    let array_delete = PhysicalPlan::Array(nodedb_physical::physical_plan::ArrayOp::Delete {
        array_id: nodedb_array::types::ArrayId::new(TenantId::new(1), "grid"),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    let committed = commit_of(&state, &[array_delete]).expect("commit");
    assert!(committed.pins.pinned());
    assert!(committed.pins.configs.is_empty());
}

/// An edge write accepts a collection with no catalog row, so a commit
/// that writes edges of one is not refused. Its collection takes no
/// pin.
#[test]
fn a_commit_to_an_edge_collection_with_no_row_commits() {
    let (state, _dir) = commit_state();
    let edge_put = PhysicalPlan::Graph(nodedb_physical::physical_plan::GraphOp::EdgePut {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "alice".into(),
        label: "follows".into(),
        dst_id: "bob".into(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: nodedb_types::Surrogate::new(1),
        dst_surrogate: nodedb_types::Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    });
    let committed = commit_of(&state, &[edge_put]).expect("commit");
    assert!(committed.pins.pinned());
    assert!(committed.pins.configs.is_empty());
}
