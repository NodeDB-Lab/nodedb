use std::sync::Arc;

use nodedb_cluster::{MetadataApplier, encode_entry};
use nodedb_types::MirrorGroupPosition;

use super::super::test_fixture::applier_with_core_at;
use super::*;
use crate::control::mirror::MirrorVerdict;
use crate::control::mirror::test_fixture::mirror_descriptor;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::state::SharedState;

const DB: u64 = 1200;

fn descriptor(status: MirrorStatus) -> DatabaseDescriptor {
    mirror_descriptor(DB, "mirror_db", status)
}

fn ddl(entry: &CatalogEntry) -> Vec<u8> {
    encode_entry(&MetadataEntry::CatalogDdl {
        payload: catalog_entry::encode(entry).expect("encode"),
    })
    .expect("encode")
}

fn cut(cut: u64, epoch: u64, catalog: Vec<Vec<u8>>) -> Vec<u8> {
    encode_entry(&MetadataEntry::MirrorCut {
        database: DB,
        advance: MirrorCutAdvance {
            cut,
            epoch,
            applied_cut: cut.saturating_sub(1),
            applied_cut_hlc_ns: 5,
            cap_ordinal: 6,
            positions: vec![MirrorGroupPosition {
                group_id: 1,
                log_index: cut * 10,
            }],
            source_timeline: None,
        },
        catalog,
    })
    .expect("encode")
}

async fn following_mirror() -> (
    super::MetadataCommitApplier,
    Arc<SharedState>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let (applier, state) = applier_with_core_at(tmp.path(), "test.wal");
    let put = ddl(&CatalogEntry::PutDatabase(Box::new(descriptor(
        MirrorStatus::Following,
    ))));
    assert_eq!(applier.apply(&[(1, put)]).await, 1);
    (applier, state, tmp)
}

fn mirror_id() -> DatabaseId {
    DatabaseId::new(DB)
}

/// A collection at `version` in the mirror's database.
fn collection_row(version: u64) -> Vec<u8> {
    let mut stored =
        crate::control::security::catalog::StoredCollection::stamped_for_test(1, "c", "owner");
    stored.database_id = mirror_id();
    stored.descriptor_version = version;
    catalog_entry::encode(&CatalogEntry::PutCollection(Box::new(stored))).expect("encode")
}

fn collection_version(state: &SharedState) -> Option<u64> {
    state
        .credentials
        .catalog()
        .get_collection(mirror_id(), 1, "c")
        .expect("read")
        .map(|row| row.descriptor_version)
}

/// A converted or altered source collection reaches a bootstrap at version 2
/// with no version 1. It installs, on the watermark, and no wedge stands.
#[tokio::test(flavor = "multi_thread")]
async fn a_bootstrap_image_installs_a_row_at_its_source_version() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let (applier, state) = applier_with_core_at(tmp.path(), "test.wal");
    let put = ddl(&CatalogEntry::PutDatabase(Box::new(descriptor(
        MirrorStatus::Bootstrapping {
            bytes_done: 0,
            bytes_total: 0,
        },
    ))));
    assert_eq!(applier.apply(&[(1, put)]).await, 1);

    let image = cut(1, 3, vec![collection_row(2)]);
    assert_eq!(applier.apply(&[(2, image.clone())]).await, 2);
    assert_eq!(collection_version(&state), Some(2));
    assert!(!state.metadata_apply_wedge.is_wedged());

    // The same cut re-delivered finds the row at the cut and changes nothing.
    assert_eq!(applier.apply(&[(3, image)]).await, 3);
    assert_eq!(collection_version(&state), Some(2));
}

/// Once the mirror follows, a cut carries a log, and a gap there is
/// divergence. The gap stops this link. The metadata group moves on.
#[tokio::test(flavor = "multi_thread")]
async fn a_descriptor_gap_stops_the_link_and_never_the_metadata_group() {
    let (applier, state, _tmp) = following_mirror().await;
    assert_eq!(
        applier
            .apply(&[(2, cut(1, 3, vec![collection_row(2)]))])
            .await,
        2,
    );
    assert_eq!(collection_version(&state), None);
    assert!(!state.metadata_apply_wedge.is_wedged());
    let catalog = state.credentials.catalog();
    let origin = catalog
        .get_database(mirror_id())
        .expect("read")
        .expect("the row")
        .mirror_origin
        .expect("a mirror");
    assert!(matches!(
        origin.status,
        MirrorStatus::Failed {
            failure: MirrorFailure::ApplyError { .. }
        }
    ));
    let row = catalog
        .get_mirror_cut_state(mirror_id())
        .expect("read")
        .expect("the row");
    assert_eq!(row.ready_cut, 0);
    assert_eq!(
        row.fence_epoch, 4,
        "the fence skips the epoch's held entries"
    );
}

/// The catalog entries and the raised cut land at one log index, and the
/// watch releases the cut's entries on the node that applied it.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_installs_its_catalog_and_raises_ready_at_one_index() {
    let (applier, state, _tmp) = following_mirror().await;
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 1, 3),
        MirrorVerdict::Wait
    );

    let child = DatabaseDescriptor {
        id: DatabaseId::new(DB + 1),
        name: "installed_with_the_cut".to_string(),
        status: DatabaseStatus::Active,
        mirror_origin: None,
        ..descriptor(MirrorStatus::Following)
    };
    let payload =
        catalog_entry::encode(&CatalogEntry::PutDatabase(Box::new(child.clone()))).expect("encode");
    assert_eq!(applier.apply(&[(2, cut(1, 3, vec![payload]))]).await, 2);

    let catalog = state.credentials.catalog();
    assert!(catalog.get_database(child.id).expect("read").is_some());
    let row = catalog
        .get_mirror_cut_state(mirror_id())
        .expect("read")
        .expect("the row");
    assert_eq!(row.ready_cut, 1);
    assert_eq!(row.epoch_of(1), Some(3));
    assert_eq!(row.positions[0].log_index, 10);
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 1, 3),
        MirrorVerdict::Apply
    );
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 1, 2),
        MirrorVerdict::Skip,
        "a former applier's copy of the cut skips"
    );
}

/// A former applier's cut is a no-op: its catalog entries install nothing
/// and its cut stays unready.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_epochs_cut_changes_nothing() {
    let (applier, state, _tmp) = following_mirror().await;
    assert_eq!(applier.apply(&[(2, cut(1, 5, Vec::new()))]).await, 2);

    let child = DatabaseDescriptor {
        id: DatabaseId::new(DB + 2),
        name: "never_installed".to_string(),
        status: DatabaseStatus::Active,
        mirror_origin: None,
        ..descriptor(MirrorStatus::Following)
    };
    let payload =
        catalog_entry::encode(&CatalogEntry::PutDatabase(Box::new(child.clone()))).expect("encode");
    assert_eq!(applier.apply(&[(3, cut(2, 4, vec![payload]))]).await, 3);

    let catalog = state.credentials.catalog();
    assert!(catalog.get_database(child.id).expect("read").is_none());
    let row = catalog
        .get_mirror_cut_state(mirror_id())
        .expect("read")
        .expect("the row");
    assert_eq!(row.ready_cut, 1);
}

/// A new applier's fence at `ready_cut` releases a partial cut the former
/// applier left in the lanes.
#[tokio::test(flavor = "multi_thread")]
async fn a_fence_releases_a_former_appliers_partial_cut() {
    let (applier, state, _tmp) = following_mirror().await;
    assert_eq!(applier.apply(&[(2, cut(1, 4, Vec::new()))]).await, 2);
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 2, 4),
        MirrorVerdict::Wait
    );
    assert_eq!(applier.apply(&[(3, cut(1, 5, Vec::new()))]).await, 3);
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 2, 4),
        MirrorVerdict::Skip
    );
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 2, 5),
        MirrorVerdict::Wait
    );
}

/// A sealed mirror takes no cut, and its entries past the seal skip.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_mirror_takes_no_cut() {
    let (applier, state, _tmp) = following_mirror().await;
    assert_eq!(applier.apply(&[(2, cut(1, 4, Vec::new()))]).await, 2);
    let seal = ddl(&CatalogEntry::StepMirrorStatus {
        database_id: DB,
        step: nodedb_types::MirrorStatusStep::Seal,
    });
    assert_eq!(applier.apply(&[(3, seal)]).await, 3);
    assert_eq!(applier.apply(&[(4, cut(2, 4, Vec::new()))]).await, 4);

    let row = state
        .credentials
        .catalog()
        .get_mirror_cut_state(mirror_id())
        .expect("read")
        .expect("the row");
    assert_eq!(row.ready_cut, 1);
    assert_eq!(
        state.mirror.cuts.verdict(mirror_id(), 2, 4),
        MirrorVerdict::Skip
    );
}

/// A database that follows nothing takes no row.
#[tokio::test(flavor = "multi_thread")]
async fn a_database_that_follows_nothing_takes_no_row() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let (applier, state) = applier_with_core_at(tmp.path(), "test.wal");
    assert_eq!(applier.apply(&[(1, cut(1, 1, Vec::new()))]).await, 1);
    assert!(
        state
            .credentials
            .catalog()
            .get_mirror_cut_state(mirror_id())
            .expect("read")
            .is_none()
    );
}

/// A re-delivered entry changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_redelivered_cut_changes_nothing() {
    let (applier, state, _tmp) = following_mirror().await;
    let entry = cut(1, 4, Vec::new());
    assert_eq!(applier.apply(&[(2, entry.clone())]).await, 2);
    let before = state
        .credentials
        .catalog()
        .get_mirror_cut_state(mirror_id())
        .expect("read");
    assert_eq!(applier.apply(&[(2, entry)]).await, 2);
    assert_eq!(
        state
            .credentials
            .catalog()
            .get_mirror_cut_state(mirror_id())
            .expect("read"),
        before
    );
}

/// A crash between `StepMirrorStatus::Fail` and `PutMirrorCutState` leaves
/// the mirror `Failed` with an unfenced `fence_epoch`. Redelivery of the
/// anomalous `MirrorCut` re-enters `stop_link_on_anomaly`, treats `Fail` as
/// a no-op, and finishes raising the fence.
#[tokio::test(flavor = "multi_thread")]
async fn partial_anomaly_stop_finishes_on_redelivery() {
    let (applier, state, _tmp) = following_mirror().await;
    let partial_fail = ddl(&CatalogEntry::StepMirrorStatus {
        database_id: DB,
        step: MirrorStatusStep::Fail {
            failure: MirrorFailure::ApplyError {
                source_group: nodedb_cluster::METADATA_GROUP_ID,
                source_index: 0,
                detail: "simulated anomaly".into(),
            },
        },
    });
    assert_eq!(applier.apply(&[(2, partial_fail)]).await, 2);

    let catalog = state.credentials.catalog();
    assert!(
        catalog
            .get_mirror_cut_state(mirror_id())
            .expect("read")
            .is_none()
    );

    assert_eq!(
        applier
            .apply(&[(3, cut(1, 3, vec![collection_row(2)]))])
            .await,
        3,
    );
    assert_eq!(collection_version(&state), None);
    assert!(!state.metadata_apply_wedge.is_wedged());

    let origin = catalog
        .get_database(mirror_id())
        .expect("read")
        .expect("the row")
        .mirror_origin
        .expect("a mirror");
    assert!(matches!(
        origin.status,
        MirrorStatus::Failed {
            failure: MirrorFailure::ApplyError { .. }
        }
    ));
    let row = catalog
        .get_mirror_cut_state(mirror_id())
        .expect("read")
        .expect("the row");
    assert_eq!(row.ready_cut, 0);
    assert_eq!(row.fence_epoch, 4);
}
