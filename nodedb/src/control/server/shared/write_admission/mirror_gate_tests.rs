use nodedb_types::MirrorStatus;

use super::*;
use crate::control::mirror::test_fixture::mirror_descriptor;
use crate::control::security::catalog::database_types::DatabaseDescriptor;

const MIRROR: u64 = 1100;
const PLAIN: u64 = 1101;

fn descriptor(id: u64, status: MirrorStatus) -> DatabaseDescriptor {
    mirror_descriptor(id, "mirror_db", status)
}

fn fence() -> MirrorFence {
    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(MIRROR, MirrorStatus::Following));
    fence
}

fn write_to(fence: &MirrorFence, id: u64, source: EventSource) -> crate::Result<()> {
    decide_write(fence, DatabaseId::new(id), source, || Ok(true))
}

fn drop_collection(id: u64) -> CatalogEntry {
    CatalogEntry::DeactivateCollection {
        database_id: id,
        tenant_id: 1,
        name: "c".into(),
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn every_client_source_is_refused_naming_the_database() {
    for source in [
        EventSource::User,
        EventSource::Trigger,
        EventSource::CrdtSync,
        EventSource::Deferred,
        EventSource::ImplicitClient,
        EventSource::Restore,
    ] {
        let error = write_to(&fence(), MIRROR, source).unwrap_err();
        assert!(
            matches!(&error, crate::Error::MirrorReadOnly { database } if database == "mirror_db"),
            "{source:?}: {error:?}"
        );
    }
}

#[test]
fn the_applier_source_passes() {
    assert!(write_to(&fence(), MIRROR, EventSource::RaftFollower).is_ok());
}

fn propose_to(
    fence: &MirrorFence,
    id: u64,
    source: EventSource,
    stamped: bool,
) -> crate::Result<()> {
    decide_proposal(fence, DatabaseId::new(id), source, stamped, || Ok(true))
}

/// The source alone never reaches a mirror's log: the stamp is what names
/// the mirror's applier.
#[test]
fn an_unstamped_applier_source_is_refused_on_a_mirror() {
    let error = propose_to(&fence(), MIRROR, EventSource::RaftFollower, false).unwrap_err();
    assert!(matches!(error, crate::Error::MirrorReadOnly { .. }));
    assert!(propose_to(&fence(), MIRROR, EventSource::RaftFollower, true).is_ok());
    assert!(propose_to(&fence(), PLAIN, EventSource::RaftFollower, false).is_ok());
}

/// A bootstrap's re-issue passes only while the mirror bootstraps, and a
/// client's source never passes.
#[test]
fn only_a_bootstrap_admits_an_unstamped_applier_source() {
    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(
        MIRROR,
        MirrorStatus::Bootstrapping {
            bytes_done: 0,
            bytes_total: 0,
        },
    ));
    assert!(propose_to(&fence, MIRROR, EventSource::RaftFollower, false).is_ok());
    for source in [EventSource::User, EventSource::Restore] {
        assert!(propose_to(&fence, MIRROR, source, false).is_err());
    }
    fence.apply_descriptor(&descriptor(MIRROR, MirrorStatus::Following));
    assert!(propose_to(&fence, MIRROR, EventSource::RaftFollower, false).is_err());
}

/// A re-issue that lost its source reaches every door as a client's write. A
/// Calvin class with no source code reads as `User`.
#[test]
fn a_bootstrapping_mirror_refuses_every_other_source_at_every_door() {
    let fence = MirrorFence::new();
    fence.apply_descriptor(&descriptor(
        MIRROR,
        MirrorStatus::Bootstrapping {
            bytes_done: 0,
            bytes_total: 0,
        },
    ));
    for source in [
        EventSource::User,
        EventSource::Trigger,
        EventSource::CrdtSync,
        EventSource::Deferred,
        EventSource::ImplicitClient,
        EventSource::Restore,
    ] {
        assert!(
            matches!(
                propose_to(&fence, MIRROR, source, false),
                Err(crate::Error::MirrorReadOnly { .. })
            ),
            "the proposal gate admits {source:?}"
        );
        assert!(
            matches!(
                decide_write(&fence, DatabaseId::new(MIRROR), source, || Ok(true)),
                Err(crate::Error::MirrorReadOnly { .. })
            ),
            "the write funnel and the Calvin submit admit {source:?}"
        );
    }
    let defaulted = EventSource::from_wal_code(0).unwrap_or(EventSource::User);
    assert!(decide_write(&fence, DatabaseId::new(MIRROR), defaulted, || Ok(true)).is_err());
}

/// A stamp does not carry a client's source past the gate.
#[test]
fn a_stamped_client_source_is_refused_on_a_mirror() {
    for source in [EventSource::User, EventSource::Restore] {
        let error = propose_to(&fence(), MIRROR, source, true).unwrap_err();
        assert!(matches!(error, crate::Error::MirrorReadOnly { .. }));
    }
}

/// A non-write of the applier's source passes, as any non-write does.
#[test]
fn an_unstamped_applier_non_write_passes() {
    let decided = decide_proposal(
        &fence(),
        DatabaseId::new(MIRROR),
        EventSource::RaftFollower,
        false,
        || Ok(false),
    );
    assert!(decided.is_ok());
}

#[test]
fn a_plain_database_passes_and_never_classifies() {
    let result = decide_write(&fence(), DatabaseId::new(PLAIN), EventSource::User, || {
        panic!("classified a write to a writable database")
    });
    assert!(result.is_ok());
}

#[test]
fn a_non_write_passes() {
    let result = decide_write(&fence(), DatabaseId::new(MIRROR), EventSource::User, || {
        Ok(false)
    });
    assert!(result.is_ok());
}

#[test]
fn a_classification_error_surfaces() {
    let result = decide_write(&fence(), DatabaseId::new(MIRROR), EventSource::User, || {
        Err(crate::Error::Internal {
            detail: "decode".into(),
        })
    });
    assert!(matches!(result, Err(crate::Error::Internal { .. })));
}

#[test]
fn a_promoted_mirror_passes() {
    let fence = fence();
    fence.apply_descriptor(&descriptor(MIRROR, MirrorStatus::Promoted));
    assert!(write_to(&fence, MIRROR, EventSource::User).is_ok());
}

#[test]
fn object_ddl_on_a_mirror_is_refused() {
    let result = decide_ddl(&fence(), &[drop_collection(MIRROR)]);
    assert!(matches!(result, Err(crate::Error::MirrorReadOnly { .. })));
}

#[test]
fn object_ddl_elsewhere_passes() {
    assert!(decide_ddl(&fence(), &[drop_collection(PLAIN)]).is_ok());
}

#[test]
fn a_database_drop_carries_its_objects_past_the_gate() {
    let entries = [
        drop_collection(MIRROR),
        CatalogEntry::DeleteDatabase { db_id: MIRROR },
    ];
    assert!(decide_ddl(&fence(), &entries).is_ok());
}

#[test]
fn dropping_another_database_does_not_carry_a_mirror_object() {
    let entries = [
        drop_collection(MIRROR),
        CatalogEntry::DeleteDatabase { db_id: PLAIN },
    ];
    assert!(decide_ddl(&fence(), &entries).is_err());
}

#[test]
fn a_tenant_move_into_a_mirror_is_refused() {
    let entry = CatalogEntry::MoveTenantCutover {
        tenant_id: 1,
        source_db_id: PLAIN,
        target_db_id: MIRROR,
        collections: Vec::new(),
    };
    assert!(decide_ddl(&fence(), &[entry]).is_err());
}
