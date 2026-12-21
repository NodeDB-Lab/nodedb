use super::super::registry::tests::NO_REGISTRY;
use super::*;
use crate::types::VShardId;

pub(in crate::data::executor::core_loop::install_fence) const TENANT: TenantId = TenantId::new(1);
pub(in crate::data::executor::core_loop::install_fence) const VSHARD: VShardId = VShardId::new(3);

/// The scope of a request of the default database, outside any
/// transaction, on a core whose registries hold nothing.
pub(in crate::data::executor::core_loop::install_fence) fn scope() -> Scope<'static> {
    Scope {
        db: DatabaseId::DEFAULT,
        tenant: TENANT,
        vshard: VSHARD,
        txn: None,
        stream: crate::bridge::envelope::RequestStream::Internal,
        registry: &NO_REGISTRY,
    }
}

pub(in crate::data::executor::core_loop::install_fence) fn coll(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

pub(in crate::data::executor::core_loop::install_fence) fn key(name: &str) -> FenceKey {
    FenceKey::Collection {
        db: DatabaseId::DEFAULT,
        name: name.into(),
    }
}

pub(in crate::data::executor::core_loop::install_fence) fn graph() -> FenceKey {
    FenceKey::Graph {
        db: DatabaseId::DEFAULT,
        tenant: TENANT,
    }
}

pub(in crate::data::executor::core_loop::install_fence) fn write(keys: Vec<FenceKey>) -> Footprint {
    Footprint::Write {
        keys,
        vshard: VSHARD,
    }
}

pub(in crate::data::executor::core_loop::install_fence) fn whole() -> Footprint {
    scope().whole_database()
}

/// A sum target keys as the install arms it: qualified for the
/// request's database, whether the plan names it bare or qualified.
#[test]
fn a_sum_target_keys_in_the_form_the_install_arms() {
    let other = DatabaseId::new(7);
    let scope = Scope {
        db: other,
        ..scope()
    };
    let armed = FenceKey::Collection {
        db: other,
        name: QualifiedCollection::new(other, "acct").as_str().into(),
    };
    let bare = KeySet::new(&scope).sum_target("acct").write();
    let qualified = KeySet::new(&scope).sum_target("7/acct").write();
    let expected = Footprint::Write {
        keys: vec![armed],
        vshard: VSHARD,
    };
    assert_eq!(bare, expected);
    assert_eq!(qualified, expected);
    // The stored form of the same collection is the same key.
    assert_eq!(KeySet::new(&scope).stored("7/acct").write(), expected);
}

#[test]
fn a_sum_target_of_another_database_is_the_whole_database() {
    assert_eq!(KeySet::new(&scope()).sum_target("7/acct").write(), whole());
}

#[test]
fn an_array_keys_by_its_database_and_stored_name() {
    let id = ArrayId::in_database(TENANT, DatabaseId::new(7), "grid");
    assert_eq!(
        KeySet::new(&scope()).array(&id).read(),
        Footprint::Keys(vec![FenceKey::Collection {
            db: DatabaseId::new(7),
            name: "7/grid".into(),
        }])
    );
}

#[test]
fn a_malformed_stored_name_is_the_whole_database() {
    assert_eq!(KeySet::new(&scope()).stored("x/y/z").read(), whole());
}

/// A sync stream spans databases, so no whole database covers it.
#[test]
fn a_malformed_name_beside_a_sync_stream_is_a_core_task() {
    let provenance = SyncProvenance {
        producer_id: 5,
        epoch: 1,
        stream_id: 8,
        seq: 1,
    };
    assert_eq!(
        KeySet::new(&scope())
            .stored("x/y/z")
            .sync(Some(&provenance))
            .write(),
        Footprint::Core
    );
}

#[test]
fn a_sync_stream_keys_its_producer_and_stream() {
    let provenance = SyncProvenance {
        producer_id: 5,
        epoch: 1,
        stream_id: 8,
        seq: 1,
    };
    assert_eq!(
        KeySet::new(&scope()).sync(Some(&provenance)).read(),
        Footprint::Keys(vec![FenceKey::SyncStream {
            producer_id: 5,
            stream_id: 8,
        }])
    );
    let local = SyncProvenance {
        producer_id: 0,
        ..provenance
    };
    assert_eq!(
        KeySet::new(&scope()).sync(Some(&local)).read(),
        Footprint::Keys(Vec::new())
    );
}

#[test]
fn a_crdt_tenant_and_an_overlay_key_in_their_forms() {
    assert_eq!(
        KeySet::new(&scope())
            .crdt_tenant_of(TENANT)
            .txn_overlay(TxnId::new(3))
            .read(),
        Footprint::Keys(vec![
            FenceKey::CrdtTenant {
                db: DatabaseId::DEFAULT,
                tenant: TENANT,
            },
            FenceKey::TxnOverlay(TxnId::new(3)),
        ])
    );
}
