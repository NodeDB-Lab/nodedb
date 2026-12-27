use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::sync::wire::SyncProvenance;

use super::super::keys::tests::{TENANT, coll, key, scope, write};
use super::super::plan::plan_footprint;
use super::super::registry::tests::{FakeRegistry, NO_REGISTRY};
use super::*;
use crate::data::executor::core_loop::install_fence::FenceKey;
use crate::types::DatabaseId;

/// A registry whose collection `orders` references `users`.
const REFERENTS: FakeRegistry = FakeRegistry {
    referents: &[("orders", "users")],
    ..NO_REGISTRY
};

fn tenant() -> FenceKey {
    FenceKey::CrdtTenant {
        db: DatabaseId::DEFAULT,
        tenant: TENANT,
    }
}

fn apply(collection: &str, provenance: Option<SyncProvenance>) -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: coll(collection),
        document_id: "d1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 1,
        surrogate: nodedb_types::Surrogate::new(1),
        provenance,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    })
}

#[test]
fn an_apply_keys_its_collection_its_tenant_and_its_referents() {
    let scope = Scope {
        registry: &REFERENTS,
        ..scope()
    };
    assert_eq!(
        plan_footprint(&apply("orders", None), &scope),
        write(vec![key("orders"), tenant(), key("users")])
    );
    assert_eq!(
        plan_footprint(&apply("notes", None), &scope),
        write(vec![key("notes"), tenant()])
    );
}

#[test]
fn a_sync_apply_keys_its_stream() {
    let provenance = SyncProvenance {
        producer_id: 4,
        epoch: 1,
        stream_id: 6,
        seq: 1,
    };
    assert_eq!(
        plan_footprint(&apply("notes", Some(provenance)), &scope()),
        write(vec![
            key("notes"),
            tenant(),
            FenceKey::SyncStream {
                producer_id: 4,
                stream_id: 6,
            },
        ])
    );
}

#[test]
fn a_policy_read_keys_its_collection_and_its_tenant() {
    let policy = PhysicalPlan::Crdt(CrdtOp::GetPolicy {
        collection: coll("cr"),
    });
    assert_eq!(
        plan_footprint(&policy, &scope()),
        Footprint::Keys(vec![key("cr"), tenant()])
    );
}

#[test]
fn a_read_keys_its_collection_alone() {
    let read = PhysicalPlan::Crdt(CrdtOp::Read {
        collection: coll("cr"),
        document_id: "d1".into(),
    });
    assert_eq!(
        plan_footprint(&read, &scope()),
        Footprint::Keys(vec![key("cr")])
    );
}

#[test]
fn doc_and_list_writes_key_crdt_tenant() {
    let upsert = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: coll("cr"),
        document_id: "d1".into(),
        fields: Vec::new(),
        surrogate: nodedb_types::Surrogate::new(1),
        partial: false,
        verb: nodedb_physical::physical_plan::CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert_eq!(
        plan_footprint(&upsert, &scope()),
        write(vec![key("cr"), tenant()])
    );
    let list_ins = PhysicalPlan::Crdt(CrdtOp::ListInsert {
        collection: coll("cr"),
        document_id: "d1".into(),
        list_path: "items".into(),
        index: 0,
        fields: Vec::new(),
        surrogate: nodedb_types::Surrogate::new(1),
    });
    assert_eq!(
        plan_footprint(&list_ins, &scope()),
        write(vec![key("cr"), tenant()])
    );
}
