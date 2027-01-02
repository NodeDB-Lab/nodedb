use nodedb_array::types::ArrayId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_physical::physical_plan::{ArrayOp, GraphOp, KvOp};
use nodedb_types::{CollectionKey, QualifiedCollection, Surrogate};

use super::bind_plan_identities;
use crate::control::planner::sql_plan_convert::test_support::test_assigner;
use crate::engine::array::wal::ArrayPutCell;
use crate::types::{DatabaseId, TenantId};

const TENANT: TenantId = TenantId::new(1);

fn kv_put(surrogate: Surrogate) -> nodedb_physical::physical_plan::PhysicalPlan {
    nodedb_physical::physical_plan::PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
        key: b"k".to_vec(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

fn array_put(surrogate: Surrogate) -> nodedb_physical::physical_plan::PhysicalPlan {
    let cells = vec![ArrayPutCell {
        coord: vec![CoordValue::Int64(1)],
        attrs: vec![CellValue::Int64(1)],
        surrogate,
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }];
    nodedb_physical::physical_plan::PhysicalPlan::Array(ArrayOp::Put {
        array_id: ArrayId::new(TENANT, "grid"),
        cells_msgpack: zerompk::to_msgpack_vec(&cells).expect("encode cells"),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    })
}

fn edge_put(src: Surrogate) -> nodedb_physical::physical_plan::PhysicalPlan {
    nodedb_physical::physical_plan::PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        src_id: "a".into(),
        label: "l".into(),
        dst_id: "b".into(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: src,
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    })
}

/// `Surrogate::ZERO` names no row on any engine: the binder refuses the
/// plan and installs nothing in the catalog.
#[test]
fn a_carried_zero_is_refused_on_every_engine() {
    let assigner = test_assigner();
    for mut plan in [
        kv_put(Surrogate::ZERO),
        array_put(Surrogate::ZERO),
        edge_put(Surrogate::ZERO),
    ] {
        let result = bind_plan_identities(&assigner, DatabaseId::DEFAULT, TENANT, &mut plan);
        assert!(result.is_err(), "{plan:?} carries ZERO and must be refused");
    }
    let kv_key = CollectionKey::from_bare(DatabaseId::DEFAULT, "kv");
    assert_eq!(
        assigner.lookup_bound(kv_key, TENANT, b"k").expect("lookup"),
        None
    );
    let graph_key = CollectionKey::from_bare(DatabaseId::DEFAULT, "g");
    assert_eq!(
        assigner
            .lookup_bound(graph_key, TENANT, b"a")
            .expect("lookup"),
        None
    );
}

/// A bound surrogate installs first-wins and the plan keeps it.
#[test]
fn a_carried_surrogate_binds() {
    let assigner = test_assigner();
    let mut plan = kv_put(Surrogate::new(7));
    bind_plan_identities(&assigner, DatabaseId::DEFAULT, TENANT, &mut plan).expect("bind");
    let kv_key = CollectionKey::from_bare(DatabaseId::DEFAULT, "kv");
    assert_eq!(
        assigner.lookup_bound(kv_key, TENANT, b"k").expect("lookup"),
        Some(Surrogate::new(7))
    );
}

/// Existing-row `ResolvedWrite` updates (`precondition: Some(_)`) and deletes
/// must never bind `document_id` (such as a hex `StorageKey`) as a second
/// primary key in the surrogate catalog (#792).
#[test]
fn resolved_write_existing_row_does_not_bind_new_key() {
    use nodedb_physical::physical_plan::{DocumentOp, DocumentResolvedMutation, PhysicalPlan};

    let assigner = test_assigner();
    let coll = CollectionKey::from_bare(DatabaseId::DEFAULT, "c1");
    let mut insert = PhysicalPlan::Document(DocumentOp::ResolvedWrite {
        mutations: vec![DocumentResolvedMutation::Put {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c1"),
            document_id: "daily".into(),
            surrogate: Surrogate::new(1),
            pk_bytes: b"daily".to_vec(),
            value: Vec::new(),
            precondition: None,
            precondition_valid_time: None,
            resolved_sum_targets: Vec::new(),
            valid_time: Default::default(),
        }],
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    bind_plan_identities(&assigner, DatabaseId::DEFAULT, TENANT, &mut insert).expect("insert bind");
    assert_eq!(
        assigner
            .lookup_bound(coll, TENANT, b"daily")
            .expect("lookup"),
        Some(Surrogate::new(1))
    );

    let mut update_and_delete = PhysicalPlan::Document(DocumentOp::ResolvedWrite {
        mutations: vec![
            DocumentResolvedMutation::Put {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c1"),
                document_id: "00000001".into(),
                surrogate: Surrogate::new(1),
                pk_bytes: b"00000001".to_vec(),
                value: Vec::new(),
                precondition: Some(vec![1]),
                precondition_valid_time: None,
                resolved_sum_targets: Vec::new(),
                valid_time: Default::default(),
            },
            DocumentResolvedMutation::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c1"),
                document_id: "00000001".into(),
                surrogate: Surrogate::new(1),
                pk_bytes: b"00000001".to_vec(),
                precondition: Some(vec![1]),
                precondition_valid_time: None,
                resolved_sum_targets: Vec::new(),
            },
        ],
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    bind_plan_identities(
        &assigner,
        DatabaseId::DEFAULT,
        TENANT,
        &mut update_and_delete,
    )
    .expect("update/delete bind");
    assert_eq!(
        assigner
            .lookup_bound(coll, TENANT, b"00000001")
            .expect("lookup hex"),
        None
    );
    assert_eq!(
        assigner
            .lookup_bound(coll, TENANT, b"daily")
            .expect("lookup"),
        Some(Surrogate::new(1))
    );
}
