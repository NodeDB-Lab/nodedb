use super::*;
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use nodedb_types::Surrogate;

fn edge(collection: &str, src: &str, label: &str, dst: &str) -> BatchEdge {
    BatchEdge {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        src_id: src.to_string(),
        label: label.to_string(),
        dst_id: dst.to_string(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    }
}

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

#[test]
fn put_batch_appends_one_record_per_edge_and_returns_last_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let edges = vec![
        edge("knows", "a", "KNOWS", "b"),
        edge("knows", "b", "KNOWS", "c"),
        edge("knows", "c", "KNOWS", "d"),
    ];

    let lsn = wal_append_graph_edge_put_batch(
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User),
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &edges,
    )
    .expect("append put batch")
    .expect("non-empty batch must produce Some(lsn)");

    wal.sync().expect("sync wal");
    let records = wal.replay().expect("read wal");
    let puts: Vec<_> = records
        .iter()
        .filter(|r| {
            nodedb_wal::record::RecordType::from_raw(r.logical_record_type())
                == Some(nodedb_wal::record::RecordType::Put)
        })
        .collect();
    assert_eq!(puts.len(), 3, "one Put record per edge");

    let put =
        zerompk::from_msgpack::<EdgePutRedo>(&puts[0].payload).expect("decode edge put payload");
    assert_eq!(put.collection, "knows");
    assert_eq!(put.src_id, "a");
    assert_eq!(put.label, "KNOWS");
    assert_eq!(put.dst_id, "b");
    assert!(put.properties.is_empty(), "batch edges carry no properties");
    assert_eq!(
        put.endpoints(),
        Some((Surrogate::new(1), Surrogate::new(2))),
        "each batch edge record carries both endpoint surrogates"
    );

    assert_eq!(
        lsn.as_u64(),
        puts.last().expect("at least one record").header.lsn,
        "returned LSN is the last appended record's LSN"
    );
}

#[test]
fn delete_batch_appends_one_record_per_edge_and_returns_last_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let edges = vec![
        edge("knows", "a", "KNOWS", "b"),
        edge("knows", "b", "KNOWS", "c"),
    ];

    let lsn = wal_append_graph_edge_delete_batch(
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User),
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &edges,
    )
    .expect("append delete batch")
    .expect("non-empty batch must produce Some(lsn)");

    wal.sync().expect("sync wal");
    let records = wal.replay().expect("read wal");
    let deletes: Vec<_> = records
        .iter()
        .filter(|r| {
            nodedb_wal::record::RecordType::from_raw(r.logical_record_type())
                == Some(nodedb_wal::record::RecordType::Delete)
        })
        .collect();
    assert_eq!(deletes.len(), 2, "one Delete record per edge");

    let delete = zerompk::from_msgpack::<EdgeDeleteRedo>(&deletes[0].payload)
        .expect("decode edge delete payload");
    assert_eq!(delete.collection, "knows");
    assert_eq!(delete.src_id, "a");
    assert_eq!(delete.label, "KNOWS");
    assert_eq!(delete.dst_id, "b");
    assert_eq!(
        delete.endpoints(),
        Some((Surrogate::new(1), Surrogate::new(2))),
        "each batch edge delete record carries both endpoint surrogates"
    );

    assert_eq!(
        lsn.as_u64(),
        deletes.last().expect("at least one record").header.lsn
    );
}

#[test]
fn empty_put_batch_returns_none_explicitly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());

    let lsn = wal_append_graph_edge_put_batch(
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User),
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &[],
    )
    .expect("append empty put batch");

    assert_eq!(lsn, None, "empty batch has no durable record");
}

#[test]
fn empty_delete_batch_returns_none_explicitly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());

    let lsn = wal_append_graph_edge_delete_batch(
        wal.appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User),
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &[],
    )
    .expect("append empty delete batch");

    assert_eq!(lsn, None, "empty batch has no durable record");
}

fn has_record_of_type(wal: &WalManager, record_type: nodedb_wal::record::RecordType) -> bool {
    wal.sync().expect("sync wal");
    wal.replay().expect("read wal").into_iter().any(|r| {
        nodedb_wal::record::RecordType::from_raw(r.logical_record_type()) == Some(record_type)
    })
}

#[test]
fn edge_put_appends_put_record() {
    use nodedb_physical::physical_plan::{GraphOp, PhysicalPlan};
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "knows"),
        src_id: "a".to_string(),
        label: "KNOWS".to_string(),
        dst_id: "b".to_string(),
        edge_id: String::new(),
        properties: vec![],
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "EdgePut must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::Put
    ));
}

/// The autocommit edge records carry both endpoint surrogates, and an edge
/// write with an unbound endpoint is refused before any append.
#[test]
fn edge_records_carry_endpoint_identity_and_refuse_unbound() {
    use nodedb_physical::physical_plan::{GraphOp, PhysicalPlan};
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let append = |plan: &PhysicalPlan| {
        super::super::wal_append_if_write(
            &wal,
            TenantId::new(7),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            plan,
        )
    };
    let collection = nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "knows");
    let put = |src: Surrogate| {
        PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: collection.clone(),
            src_id: "a".to_string(),
            label: "KNOWS".to_string(),
            dst_id: "b".to_string(),
            edge_id: String::new(),
            properties: vec![],
            src_surrogate: src,
            dst_surrogate: Surrogate::new(6),
            valid_from_ms: None,
            valid_until_ms: None,
        })
    };
    let delete = |dst: Surrogate| {
        PhysicalPlan::Graph(GraphOp::EdgeDelete {
            collection: collection.clone(),
            src_id: "a".to_string(),
            label: "KNOWS".to_string(),
            dst_id: "b".to_string(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(5),
            dst_surrogate: dst,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        })
    };
    assert!(
        append(&put(Surrogate::ZERO)).is_err(),
        "unbound put refused"
    );
    assert!(
        append(&delete(Surrogate::ZERO)).is_err(),
        "unbound delete refused"
    );
    append(&put(Surrogate::new(5))).expect("bound put");
    append(&delete(Surrogate::new(6))).expect("bound delete");

    wal.sync().expect("sync wal");
    let records = wal.replay().expect("read wal");
    assert_eq!(records.len(), 2, "only the bound writes append");
    let put = zerompk::from_msgpack::<EdgePutRedo>(&records[0].payload).expect("put");
    let delete = zerompk::from_msgpack::<EdgeDeleteRedo>(&records[1].payload).expect("delete");
    let bound = Some((Surrogate::new(5), Surrogate::new(6)));
    assert_eq!(put.endpoints(), bound);
    assert_eq!(delete.endpoints(), bound);
}

#[test]
fn set_node_labels_appends_label_set_record() {
    use nodedb_physical::physical_plan::{GraphOp, PhysicalPlan};
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "a".to_string(),
        labels: vec!["Person".to_string()],
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(
        outcome.lsn.is_some(),
        "SetNodeLabels must produce a durable LSN"
    );
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::GraphNodeLabelSet
    ));
}

#[test]
fn read_op_appends_nothing() {
    use nodedb_graph::Direction;
    use nodedb_physical::physical_plan::{GraphOp, PhysicalPlan};
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Graph(GraphOp::Neighbors {
        node_id: "a".to_string(),
        edge_labels: Vec::new(),
        direction: Direction::Out,
        rls_filters: vec![],
        collection: None,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(7),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_none(), "read op must produce no durable LSN");
}
