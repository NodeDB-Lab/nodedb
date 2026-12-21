use super::*;

fn event(partition: u32) -> CdcEvent {
    CdcEvent {
        sequence: 1,
        partition,
        collection: "orders".into(),
        op: "INSERT".into(),
        row_id: "o1".into(),
        event_time: 0,
        lsn: 0,
        index: 1,
        epoch: 0,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: 1,
        new_value: None,
        old_value: None,
        new_value_mp: Default::default(),
        old_value_mp: Default::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
        source: crate::event::EventSource::User,
    }
}

#[test]
fn each_group_is_read_from_one_source() {
    // Replication factor 1: group g has node g as its only member, and
    // vShard v belongs to group 1 + v % 3.
    let routing = nodedb_cluster::RoutingTable::uniform(3, &[1, 2, 3], 1);
    let plan = ReadPlan::from_table(1, &routing);
    assert_eq!(plan.local, BTreeSet::from([1]));
    assert_eq!(
        plan.remote,
        BTreeMap::from([(2, BTreeSet::from([2])), (3, BTreeSet::from([3]))])
    );

    assert!(plan.keeps(&plan.local, &event(0)));
    assert!(!plan.keeps(&plan.local, &event(1)));
    assert!(plan.keeps(&plan.remote[&2], &event(1)));
    assert!(plan.keeps(&plan.remote[&3], &event(2)));
    assert!(!plan.keeps(&plan.remote[&2], &event(2)));
}

#[test]
fn a_node_replicating_every_group_reads_only_its_own_buffer() {
    let routing = nodedb_cluster::RoutingTable::uniform(3, &[1, 2, 3], 3);
    let plan = ReadPlan::from_table(2, &routing);
    assert_eq!(plan.local, BTreeSet::from([1, 2, 3]));
    assert!(plan.remote.is_empty());
}
