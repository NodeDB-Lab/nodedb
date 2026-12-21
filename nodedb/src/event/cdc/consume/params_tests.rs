use super::*;

fn event(partition: u32, index: u64, sequence: u64) -> Arc<CdcEvent> {
    Arc::new(CdcEvent {
        sequence,
        partition,
        collection: "orders".into(),
        op: "INSERT".into(),
        row_id: format!("row-{index}-{sequence}"),
        event_time: 0,
        lsn: 0,
        index,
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
    })
}

#[test]
fn batch_tails_keep_each_partitions_highest_position() {
    let events = [
        event(2, 5, 2),
        event(1, 9, 4),
        event(2, 5, 4),
        event(1, 3, 2),
    ];
    assert_eq!(
        batch_tails(&events),
        vec![(1, CdcOffset::new(9, 4)), (2, CdcOffset::new(5, 4))]
    );
}
