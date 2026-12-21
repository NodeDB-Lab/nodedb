use super::*;

#[test]
fn consume_error_display() {
    let e = ConsumeError::StreamNotFound("orders".into());
    assert!(e.to_string().contains("orders"));
}

#[test]
fn remote_partition_error_display() {
    let e = ConsumeError::RemotePartition {
        partition_id: 5,
        leader_node: 3,
    };
    assert!(e.to_string().contains("partition 5"));
    assert!(e.to_string().contains("node 3"));
}

#[test]
fn out_of_range_display_names_the_reset_offset() {
    let e = ConsumeError::OffsetOutOfRange {
        partition_id: 4,
        available_from: CdcOffset::at(0, 101, 0),
    };
    let text = e.to_string();
    assert!(text.starts_with("reset_required"));
    assert!(text.contains("0:101:0"));
}
