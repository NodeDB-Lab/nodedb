use super::*;

#[test]
fn consumer_group_reads_are_routed_by_kind() {
    let stream = "SELECT * FROM STREAM orders_cdc CONSUMER GROUP analytics LIMIT 10";
    assert!(is_consumer_group_read(stream, "STREAM"));
    assert!(!is_consumer_group_read(stream, "TOPIC"));
    assert!(is_consumer_group_read(
        "select * from topic alerts consumer group ops",
        "TOPIC"
    ));
}

/// A plain SELECT whose literal or column names the clause is no stream
/// read.
#[test]
fn a_plain_select_is_not_a_consumer_group_read() {
    assert!(!is_consumer_group_read(
        "SELECT * FROM events WHERE note = 'FROM STREAM s CONSUMER GROUP g'",
        "STREAM"
    ));
    assert!(!is_consumer_group_read(
        "SELECT * FROM stream_log WHERE consumer = 'x'",
        "STREAM"
    ));
}
