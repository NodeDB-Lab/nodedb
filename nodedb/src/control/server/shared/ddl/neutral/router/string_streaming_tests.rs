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

/// `PUBLISH TO` routes with any whitespace or comment between its words, and
/// a read-only session refuses each spelling.
#[test]
fn publish_routes_past_whitespace_and_comments() {
    for sql in [
        "PUBLISH TO t 'a'",
        "publish  to t 'a'",
        "PUBLISH\nTO t 'a'",
        "PUBLISH /* c */ TO t 'a'",
        "PUBLISH TO\tt 'a'",
    ] {
        let arm = classify(sql, &sql.to_uppercase()).unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(read_only_command(arm), Some("PUBLISH"), "{sql}");
    }
    assert!(!recognizes("PUBLISHED TO t", "PUBLISHED TO T"));
}
