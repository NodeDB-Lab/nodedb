use super::*;

fn count(affected: u64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": affected })).expect("encode")
}

fn with_op(affected: u64, op: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "affected": affected, "op": op }))
        .expect("encode")
}

#[test]
fn two_rejected_counts_add() {
    let first = nodedb_types::json_to_msgpack(&serde_json::json!({
        "affected": 2, "rejected": 1
    }))
    .expect("encode");
    let second = nodedb_types::json_to_msgpack(&serde_json::json!({
        "affected": 3, "rejected": 4
    }))
    .expect("encode");
    let merged = merge_affected_payloads(&first, &second).expect("merged");
    assert_eq!(extract_affected_count(&merged), Some(5));
    assert_eq!(extract_rejected_count(&merged), 5);
}

#[test]
fn the_field_reader_reads_what_the_tree_reader_reads() {
    let payload = with_op(4, "update");
    let fields = read_affected_fields(&payload).expect("a count");
    assert_eq!(fields.affected, 4);
    assert_eq!(fields.op, Some("update"));
    assert_eq!(fields.rejected, 0);
    assert_eq!(read_affected_fields(&[]), None);
    assert_eq!(read_affected_fields(&[0x80]), None);
}

#[test]
fn two_counts_add() {
    let merged = merge_affected_payloads(&count(2), &count(3)).expect("merged");
    assert_eq!(extract_affected_count(&merged), Some(5));
}

#[test]
fn a_no_op_adds_nothing() {
    let merged = merge_affected_payloads(&count(1), &count(0)).expect("merged");
    assert_eq!(extract_affected_count(&merged), Some(1));
}

#[test]
fn a_payload_without_a_count_does_not_merge() {
    assert!(merge_affected_payloads(&count(1), &[]).is_none());
    assert!(merge_affected_payloads(&[], &count(1)).is_none());
}

#[test]
fn an_insert_op_wins_and_an_update_op_stays() {
    let mixed =
        merge_affected_payloads(&with_op(1, "update"), &with_op(1, "insert")).expect("merged");
    assert_eq!(extract_kv_conflict_op(&mixed).as_deref(), Some("insert"));
    assert_eq!(extract_affected_count(&mixed), Some(2));

    let update = merge_affected_payloads(&count(1), &with_op(1, "update")).expect("merged");
    assert_eq!(extract_kv_conflict_op(&update).as_deref(), Some("update"));
}

#[test]
fn one_pair_encodes_to_one_output() {
    let first = merge_affected_payloads(&with_op(1, "insert"), &count(1)).expect("merged");
    let second = merge_affected_payloads(&with_op(1, "insert"), &count(1)).expect("merged");
    assert_eq!(first, second);
}
