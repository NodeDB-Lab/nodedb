use super::*;

fn counts(entries: &[(&str, u64, u64)]) -> TsInstallCounts {
    TsInstallCounts::new(
        entries
            .iter()
            .map(|(collection, accepted, rejected)| TsInstallCount {
                collection: (*collection).into(),
                accepted: *accepted,
                rejected: *rejected,
            })
            .collect(),
    )
}

/// The plain rows of each side survive a merge, and `accepted` stays the
/// rows the installs stored.
#[test]
fn plain_counts_add_across_a_merge() {
    let first = counts(&[("cpu", 2, 0)])
        .with_plain_count(3)
        .to_bytes()
        .expect("encode");
    let second = add_plain_count(&counts(&[("mem", 1, 0)]).to_bytes().expect("encode"), 4)
        .expect("install counts");
    let merged = merge_count_payloads(&first, &second).expect("merged");
    let decoded = TsInstallCounts::from_payload(&merged).expect("decode");
    assert_eq!(decoded.accepted, 3);
    assert_eq!(decoded.affected, 10);
}

#[test]
fn a_plain_payload_takes_no_plain_count() {
    assert!(add_plain_count(&[0x80], 1).is_none());
}

#[test]
fn counts_round_trip_and_sum_by_collection() {
    let encoded = counts(&[("cpu", 2, 1), ("cpu", 1, 0), ("mem", 0, 3)])
        .to_bytes()
        .expect("encode");
    let decoded = TsInstallCounts::from_payload(&encoded).expect("decode");
    assert_eq!((decoded.accepted, decoded.rejected), (3, 4));
    assert_eq!(decoded.collection, "cpu");
    let totals = decoded.by_collection();
    assert_eq!(totals.get("cpu"), Some(&(3, 1)));
    assert_eq!(totals.get("mem"), Some(&(0, 3)));
}

/// The payload reads as an ingest's counts: its affected count and its
/// rejected lines.
#[test]
fn the_payload_reads_as_an_ingest_answer() {
    let encoded = counts(&[("cpu", 2, 1)]).to_bytes().expect("encode");
    let json: serde_json::Value = nodedb_types::json_from_msgpack(&encoded).expect("transcode");
    assert_eq!(json["accepted"], serde_json::json!(2));
    assert_eq!(json["rejected"], serde_json::json!(1));
    assert_eq!(json["collection"], serde_json::json!("cpu"));
}

#[test]
fn a_payload_without_counts_carries_none() {
    let empty = TsInstallCounts::default().to_bytes().expect("encode");
    assert!(TsInstallCounts::from_payload(&empty).is_none());
    assert!(TsInstallCounts::from_payload(&[]).is_none());
    let ingest = nodedb_types::json_to_msgpack(&serde_json::json!({
        "accepted": 1,
        "rejected": 0,
        "collection": "cpu",
    }))
    .expect("encode ingest answer");
    assert!(TsInstallCounts::from_payload(&ingest).is_none());
}

#[test]
fn merging_keeps_every_install_of_both_payloads() {
    let first = counts(&[("cpu", 2, 1)]).to_bytes().expect("encode");
    let second = counts(&[("mem", 1, 1)]).to_bytes().expect("encode");
    let merged = merge_count_payloads(&first, &second).expect("merged");
    let decoded = TsInstallCounts::from_payload(&merged).expect("decode");
    assert_eq!(decoded.ts_installs.len(), 2);
    assert_eq!((decoded.accepted, decoded.rejected), (3, 2));
    let plain =
        nodedb_types::json_to_msgpack(&serde_json::json!({"affected": 1})).expect("encode plain");
    assert_eq!(
        merge_count_payloads(&plain, &first).as_deref(),
        Some(first.as_slice())
    );
    assert!(merge_count_payloads(&plain, &plain).is_none());
}
