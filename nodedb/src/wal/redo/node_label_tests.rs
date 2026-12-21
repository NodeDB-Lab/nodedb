use super::*;

#[test]
fn a_record_round_trips_with_its_ordinal() {
    let record = NodeLabelRedo {
        node_id: "alice".into(),
        labels: vec!["Person".into()],
        system_from: Some(42),
        exact: true,
    };
    let decoded = NodeLabelRedo::decode(&record.encode().expect("encode")).expect("decode");
    assert_eq!(decoded, record);
    let live = NodeLabelRedo::live("bob", &["City".to_string()]);
    let decoded = NodeLabelRedo::decode(&live.encode().expect("encode")).expect("decode");
    assert_eq!((decoded.system_from, decoded.exact), (None, false));
}
