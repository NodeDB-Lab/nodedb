use super::*;

#[test]
fn validate_ok() {
    let seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    assert!(seq.validate().is_ok());
}

#[test]
fn validate_zero_increment() {
    let mut seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    seq.increment = 0;
    assert!(seq.validate().is_err());
}

#[test]
fn validate_min_gt_max() {
    let mut seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    seq.min_value = 100;
    seq.max_value = 10;
    assert!(seq.validate().is_err());
}

#[test]
fn validate_start_out_of_range() {
    let mut seq = StoredSequence::new(2, 1, "s1".into(), "admin".into());
    seq.start_value = 0;
    seq.min_value = 1;
    assert!(seq.validate().is_err());
}

#[test]
fn a_row_with_no_owner_collection_field_decodes() {
    #[derive(zerompk::ToMessagePack)]
    #[msgpack(map)]
    struct RowWithoutOwnerCollection {
        database_id: u64,
        tenant_id: u64,
        name: String,
        owner: String,
        start_value: i64,
        increment: i64,
        min_value: i64,
        max_value: i64,
        cycle: bool,
        cache_size: i64,
        epoch: u64,
        created_at: u64,
        format_template: Option<Vec<crate::control::sequence::FormatToken>>,
        reset_scope: crate::control::sequence::ResetScope,
        gap_free: bool,
        descriptor_version: u64,
        modification_hlc: nodedb_types::Hlc,
    }

    let bytes = zerompk::to_msgpack_vec(&RowWithoutOwnerCollection {
        database_id: 4,
        tenant_id: 1,
        name: "users_id_seq".into(),
        owner: "o".into(),
        start_value: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
        cache_size: 1,
        epoch: 1,
        created_at: 0,
        format_template: None,
        reset_scope: crate::control::sequence::ResetScope::Never,
        gap_free: false,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    })
    .expect("encode");

    let row: StoredSequence = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(row.owned_by_collection, None);
}
