use super::*;

const UUID: &str = "550e8400-e29b-41d4-a716-446655440000";

fn sqlstate(error: PgWireError) -> String {
    match error {
        PgWireError::UserError(info) => info.code,
        other => panic!("a user error, got {other:?}"),
    }
}

#[test]
fn uuid_decodes_from_either_format() {
    let bytes = nodedb_types::id_gen::uuid_to_bytes(UUID).expect("valid uuid");
    assert_eq!(binary_uuid(&bytes, 0).expect("16 bytes"), UUID);
    assert_eq!(
        text_uuid(&UUID.to_ascii_uppercase(), 0).expect("uuid text"),
        UUID
    );
}

#[test]
fn invalid_uuid_and_bytea_are_22p02() {
    assert_eq!(sqlstate(binary_uuid(&[0; 15], 0).unwrap_err()), "22P02");
    assert_eq!(sqlstate(text_uuid("not-a-uuid", 0).unwrap_err()), "22P02");
    assert_eq!(sqlstate(text_bytea("\\x0", 0).unwrap_err()), "22P02");
}

#[test]
fn bytea_text_decodes_hex_and_escape_forms() {
    assert_eq!(text_bytea("\\x0102ff", 0).expect("hex"), vec![1, 2, 0xff]);
    assert_eq!(text_bytea("a\\001", 0).expect("escape"), vec![b'a', 1]);
}

#[test]
fn invalid_timestamp_text_is_22007() {
    let error = text_timestamp("not a time", "timestamptz", 2).unwrap_err();
    assert!(error.to_string().contains("$3"), "{error}");
    assert_eq!(sqlstate(error), "22007");
}
