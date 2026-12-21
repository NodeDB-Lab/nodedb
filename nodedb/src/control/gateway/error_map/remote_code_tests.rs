use super::*;

#[test]
fn remote_resp_prefix_maps_known_code() {
    use nodedb_types::error::ErrorCode;
    assert_eq!(
        remote_code_to_resp_prefix(ErrorCode::AUTHORIZATION_DENIED),
        "NOPERM"
    );
    assert_eq!(
        remote_code_to_resp_prefix(ErrorCode::CONSTRAINT_VIOLATION),
        "CONSTRAINT"
    );
    assert_eq!(
        remote_code_to_resp_prefix(ErrorCode::TYPE_MISMATCH),
        "WRONGTYPE"
    );
}

#[test]
fn remote_resp_prefix_unmapped_code_falls_back_to_err() {
    use nodedb_types::error::ErrorCode;
    // An unrecognized remote code surfaces as the generic `ERR` prefix.
    assert_eq!(remote_code_to_resp_prefix(ErrorCode(65000)), "ERR");
}
