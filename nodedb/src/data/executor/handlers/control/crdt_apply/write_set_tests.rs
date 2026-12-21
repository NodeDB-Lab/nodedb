use super::*;

fn ws(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(c, r)| (c.to_string(), r.to_string()))
        .collect()
}

#[test]
fn single_matching_row_is_accepted() {
    assert!(CoreLoop::single_document_write_set("users", "a", &ws(&[("users", "a")])).is_ok());
}

#[test]
fn empty_write_set_is_accepted() {
    // A delete / no-op delta wrote no rows — nothing to materialize, no
    // contract violation.
    assert!(CoreLoop::single_document_write_set("users", "a", &ws(&[])).is_ok());
}

#[test]
fn additional_row_is_rejected() {
    // Frame targets "a" but the delta also wrote "b": the extra row has no
    // surrogate and would be silently dropped.
    let err =
        CoreLoop::single_document_write_set("users", "a", &ws(&[("users", "a"), ("users", "b")]))
            .expect_err("multi-row delta must be rejected");
    assert!(
        matches!(
            &err,
            crate::Error::Crdt(nodedb_crdt::CrdtError::ConstraintViolation { constraint, .. })
                if constraint == ONE_DOCUMENT_PER_DELTA
        ),
        "{err:?}"
    );
    assert!(
        err.to_string().contains("users/b"),
        "detail names the offending row: {err}"
    );
}

#[test]
fn synthetic_frame_id_matching_no_written_row_is_rejected() {
    // The batch-coalesced bug: frame id "5_ops" matches no real written
    // row, so every written row is "foreign" and the delta is rejected
    // instead of materializing zero rows.
    let err = CoreLoop::single_document_write_set(
        "entries",
        "5_ops",
        &ws(&[("entries", "u1"), ("entries", "u2")]),
    )
    .expect_err("synthetic frame id must be rejected");
    let detail = err.to_string();
    assert!(detail.contains("entries/u1") && detail.contains("entries/u2"));
}

#[test]
fn foreign_collection_is_rejected() {
    let err = CoreLoop::single_document_write_set("users", "a", &ws(&[("orders", "a")]))
        .expect_err("row in a different collection must be rejected");
    assert!(err.to_string().contains("orders/a"));
}
