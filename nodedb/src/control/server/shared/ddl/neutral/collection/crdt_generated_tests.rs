use super::*;

#[test]
fn generated_field_on_crdt_is_refused() {
    let e = refuse_crdt_generated_field(true, "tax", true).expect_err("must refuse");
    assert_eq!(e.sqlstate, "0A000");
    assert_eq!(
        e.message,
        "field 'tax': GENERATED ALWAYS AS is not supported on a CRDT collection; its state \
         is merged by every replica"
    );
}

#[test]
fn generated_field_on_non_crdt_is_accepted() {
    assert!(refuse_crdt_generated_field(false, "tax", true).is_ok());
}

#[test]
fn plain_field_on_crdt_is_accepted() {
    assert!(refuse_crdt_generated_field(true, "price", false).is_ok());
}
