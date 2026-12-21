use super::*;

#[test]
fn mode_labels_round_trip_the_ddl_spelling() {
    assert_eq!(mode_label(&RedactionMode::Mask("***".into())), "MASK '***'");
    assert_eq!(mode_label(&RedactionMode::Hash), "HASH");
    assert_eq!(mode_label(&RedactionMode::Null), "NULL");
}
