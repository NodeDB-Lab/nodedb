use super::*;

#[test]
fn export_names_are_consistent() {
    assert_eq!(SCALAR_EXPORT, "invoke");
    assert_eq!(AGG_INIT, "agg_init");
    assert_eq!(AGG_ACCUMULATE, "agg_accumulate");
    assert_eq!(AGG_MERGE, "agg_merge");
    assert_eq!(AGG_FINALIZE, "agg_finalize");
}
