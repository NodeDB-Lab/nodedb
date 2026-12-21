use super::*;

fn resolve(ann: &nodedb_types::VectorAnnOptions, base_ef: usize) -> SearchBreadth {
    apply_ann_options(0, "docs", base_ef, ann)
        .expect("valid ann options")
        .breadth
}

#[test]
fn apply_ann_options_defaults_oversample_to_three() {
    let breadth = resolve(&nodedb_types::VectorAnnOptions::default(), 40);
    assert_eq!(breadth.ef_search, 40);
    assert_eq!(breadth.oversample, 3);
    assert_eq!(breadth.oversample, DEFAULT_OVERSAMPLE);
}

#[test]
fn explicit_overrides_win_over_the_defaults() {
    let ann = nodedb_types::VectorAnnOptions {
        ef_search_override: Some(128),
        oversample: Some(5),
        ..Default::default()
    };
    let breadth = resolve(&ann, 40);
    assert_eq!(breadth.ef_search, 128);
    assert_eq!(breadth.oversample, 5);
}

#[test]
fn target_recall_widens_beam_and_oversample() {
    let ann = nodedb_types::VectorAnnOptions {
        ef_search_override: Some(100),
        oversample: Some(3),
        target_recall: Some(0.90),
        ..Default::default()
    };
    let breadth = resolve(&ann, 40);
    // Scale 3.0 at recall 0.90: ef 100 × 3, oversample ⌈3 × √3⌉.
    assert_eq!((breadth.ef_search, breadth.oversample), (300, 6));
}

#[test]
fn target_recall_out_of_range_is_a_data_exception() {
    let ann = nodedb_types::VectorAnnOptions {
        target_recall: Some(0.0),
        ..Default::default()
    };
    let err = apply_ann_options(0, "docs", 40, &ann).expect_err("0.0 is out of range");
    assert!(
        matches!(err, crate::Error::DataException { .. }),
        "got {err:?}"
    );
}
