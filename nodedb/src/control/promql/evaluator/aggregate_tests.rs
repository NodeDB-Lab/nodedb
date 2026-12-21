use super::*;

#[test]
fn quantile_handles_empty_nan_and_out_of_bounds_q() {
    assert!(compute_agg(AggOp::Quantile, &[], Some(0.5)).is_nan());
    assert!(compute_agg(AggOp::Quantile, &[1.0, 2.0], Some(f64::NAN)).is_nan());
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(-0.1)),
        f64::NEG_INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(f64::NEG_INFINITY)),
        f64::NEG_INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(1.5)),
        f64::INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[1.0, 2.0, 3.0], Some(f64::INFINITY)),
        f64::INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[f64::INFINITY], Some(0.5)),
        f64::INFINITY
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[10.0, 20.0, 30.0], Some(0.5)),
        20.0
    );
    assert_eq!(
        compute_agg(AggOp::Quantile, &[10.0, 20.0, 30.0], Some(1.0)),
        30.0
    );
    let _ = compute_agg(AggOp::Quantile, &[1.0, f64::NAN, 3.0], Some(0.5));
}
