use super::*;

/// The SQLSTATE a guard raised, or a panic naming what it raised instead.
fn sqlstate_of(err: pgwire::error::PgWireError) -> String {
    let pgwire::error::PgWireError::UserError(info) = err else {
        panic!("expected a UserError carrying a SQLSTATE");
    };
    info.code.clone()
}

#[test]
fn integer_inside_declared_width_passes_through() {
    assert_eq!(
        checked_narrow(i16::MAX as i64, IntWidth::I16).expect("in range"),
        i16::MAX as i64
    );
    assert_eq!(checked_narrow(-1, IntWidth::I32).expect("in range"), -1);
}

#[test]
fn integer_outside_declared_width_is_rejected() {
    let err = checked_narrow(i16::MAX as i64 + 1, IntWidth::I16)
        .expect_err("one past the boundary must be refused");
    assert_eq!(sqlstate_of(err), "22003");
}

/// Narrowing rounds, and rounding is not an error: PostgreSQL's `real`
/// stores `1.1` as `1.10000002`. Rejecting that would make `REAL` columns
/// unreadable for almost every value they hold.
#[test]
fn float_narrowing_rounds_without_erroring() {
    for v in [1.1, 0.0, -2.5, 3.4e38] {
        let narrowed = checked_narrow_f32(v).expect("an in-range value must narrow");
        assert_eq!(
            narrowed, v as f32,
            "{v} must narrow by the ordinary rounding cast"
        );
    }
}

/// A finite `f64` beyond `f32`'s range would become `inf` — a real stored
/// number silently replaced by infinity on the wire.
#[test]
fn finite_float_overflowing_f32_is_rejected() {
    for v in [1e39, -1e39, f64::MAX, f64::MIN] {
        let err =
            checked_narrow_f32(v).expect_err("a finite value beyond f32 range must be refused");
        assert_eq!(sqlstate_of(err), "22003", "{v} must report 22003");
    }
}

/// The column advertises `real`, so the error must name `real`, not the
/// `f64` nodedb actually stores.
#[test]
fn float_overflow_error_names_the_declared_type() {
    let err = checked_narrow_f32(1e300).expect_err("1e300 must overflow single precision");
    let pgwire::error::PgWireError::UserError(info) = err else {
        panic!("expected a UserError carrying a SQLSTATE");
    };
    assert!(
        info.message.contains("real"),
        "error must name the advertised type, got: {}",
        info.message
    );
}

/// A value already infinite or NaN is representable in both widths and
/// passes through as itself, never as an overflow.
#[test]
fn non_finite_float_passes_through() {
    assert!(
        checked_narrow_f32(f64::NAN)
            .expect("NaN is not an overflow")
            .is_nan()
    );
    assert_eq!(
        checked_narrow_f32(f64::INFINITY).expect("inf is not an overflow"),
        f32::INFINITY
    );
}
