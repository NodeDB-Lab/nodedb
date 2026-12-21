use super::field_type_to_oid;
use nodedb_types::columnar::{FloatWidth, IntWidth};

/// `\d` must report exactly the OID the SELECT path advertises for the
/// same declared type. Both sides resolve through the same width types, so
/// this test compares against those rather than restating the numbers.
#[test]
fn float_types_report_the_width_resolvers_oid() {
    for declared in ["REAL", "FLOAT4", "FLOAT32", "real not null", "FLOAT(24)"] {
        assert_eq!(
            field_type_to_oid(declared),
            i64::from(FloatWidth::F32.pg_oid()),
            "{declared} must report the single-precision OID"
        );
    }
    for declared in [
        "FLOAT",
        "FLOAT8",
        "FLOAT64",
        "DOUBLE",
        "DOUBLE PRECISION",
        "FLOAT(53)",
    ] {
        assert_eq!(
            field_type_to_oid(declared),
            i64::from(FloatWidth::F64.pg_oid()),
            "{declared} must report the double-precision OID"
        );
    }
}

/// Bare `FLOAT` is double precision in PostgreSQL. This arm previously
/// reported 700, contradicting the SELECT path's 701 for the same column.
#[test]
fn bare_float_reports_double_precision() {
    assert_eq!(field_type_to_oid("FLOAT"), 701);
}

/// The integer delegation is unchanged by the float one — neither family
/// may shadow the other.
#[test]
fn integer_types_still_report_their_declared_width() {
    assert_eq!(
        field_type_to_oid("SMALLINT"),
        i64::from(IntWidth::I16.pg_oid())
    );
    assert_eq!(field_type_to_oid("INT4"), i64::from(IntWidth::I32.pg_oid()));
    assert_eq!(
        field_type_to_oid("BIGINT"),
        i64::from(IntWidth::I64.pg_oid())
    );
}

/// Non-numeric arms are untouched by the deleted float branches.
#[test]
fn non_numeric_types_are_unaffected() {
    assert_eq!(field_type_to_oid("TEXT"), 25);
    assert_eq!(field_type_to_oid("BOOL"), 16);
    assert_eq!(field_type_to_oid("timestamptz"), 1184);
    assert_eq!(field_type_to_oid("VARCHAR(20)"), 1043);
}
