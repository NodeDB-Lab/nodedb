use super::super::types::DdlColType;
use super::*;
use nodedb_sql::types_expr::SqlDataType;
use nodedb_types::columnar::{FloatWidth, IntWidth};

/// Each declared width narrows the `Int8` base to its own wire type, and
/// the mapping matches the OIDs `IntWidth` itself advertises — locking the
/// two representations of "how wide is this column" against drift.
#[test]
fn narrows_int8_to_each_declared_width() {
    let cases: &[(IntWidth, DdlColType, u32)] = &[
        (IntWidth::I16, DdlColType::Int2, 21),
        (IntWidth::I32, DdlColType::Int4, 23),
        (IntWidth::I64, DdlColType::Int8, 20),
    ];
    for (width, expected, expected_oid) in cases {
        assert_eq!(
            sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Int64, Some(*width), None),
            *expected,
            "declared width {width:?} must narrow to {expected:?}"
        );
        assert_eq!(
            width.pg_oid(),
            *expected_oid,
            "declared width {width:?} must advertise OID {expected_oid}"
        );
    }
}

/// The float analogue: each declared float width narrows the `Float8` base
/// to its own wire type, and the mapping matches the OIDs `FloatWidth`
/// advertises. A column declared `REAL` must reach the client as float4
/// (700), not float8 (701).
#[test]
fn narrows_float8_to_each_declared_width() {
    let cases: &[(FloatWidth, DdlColType, u32)] = &[
        (FloatWidth::F32, DdlColType::Float4, 700),
        (FloatWidth::F64, DdlColType::Float8, 701),
    ];
    for (width, expected, expected_oid) in cases {
        assert_eq!(
            sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Float64, None, Some(*width)),
            *expected,
            "declared width {width:?} must narrow to {expected:?}"
        );
        assert_eq!(
            width.pg_oid(),
            *expected_oid,
            "declared width {width:?} must advertise OID {expected_oid}"
        );
    }
}

/// `width = None` — a planner-synthesized column, or one whose declared
/// type the catalog never recorded — stays at the base `Int8` / `Float8`.
/// `BIGINT` and `double precision` are the widest wire types of their
/// families, so they are the only fallbacks that cannot lose a stored
/// value.
#[test]
fn no_declared_width_stays_at_the_wider_base() {
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Int64, None, None),
        DdlColType::Int8
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Float64, None, None),
        DdlColType::Float8
    );
}

/// The two width families are independent: an integer width never narrows
/// a float column and a float width never narrows an integer one, even
/// when both are supplied. Neither combination is reachable from the
/// catalog (a declared type resolves to at most one family), but a single
/// function taking both must not cross-apply them.
#[test]
fn widths_do_not_cross_between_numeric_families() {
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Float64, Some(IntWidth::I16), None),
        DdlColType::Float8
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Int64, None, Some(FloatWidth::F32)),
        DdlColType::Int8
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(
            &SqlDataType::Int64,
            Some(IntWidth::I32),
            Some(FloatWidth::F32)
        ),
        DdlColType::Int4
    );
}

/// Only an `Int8` / `Float8` base is eligible for narrowing — every other
/// `SqlDataType` passes through `sql_data_type_to_ddl_col_type` exactly,
/// with both widths ignored even when supplied. A width can never disagree
/// with the planner's resolved `SqlDataType` in practice, but this proves
/// narrowing is never misapplied to a non-numeric column.
#[test]
fn passes_through_non_numeric_types_untouched() {
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(
            &SqlDataType::String,
            Some(IntWidth::I16),
            Some(FloatWidth::F32)
        ),
        DdlColType::Text
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type_with_width(&SqlDataType::Bool, None, None),
        DdlColType::Bool
    );
}

#[test]
fn maps_every_sql_data_type_variant() {
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Int64),
        DdlColType::Int8
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Float64),
        DdlColType::Float8
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::String),
        DdlColType::Text
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Bool),
        DdlColType::Bool
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Bytes),
        DdlColType::Bytea
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Timestamp),
        DdlColType::Timestamp
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Timestamptz),
        DdlColType::Timestamptz
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Decimal(None)),
        DdlColType::Numeric
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Uuid),
        DdlColType::Uuid
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Vector(3)),
        DdlColType::Float4Array
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Json),
        DdlColType::Json
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Geometry),
        DdlColType::Text
    );
    assert_eq!(
        sql_data_type_to_ddl_col_type(&SqlDataType::Duration),
        DdlColType::Text
    );
}
