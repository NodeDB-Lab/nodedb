use super::*;
use nodedb_sql::types_array::{ArrayAttrAst, ArrayDimAst};

fn view() -> ArrayCatalogView {
    ArrayCatalogView {
        name: "scene".into(),
        georef: None,
        dims: vec![ArrayDimAst {
            name: "y".into(),
            dtype: ArrayDimType::Int64,
            lo: ArrayDomainBound::Int64(0),
            hi: ArrayDomainBound::Int64(255),
        }],
        attrs: vec![
            ArrayAttrAst {
                name: "b1".into(),
                dtype: ArrayAttrType::Float64,
                nullable: false,
                meta: Default::default(),
            },
            ArrayAttrAst {
                name: "label".into(),
                dtype: ArrayAttrType::String,
                nullable: true,
                meta: Default::default(),
            },
        ],
        tile_extents: vec![64],
    }
}

fn fields(values: &[Option<&'static str>]) -> Vec<Option<Cow<'static, str>>> {
    values.iter().map(|v| v.map(Cow::Borrowed)).collect()
}

#[test]
fn a_row_decodes_by_declared_type() {
    let row =
        decode_text_row(&fields(&[Some("7"), Some("1.5"), None]), &view(), 1).expect("decode");
    assert_eq!(row.coords, vec![ArrayCoordLiteral::Int64(7)]);
    assert_eq!(
        row.attrs,
        vec![ArrayAttrLiteral::Float64(1.5), ArrayAttrLiteral::Null]
    );
    assert!(wire_bound(&row) >= CELL_FIXED_BOUND + 3 * SCALAR_BOUND);
}

#[test]
fn refusals_carry_their_sqlstate() {
    let cases: [(&[Option<&'static str>], &str); 4] = [
        (&[Some("7"), Some("1.5")], "22P02"),
        (&[Some("7"), Some("abc"), None], "22P02"),
        (&[Some("7"), None, None], "23502"),
        (&[Some("256"), Some("1.0"), None], "22003"),
    ];
    for (input, sqlstate) in cases {
        let err = decode_text_row(&fields(input), &view(), 9).expect_err("refused");
        assert_eq!(err.sqlstate, sqlstate, "{input:?}");
        assert_eq!(err.row, 9);
    }
}

#[test]
fn a_header_must_name_dims_then_attrs() {
    assert!(check_header(&fields(&[Some("y"), Some("B1"), Some("label")]), &view(), 1).is_ok());
    let err = check_header(&fields(&[Some("y"), Some("label"), Some("b1")]), &view(), 1)
        .expect_err("mismatch");
    assert_eq!(err.sqlstate, "42703");
}

#[test]
fn native_cells_decode_and_check_types() {
    let dims = vec![vec![Value::Integer(3), Value::Integer(4)]];
    let attrs = vec![
        vec![Value::Float(0.5), Value::String("x".into())],
        vec![Value::Null, Value::Null],
    ];
    let row = decode_value_row(&dims, &attrs, 0, &view()).expect("decode");
    assert_eq!(row.coords, vec![ArrayCoordLiteral::Int64(3)]);
    let err = decode_value_row(&dims, &attrs, 1, &view()).expect_err("string in float");
    assert_eq!(err.sqlstate, "22P02");
    assert_eq!(err.row, 2);
}

fn narrow_view() -> ArrayCatalogView {
    let attr = |name: &str, dtype| ArrayAttrAst {
        name: name.into(),
        dtype,
        nullable: true,
        meta: Default::default(),
    };
    ArrayCatalogView {
        name: "scene".into(),
        georef: None,
        dims: vec![ArrayDimAst {
            name: "y".into(),
            dtype: ArrayDimType::Int64,
            lo: ArrayDomainBound::Int64(0),
            hi: ArrayDomainBound::Int64(255),
        }],
        attrs: vec![
            attr("q", ArrayAttrType::UInt8),
            attr("b1", ArrayAttrType::UInt16),
            attr("t", ArrayAttrType::Int16),
            attr("ndvi", ArrayAttrType::Float32),
        ],
        tile_extents: vec![64],
    }
}

/// Text and native rows narrow by declared width: an in-range value
/// loads, and one past the width is `22003` with its row number.
#[test]
fn narrow_attrs_load_in_range_and_refuse_past_it() {
    let ok = decode_text_row(
        &fields(&[
            Some("1"),
            Some("255"),
            Some("65535"),
            Some("-32768"),
            Some("0.1"),
        ]),
        &narrow_view(),
        1,
    )
    .expect("in range");
    assert_eq!(ok.attrs[1], ArrayAttrLiteral::Int64(65535));
    let cases: [&[Option<&'static str>]; 5] = [
        &[Some("1"), Some("256"), None, None, None],
        &[Some("1"), Some("-1"), None, None, None],
        &[Some("1"), None, Some("65536"), None, None],
        &[Some("1"), None, None, Some("32768"), None],
        &[Some("1"), None, None, None, Some("1e39")],
    ];
    for input in cases {
        let err = decode_text_row(&fields(input), &narrow_view(), 4).expect_err("out of range");
        assert_eq!(err.sqlstate, "22003", "{input:?}");
        assert_eq!(err.row, 4);
    }
    let float_into_int = decode_text_row(
        &fields(&[Some("1"), Some("1.5"), None, None, None]),
        &narrow_view(),
        2,
    )
    .expect_err("float text into UINT8");
    assert_eq!(float_into_int.sqlstate, "22P02");

    let dims = vec![vec![Value::Integer(3)]];
    let attrs = vec![
        vec![Value::Integer(300)],
        vec![Value::Null],
        vec![Value::Null],
        vec![Value::Float(0.5)],
    ];
    let err = decode_value_row(&dims, &attrs, 0, &narrow_view()).expect_err("300 > UINT8");
    assert_eq!(err.sqlstate, "22003");
}

#[test]
fn bytea_hex_parses() {
    assert_eq!(parse_bytea_hex("\\x0aFF"), Some(vec![0x0a, 0xff]));
    assert_eq!(parse_bytea_hex("0aff"), None);
}
