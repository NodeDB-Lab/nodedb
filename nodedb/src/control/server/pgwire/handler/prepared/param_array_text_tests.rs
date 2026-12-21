use bytes::Bytes;
use pgwire::api::Type;
use pgwire::api::portal::Format;

use super::super::param_bind::{convert_portal_params, pgwire_text_to_param};

fn text_array_items(text: &str, array_type: Type) -> Vec<nodedb_sql::ParamValue> {
    let params = vec![Some(Bytes::copy_from_slice(text.as_bytes()))];
    let types = vec![Some(array_type)];
    let out =
        convert_portal_params(&params, &types, &Format::UnifiedText).expect("valid text array");
    match out.into_iter().next() {
        Some(nodedb_sql::ParamValue::Array(items)) => items,
        other => panic!("expected Array ParamValue, got {other:?}"),
    }
}

#[test]
fn empty_and_int4_text_arrays_decode() {
    assert!(text_array_items("{}", Type::INT4_ARRAY).is_empty());

    let items = text_array_items("{1,3}", Type::INT4_ARRAY);
    assert!(matches!(
        items.as_slice(),
        [
            nodedb_sql::ParamValue::Int32(1),
            nodedb_sql::ParamValue::Int32(3)
        ]
    ));

    let with_null = text_array_items("{1, NULL, 3}", Type::INT4_ARRAY);
    assert!(matches!(
        with_null.as_slice(),
        [
            nodedb_sql::ParamValue::Int32(1),
            nodedb_sql::ParamValue::Null,
            nodedb_sql::ParamValue::Int32(3)
        ]
    ));
}

#[test]
fn quoted_and_nested_text_arrays_decode() {
    let strings = text_array_items(r#"{"a,b","c\"d","NULL",NULL}"#, Type::TEXT_ARRAY);
    assert!(matches!(
        strings.as_slice(),
        [
            nodedb_sql::ParamValue::Text(a),
            nodedb_sql::ParamValue::Text(b),
            nodedb_sql::ParamValue::Text(c),
            nodedb_sql::ParamValue::Null
        ] if a == "a,b" && b == "c\"d" && c == "NULL"
    ));

    let nested = text_array_items("{{1,2},{3,4}}", Type::INT8_ARRAY);
    assert_eq!(nested.len(), 2);
    assert!(matches!(
        &nested[0],
        nodedb_sql::ParamValue::Array(row)
            if matches!(row.as_slice(), [nodedb_sql::ParamValue::Int64(1), nodedb_sql::ParamValue::Int64(2)])
    ));
}

#[test]
fn malformed_text_array_returns_22p02_and_excess_dims_returns_54000() {
    let err = pgwire_text_to_param("1,2", &Type::INT4_ARRAY, 0).expect_err("missing braces");
    assert!(err.to_string().contains("22P02"), "{err}");

    let too_deep = pgwire_text_to_param("{{{{{{{1}}}}}}}", &Type::INT4_ARRAY, 0)
        .expect_err("too many dimensions");
    assert!(too_deep.to_string().contains("54000"), "{too_deep}");
}
