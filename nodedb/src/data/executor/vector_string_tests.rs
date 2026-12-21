use super::*;

#[test]
fn parse_vector_string_accepts_all_forms() {
    assert_eq!(
        parse_vector_string("[0.1, 0.2, 0.3]"),
        Some(vec![0.1, 0.2, 0.3])
    );
    assert_eq!(
        parse_vector_string("ARRAY[0.1, 0.2, 0.3]"),
        Some(vec![0.1, 0.2, 0.3])
    );
    assert_eq!(
        parse_vector_string("array[1,2,3]"),
        Some(vec![1.0, 2.0, 3.0])
    );
    assert_eq!(
        parse_vector_string("ArrayLiteral([Literal(Float(0.9)), Literal(Float(0.1))])"),
        Some(vec![0.9, 0.1])
    );
    assert_eq!(
        parse_vector_string("[0.1, 0.2, 0.3] extra"),
        None,
        "trailing text must be refused"
    );
    assert_eq!(
        parse_vector_string("ARRAY[0.1, 0.2, 0.3] extra"),
        None,
        "trailing text after ARRAY[...] must be refused"
    );
    assert_eq!(parse_vector_string("not-json"), None);
    assert_eq!(
        parse_vector_string("7"),
        None,
        "bare number must be refused"
    );
    assert_eq!(parse_vector_string("[nan]"), None, "NaN must be refused");
    assert_eq!(parse_vector_string("[inf]"), None, "inf must be refused");
    assert_eq!(parse_vector_string("[0.1, \"bad\"]"), None);
    assert_eq!(parse_vector_string("{}"), None);
    assert_eq!(
        parse_vector_string("[1 2 3]"),
        None,
        "whitespace separators are not part of the grammar"
    );
    assert_eq!(
        parse_vector_string("[0.1, 0.2 0.3]"),
        None,
        "whitespace-separated elements are refused wholesale"
    );
}

#[test]
fn floats_from_value_accepts_arrays_and_json_strings() {
    use nodedb_types::Value::*;
    assert_eq!(
        floats_from_value(
            "c",
            "embedding",
            &Array(vec![Float(0.1), Integer(2), Float(3.0)])
        )
        .expect("valid array"),
        Some(vec![0.1, 2.0, 3.0])
    );
    assert_eq!(
        floats_from_value("c", "embedding", &String("[0.1, 0.2, 0.3]".to_string()))
            .expect("valid json"),
        Some(vec![0.1, 0.2, 0.3])
    );
    assert_eq!(
        floats_from_value("c", "embedding", &String("ARRAY[0.1, 0.2]".to_string()))
            .expect("valid sql"),
        Some(vec![0.1, 0.2])
    );
    assert_eq!(
        floats_from_value("c", "embedding", &Integer(7)).expect("not a vector"),
        None
    );
    assert_eq!(
        floats_from_value("c", "embedding", &Null).expect("not a vector"),
        None
    );
}

#[test]
fn floats_from_value_rejects_malformed() {
    use nodedb_types::Value::*;
    for bad in ["not-json", "7", "[0.1, \"bad\"]", "{}", "[nan]", "[1 2 3]"] {
        let res = floats_from_value("c", "embedding", &String(bad.to_string()));
        assert!(
            matches!(res, Err(crate::Error::DataException { .. })),
            "String({bad:?}) must be rejected, got {res:?}"
        );
    }
    let res = floats_from_value(
        "c",
        "embedding",
        &Array(vec![Float(0.1), String("bad".to_string())]),
    );
    assert!(
        matches!(res, Err(crate::Error::DataException { .. })),
        "array with a non-numeric element must be rejected"
    );
}

#[test]
fn floats_from_value_rejects_empty() {
    use nodedb_types::Value::*;
    for empty in ["", "[]", "[,,]", "[ ]"] {
        let res = floats_from_value("c", "embedding", &String(empty.to_string()));
        assert!(
            matches!(res, Err(crate::Error::DataException { .. })),
            "String({empty:?}) must be rejected as an empty vector, got {res:?}"
        );
    }
    let res = floats_from_value("c", "embedding", &Array(vec![]));
    assert!(
        matches!(res, Err(crate::Error::DataException { .. })),
        "an empty array must be rejected as an empty vector"
    );
}

#[test]
fn errors_name_collection_and_field() {
    let res = floats_from_value(
        "docs",
        "embedding",
        &nodedb_types::Value::String("not-json".to_string()),
    );
    match res {
        Err(crate::Error::DataException { detail }) => {
            assert!(
                detail.contains("'docs'"),
                "error must name the collection: {detail}"
            );
            assert!(
                detail.contains("'embedding'"),
                "error must name the field: {detail}"
            );
        }
        other => panic!("expected DataException, got {other:?}"),
    }
}
