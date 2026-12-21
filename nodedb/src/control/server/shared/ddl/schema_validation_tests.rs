use super::{
    extract_vector_field_specs, extract_vector_fields, parse_vector_type, parse_vector_type_spec,
};

#[test]
fn vector_type_parsers_preserve_optional_metric() {
    assert_eq!(parse_vector_type_spec("VECTOR(384)"), Some((384, None)));
    assert_eq!(
        parse_vector_type_spec("vector(2) NOT NULL"),
        Some((2, None))
    );
    assert_eq!(parse_vector_type_spec("VECTOR(2, )"), Some((2, None)));
    assert_eq!(
        parse_vector_type_spec("VECTOR(768, L2)"),
        Some((768, Some("l2".to_string())))
    );
    assert_eq!(parse_vector_type_spec("VECTOR()"), None);
    assert_eq!(parse_vector_type_spec("TEXT"), None);

    assert_eq!(
        parse_vector_type("VECTOR(384)"),
        Some((384, "cosine".into()))
    );
    assert_eq!(
        parse_vector_type("VECTOR(768, L2)"),
        Some((768, "l2".into()))
    );

    let fields = vec![
        ("id".to_string(), "TEXT".to_string()),
        ("embedding".to_string(), "VECTOR(2)".to_string()),
        ("body".to_string(), "VECTOR(4, inner_product)".to_string()),
    ];
    assert_eq!(
        extract_vector_field_specs(&fields),
        vec![
            ("embedding".to_string(), 2, None),
            ("body".to_string(), 4, Some("inner_product".to_string())),
        ]
    );
    assert_eq!(
        extract_vector_fields(&fields),
        vec![
            ("embedding".to_string(), 2, "cosine".to_string()),
            ("body".to_string(), 4, "inner_product".to_string()),
        ]
    );
}
