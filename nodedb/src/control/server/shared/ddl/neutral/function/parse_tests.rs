use super::*;

#[test]
fn sql_type_mapping() {
    assert_eq!(sql_type_to_arrow("TEXT"), Some(DataType::Utf8));
    assert_eq!(sql_type_to_arrow("INT"), Some(DataType::Int32));
    assert_eq!(sql_type_to_arrow("BIGINT"), Some(DataType::Int64));
    assert_eq!(sql_type_to_arrow("FLOAT"), Some(DataType::Float32));
    assert_eq!(sql_type_to_arrow("DOUBLE"), Some(DataType::Float64));
    assert_eq!(sql_type_to_arrow("BOOLEAN"), Some(DataType::Boolean));
    assert_eq!(sql_type_to_arrow("NONSENSE"), None);
}

#[test]
fn valid_identifiers() {
    assert!(validate_identifier("foo").is_ok());
    assert!(validate_identifier("foo_bar").is_ok());
    assert!(validate_identifier("x1").is_ok());
}

#[test]
fn invalid_identifiers() {
    assert!(validate_identifier("").is_err());
    assert!(validate_identifier("1bad").is_err());
    assert!(validate_identifier("a-b").is_err());
}

#[test]
fn parse_params() {
    let params = parse_parameters("email TEXT, score FLOAT").unwrap();
    assert_eq!(params.len(), 2);
    assert_eq!(params[0].name, "email");
    assert_eq!(params[0].data_type, "TEXT");
    assert_eq!(params[1].name, "score");
    assert_eq!(params[1].data_type, "FLOAT");
}

#[test]
fn parse_empty_params() {
    assert!(parse_parameters("").unwrap().is_empty());
    assert!(parse_parameters("  ").unwrap().is_empty());
}

#[test]
fn matching_parens() {
    assert_eq!(find_matching_paren("(a, b)", 0), Some(5));
    assert_eq!(find_matching_paren("((a))", 0), Some(4));
    assert_eq!(find_matching_paren("(", 0), None);
}
