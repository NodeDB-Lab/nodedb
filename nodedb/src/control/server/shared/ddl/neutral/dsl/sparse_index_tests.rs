use super::super::options::IndexStatement;
use super::*;

fn parse(sql: &str) -> Result<IndexStatement, DdlError> {
    parse_index_statement(sql, LEADING, &HEADER, &[], CONTEXT)
}

#[test]
fn name_is_optional() {
    assert_eq!(
        parse("CREATE SPARSE INDEX ON docs (terms)")
            .unwrap()
            .header
            .name,
        "_auto_sparse"
    );
    assert_eq!(
        parse("CREATE SPARSE INDEX idx ON docs (terms)")
            .unwrap()
            .header
            .name,
        "idx"
    );
}

#[test]
fn field_is_optional() {
    assert_eq!(
        parse("CREATE SPARSE INDEX ON docs")
            .unwrap()
            .header
            .column(),
        ""
    );
}

#[test]
fn unrecognized_trailing_tokens_are_rejected() {
    assert!(parse("CREATE SPARSE INDEX ON docs (terms) USING SOMETHING").is_err());
}
