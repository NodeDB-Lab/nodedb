use super::*;

const SEARCH_HEADER: HeaderSpec = HeaderSpec {
    name: NameMode::Optional {
        fallback: "_auto_search",
    },
    columns: ColumnMode::OneOrMore,
    syntax: SEARCH_SYNTAX,
};

fn parse(sql: &str) -> Result<IndexStatement, DdlError> {
    parse_index_statement(
        sql,
        &["CREATE", "SEARCH", "INDEX"],
        &SEARCH_HEADER,
        OPTIONS,
        SEARCH_COMMAND,
    )
}

#[test]
fn fields_and_paren_lists_are_the_same_statement() {
    let fields = parse("CREATE SEARCH INDEX ON docs FIELDS title, content").unwrap();
    let parens = parse("CREATE SEARCH INDEX ON docs (title, content)").unwrap();
    assert_eq!(fields.header, parens.header);
    assert_eq!(fields.header.columns, ["title", "content"]);
}

#[test]
fn attached_paren_form_names_the_collection_not_the_column() {
    let stmt = parse("CREATE SEARCH INDEX idx ON docs(content)").unwrap();
    assert_eq!(stmt.header.collection, "docs");
    assert_eq!(stmt.header.columns, ["content"]);
    assert_eq!(stmt.header.name, "idx");
}

#[test]
fn analyzer_must_be_quoted() {
    assert_eq!(
        parse("CREATE SEARCH INDEX ON docs (content) ANALYZER 'english'")
            .unwrap()
            .options
            .text("ANALYZER"),
        Some("english")
    );
    assert!(parse("CREATE SEARCH INDEX ON docs (content) ANALYZER english").is_err());
    assert!(parse("CREATE SEARCH INDEX ON docs (content) ANALYZER ''").is_err());
    assert!(parse("CREATE SEARCH INDEX ON docs (content) ANALYZER 'english").is_err());
}

#[test]
fn a_field_list_is_required() {
    assert!(parse("CREATE SEARCH INDEX ON docs").is_err());
}

#[test]
fn unrecognized_trailing_tokens_are_rejected() {
    assert!(parse("CREATE SEARCH INDEX ON docs (content) WITH (analyzer = 'simple')").is_err());
}
