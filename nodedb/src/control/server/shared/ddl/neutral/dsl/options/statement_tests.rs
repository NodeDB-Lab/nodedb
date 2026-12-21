use super::super::header::{ColumnMode, NameMode};
use super::super::keywords::OptionSpec;
use super::*;

const LEADING: &[&str] = &["CREATE", "VECTOR", "INDEX"];
const CONTEXT: &str = "CREATE VECTOR INDEX";

const HEADER: HeaderSpec = HeaderSpec {
    name: NameMode::Required,
    columns: ColumnMode::AtMostOne,
    syntax: "CREATE VECTOR INDEX <name> ON <collection> [(<column>)] [DIM <n>]",
};

const OPTIONS: &[OptionSpec] = &[OptionSpec::uint("DIM"), OptionSpec::ident("METRIC")];

fn parse(sql: &str) -> Result<IndexStatement, DdlError> {
    parse_index_statement(sql, LEADING, &HEADER, OPTIONS, CONTEXT)
}

#[test]
fn parses_header_and_options_together() {
    let stmt = parse("CREATE VECTOR INDEX idx ON coll (emb) METRIC cosine DIM 4").unwrap();
    assert_eq!(stmt.header.name, "idx");
    assert_eq!(stmt.header.collection, "coll");
    assert_eq!(stmt.header.column(), "emb");
    assert_eq!(stmt.options.text("METRIC"), Some("cosine"));
    assert_eq!(stmt.options.uint("DIM"), Some(4));
}

#[test]
fn rejects_the_option_spelling_that_was_silently_skipped() {
    let err = parse("CREATE VECTOR INDEX idx ON coll (emb) WITH (dim = 3, metric = 'cosine')")
        .unwrap_err();
    assert!(
        err.message.contains("unrecognized option 'WITH'"),
        "{err:?}"
    );
}

#[test]
fn rejects_a_trailing_word_after_a_complete_statement() {
    assert!(parse("CREATE VECTOR INDEX idx ON coll DIM 4 CONCURRENTLY").is_err());
}

#[test]
fn rejects_a_mismatched_command_prefix() {
    assert!(parse("CREATE SPARSE INDEX idx ON coll").is_err());
}
