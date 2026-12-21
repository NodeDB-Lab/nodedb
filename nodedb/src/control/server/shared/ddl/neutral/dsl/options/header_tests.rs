use super::super::lex::tokenize;
use super::*;

const VECTOR: HeaderSpec = HeaderSpec {
    name: NameMode::Required,
    columns: ColumnMode::AtMostOne,
    syntax: "CREATE VECTOR INDEX <name> ON <collection> [(<column>)]",
};

const SPATIAL: HeaderSpec = HeaderSpec {
    name: NameMode::Optional {
        fallback: "_auto_spatial",
    },
    columns: ColumnMode::ExactlyOne,
    syntax: "CREATE SPATIAL INDEX [<name>] ON <collection>(<column>)",
};

/// Tokenize `sql` and drop the leading `CREATE <kind> INDEX` keywords.
fn head(sql: &str, spec: &HeaderSpec) -> Result<(IndexHeader, usize), DdlError> {
    let toks = tokenize(sql).expect("tokenize");
    parse_index_header(&toks[3..], spec)
}

#[test]
fn vector_name_collection_and_column() {
    let (h, rest) = head("CREATE VECTOR INDEX idx ON coll (emb) DIM 4", &VECTOR).unwrap();
    assert_eq!(h.name, "idx");
    assert_eq!(h.collection, "coll");
    assert_eq!(h.column(), "emb");
    assert!(!h.if_not_exists);
    assert_eq!(rest, 3 + 6 - 3);
}

#[test]
fn vector_column_is_optional() {
    let (h, _) = head("CREATE VECTOR INDEX idx ON coll METRIC cosine", &VECTOR).unwrap();
    assert_eq!(h.column(), "");
}

#[test]
fn if_not_exists_is_recognized() {
    let (h, _) = head("CREATE VECTOR INDEX IF NOT EXISTS idx ON coll", &VECTOR).unwrap();
    assert!(h.if_not_exists);
    assert_eq!(h.name, "idx");
}

#[test]
fn attached_and_spaced_parens_agree() {
    let attached = head("CREATE SPATIAL INDEX ON coll(geom)", &SPATIAL)
        .unwrap()
        .0;
    let spaced = head("CREATE SPATIAL INDEX ON coll (geom)", &SPATIAL)
        .unwrap()
        .0;
    assert_eq!(attached, spaced);
    assert_eq!(attached.name, "_auto_spatial");
}

#[test]
fn fields_keyword_is_an_alias_for_the_paren_list() {
    let parens = head("CREATE SPATIAL INDEX ON coll(geom)", &SPATIAL)
        .unwrap()
        .0;
    let fields = head("CREATE SPATIAL INDEX ON coll FIELDS geom", &SPATIAL)
        .unwrap()
        .0;
    assert_eq!(parens, fields);
}

#[test]
fn multi_column_list_is_parsed_whole() {
    let spec = HeaderSpec {
        name: NameMode::Required,
        columns: ColumnMode::OneOrMore,
        syntax: "…",
    };
    let (h, _) = head("CREATE FULLTEXT INDEX idx ON coll (title, content)", &spec).unwrap();
    assert_eq!(h.columns, ["title", "content"]);
}

#[test]
fn identifiers_follow_the_sql_rule() {
    let spec = HeaderSpec {
        name: NameMode::Required,
        columns: ColumnMode::OneOrMore,
        syntax: "…",
    };
    let (bare, _) = head("CREATE SEARCH INDEX Idx ON Notes (Body, Title)", &spec).unwrap();
    assert_eq!(bare.name, "idx");
    assert_eq!(bare.collection, "notes");
    assert_eq!(bare.columns, ["body", "title"]);

    let (quoted, _) = head(
        "CREATE SEARCH INDEX \"Idx\" ON \"Notes\" (\"Body\", title)",
        &spec,
    )
    .unwrap();
    assert_eq!(quoted.name, "Idx");
    assert_eq!(quoted.collection, "Notes");
    assert_eq!(quoted.columns, ["Body", "title"]);

    let (fields, _) = head("CREATE SEARCH INDEX idx ON notes FIELDS Body", &spec).unwrap();
    assert_eq!(fields.columns, ["body"]);
}

#[test]
fn a_string_literal_is_not_an_identifier() {
    let err = head("CREATE SPATIAL INDEX ON coll ('geom')", &SPATIAL).unwrap_err();
    assert!(err.message.contains("string literal"), "{err:?}");
    assert!(head("CREATE SPATIAL INDEX ON 'coll' (geom)", &SPATIAL).is_err());
}

#[test]
fn a_quoted_on_is_a_name_not_the_keyword() {
    let (h, _) = head("CREATE VECTOR INDEX \"ON\" ON coll", &VECTOR).unwrap();
    assert_eq!(h.name, "ON");
    assert!(head("CREATE VECTOR INDEX ON coll", &VECTOR).is_err());
}

#[test]
fn missing_on_is_an_error() {
    assert!(head("CREATE VECTOR INDEX idx coll (emb)", &VECTOR).is_err());
}

#[test]
fn too_many_columns_is_an_error() {
    assert!(head("CREATE VECTOR INDEX idx ON coll (a, b)", &VECTOR).is_err());
}

#[test]
fn missing_required_column_is_an_error() {
    assert!(head("CREATE SPATIAL INDEX ON coll", &SPATIAL).is_err());
}

#[test]
fn unterminated_column_list_is_an_error() {
    assert!(head("CREATE SPATIAL INDEX ON coll (geom", &SPATIAL).is_err());
}
