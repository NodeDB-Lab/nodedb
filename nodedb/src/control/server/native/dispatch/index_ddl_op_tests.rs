use super::*;

#[test]
fn a_sorted_index_opcode_renders_its_statement() {
    let fields = TextFields {
        index_name: Some("lb".into()),
        sort_columns: Some(vec![("score".into(), "desc".into())]),
        key_column: Some("player".into()),
        window_type: Some("daily".into()),
        window_timestamp_column: Some("ts".into()),
        ..TextFields::default()
    };
    assert_eq!(
        create_sorted_index(&fields, "scores").expect("renders"),
        "CREATE SORTED INDEX lb ON scores (score DESC) KEY player WINDOW DAILY ON ts"
    );
}

#[test]
fn a_kv_index_opcode_renders_an_idempotent_create() {
    let fields = TextFields {
        field: Some("$.region".into()),
        ..TextFields::default()
    };
    assert_eq!(
        kv_register_index(&fields, "sessions").expect("renders"),
        "CREATE INDEX IF NOT EXISTS ON sessions (region)"
    );
    let skip_backfill = TextFields {
        field: Some("region".into()),
        backfill: Some(false),
        ..TextFields::default()
    };
    assert!(kv_register_index(&skip_backfill, "sessions").is_err());
}

#[test]
fn a_register_opcode_creates_the_collection_then_each_index() {
    let fields = TextFields {
        index_paths: Some(vec!["$.region".into(), "status".into()]),
        ..TextFields::default()
    };
    assert_eq!(
        document_register(&fields, "orders").expect("renders"),
        vec![
            "CREATE COLLECTION IF NOT EXISTS orders WITH (engine='document_schemaless')"
                .to_string(),
            "CREATE INDEX IF NOT EXISTS ON orders (region)".to_string(),
            "CREATE INDEX IF NOT EXISTS ON orders (status)".to_string(),
        ]
    );
    let nested = TextFields {
        index_paths: Some(vec!["$.a.b".into()]),
        ..TextFields::default()
    };
    assert!(document_register(&nested, "orders").is_err());
}

#[test]
fn a_field_that_would_change_the_statement_is_refused() {
    let fields = TextFields {
        index_name: Some("lb; DROP".into()),
        sort_columns: Some(vec![("score".into(), "DESC".into())]),
        key_column: Some("player".into()),
        ..TextFields::default()
    };
    assert!(create_sorted_index(&fields, "scores").is_err());
    assert!(plain_token("cosine) KEY x").is_err());
}

/// A rendered name resolves back to the name it renders: a bare name
/// lowercases, and a case-kept or reserved name renders double-quoted.
#[test]
fn a_rendered_name_resolves_to_itself() {
    assert_eq!(ident("Emb").expect("bare"), "emb");
    assert_eq!(ident("\"Emb\"").expect("quoted"), "\"Emb\"");
    assert_eq!(resolve_name("\"Emb\"").expect("quoted"), "Emb");
    assert_eq!(spell("search"), "\"search\"");
    assert_eq!(spell("body"), "body");
}
