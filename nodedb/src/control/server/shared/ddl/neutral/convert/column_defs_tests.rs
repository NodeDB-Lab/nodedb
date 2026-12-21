use super::*;
use nodedb_types::columnar::ColumnType;

/// A CONVERT column definition resolves a multi-word type spelling whole,
/// so the declared zone survives.
#[test]
fn convert_column_defs_resolve_a_multi_word_type_spelling() {
    let sql = "CONVERT COLLECTION events TO document_strict \
               (id TEXT PRIMARY KEY, at TIMESTAMP WITH TIME ZONE)";
    let (_, _, cols) = parse_convert_sql(sql).expect("multi-word column type must parse");
    let cols = cols.expect("explicit column defs must be present");
    assert_eq!(cols[1].name, "at");
    assert_eq!(cols[1].column_type, ColumnType::Timestamptz);
}

/// A CONVERT column definition naming no known type stops the statement.
#[test]
fn convert_column_defs_refuse_an_unknown_type() {
    let sql = "CONVERT COLLECTION events TO document_strict (id TEXT, payload WIDGET)";
    let error = parse_convert_sql(sql).expect_err("an unknown column type must refuse");
    assert_eq!(error.sqlstate, "42601");
}

/// A parameter list keeps its own comma, so the space after it changes
/// nothing about how the column list splits.
#[test]
fn convert_column_defs_split_around_a_parameter_list_comma() {
    for sql in [
        "CONVERT COLLECTION sales TO document_strict (id TEXT, amount DECIMAL(10, 2))",
        "CONVERT COLLECTION sales TO document_strict (id TEXT, amount DECIMAL(10,2))",
    ] {
        let (_, _, cols) = parse_convert_sql(sql).expect("a parameter list must parse");
        let cols = cols.expect("explicit column defs must be present");
        assert_eq!(
            cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["id", "amount"],
            "column list must split on the top-level comma only: {sql}"
        );
        assert_eq!(
            cols[1].column_type,
            ColumnType::Decimal(Some(
                nodedb_types::columnar::DecimalTypmod::new(10, 2).expect("valid typmod")
            ))
        );
    }
}

/// A `DEFAULT` clause reaches the created column instead of being dropped.
#[test]
fn convert_column_defs_carry_a_default_clause() {
    let sql = "CONVERT COLLECTION orders TO document_strict \
               (id TEXT PRIMARY KEY, status TEXT NOT NULL DEFAULT 'pending')";
    let (_, _, cols) = parse_convert_sql(sql).expect("a DEFAULT clause must parse");
    let cols = cols.expect("explicit column defs must be present");
    assert_eq!(cols[1].name, "status");
    assert_eq!(cols[1].column_type, ColumnType::String);
    assert!(
        !cols[1].nullable,
        "NOT NULL must survive the DEFAULT clause"
    );
    assert_eq!(cols[1].default.as_deref(), Some("'pending'"));
}

/// `NOT NULL` written after the `DEFAULT` clause still reaches the column.
#[test]
fn convert_column_defs_read_a_modifier_after_the_default_clause() {
    let sql = "CONVERT COLLECTION orders TO document_strict \
               (id TEXT, status TEXT DEFAULT 'pending' NOT NULL)";
    let (_, _, cols) = parse_convert_sql(sql).expect("a trailing modifier must parse");
    let cols = cols.expect("explicit column defs must be present");
    assert_eq!(cols[1].column_type, ColumnType::String);
    assert!(!cols[1].nullable, "NOT NULL after DEFAULT must land");
    assert_eq!(cols[1].default.as_deref(), Some("'pending'"));
}

/// A `DEFAULT` naming a function the server cannot evaluate stops CONVERT
/// with the SQLSTATE `CREATE COLLECTION` raises for the same clause.
#[test]
fn convert_column_defs_refuse_an_unevaluable_default() {
    let sql = "CONVERT COLLECTION orders TO document_strict \
               (id TEXT, status TEXT DEFAULT no_such_function())";
    let error = parse_convert_sql(sql).expect_err("an unevaluable DEFAULT must refuse");
    assert_eq!(error.sqlstate, "42883");
}

/// A `DEFAULT` with no expression is a syntax error, not a dropped clause.
#[test]
fn convert_column_defs_refuse_an_empty_default() {
    let sql = "CONVERT COLLECTION orders TO document_strict (id TEXT, status TEXT DEFAULT)";
    let error = parse_convert_sql(sql).expect_err("an empty DEFAULT must refuse");
    assert_eq!(error.sqlstate, "42601");
}

#[test]
fn parse_convert_to_document_schemaless() {
    let (coll, target, cols) =
        parse_convert_sql("CONVERT COLLECTION users TO document_schemaless").unwrap();
    assert_eq!(coll, "users");
    assert_eq!(target, "document_schemaless");
    assert!(cols.is_none());
}

#[test]
fn parse_convert_deprecated_document_rejected() {
    assert!(parse_convert_sql("CONVERT COLLECTION users TO document").is_err());
}

#[test]
fn parse_convert_to_document_strict() {
    let sql = "CONVERT COLLECTION users TO document_strict (name VARCHAR, age INT, active BOOLEAN)";
    let (coll, target, cols) = parse_convert_sql(sql).unwrap();
    assert_eq!(coll, "users");
    assert_eq!(target, "document_strict");

    let cols = cols.unwrap();
    assert_eq!(cols.len(), 3);
    assert_eq!(cols[0].name, "name");
    assert!(matches!(cols[0].column_type, ColumnType::String));
    assert_eq!(cols[1].name, "age");
    assert!(matches!(cols[1].column_type, ColumnType::Int64));
    assert_eq!(cols[2].name, "active");
    assert!(matches!(cols[2].column_type, ColumnType::Bool));
}

#[test]
fn parse_convert_deprecated_strict_rejected() {
    let sql = "CONVERT COLLECTION users TO strict (name VARCHAR)";
    assert!(parse_convert_sql(sql).is_err());
}

#[test]
fn parse_convert_to_kv() {
    let sql = "CONVERT COLLECTION cache TO kv (key VARCHAR, value BLOB)";
    let (coll, target, cols) = parse_convert_sql(sql).unwrap();
    assert_eq!(coll, "cache");
    assert_eq!(target, "kv");
    assert!(cols.is_some());
}

#[test]
fn parse_convert_not_null_constraint() {
    let sql = "CONVERT COLLECTION users TO document_strict (id INT NOT NULL, name VARCHAR)";
    let (_, _, cols) = parse_convert_sql(sql).unwrap();
    let cols = cols.unwrap();
    assert!(!cols[0].nullable);
    assert!(cols[1].nullable);
}

#[test]
fn parse_convert_missing_to_errors() {
    assert!(parse_convert_sql("CONVERT COLLECTION users").is_err());
}

#[test]
fn parse_convert_unknown_type_errors() {
    assert!(parse_convert_sql("CONVERT COLLECTION users TO graph").is_err());
}

#[test]
fn convert_column_defs_ignore_modifier_words_inside_quoted_defaults() {
    let sql = "CONVERT COLLECTION orders TO document_strict \
               (id TEXT PRIMARY KEY, \
                a TEXT DEFAULT 'not null', \
                b TEXT DEFAULT 'primary key', \
                c TEXT DEFAULT 'it''s not null')";
    let (_, _, cols) = parse_convert_sql(sql).expect("quoted modifier defaults must parse");
    let cols = cols.expect("explicit column defs must be present");
    assert!(cols[1].nullable);
    assert!(!cols[1].primary_key);
    assert_eq!(cols[1].default.as_deref(), Some("'not null'"));

    assert!(cols[2].nullable);
    assert!(!cols[2].primary_key);
    assert_eq!(cols[2].default.as_deref(), Some("'primary key'"));

    assert!(cols[3].nullable);
    assert!(!cols[3].primary_key);
    assert_eq!(cols[3].default.as_deref(), Some("'it''s not null'"));
}
