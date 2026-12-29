// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::CollectionType;

use super::{SqlDataType, convert_collection_type, convert_column_type, parse_type_str};
use crate::control::security::catalog::StoredCollection;

/// A field with no declared type carries no plan-time type.
#[test]
fn an_untyped_field_has_no_plan_time_type() {
    assert_eq!(parse_type_str("any"), SqlDataType::Unknown);
    assert_eq!(parse_type_str("ANY DEFAULT 1"), SqlDataType::Unknown);
}

/// The planner reads a cell as an instant for exactly the declared types
/// `ColumnType::is_instant` names, which is the same predicate the Data
/// Plane scales emission by. Pinning the equivalence here is what a
/// comment could not do: a spelling added to one side and not the other
/// fails this test instead of shipping a millisecond value labelled as
/// microseconds.
#[test]
fn parse_type_str_reads_exactly_the_instant_declared_types_as_timestamps() {
    use nodedb_types::columnar::ColumnType;
    for declared in [
        "TIMESTAMP",
        "TIMESTAMPTZ",
        "timestamp",
        "TIMESTAMP TIME_KEY",
        "TIMESTAMPTZ NOT NULL",
        "SYSTEM_TIMESTAMP",
        "BIGINT TIME_KEY",
        "INT",
        "TEXT",
        "GEOMETRY",
        "DECIMAL(10, 2)",
        "VECTOR(768)",
        "SOMETHING_ELSE",
        "",
    ] {
        let is_instant = ColumnType::from_declared_type(declared).is_some_and(|ty| ty.is_instant());
        assert_eq!(
            is_instant,
            parse_type_str(declared) == SqlDataType::Timestamp,
            "{declared}: the instant predicate and the planner type must agree"
        );
    }
}

/// `SMALLINT`/`INT2` are valid PostgreSQL wire-width integer keywords
/// that must resolve to the same `SqlDataType::Int64` arm as
/// `INT`/`INTEGER`/`INT4`/`INT8`/`BIGINT` — previously they were unlisted
/// and fell through to the `_ => SqlDataType::String` default, which is
/// what produced the wire OID 25 (text) bug for `SMALLINT` columns.
#[test]
fn parse_type_str_smallint_and_int2_map_to_int64() {
    assert_eq!(parse_type_str("SMALLINT"), SqlDataType::Int64);
    assert_eq!(parse_type_str("INT2"), SqlDataType::Int64);
    // Case-insensitivity, matching every other arm in this function.
    assert_eq!(parse_type_str("smallint"), SqlDataType::Int64);
    assert_eq!(parse_type_str("int2"), SqlDataType::Int64);
}

/// A declared `DECIMAL(p,s)` field carries its typmod to the planner, so
/// the schemaless and key-value write paths fit values to it.
#[test]
fn parse_type_str_keeps_the_decimal_typmod() {
    let typmod = nodedb_types::columnar::DecimalTypmod::new(5, 2).expect("valid typmod");
    assert_eq!(
        parse_type_str("DECIMAL(5, 2) NOT NULL"),
        SqlDataType::Decimal(Some(typmod))
    );
    assert_eq!(
        parse_type_str("NUMERIC(5,2)"),
        SqlDataType::Decimal(Some(typmod))
    );
    assert_eq!(parse_type_str("DECIMAL"), SqlDataType::Decimal(None));
}

/// Every float spelling `FloatWidth::from_declared_type` recognizes must
/// also resolve to `SqlDataType::Float64` here — `FLOAT4`/`FLOAT8` were
/// rejected by DDL entirely, and a spelling this function does not list
/// falls through to `_ => SqlDataType::String` and advertises OID 25.
#[test]
fn parse_type_str_maps_every_float_spelling_to_float64() {
    for declared in [
        "FLOAT",
        "FLOAT4",
        "FLOAT8",
        "FLOAT32",
        "FLOAT64",
        "DOUBLE",
        "DOUBLE PRECISION",
        "REAL",
    ] {
        assert_eq!(
            parse_type_str(declared),
            SqlDataType::Float64,
            "{declared} must resolve to Float64"
        );
        assert!(
            nodedb_types::columnar::FloatWidth::from_declared_type(declared).is_some(),
            "{declared} must also resolve to a declared FloatWidth"
        );
    }
}

/// A strict column advertises the numeric width its schema column
/// declares, the width the Data Plane enforces on write. The catalog
/// `fields` text plays no part.
#[test]
fn strict_columns_take_their_width_from_the_schema() {
    use nodedb_types::columnar::{
        ColumnDef, ColumnType, DocumentMode, FloatWidth, IntWidth, StrictSchema,
    };

    let schema = StrictSchema::new(vec![
        ColumnDef::nullable("r", ColumnType::Float64).with_declared_width("REAL"),
        ColumnDef::nullable("d", ColumnType::Float64).with_declared_width("DOUBLE"),
        ColumnDef::nullable("f", ColumnType::Float64).with_declared_width("FLOAT"),
        ColumnDef::nullable("s", ColumnType::Int64).with_declared_width("SMALLINT"),
    ])
    .expect("nullable numeric columns are a valid strict schema");

    let mut stored = StoredCollection::new(1, "coll", "owner");
    stored.collection_type = CollectionType::Document(DocumentMode::Strict(schema));

    let (_, columns, _) = convert_collection_type(&stored);
    let width_of = |name: &str| {
        let column = columns
            .iter()
            .find(|c| c.name == name)
            .unwrap_or_else(|| panic!("column {name} must be present"));
        (column.int_width, column.float_width)
    };
    assert_eq!(width_of("r"), (None, Some(FloatWidth::F32)));
    assert_eq!(width_of("d"), (None, Some(FloatWidth::F64)));
    // Bare FLOAT is double precision, not single.
    assert_eq!(width_of("f"), (None, Some(FloatWidth::F64)));
    assert_eq!(width_of("s"), (Some(IntWidth::I16), None));
}

/// A columnar (or spatial, which shares the same non-timeseries
/// synthetic-PK path) collection whose DDL declares an explicit
/// `id` field must not surface two `id` columns to the planner —
/// the synthetic primary-key column and the user-declared field
/// must collapse into a single entry.
fn assert_single_id_column(collection_type: CollectionType) {
    let mut stored = StoredCollection::new(1, "coll", "owner");
    stored.collection_type = collection_type;
    stored.fields = vec![
        ("id".to_string(), "STRING".to_string()),
        ("ID".to_string(), "STRING".to_string()),
        ("name".to_string(), "STRING".to_string()),
    ];

    let (_, columns, _) = convert_collection_type(&stored);
    let id_count = columns
        .iter()
        .filter(|c| c.name.eq_ignore_ascii_case("id"))
        .count();
    assert_eq!(
        id_count,
        1,
        "expected exactly one `id` column, got: {:?}",
        columns.iter().map(|c| &c.name).collect::<Vec<_>>()
    );
}

#[test]
fn columnar_declared_id_field_does_not_duplicate_synthetic_pk() {
    assert_single_id_column(CollectionType::columnar());
}

#[test]
fn spatial_declared_id_field_does_not_duplicate_synthetic_pk() {
    assert_single_id_column(CollectionType::spatial("geom"));
}

/// A columnar collection that declares an explicitly typed `id` primary
/// key (`id INT PRIMARY KEY`) must surface that column with the declared
/// type — not the String surrogate default. Collapsing it to String makes
/// every integer insert fail a type check.
#[test]
fn declared_typed_id_pk_keeps_its_declared_type() {
    let mut stored = StoredCollection::new(1, "coll", "owner");
    stored.collection_type = CollectionType::columnar();
    stored.fields = vec![
        ("id".to_string(), "INT".to_string()),
        ("v".to_string(), "INT".to_string()),
    ];

    let (_, columns, pk) = convert_collection_type(&stored);
    let id_col = columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case("id"))
        .expect("id column present");
    assert!(id_col.is_primary_key, "declared id must remain the pk");
    assert_eq!(
        id_col.data_type,
        SqlDataType::Int64,
        "declared `id INT` pk must keep its INT type, not the String surrogate"
    );
    assert!(
        id_col.default.is_none(),
        "a client-supplied typed id pk must not carry the UUID_V7 surrogate default"
    );
    assert_eq!(pk.as_deref(), Some("id"));
}

/// A columnar collection keyed by a declared `sku` stores no `id`
/// column, so the catalog lists none. The fields keep DDL order.
#[test]
fn declared_non_id_key_lists_no_synthetic_id() {
    let mut stored = StoredCollection::new(1, "coll", "owner");
    stored.collection_type = CollectionType::columnar();
    stored.declared_primary_key = vec!["sku".to_string()];
    stored.fields = vec![
        ("qty".to_string(), "INT".to_string()),
        ("sku".to_string(), "TEXT PRIMARY KEY".to_string()),
    ];

    let (_, columns, _) = convert_collection_type(&stored);
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["qty", "sku"]);
    assert!(!columns[0].is_primary_key);
    assert!(columns[1].is_primary_key);
}

#[test]
fn declared_composite_key_marks_every_key_column() {
    let mut stored = StoredCollection::new(1, "coll", "owner");
    stored.collection_type = CollectionType::columnar();
    stored.declared_primary_key = vec!["region".to_string(), "id".to_string()];
    stored.fields = vec![
        ("region".to_string(), "TEXT PRIMARY KEY".to_string()),
        ("id".to_string(), "INT PRIMARY KEY".to_string()),
        ("x".to_string(), "INT".to_string()),
    ];

    let (_, columns, pk) = convert_collection_type(&stored);
    assert_eq!(pk, None);
    let keys: Vec<(&str, bool)> = columns
        .iter()
        .map(|c| (c.name.as_str(), c.is_primary_key))
        .collect();
    assert_eq!(keys, [("region", true), ("id", true), ("x", false)]);
}

#[test]
fn columnar_and_spatial_non_id_key_resolves_declared_primary_key_name() {
    for collection_type in [CollectionType::columnar(), CollectionType::spatial("geom")] {
        let mut stored = StoredCollection::new(1, "coll", "owner");
        stored.collection_type = collection_type;
        stored.declared_primary_key = vec!["code".to_string()];
        stored.fields = vec![
            ("code".to_string(), "TEXT PRIMARY KEY".to_string()),
            ("id".to_string(), "TEXT".to_string()),
            ("geom".to_string(), "GEOMETRY SPATIAL_INDEX".to_string()),
        ];

        let (_, columns, pk) = convert_collection_type(&stored);
        assert_eq!(pk.as_deref(), Some("code"));
        let id_col = columns.iter().find(|c| c.name == "id").expect("id present");
        assert!(!id_col.is_primary_key, "non-key id must not be flagged pk");
        assert!(id_col.nullable, "non-key id must stay nullable");
        let code_col = columns
            .iter()
            .find(|c| c.name == "code")
            .expect("code present");
        assert!(code_col.is_primary_key);
        assert!(!code_col.nullable);
    }
}

#[test]
fn timeseries_with_id_column_has_no_primary_key() {
    let mut stored = StoredCollection::new(1, "ts", "owner");
    stored.collection_type = CollectionType::timeseries("timestamp", "1h");
    stored.fields = vec![
        ("timestamp".to_string(), "TIMESTAMP TIME_KEY".to_string()),
        ("id".to_string(), "TEXT".to_string()),
        ("cpu".to_string(), "FLOAT".to_string()),
    ];

    let (_, columns, pk) = convert_collection_type(&stored);
    assert_eq!(pk, None);
    assert!(columns.iter().all(|c| !c.is_primary_key));
}

/// A declared `id` keeps its declared place. A collection with no
/// declared key gets its synthesized `id` first.
#[test]
fn columnar_columns_follow_storage_order() {
    let mut stored = StoredCollection::new(1, "coll", "owner");
    stored.collection_type = CollectionType::columnar();
    stored.fields = vec![
        ("v".to_string(), "INT".to_string()),
        ("id".to_string(), "TEXT".to_string()),
    ];
    let (_, columns, _) = convert_collection_type(&stored);
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["v", "id"]);

    stored.fields = vec![("v".to_string(), "INT".to_string())];
    let (_, columns, _) = convert_collection_type(&stored);
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "v"]);
}

/// A strict or KV structured column is `Json`, so it advertises `json`
/// and reads back as JSON text. A `BYTEA` column stays `Bytes`.
#[test]
fn structured_schema_columns_are_json() {
    use nodedb_types::columnar::ColumnType;
    for structured in [
        ColumnType::Json,
        ColumnType::Array,
        ColumnType::Set,
        ColumnType::Range,
        ColumnType::Record,
    ] {
        assert_eq!(
            convert_column_type(&structured),
            SqlDataType::Json,
            "{structured}"
        );
    }
    assert_eq!(convert_column_type(&ColumnType::Bytes), SqlDataType::Bytes);
}

#[test]
fn schemaless_declared_serial_or_int_pk_keeps_its_declared_type() {
    use nodedb_types::columnar::{DocumentMode, IntWidth};

    let mut stored = StoredCollection::new(1, "p2", "owner");
    stored.collection_type = CollectionType::Document(DocumentMode::Schemaless);
    stored.declared_primary_key = vec!["id".to_string()];
    stored.fields = vec![
        (
            "id".to_string(),
            "INT NOT NULL DEFAULT nextval('p2_id_seq') PRIMARY KEY".to_string(),
        ),
        ("age".to_string(), "INTEGER".to_string()),
    ];

    let (_, columns, pk) = convert_collection_type(&stored);
    assert_eq!(pk.as_deref(), Some("id"));
    let id_col = columns
        .iter()
        .find(|c| c.name == "id")
        .expect("id column present");
    assert!(id_col.is_primary_key);
    assert_eq!(id_col.data_type, SqlDataType::Int64);
    assert_eq!(id_col.int_width, Some(IntWidth::I32));
    assert_eq!(id_col.default.as_deref(), Some("nextval('p2_id_seq')"));

    // An undeclared schemaless id continues to default to String.
    let mut undeclared = StoredCollection::new(1, "docs", "owner");
    undeclared.collection_type = CollectionType::Document(DocumentMode::Schemaless);
    let (_, docs_cols, _) = convert_collection_type(&undeclared);
    assert_eq!(docs_cols[0].data_type, SqlDataType::String);
    assert_eq!(docs_cols[0].int_width, None);
}

/// A declared `DURATION` column on schemaless and columnar collections maps to
/// `SqlDataType::Duration`, matching strict and KV collections.
#[test]
fn parse_type_str_maps_duration_to_sql_duration() {
    assert_eq!(parse_type_str("DURATION"), SqlDataType::Duration);
    assert_eq!(parse_type_str("duration NOT NULL"), SqlDataType::Duration);
    assert_eq!(parse_type_str("INTERVAL"), SqlDataType::Duration);
}
