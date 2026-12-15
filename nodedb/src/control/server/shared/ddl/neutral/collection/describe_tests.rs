// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{CollectionType, PrimaryEngine, VectorPrimaryConfig};

use super::*;

fn rows_summary(rows: &[Map<String, JsonValue>]) -> Vec<(String, String, String, bool)> {
    rows.iter()
        .map(|r| {
            let s = |k: &str| r.get(k).and_then(JsonValue::as_str).expect(k).to_string();
            let pk = r
                .get("primary_key")
                .and_then(JsonValue::as_bool)
                .expect("pk");
            (s("field"), s("type"), s("nullable"), pk)
        })
        .collect()
}

fn assert_describe(coll: &StoredCollection, expected: &[(&str, &str, &str, bool)]) {
    let expected: Vec<(String, String, String, bool)> = expected
        .iter()
        .map(|(f, t, n, pk)| (f.to_string(), t.to_string(), n.to_string(), *pk))
        .collect();
    assert_eq!(rows_summary(&describe_collection_rows(coll)), expected);
}

fn make_coll(
    name: &str,
    collection_type: CollectionType,
    declared_pk: &[&str],
    cols: &[(&str, &str)],
) -> StoredCollection {
    let mut c = StoredCollection::new(1, name, "owner");
    c.collection_type = collection_type;
    c.declared_primary_key = declared_pk.iter().map(|s| s.to_string()).collect();
    c.fields = cols
        .iter()
        .map(|(n, t)| (n.to_string(), t.to_string()))
        .collect();
    c
}

fn assert_case(
    name: &str,
    collection_type: CollectionType,
    declared_pk: &[&str],
    cols: &[(&str, &str)],
    expected: &[(&str, &str, &str, bool)],
) {
    assert_describe(
        &make_coll(name, collection_type, declared_pk, cols),
        expected,
    );
}

#[test]
fn kv_never_emits_phantom_id_and_flags_declared_key() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("key", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("value", ColumnType::String),
    ])
    .expect("valid kv schema");
    assert_case(
        "kvp",
        CollectionType::kv(schema),
        &["key"],
        &[("key", "TEXT PRIMARY KEY"), ("value", "TEXT")],
        &[
            ("key", "TEXT PRIMARY KEY", "false", true),
            ("value", "TEXT", "true", false),
            ("__storage", "kv", "false", false),
            ("__kv_key", "key (TEXT)", "false", false),
        ],
    );

    let id_pk_schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("value", ColumnType::String),
    ])
    .expect("valid kv id pk schema");
    assert_case(
        "kvi",
        CollectionType::kv(id_pk_schema),
        &["id"],
        &[("id", "TEXT PRIMARY KEY"), ("value", "TEXT")],
        &[
            ("id", "TEXT PRIMARY KEY", "false", true),
            ("value", "TEXT", "true", false),
            ("__storage", "kv", "false", false),
            ("__kv_key", "id (TEXT)", "false", false),
        ],
    );

    let non_pk_id_schema = StrictSchema::new(vec![
        ColumnDef::required("k", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("id", ColumnType::String),
        ColumnDef::nullable("value", ColumnType::String),
    ])
    .expect("valid kv schema with non-key id");
    assert_case(
        "kvid",
        CollectionType::kv(non_pk_id_schema),
        &["k"],
        &[("k", "TEXT PRIMARY KEY"), ("id", "TEXT"), ("value", "TEXT")],
        &[
            ("k", "TEXT PRIMARY KEY", "false", true),
            ("id", "TEXT", "true", false),
            ("value", "TEXT", "true", false),
            ("__storage", "kv", "false", false),
            ("__kv_key", "k (TEXT)", "false", false),
        ],
    );
}

#[test]
fn timeseries_never_emits_phantom_id_and_flags_no_primary_key() {
    assert_case(
        "ts",
        CollectionType::timeseries("timestamp", "1h"),
        &[],
        &[
            ("timestamp", "TIMESTAMP TIME_KEY"),
            ("host", "TEXT"),
            ("cpu", "FLOAT"),
        ],
        &[
            ("timestamp", "TIMESTAMP TIME_KEY", "true", false),
            ("host", "TEXT", "true", false),
            ("cpu", "FLOAT", "true", false),
            ("__storage", "timeseries", "false", false),
            ("__collection_type", "timeseries", "false", false),
        ],
    );

    assert_case(
        "ts_id",
        CollectionType::timeseries("timestamp", "1h"),
        &[],
        &[
            ("timestamp", "TIMESTAMP TIME_KEY NOT NULL"),
            ("id", "TEXT"),
            ("cpu", "FLOAT"),
        ],
        &[
            ("timestamp", "TIMESTAMP TIME_KEY NOT NULL", "false", false),
            ("id", "TEXT", "true", false),
            ("cpu", "FLOAT", "true", false),
            ("__storage", "timeseries", "false", false),
            ("__collection_type", "timeseries", "false", false),
        ],
    );
}

#[test]
fn document_strict_handles_alt_key_keyless_and_real_id() {
    let alt_schema = StrictSchema::new(vec![
        ColumnDef::required("code", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("alt pk schema");
    let alt = make_coll(
        "sk",
        CollectionType::strict(alt_schema),
        &["code"],
        &[("code", "TEXT PRIMARY KEY"), ("v", "INT")],
    );
    assert_describe(
        &alt,
        &[
            ("code", "TEXT PRIMARY KEY", "false", true),
            ("v", "INT", "true", false),
            ("__storage", "document_strict", "false", false),
        ],
    );

    let keyless_schema = StrictSchema::new(vec![
        ColumnDef::required("_rowid", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("a", ColumnType::Int64),
        ColumnDef::nullable("b", ColumnType::String),
    ])
    .expect("keyless strict schema");
    let keyless = make_coll(
        "sn",
        CollectionType::strict(keyless_schema),
        &[],
        &[("a", "INT"), ("b", "TEXT")],
    );
    assert_describe(
        &keyless,
        &[
            ("a", "INT", "true", false),
            ("b", "TEXT", "true", false),
            ("__storage", "document_strict", "false", false),
        ],
    );

    let non_key_id_schema = StrictSchema::new(vec![
        ColumnDef::required("code", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("id", ColumnType::String),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("non-key id strict schema");
    let non_key_id = make_coll(
        "sid",
        CollectionType::strict(non_key_id_schema),
        &["code"],
        &[("code", "TEXT PRIMARY KEY"), ("id", "TEXT"), ("v", "INT")],
    );
    assert_describe(
        &non_key_id,
        &[
            ("code", "TEXT PRIMARY KEY", "false", true),
            ("id", "TEXT", "true", false),
            ("v", "INT", "true", false),
            ("__storage", "document_strict", "false", false),
        ],
    );

    let id_pk_schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("id pk schema");
    let id_pk = make_coll(
        "si",
        CollectionType::strict(id_pk_schema),
        &["id"],
        &[("id", "BIGINT"), ("v", "INT")],
    );
    assert_describe(
        &id_pk,
        &[
            ("id", "BIGINT", "false", true),
            ("v", "INT", "true", false),
            ("__storage", "document_strict", "false", false),
        ],
    );
}

#[test]
fn columnar_and_spatial_follow_declared_or_implicit_keys() {
    assert_case(
        "ck",
        CollectionType::columnar(),
        &["code"],
        &[("code", "TEXT PRIMARY KEY"), ("v", "INT")],
        &[
            ("code", "TEXT PRIMARY KEY", "false", true),
            ("v", "INT", "true", false),
            ("__storage", "columnar", "false", false),
        ],
    );
    assert_case(
        "cid",
        CollectionType::columnar(),
        &["code"],
        &[("code", "TEXT PRIMARY KEY"), ("id", "TEXT"), ("v", "INT")],
        &[
            ("code", "TEXT PRIMARY KEY", "false", true),
            ("id", "TEXT", "true", false),
            ("v", "INT", "true", false),
            ("__storage", "columnar", "false", false),
        ],
    );
    assert_case(
        "kc",
        CollectionType::columnar(),
        &[],
        &[("a", "INT"), ("b", "TEXT")],
        &[
            ("id", "TEXT", "false", true),
            ("a", "INT", "true", false),
            ("b", "TEXT", "true", false),
            ("__storage", "columnar", "false", false),
        ],
    );
    assert_case(
        "kid",
        CollectionType::columnar(),
        &[],
        &[("id", "INT"), ("v", "INT")],
        &[
            ("id", "INT", "false", true),
            ("v", "INT", "true", false),
            ("__storage", "columnar", "false", false),
        ],
    );
    assert_case(
        "kempty",
        CollectionType::columnar(),
        &[],
        &[],
        &[
            ("id", "TEXT", "false", true),
            ("__storage", "columnar", "false", false),
        ],
    );
    assert_case(
        "comp",
        CollectionType::columnar(),
        &["region", "code"],
        &[
            ("region", "TEXT PRIMARY KEY"),
            ("code", "INT PRIMARY KEY"),
            ("id", "TEXT"),
            ("x", "INT"),
        ],
        &[
            ("region", "TEXT PRIMARY KEY", "false", true),
            ("code", "INT PRIMARY KEY", "false", true),
            ("id", "TEXT", "true", false),
            ("x", "INT", "true", false),
            ("__storage", "columnar", "false", false),
        ],
    );
    assert_case(
        "sp",
        CollectionType::spatial("geom"),
        &["code"],
        &[
            ("code", "TEXT PRIMARY KEY"),
            ("geom", "GEOMETRY SPATIAL_INDEX"),
            ("name", "VARCHAR"),
        ],
        &[
            ("code", "TEXT PRIMARY KEY", "false", true),
            ("geom", "GEOMETRY SPATIAL_INDEX", "true", false),
            ("name", "VARCHAR", "true", false),
            ("__storage", "spatial", "false", false),
        ],
    );
    assert_case(
        "spid",
        CollectionType::spatial("geom"),
        &["code"],
        &[
            ("code", "TEXT PRIMARY KEY"),
            ("id", "TEXT"),
            ("geom", "GEOMETRY SPATIAL_INDEX"),
        ],
        &[
            ("code", "TEXT PRIMARY KEY", "false", true),
            ("id", "TEXT", "true", false),
            ("geom", "GEOMETRY SPATIAL_INDEX", "true", false),
            ("__storage", "spatial", "false", false),
        ],
    );
    assert_case(
        "ks",
        CollectionType::spatial("geom"),
        &[],
        &[("geom", "GEOMETRY SPATIAL_INDEX"), ("name", "VARCHAR")],
        &[
            ("id", "TEXT", "false", true),
            ("geom", "GEOMETRY SPATIAL_INDEX", "true", false),
            ("name", "VARCHAR", "true", false),
            ("__storage", "spatial", "false", false),
        ],
    );
}

#[test]
fn schemaless_and_vector_primary_handle_implicit_and_declared_keys() {
    let bare = make_coll("bare", CollectionType::document(), &[], &[]);
    assert_describe(
        &bare,
        &[
            ("id", "TEXT", "false", true),
            ("document", "JSON", "true", false),
            ("__storage", "document_schemaless", "false", false),
        ],
    );

    let advisory_no_id = make_coll(
        "adv",
        CollectionType::document(),
        &[],
        &[("a", "INT"), ("b", "TEXT")],
    );
    assert_describe(
        &advisory_no_id,
        &[
            ("id", "TEXT", "false", true),
            ("a", "INT", "true", false),
            ("b", "TEXT", "true", false),
            ("__storage", "document_schemaless", "false", false),
        ],
    );

    let alt_pk = make_coll(
        "sl_sku",
        CollectionType::document(),
        &["sku"],
        &[
            ("sku", "TEXT PRIMARY KEY"),
            ("id", "TEXT"),
            ("name", "TEXT"),
        ],
    );
    assert_describe(
        &alt_pk,
        &[
            ("sku", "TEXT PRIMARY KEY", "false", true),
            ("id", "TEXT", "true", false),
            ("name", "TEXT", "true", false),
            ("__storage", "document_schemaless", "false", false),
        ],
    );

    let mut vec_alt = make_coll(
        "vp",
        CollectionType::document(),
        &["sku"],
        &[("sku", "TEXT PRIMARY KEY"), ("vec", "VECTOR(3)")],
    );
    vec_alt.primary = PrimaryEngine::Vector;
    vec_alt.vector_primary = Some(VectorPrimaryConfig {
        vector_field: "vec".to_string(),
        dim: 3,
        ..Default::default()
    });
    assert_describe(
        &vec_alt,
        &[
            ("sku", "TEXT PRIMARY KEY", "false", true),
            ("vec", "VECTOR(3)", "true", false),
            ("__storage", "vector", "false", false),
        ],
    );
}

#[test]
fn quoted_or_parenthesized_keywords_keep_columns_nullable() {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("a", ColumnType::String),
        ColumnDef::nullable("b", ColumnType::String),
        ColumnDef::nullable("c", ColumnType::String),
        ColumnDef::nullable("g", ColumnType::Int64),
        ColumnDef::required("g_nn", ColumnType::Int64),
    ])
    .expect("valid schema");
    let coll = make_coll(
        "quoted_kw",
        CollectionType::strict(schema),
        &["id"],
        &[
            ("id", "TEXT PRIMARY KEY"),
            ("a", "TEXT DEFAULT 'not null'"),
            ("b", "TEXT DEFAULT 'primary key'"),
            ("c", "TEXT DEFAULT 'it''s not null'"),
            (
                "g",
                "INT GENERATED ALWAYS AS (CASE WHEN a IS NOT NULL THEN 1 ELSE 0 END) STORED",
            ),
            (
                "g_nn",
                "INT NOT NULL GENERATED ALWAYS AS (CASE WHEN a IS NOT NULL THEN 1 ELSE 0 END) STORED",
            ),
        ],
    );
    assert_describe(
        &coll,
        &[
            ("id", "TEXT PRIMARY KEY", "false", true),
            ("a", "TEXT DEFAULT 'not null'", "true", false),
            ("b", "TEXT DEFAULT 'primary key'", "true", false),
            ("c", "TEXT DEFAULT 'it''s not null'", "true", false),
            (
                "g",
                "INT GENERATED ALWAYS AS (CASE WHEN a IS NOT NULL THEN 1 ELSE 0 END) STORED",
                "true",
                false,
            ),
            (
                "g_nn",
                "INT NOT NULL GENERATED ALWAYS AS (CASE WHEN a IS NOT NULL THEN 1 ELSE 0 END) STORED",
                "false",
                false,
            ),
            ("__storage", "document_strict", "false", false),
        ],
    );
}
