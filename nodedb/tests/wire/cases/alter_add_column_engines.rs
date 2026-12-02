// SPDX-License-Identifier: BUSL-1.1

//! `ALTER ... ADD COLUMN` on every collection type.
//!
//! - Schemaless document: the column is recorded as CREATE records it. A
//!   later write is coerced to its declared type, gets its DEFAULT, and
//!   computes its generated value. DESCRIBE lists it.
//! - Key-value: the column joins the typed value schema. An entry written
//!   before it reads NULL.
//! - Strict document: the DEFAULT is evaluated once, so `now()` reads the
//!   ALTER's instant in every older row. A DEFAULT that mints a value per
//!   row is refused with `0A000`.
//!
//! Columnar, timeseries and spatial coverage lives in
//! `alter_add_column_columnar_family.rs`. Strict document coverage lives in
//! `sql_transactions.rs`, `schema_visibility_barrier.rs`, and
//! `online_alter_add_column.rs`.

use crate::harness::TestServer;

/// PostgreSQL type OID of `real`.
const FLOAT4_OID: u32 = 700;

/// The `type` DESCRIBE reports for `field` of `collection`.
async fn described_type(server: &TestServer, collection: &str, field: &str) -> Option<String> {
    let rows = server
        .query_named_rows(&format!("DESCRIBE {collection}"))
        .await
        .unwrap_or_else(|e| panic!("DESCRIBE {collection}: {e}"));
    rows.into_iter()
        .find(|row| row.get("field").map(String::as_str) == Some(field))
        .and_then(|row| row.get("type").cloned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_add_column_coerces_a_later_insert_to_its_declared_type() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ac_sl_coerce (id TEXT PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION ac_sl_coerce ADD COLUMN r REAL")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_sl_coerce (id, name, r) VALUES ('a1', 'n', 1.5)")
        .await
        .unwrap();

    let stmt = server
        .client
        .prepare_typed(
            "SELECT r FROM ac_sl_coerce WHERE id = $1",
            &[tokio_postgres::types::Type::TEXT],
        )
        .await
        .expect("prepare");
    let rows = server.client.query(&stmt, &[&"a1"]).await.expect("select");
    assert_eq!(rows.len(), 1, "expected the inserted row");
    let column = rows[0]
        .columns()
        .iter()
        .find(|c| c.name() == "r")
        .expect("column 'r' must appear in RowDescription");
    assert_eq!(
        column.type_().oid(),
        FLOAT4_OID,
        "the added REAL column must advertise real"
    );
    // A value stored as the decimal's text reads back NULL and fails here.
    assert_eq!(rows[0].get::<_, f32>("r"), 1.5);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_add_column_default_fills_a_later_insert() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ac_sl_default (id TEXT PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_sl_default (id, name) VALUES ('old', 'o')")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION ac_sl_default ADD COLUMN note TEXT DEFAULT 'n/a'")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_sl_default (id, name) VALUES ('new', 'n')")
        .await
        .unwrap();

    let new_note = server
        .query_text("SELECT note FROM ac_sl_default WHERE id = 'new'")
        .await
        .unwrap();
    assert_eq!(new_note, vec!["n/a".to_string()], "the DEFAULT must fill");
    // A document written before the column existed holds no value for it.
    let old_note = server
        .query_text("SELECT note FROM ac_sl_default WHERE id = 'old'")
        .await
        .unwrap();
    assert_eq!(
        old_note,
        vec![String::new()],
        "an older document reads NULL"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_add_generated_column_computes_on_a_later_insert() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ac_sl_gen (id TEXT PRIMARY KEY, price INT)")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION ac_sl_gen ADD COLUMN doubled INT GENERATED ALWAYS AS (price * 2)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_sl_gen (id, price) VALUES ('a1', 21)")
        .await
        .unwrap();

    let doubled = server
        .query_text("SELECT doubled FROM ac_sl_gen WHERE id = 'a1'")
        .await
        .unwrap();
    assert_eq!(doubled, vec!["42".to_string()], "the generated value");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_added_column_shows_in_describe() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ac_sl_desc (id TEXT PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    assert_eq!(described_type(&server, "ac_sl_desc", "score").await, None);
    server
        .exec("ALTER COLLECTION ac_sl_desc ADD COLUMN score INT")
        .await
        .unwrap();

    let declared = described_type(&server, "ac_sl_desc", "score")
        .await
        .expect("the added column must appear in DESCRIBE");
    assert!(
        declared.to_ascii_uppercase().contains("INT"),
        "DESCRIBE must report the declared type: {declared}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_add_existing_column_is_refused() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ac_sl_dup (id TEXT PRIMARY KEY, name TEXT)")
        .await
        .unwrap();
    server
        .expect_error("ALTER COLLECTION ac_sl_dup ADD COLUMN name TEXT", "42P07")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_add_column_extends_the_value_schema() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION ac_kv (key TEXT PRIMARY KEY, msg TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_kv (key, msg) VALUES ('old', 'o')")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION ac_kv ADD COLUMN note TEXT")
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_kv (key, msg, note) VALUES ('new', 'n', 'carried')")
        .await
        .unwrap();

    let new_note = server
        .query_text("SELECT note FROM ac_kv WHERE key = 'new'")
        .await
        .unwrap();
    assert_eq!(
        new_note,
        vec!["carried".to_string()],
        "a new entry carries it"
    );
    let old_note = server
        .query_text("SELECT note FROM ac_kv WHERE key = 'old'")
        .await
        .unwrap();
    assert_eq!(old_note, vec![String::new()], "an older entry reads NULL");
    server
        .expect_error("ALTER COLLECTION ac_kv ADD COLUMN note TEXT", "42P07")
        .await;
}

/// A strict ADD COLUMN evaluates its DEFAULT once: every row stored before
/// it reads the ALTER's instant for `DEFAULT now()`, never NULL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_add_column_default_now_reads_the_alter_instant() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ac_st_now (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO ac_st_now (id, name) VALUES ('a', 'x'), ('b', 'y')")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION ac_st_now ADD COLUMN at TIMESTAMP DEFAULT now()")
        .await
        .unwrap();

    let at = server
        .query_text("SELECT at FROM ac_st_now ORDER BY id")
        .await
        .unwrap();
    assert_eq!(at.len(), 2);
    assert!(!at[0].is_empty(), "an older row reads the ALTER's instant");
    assert_eq!(
        at[0], at[1],
        "every older row reads the one evaluated value"
    );
}

/// One value fills every stored row, so a strict DEFAULT that mints a value
/// per row is refused for an ADD COLUMN.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_add_column_minting_default_is_refused() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ac_st_mint (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .expect_error(
            "ALTER COLLECTION ac_st_mint ADD COLUMN u TEXT DEFAULT UUID_V7",
            "0A000",
        )
        .await;
}
