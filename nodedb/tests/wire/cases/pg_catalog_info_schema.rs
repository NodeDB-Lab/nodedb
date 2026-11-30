// SPDX-License-Identifier: BUSL-1.1

//! Wire-level tests for `pg_proc`, `pg_constraint`, `pg_namespace`
//! (`information_schema`), `pg_class.relchecks`, and the `information_schema`
//! views (`schemata`, `tables`, `columns`, `table_constraints`).

use crate::harness::TestServer;

#[tokio::test]
async fn pg_namespace_includes_information_schema() {
    let srv = TestServer::start().await;
    let rows = srv
        .query_rows("SELECT oid, nspname FROM pg_namespace WHERE nspname = 'information_schema'")
        .await
        .expect("pg_namespace query");
    assert_eq!(
        rows,
        vec![vec!["13000".to_string(), "information_schema".to_string()]]
    );
}

#[tokio::test]
async fn pg_proc_and_regclass_oids_resolve() {
    let srv = TestServer::start().await;

    let rows = srv
        .query_rows("SELECT oid, proname, prokind, pronargs FROM pg_proc")
        .await
        .expect("pg_proc query");
    assert!(
        rows.is_empty(),
        "fresh database has no user procs: {rows:?}"
    );

    let resolved = srv
        .query_text(
            "SELECT nspname FROM pg_namespace \
             WHERE 'pg_proc'::regclass = 1255 \
               AND 'pg_constraint'::regclass = 2606 \
               AND nspname = 'pg_catalog'",
        )
        .await
        .expect("regclass predicate resolves system rel OIDs");
    assert_eq!(resolved, vec!["pg_catalog".to_string()]);
}

#[tokio::test]
async fn pg_constraint_and_relchecks_reflect_pk_unique_and_check() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION con_items (\
             id INTEGER PRIMARY KEY, \
             sku TEXT NOT NULL, \
             amount INTEGER)",
    )
    .await
    .expect("create collection");
    srv.exec("CREATE UNIQUE INDEX con_items_sku_uniq ON con_items (sku)")
        .await
        .expect("create unique index");

    let relchecks_before = srv
        .query_text("SELECT relchecks FROM pg_class WHERE relname = 'con_items'")
        .await
        .expect("relchecks before check");
    assert_eq!(relchecks_before, vec!["0".to_string()]);

    srv.exec("ALTER COLLECTION con_items ADD CONSTRAINT con_items_pos CHECK (NEW.amount > 0)")
        .await
        .expect("add check constraint");

    let relchecks_after = srv
        .query_text("SELECT relchecks FROM pg_class WHERE relname = 'con_items'")
        .await
        .expect("relchecks after check");
    assert_eq!(relchecks_after, vec!["1".to_string()]);

    let rows = srv
        .query_rows(
            "SELECT con.conname, con.contype, con.conkey, con.consrc \
             FROM pg_constraint con \
             JOIN pg_class c ON c.oid = con.conrelid \
             WHERE c.relname = 'con_items' \
             ORDER BY con.contype, con.conname",
        )
        .await
        .expect("pg_constraint join pg_class");

    assert_eq!(rows.len(), 3, "expected check, pk, unique rows: {rows:?}");
    // Ordered by contype: 'c', 'p', 'u'.
    assert_eq!(rows[0][0], "con_items_pos");
    assert_eq!(rows[0][1], "c");
    assert!(
        rows[0][3].contains("NEW.amount > 0"),
        "consrc must carry check SQL: {:?}",
        rows[0]
    );
    assert_eq!(rows[1][0], "con_items_pkey");
    assert_eq!(rows[1][1], "p");
    assert_eq!(rows[1][2], "{1}");
    assert_eq!(rows[2][0], "con_items_sku_uniq");
    assert_eq!(rows[2][1], "u");
    assert_eq!(rows[2][2], "{2}");
}

#[tokio::test]
async fn information_schema_views_and_joins_work() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION info_orders (\
             id INTEGER PRIMARY KEY, \
             code VARCHAR(32) NOT NULL, \
             note TEXT DEFAULT 'none', \
             total INTEGER)",
    )
    .await
    .expect("create collection");
    srv.exec("CREATE UNIQUE INDEX info_orders_code_uniq ON info_orders (code)")
        .await
        .expect("create unique index");
    srv.exec(
        "ALTER COLLECTION info_orders ADD CONSTRAINT info_orders_total_pos CHECK (NEW.total >= 0)",
    )
    .await
    .expect("add check constraint");

    // information_schema.schemata
    let schemata = srv
        .query_rows(
            "SELECT catalog_name, schema_name, schema_owner \
             FROM information_schema.schemata \
             ORDER BY schema_name",
        )
        .await
        .expect("information_schema.schemata");
    assert_eq!(
        schemata,
        vec![
            vec![
                "nodedb".to_string(),
                "information_schema".to_string(),
                "nodedb".to_string()
            ],
            vec![
                "nodedb".to_string(),
                "pg_catalog".to_string(),
                "nodedb".to_string()
            ],
            vec![
                "nodedb".to_string(),
                "public".to_string(),
                "nodedb".to_string()
            ],
        ]
    );

    // information_schema.tables
    let tables = srv
        .query_rows(
            "SELECT table_catalog, table_schema, table_name, table_type \
             FROM information_schema.tables \
             WHERE table_name = 'info_orders'",
        )
        .await
        .expect("information_schema.tables");
    assert_eq!(
        tables,
        vec![vec![
            "nodedb".to_string(),
            "public".to_string(),
            "info_orders".to_string(),
            "BASE TABLE".to_string(),
        ]]
    );

    // information_schema.columns
    let columns = srv
        .query_rows(
            "SELECT column_name, ordinal_position, column_default, is_nullable, data_type, udt_name \
             FROM information_schema.columns \
             WHERE table_name = 'info_orders' \
             ORDER BY ordinal_position",
        )
        .await
        .expect("information_schema.columns");
    assert_eq!(columns.len(), 4, "expected 4 columns: {columns:?}");
    assert_eq!(columns[0][0], "id");
    assert_eq!(columns[0][1], "1");
    assert_eq!(columns[0][3], "NO");
    assert_eq!(columns[0][4], "integer");
    assert_eq!(columns[0][5], "int4");
    assert_eq!(columns[1][0], "code");
    assert_eq!(columns[1][3], "NO");
    assert_eq!(columns[1][4], "character varying");
    assert_eq!(columns[1][5], "varchar");
    assert_eq!(columns[2][0], "note");
    assert_eq!(columns[2][2], "'none'");
    assert_eq!(columns[2][3], "YES");
    assert_eq!(columns[2][4], "text");
    assert_eq!(columns[2][5], "text");

    // information_schema.table_constraints
    let constraints = srv
        .query_rows(
            "SELECT constraint_name, constraint_type \
             FROM information_schema.table_constraints \
             WHERE table_name = 'info_orders' \
             ORDER BY constraint_type, constraint_name",
        )
        .await
        .expect("information_schema.table_constraints");
    assert_eq!(
        constraints,
        vec![
            vec!["info_orders_total_pos".to_string(), "CHECK".to_string()],
            vec!["info_orders_pkey".to_string(), "PRIMARY KEY".to_string()],
            vec!["info_orders_code_uniq".to_string(), "UNIQUE".to_string()],
        ]
    );

    // JOIN information_schema.columns with pg_class and pg_attribute
    let joined = srv
        .query_rows(
            "SELECT col.column_name, a.attnum \
             FROM information_schema.columns col \
             JOIN pg_class c ON c.relname = col.table_name \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = col.column_name \
             WHERE col.table_name = 'info_orders' \
             ORDER BY a.attnum",
        )
        .await
        .expect("join information_schema.columns with pg_class and pg_attribute");
    assert_eq!(
        joined,
        vec![
            vec!["id".to_string(), "1".to_string()],
            vec!["code".to_string(), "2".to_string()],
            vec!["note".to_string(), "3".to_string()],
            vec!["total".to_string(), "4".to_string()],
        ]
    );
}
