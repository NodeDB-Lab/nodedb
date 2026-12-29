// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `ARRAY[1] || n` and `n || ARRAY[1]` append or prepend
//! `NULL` when `n` is a declared scalar column holding `NULL` (or a typed
//! scalar `NULL::int`), while untyped `NULL` and array operands keep array
//! concatenation semantics.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn array_concat_with_null_scalar_column_preserves_null_element() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION arr_cat_null (id INT PRIMARY KEY, n INT, s TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create collection");
    srv.exec("INSERT INTO arr_cat_null (id, n, s) VALUES (1, NULL, NULL), (2, 7, 'ok')")
        .await
        .expect("insert rows");

    let append = srv
        .query_text("SELECT ARRAY[1] || n FROM arr_cat_null ORDER BY id")
        .await
        .expect("ARRAY[1] || n");
    assert_eq!(append, vec!["[1,null]", "[1,7]"]);

    let prepend = srv
        .query_text("SELECT n || ARRAY[1] FROM arr_cat_null ORDER BY id")
        .await
        .expect("n || ARRAY[1]");
    assert_eq!(prepend, vec!["[null,1]", "[7,1]"]);

    let text_append = srv
        .query_text("SELECT ARRAY['a'] || s FROM arr_cat_null ORDER BY id")
        .await
        .expect("ARRAY['a'] || s");
    assert_eq!(text_append, vec![r#"["a",null]"#, r#"["a","ok"]"#]);

    let typed_null = srv
        .query_text("SELECT ARRAY[1] || NULL::int")
        .await
        .expect("ARRAY[1] || NULL::int");
    assert_eq!(typed_null, vec!["{1,NULL}"]);

    let untyped_null = srv
        .query_text("SELECT ARRAY[1] || NULL")
        .await
        .expect("ARRAY[1] || NULL");
    assert_eq!(untyped_null, vec!["{1}"]);
}
