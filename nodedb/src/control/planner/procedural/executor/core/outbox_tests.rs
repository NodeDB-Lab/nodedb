use super::block_sql;

#[test]
fn statements_become_one_block() {
    let sql = block_sql(&[
        "INSERT INTO a (id) VALUES ('x')".into(),
        " INSERT INTO b (id) VALUES ('y'); ".into(),
    ]);
    assert_eq!(
        sql,
        "BEGIN\nINSERT INTO a (id) VALUES ('x');\nINSERT INTO b (id) VALUES ('y');\nEND;"
    );
}
