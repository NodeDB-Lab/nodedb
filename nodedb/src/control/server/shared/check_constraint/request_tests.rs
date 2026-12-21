use super::filters_one_key;

#[test]
fn filters_one_key_matches_point_literal_shapes() {
    for sql in [
        "UPDATE t SET lo = 5 WHERE id = 'x1'",
        "UPDATE t SET lo = 5 WHERE id = 'x1';",
        "UPDATE t SET lo = 5 WHERE 'x1' = id",
        "UPDATE t SET lo = 5 WHERE id = -42",
        "UPDATE t SET lo = 5 WHERE id IN ('x1')",
        "UPDATE t SET lo = 5 WHERE id = 'it''s; -- /* */'",
        "UPDATE t SET lo = 5 WHERE \"id\" = 'x1'",
        "UPDATE t SET lo = 5 WHERE ID = 'x1'",
        "UPDATE t SET lo = 5 WHERE t.id = 'x1'",
        "UPDATE t AS r SET lo = 5 WHERE r.id = 'x1'",
        "UPDATE t r SET lo = 5 WHERE r.id = 'x1'",
        "UPDATE t SET lo = 5 WHERE id = 'x1' RETURNING lo",
        "UPDATE t SET lo = 5 WHERE (id = 'x1')",
        "/* lead */ UPDATE t SET note = 'héllo 😀' WHERE /* mid */ id = 'x1'",
        "UPDATE t SET note = ' WHERE id = ''fake''' WHERE id = 'x1'",
        "UPDATE t SET lo = 5\nWHERE\tid = 'x1'",
    ] {
        assert!(filters_one_key(sql, "id"), "expected match for: {sql}");
    }
}

#[test]
fn filters_one_key_handles_unicode_and_quoted_identifiers() {
    assert!(filters_one_key(
        "UPDATE \"MyTable\" AS \"M\" SET lo = 5 WHERE \"M\".\"é\" = 'café'",
        "é"
    ));
    assert!(!filters_one_key(
        "UPDATE t SET lo = 5 WHERE \"ID\" = 'x1'",
        "id"
    ));
}

#[test]
fn filters_one_key_rejects_non_point_and_foreign_filters() {
    for sql in [
        "UPDATE t SET lo = 5",
        "UPDATE t SET note = ' WHERE id = ''fake'''",
        "UPDATE t SET lo = 5 WHERE id = 'x1' AND hi > 0",
        "UPDATE t SET lo = 5 WHERE id = 'x1' OR id = 'x2'",
        "UPDATE t SET lo = 5 WHERE id IN ('x1', 'x2')",
        "UPDATE t SET lo = 5 WHERE NOT (id = 'x1')",
        "UPDATE t SET lo = 5 WHERE id = NULL",
        "UPDATE t SET lo = 5 WHERE id = other_col",
        "UPDATE t SET lo = 5 WHERE id = $1",
        "UPDATE t SET lo = 5 WHERE id = (SELECT 'x1')",
        "UPDATE t SET lo = 5 WHERE userid = 'x1'",
        "UPDATE t SET lo = 5 WHERE other.id = 'x1'",
        "UPDATE t AS r SET lo = 5 WHERE t.id = 'x1'",
        "UPDATE t SET lo = 5 FROM other WHERE id = 'x1'",
        "UPDATE t SET lo = 5 WHERE id = 'x1' LIMIT 1",
        "SELECT * FROM t WHERE id = 'x1'",
    ] {
        assert!(!filters_one_key(sql, "id"), "expected reject for: {sql}");
    }
}
