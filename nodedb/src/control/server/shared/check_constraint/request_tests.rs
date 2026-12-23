use super::preprocessed;

#[test]
fn an_upsert_and_an_object_literal_read_as_an_insert() {
    for statement in [
        "UPSERT INTO t (id, kind) VALUES ('a', 'x')",
        "INSERT INTO t { id: 'a', kind: 'x' }",
    ] {
        let text = preprocessed(statement);
        assert!(text.starts_with("INSERT INTO"), "{text}");
        assert!(text.contains("VALUES"), "{text}");
    }
    for statement in ["UPDATE t SET kind = 'x'", "SELECT 1"] {
        assert_eq!(preprocessed(statement), statement);
    }
}
