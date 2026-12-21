use super::extract_then_targets;

#[test]
fn resolves_constant_select_to_empty_target_list() {
    assert_eq!(extract_then_targets("SELECT 1", "orders"), Some(vec![]));
}

#[test]
fn resolves_dml_and_sugar_targets() {
    assert_eq!(
        extract_then_targets(
            "INSERT INTO audit_log (id, op) VALUES ($document_id, $operation)",
            "orders",
        ),
        Some(vec!["audit_log".to_string()])
    );
    assert_eq!(
        extract_then_targets(
            "UPSERT INTO summary { id: $document_id, src: $operation }",
            "orders",
        ),
        Some(vec!["summary".to_string()])
    );
    assert_eq!(
        extract_then_targets(
            "INSERT INTO $collection (id) SELECT id FROM secret_src",
            "orders",
        ),
        Some(vec!["orders".to_string(), "secret_src".to_string()])
    );
    assert_eq!(
        extract_then_targets(
            "UPDATE tgt SET v = src.v FROM src WHERE tgt.id = src.id",
            "orders",
        ),
        Some(vec!["tgt".to_string(), "src".to_string()])
    );
    assert_eq!(
        extract_then_targets(
            "MERGE INTO dst USING src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET v = src.v",
            "orders",
        ),
        Some(vec!["dst".to_string(), "src".to_string()])
    );
    assert_eq!(
        extract_then_targets("TRUNCATE TABLE target_a, target_b", "orders"),
        Some(vec!["target_a".to_string(), "target_b".to_string()])
    );
}

#[test]
fn resolves_subquery_and_cte_targets_without_self_shadowing() {
    assert_eq!(
        extract_then_targets(
            "INSERT INTO log (id, val) VALUES ($document_id, (SELECT count(*) FROM secret))",
            "orders",
        ),
        Some(vec!["log".to_string(), "secret".to_string()])
    );
    assert_eq!(
        extract_then_targets(
            "WITH tmp AS (SELECT id FROM src) INSERT INTO dst SELECT id FROM tmp",
            "orders",
        ),
        Some(vec!["src".to_string(), "dst".to_string()])
    );
    // A CTE must not shadow a same-named collection in its own defining query.
    assert_eq!(
        extract_then_targets(
            "WITH victim AS (SELECT * FROM victim) SELECT * FROM victim",
            "orders",
        ),
        Some(vec!["victim".to_string()])
    );
    // Writing to a table sharing a CTE name still collects the write target.
    assert_eq!(
        extract_then_targets(
            "WITH dst AS (SELECT id FROM src) INSERT INTO dst SELECT id FROM dst",
            "orders",
        ),
        Some(vec!["src".to_string(), "dst".to_string()])
    );
}

#[test]
fn preserves_case_when_and_resolves_system_prefix() {
    assert_eq!(
        extract_then_targets(
            "INSERT INTO log (id, label) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'a' ELSE 'b' END)",
            "orders",
        ),
        Some(vec!["log".to_string()])
    );
    assert_eq!(
        extract_then_targets("SELECT * FROM _system.audit_log", "orders"),
        Some(vec!["_system.audit_log".to_string()])
    );
}

#[test]
fn unresolvable_targets_return_none() {
    for action in [
        "CREATE COLLECTION stealth",
        "CREATE ROLE rogue_role",
        "INSERT INTO ok (id) VALUES ($document_id); DELETE FROM secret",
        "SELECT * FROM public.users",
        "SELECT * FROM tvf(1)",
        "SELECT * FROM UNNEST(ARRAY[1, 2])",
        "SELECT '$document_id'",
        "WITH RECURSIVE r AS (SELECT 1 UNION ALL SELECT 2 FROM r) SELECT * FROM r",
        "TABLE secret",
        "SELECT * INTO new_tbl FROM src",
        "not valid sql syntax",
    ] {
        assert_eq!(
            extract_then_targets(action, "orders"),
            None,
            "expected unresolvable None for '{action}'"
        );
    }
}
