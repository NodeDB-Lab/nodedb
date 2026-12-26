use super::require_body_statement;
use crate::types::TenantId;

#[test]
fn allows_closed_statement_list_and_publish_to() {
    let tenant = TenantId::new(1);
    for sql in [
        "CALL cleanup()",
        "DELETE FROM audit_log WHERE id = '1'",
        "GRAPH INSERT EDGE e FROM a TO b",
        "INSERT INTO logs (id, msg) VALUES ('1', 'CREATE USER; DROP TABLE x')",
        "MATCH (n:Person) RETURN n.id",
        "MERGE INTO dst USING src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET v = 1",
        "SELECT * FROM orders LIMIT 10",
        "TRUNCATE TABLE staging",
        "UPDATE counters SET n = n + 1 WHERE id = 'k'",
        "UPSERT INTO cache { id: 'k', val: 1 }",
        "WITH cte AS (SELECT id FROM src) SELECT * FROM cte",
        "PUBLISH TO alerts '{\"ok\":true}'",
        "  /* /* nested */ */ -- comment\n  publish /* mid */ to alerts 'ok'; ",
        "select(1)",
    ] {
        require_body_statement(sql, tenant)
            .unwrap_or_else(|e| panic!("statement '{sql}' should be allowed: {e}"));
    }
}

#[test]
fn refuses_disallowed_statements_with_rejected_authz() {
    let tenant = TenantId::new(1);
    for sql in [
        "CREATE COLLECTION rogue",
        "CREATE USER rogue",
        "GRANT ROLE tenant_admin TO rogue",
        "ALTER USER alice SET ROLE tenant_admin",
        "CONVERT COLLECTION orders TO kv",
        "DROP COLLECTION orders",
        "DEFINE EVENT ev ON orders WHEN INSERT THEN SELECT 1",
        "PUBLISH alerts 'no TO keyword'",
        "PUBLISH TO_TOPIC alerts 'bad boundary'",
        "PUBLISH TO\"alerts\" 'bad boundary'",
        "WITHIN orders SELECT 1",
        "SELECT 1; CREATE COLLECTION stacked",
        "/* /* nested */ */ CREATE COLLECTION commented",
        "'SELECT' FROM t",
        "\"SELECT\" FROM t",
        "/* unterminated",
        "",
    ] {
        let Err(err) = require_body_statement(sql, tenant) else {
            panic!("statement '{sql}' must be refused");
        };
        assert!(
            matches!(err, crate::Error::RejectedAuthz { .. }),
            "'{sql}' must return RejectedAuthz (42501), got {err:?}"
        );
    }
}
