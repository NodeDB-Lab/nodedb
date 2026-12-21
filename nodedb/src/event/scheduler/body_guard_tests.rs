use super::*;

#[test]
fn rejects_bare_wildcard_select() {
    assert!(validate_scheduled_body("SELECT * FROM metrics").is_err());
    assert!(validate_scheduled_body("  select *   from orders  ").is_err());
}

#[test]
fn accepts_wildcard_with_limit() {
    assert!(validate_scheduled_body("SELECT * FROM metrics LIMIT 1000").is_ok());
}

#[test]
fn accepts_wildcard_with_where() {
    assert!(validate_scheduled_body("SELECT * FROM metrics WHERE ts > 0").is_ok());
}

#[test]
fn accepts_projection() {
    assert!(validate_scheduled_body("SELECT id, name FROM metrics").is_ok());
}

#[test]
fn accepts_aggregate() {
    assert!(validate_scheduled_body("SELECT count(*) FROM metrics").is_ok());
    assert!(
        validate_scheduled_body("SELECT * FROM metrics GROUP BY tenant_id").is_ok(),
        "GROUP BY bounds cardinality"
    );
}

#[test]
fn accepts_delete_and_update() {
    // Not a SELECT — outside this guard's remit.
    assert!(validate_scheduled_body("DELETE FROM metrics WHERE ts < 0").is_ok());
    assert!(validate_scheduled_body("UPDATE metrics SET n = 0").is_ok());
}

#[test]
fn accepts_procedural_wrapper() {
    assert!(
        validate_scheduled_body("BEGIN INSERT INTO tally SELECT * FROM metrics LIMIT 100; END")
            .is_ok()
    );
}

#[test]
fn unparseable_defers_to_runtime() {
    // Not our job to reject unparseable SQL — the planner will surface it.
    assert!(validate_scheduled_body("this is not sql").is_ok());
}
