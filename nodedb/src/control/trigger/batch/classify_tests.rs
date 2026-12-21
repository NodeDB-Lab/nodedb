use super::*;

#[test]
fn single_insert_is_batch_safe() {
    let body = "BEGIN INSERT INTO audit (id) VALUES (NEW.id); END";
    assert_eq!(classify_trigger_body(body), TriggerBatchMode::BatchSafe);
}

#[test]
fn multiple_inserts_same_target_batch_safe() {
    let body = "BEGIN \
        INSERT INTO audit (id, op) VALUES (NEW.id, 'insert'); \
        INSERT INTO audit (id, op) VALUES (NEW.id, 'log'); \
    END";
    assert_eq!(classify_trigger_body(body), TriggerBatchMode::BatchSafe);
}

#[test]
fn multiple_different_targets_row_at_a_time() {
    let body = "BEGIN \
        INSERT INTO audit (id) VALUES (NEW.id); \
        INSERT INTO vectors (id) VALUES (NEW.id); \
    END";
    assert_eq!(classify_trigger_body(body), TriggerBatchMode::RowAtATime);
}

#[test]
fn conditional_different_targets_row_at_a_time() {
    let body = "BEGIN \
        IF NEW.status = 'active' THEN \
            INSERT INTO active_users (id) VALUES (NEW.id); \
        ELSE \
            INSERT INTO inactive_users (id) VALUES (NEW.id); \
        END IF; \
    END";
    // Different collections in IF/ELSE branches → row-at-a-time.
    assert_eq!(classify_trigger_body(body), TriggerBatchMode::RowAtATime);
}

#[test]
fn conditional_same_target_batch_safe() {
    let body = "BEGIN \
        IF NEW.total > 100 THEN \
            INSERT INTO audit (id, note) VALUES (NEW.id, 'high'); \
        ELSE \
            INSERT INTO audit (id, note) VALUES (NEW.id, 'low'); \
        END IF; \
    END";
    // Same collection in both branches → batch safe.
    assert_eq!(classify_trigger_body(body), TriggerBatchMode::BatchSafe);
}

#[test]
fn no_dml_is_batch_safe() {
    let body = "BEGIN RETURN 1; END";
    assert_eq!(classify_trigger_body(body), TriggerBatchMode::BatchSafe);
}

#[test]
fn unparseable_body_is_row_at_a_time() {
    assert_eq!(
        classify_trigger_body("not valid sql"),
        TriggerBatchMode::RowAtATime
    );
}
