use super::*;

#[test]
fn an_exact_statement_matches_with_any_whitespace() {
    for sql in ["SHOW  EMERGENCY", "SHOW\tEMERGENCY", " SHOW EMERGENCY "] {
        assert!(
            matches!(classify(sql, sql), Some(Arm::ShowEmergency)),
            "{sql:?}"
        );
    }
    let set = "EMERGENCY  SET RECOVERY\nKEY";
    assert!(matches!(
        classify(set, set),
        Some(Arm::EmergencySetRecoveryKey)
    ));
    let longer = "SHOW EMERGENCY NOW";
    assert!(!matches!(
        classify(longer, longer),
        Some(Arm::ShowEmergency)
    ));
}
