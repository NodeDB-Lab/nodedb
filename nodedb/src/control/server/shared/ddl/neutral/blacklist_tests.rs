// SPDX-License-Identifier: BUSL-1.1

use super::extract_until;

fn until(statement: &str) -> Result<u64, String> {
    let parts: Vec<&str> = statement.split_whitespace().collect();
    extract_until(&parts).map_err(|e| e.sqlstate.to_string())
}

#[test]
fn reads_epoch_seconds_and_iso_8601() {
    assert_eq!(until("REASON 'spam'"), Ok(0));
    assert_eq!(until("UNTIL 1700000000 REASON 'x'"), Ok(1_700_000_000));
    assert_eq!(until("UNTIL '1970-01-02T00:00:00Z'"), Ok(86_400));
    assert_eq!(until("UNTIL '1970-01-02 00:00:00' REASON 'x'"), Ok(86_400));
    assert_eq!(until("REASON 'wait until monday'"), Ok(0));
}

#[test]
fn a_bad_timestamp_is_not_a_permanent_ban() {
    for statement in ["UNTIL '0'", "UNTIL 'tomorrow'", "UNTIL '-5'"] {
        assert_eq!(until(statement), Err("22007".into()), "{statement}");
    }
    assert_eq!(until("UNTIL"), Err("42601".into()));
}
