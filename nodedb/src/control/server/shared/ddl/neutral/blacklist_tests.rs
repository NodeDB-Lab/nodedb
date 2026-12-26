// SPDX-License-Identifier: BUSL-1.1

use super::extract_until;

fn until(statement: &str) -> Result<u64, String> {
    let parts: Vec<&str> = statement.split_whitespace().collect();
    extract_until(&parts).map_err(|e| e.sqlstate.to_string())
}

#[test]
fn reads_epoch_seconds_and_iso_8601() {
    assert_eq!(until("REASON 'spam'"), Ok(0));
    assert_eq!(until("UNTIL 4102444800 REASON 'x'"), Ok(4_102_444_800));
    assert_eq!(until("UNTIL '2100-01-01T00:00:00Z'"), Ok(4_102_444_800));
    assert_eq!(
        until("UNTIL '2100-01-01 00:00:00' REASON 'x'"),
        Ok(4_102_444_800)
    );
    assert_eq!(until("REASON 'wait until monday'"), Ok(0));
}

#[test]
fn a_bad_timestamp_is_not_a_permanent_ban() {
    for statement in ["UNTIL '0'", "UNTIL 'tomorrow'", "UNTIL '-5'"] {
        assert_eq!(until(statement), Err("22007".into()), "{statement}");
    }
    assert_eq!(until("UNTIL"), Err("42601".into()));
}

#[test]
fn a_past_timestamp_is_refused() {
    for statement in [
        "UNTIL 1",
        "UNTIL 1700000000 REASON 'x'",
        "UNTIL '1970-01-02T00:00:00Z'",
        "UNTIL '2001-09-09 01:46:40' REASON 'x'",
    ] {
        assert_eq!(until(statement), Err("22007".into()), "{statement}");
    }
}
