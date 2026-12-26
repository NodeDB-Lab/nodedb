// SPDX-License-Identifier: BUSL-1.1

use super::{parse_delegation, parse_revocation};

fn parts(statement: &str) -> Vec<&str> {
    statement.split_whitespace().collect()
}

#[test]
fn reads_a_full_statement() {
    let tokens = parts(
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 'x', 'y' EXPIRES 1h REASON 'on leave'",
    );
    let parsed = parse_delegation(&tokens).unwrap();
    assert_eq!((parsed.delegate_id, parsed.delegator_id), ("b", "a"));
    assert_eq!(parsed.scopes, vec!["x", "y"]);
    assert_eq!(parsed.expires_secs, 3600);
    assert_eq!(parsed.reason, "on leave");
}

#[test]
fn reads_scopes_written_without_a_space_after_the_comma() {
    let tokens = parts("DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 'x','y' EXPIRES 1h");
    let parsed = parse_delegation(&tokens).unwrap();
    assert_eq!(parsed.scopes, vec!["x", "y"]);
}

#[test]
fn refuses_a_reason_that_is_not_one_quoted_string() {
    for statement in [
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON 'x",
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON x'",
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON 'x' y",
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON x",
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON",
    ] {
        let refused = parse_delegation(&parts(statement)).expect_err(statement);
        assert_eq!(refused.sqlstate, "42601", "{statement}");
    }
}

#[test]
fn reads_a_reason_of_several_words() {
    let tokens = parts("DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' REASON 'on long leave'");
    assert_eq!(parse_delegation(&tokens).unwrap().reason, "on long leave");
}

#[test]
fn refuses_malformed_statements() {
    for statement in [
        "DELEGATE AUTH USER 'b' AS 'x' 'y' 'a' SCOPES 's'",
        "DELEGATE AUTH USER 'b' AS AUTH USER '' SCOPES 's'",
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' REASON 'none'",
        "DELEGATE AUTH USER 'b' AS AUTH USER 'a' SCOPES 's' EXPIRES soon",
    ] {
        assert!(parse_delegation(&parts(statement)).is_err(), "{statement}");
    }
}

#[test]
fn reads_a_revocation() {
    let tokens = parts("REVOKE DELEGATION FROM 'b' AS 'a'");
    assert_eq!(parse_revocation(&tokens).unwrap(), ("b", "a"));
}

#[test]
fn refuses_a_malformed_revocation() {
    for statement in [
        "REVOKE DELEGATION FROM 'b' AS",
        "REVOKE DELEGATION FROM 'b' BY 'a'",
        "REVOKE DELEGATION TO 'b' AS 'a'",
        "REVOKE DELEGATION FROM '' AS 'a'",
        "REVOKE DELEGATION FROM 'b' AS ''",
    ] {
        let refused = parse_revocation(&parts(statement)).expect_err(statement);
        assert_eq!(refused.sqlstate, "42601", "{statement}");
    }
}
