// SPDX-License-Identifier: BUSL-1.1

use super::parse_expires_secs;

fn parts(sql: &str) -> Vec<&str> {
    sql.split_whitespace().collect()
}

#[test]
fn no_expires_clause_is_a_key_that_never_expires() {
    assert_eq!(
        parse_expires_secs(&parts("CREATE API KEY FOR u1")).expect("no clause"),
        0
    );
}

#[test]
fn a_positive_number_of_seconds_is_read() {
    let p = parts("CREATE API KEY FOR u1 EXPIRES 3600 WITH SCOPES 'read'");
    assert_eq!(parse_expires_secs(&p).expect("seconds"), 3600);
}

#[test]
fn zero_a_missing_value_and_text_are_refused() {
    for sql in [
        "CREATE API KEY FOR u1 EXPIRES 0",
        "CREATE API KEY FOR u1 EXPIRES",
        "CREATE API KEY FOR u1 EXPIRES soon",
        "CREATE API KEY FOR u1 EXPIRES -5",
    ] {
        let refused = parse_expires_secs(&parts(sql)).expect_err(sql);
        assert_eq!(refused.sqlstate, "42601", "{sql}");
    }
}
