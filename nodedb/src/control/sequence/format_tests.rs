use super::*;

#[test]
fn parse_simple_template() {
    let tokens = parse_format_template("INV-{YY}-{MM}-{SEQ:05}").unwrap();
    assert_eq!(tokens.len(), 6);
    assert_eq!(tokens[0], FormatToken::Literal("INV-".into()));
    assert_eq!(tokens[1], FormatToken::Year2);
    assert_eq!(tokens[2], FormatToken::Literal("-".into()));
    assert_eq!(tokens[3], FormatToken::Month);
    assert_eq!(tokens[4], FormatToken::Literal("-".into()));
    assert_eq!(tokens[5], FormatToken::Seq { padding: 5 });
}

#[test]
fn unicode_custom_key_preserves_original_bytes() {
    let tokens = parse_format_template("{CUSTOM:ß}{sEq}").unwrap();
    assert!(matches!(&tokens[0], FormatToken::Custom(key) if key == "ß"));
}

#[test]
fn parse_all_tokens() {
    let tokens =
        parse_format_template("{YYYY}{YY}{MM}{DD}{Q}{WW}{TENANT}{CUSTOM:dept}{SEQ}").unwrap();
    assert_eq!(tokens.len(), 9);
}

#[test]
fn parse_seq_no_padding() {
    let tokens = parse_format_template("{SEQ}").unwrap();
    assert_eq!(tokens[0], FormatToken::Seq { padding: 0 });
}

#[test]
fn no_seq_token_error() {
    assert!(parse_format_template("INV-{YY}").is_err());
}

#[test]
fn multiple_seq_tokens_error() {
    assert!(parse_format_template("{SEQ}-{SEQ}").is_err());
}

#[test]
fn unknown_token_error() {
    assert!(parse_format_template("{SEQ}-{UNKNOWN}").is_err());
}

#[test]
fn unclosed_brace_error() {
    assert!(parse_format_template("INV-{SEQ").is_err());
}

#[test]
fn format_invoice_number() {
    let tokens = parse_format_template("INV-{YY}-{MM}-{SEQ:05}").unwrap();
    let ctx = FormatContext {
        counter: 23,
        year: 2026,
        month: 4,
        day: 2,
        quarter: 2,
        iso_week: 14,
        tenant: "ACME",
        session_vars: &HashMap::new(),
    };
    assert_eq!(format_sequence_value(&tokens, &ctx), "INV-26-04-00023");
}

#[test]
fn format_with_tenant_and_custom() {
    let tokens = parse_format_template("{TENANT}-{CUSTOM:dept}-{SEQ:03}").unwrap();
    let mut vars = HashMap::new();
    vars.insert("dept".into(), "FIN".into());
    let ctx = FormatContext {
        counter: 7,
        year: 2026,
        month: 1,
        day: 15,
        quarter: 1,
        iso_week: 3,
        tenant: "ACME",
        session_vars: &vars,
    };
    assert_eq!(format_sequence_value(&tokens, &ctx), "ACME-FIN-007");
}

#[test]
fn format_no_padding() {
    let tokens = parse_format_template("N-{SEQ}").unwrap();
    let ctx = FormatContext {
        counter: 42,
        year: 2026,
        month: 1,
        day: 1,
        quarter: 1,
        iso_week: 1,
        tenant: "",
        session_vars: &HashMap::new(),
    };
    assert_eq!(format_sequence_value(&tokens, &ctx), "N-42");
}

#[test]
fn period_key_never() {
    assert_eq!(compute_period_key(&ResetScope::Never, 2026, 4, 2), "");
}

#[test]
fn period_key_yearly() {
    assert_eq!(compute_period_key(&ResetScope::Yearly, 2026, 4, 2), "2026");
}

#[test]
fn period_key_monthly() {
    assert_eq!(
        compute_period_key(&ResetScope::Monthly, 2026, 4, 2),
        "2026-04"
    );
}

#[test]
fn period_key_quarterly() {
    assert_eq!(
        compute_period_key(&ResetScope::Quarterly, 2026, 4, 2),
        "2026-Q2"
    );
    assert_eq!(
        compute_period_key(&ResetScope::Quarterly, 2026, 1, 15),
        "2026-Q1"
    );
}

#[test]
fn period_key_daily() {
    assert_eq!(
        compute_period_key(&ResetScope::Daily, 2026, 4, 2),
        "2026-04-02"
    );
}

#[test]
fn reset_scope_parse() {
    assert_eq!(ResetScope::parse("MONTHLY").unwrap(), ResetScope::Monthly);
    assert_eq!(ResetScope::parse("yearly").unwrap(), ResetScope::Yearly);
    assert_eq!(ResetScope::parse("NEVER").unwrap(), ResetScope::Never);
    assert!(ResetScope::parse("BIWEEKLY").is_err());
}

// --- ISO week edge cases ---

#[test]
fn iso_week_mid_year() {
    // 2026-04-02 is a Thursday in week 14.
    assert_eq!(iso_week_number(2026, 4, 2), 14);
}

#[test]
fn iso_week_jan1_thursday() {
    // 2026-01-01 is Thursday → week 1.
    assert_eq!(iso_week_number(2026, 1, 1), 1);
}

#[test]
fn iso_week_dec31_belongs_to_week1_next_year() {
    // 2025-12-29 is Monday → ISO week 1 of 2026 (Jan 1, 2026 is Thursday).
    assert_eq!(iso_week_number(2025, 12, 29), 1);
}

#[test]
fn iso_week_jan1_belongs_to_prev_year() {
    // 2016-01-01 is Friday → belongs to week 53 of 2015.
    assert_eq!(iso_week_number(2016, 1, 1), 53);
}

#[test]
fn iso_week_53_long_year() {
    // 2015-12-31 is Thursday → week 53 of 2015 (long year).
    assert_eq!(iso_week_number(2015, 12, 31), 53);
}

#[test]
fn iso_week_leap_year() {
    // 2024-02-29 (leap day) is Thursday → week 9.
    assert_eq!(iso_week_number(2024, 2, 29), 9);
}

#[test]
fn iso_week_dec28_always_same_year() {
    // Dec 28 always belongs to the last week of its own year.
    assert_eq!(iso_week_number(2026, 12, 28), 53);
}

#[test]
fn day_of_week_known_dates() {
    // 2026-01-01 = Thursday (4)
    assert_eq!(day_of_week_iso(2026, 1, 1), 4);
    // 2024-02-29 = Thursday (4)
    assert_eq!(day_of_week_iso(2024, 2, 29), 4);
    // 2025-12-29 = Monday (1)
    assert_eq!(day_of_week_iso(2025, 12, 29), 1);
    // 2016-01-01 = Friday (5)
    assert_eq!(day_of_week_iso(2016, 1, 1), 5);
}
