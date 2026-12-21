use super::*;

fn spec(field: &str, mode: &str, mask: Option<&str>) -> RedactionRuleSpec {
    RedactionRuleSpec {
        field: field.into(),
        mode_raw: mode.into(),
        mask: mask.map(str::to_string),
    }
}

#[test]
fn compile_rules_maps_every_mode() {
    let rules = compile_rules(&[
        spec("email", "MASK", Some("***")),
        spec("ssn", "HASH", None),
        spec("notes", "NULL", None),
    ])
    .expect("rules compile");
    assert!(matches!(&rules[0].mode, RedactionMode::Mask(m) if m == "***"));
    assert!(matches!(rules[1].mode, RedactionMode::Hash));
    assert!(matches!(rules[2].mode, RedactionMode::Null));
}

#[test]
fn compile_rules_rejects_an_empty_list_and_an_unknown_mode() {
    assert_eq!(compile_rules(&[]).unwrap_err().sqlstate, "42601");
    assert_eq!(
        compile_rules(&[spec("email", "SCRAMBLE", None)])
            .unwrap_err()
            .sqlstate,
        "42601"
    );
    assert_eq!(
        compile_rules(&[spec("email", "MASK", None)])
            .unwrap_err()
            .sqlstate,
        "42601"
    );
}

#[test]
fn a_mask_over_the_cap_is_refused() {
    let at_cap = "*".repeat(MAX_REDACTION_MASK_BYTES);
    let rules = compile_rules(&[spec("email", "MASK", Some(&at_cap))]).expect("at the cap");
    assert!(
        matches!(&rules[0].mode, RedactionMode::Mask(m) if m.len() == MAX_REDACTION_MASK_BYTES)
    );
    let over = "*".repeat(MAX_REDACTION_MASK_BYTES + 1);
    let error = compile_rules(&[spec("email", "MASK", Some(&over))]).unwrap_err();
    assert_eq!(error.sqlstate, "54000");
}
