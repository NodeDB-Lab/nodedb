use super::source_allowed;

fn list(entries: &[&str]) -> Vec<String> {
    entries.iter().map(|e| e.to_string()).collect()
}

#[test]
fn an_address_inside_a_listed_block_passes() {
    let allow = list(&["10.0.0.0/8", "::1/128"]);
    assert!(source_allowed(&allow, Some("10.9.8.7".parse().unwrap())));
    assert!(source_allowed(&allow, Some("::1".parse().unwrap())));
}

#[test]
fn an_address_outside_every_block_is_refused() {
    let allow = list(&["10.0.0.0/8"]);
    assert!(!source_allowed(
        &allow,
        Some("192.168.1.5".parse().unwrap())
    ));
}

#[test]
fn an_unknown_source_is_refused() {
    assert!(!source_allowed(&list(&["10.0.0.0/8"]), None));
}
