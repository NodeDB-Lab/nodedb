use super::*;

#[test]
fn parses_multiple_addresses() {
    let addrs = parse_seed_nodes("10.0.0.1:9400,10.0.0.2:9400").expect("valid addresses");
    assert_eq!(addrs.len(), 2);
    assert_eq!(addrs[0].to_string(), "10.0.0.1:9400");
    assert_eq!(addrs[1].to_string(), "10.0.0.2:9400");
}

#[test]
fn rejects_bad_entry() {
    assert!(parse_seed_nodes("10.0.0.1:9400,garbage").is_err());
}
