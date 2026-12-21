use super::*;

#[test]
fn parse_port_default() {
    assert_eq!(parse_port(&[]).unwrap(), DEFAULT_PORT);
}

#[test]
fn parse_port_explicit() {
    let args = vec!["--port".to_string(), "9999".to_string()];
    assert_eq!(parse_port(&args).unwrap(), 9999);
}

#[test]
fn parse_port_invalid() {
    let args = vec!["--port".to_string(), "not-a-number".to_string()];
    assert!(parse_port(&args).is_err());
}

#[test]
fn probe_unreachable_port_errors() {
    // Port 1 is virtually never bound; expect a connect error.
    assert!(probe(1).is_err());
}
