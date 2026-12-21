use crate::config::server::ServerConfig;

fn parse(toml: &str) -> ServerConfig {
    toml::from_str(toml).unwrap_or_else(|e| panic!("parse {toml:?}: {e}"))
}

#[test]
fn a_missing_section_or_key_turns_the_policy_on() {
    for toml in [
        "",
        "[server]\n",
        "[server.ports]\nnative = 7433\n",
        "[server.sql]\n",
    ] {
        assert!(parse(toml).server.sql.txn_wrapper_stateless, "{toml:?}");
    }
}

#[test]
fn an_explicit_value_sets_the_policy() {
    let on = parse("[server.sql]\ntxn_wrapper_stateless = true\n");
    assert!(on.server.sql.txn_wrapper_stateless);
    let off = parse("[server.sql]\ntxn_wrapper_stateless = false\n");
    assert!(!off.server.sql.txn_wrapper_stateless);
}

#[test]
fn the_default_section_turns_the_policy_on() {
    assert!(super::SqlSection::default().txn_wrapper_stateless);
    assert!(ServerConfig::default().server.sql.txn_wrapper_stateless);
}

#[test]
fn an_unknown_key_or_a_value_that_is_not_a_bool_is_rejected() {
    for toml in [
        "[server.sql]\ntxn_wrapper = false\n",
        "[server.sql]\ntxn_wrapper_stateless = \"off\"\n",
    ] {
        let result: Result<ServerConfig, _> = toml::from_str(toml);
        assert!(result.is_err(), "{toml:?}");
    }
}
