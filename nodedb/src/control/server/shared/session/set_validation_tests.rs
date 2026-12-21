use super::*;

#[test]
fn an_unknown_parameter_is_refused() {
    let error = validate_set_parameter("not_a_parameter", "1")
        .expect_err("an unknown name must not be stored");
    assert_eq!(error.sqlstate(), "42704");
    assert!(
        error.to_string().contains("not_a_parameter"),
        "the message must name the parameter: {error}"
    );
}

#[test]
fn a_known_parameter_with_a_valid_value_is_accepted() {
    assert!(validate_set_parameter("statement_timeout", "30s").is_ok());
    assert!(validate_set_parameter("application_name", "worker").is_ok());
    assert!(validate_set_parameter("nodedb.consistency", "eventual").is_ok());
    assert!(validate_set_parameter("cross_shard_txn", "strict").is_ok());
}

#[test]
fn an_unparsable_statement_timeout_is_refused() {
    let error = validate_set_parameter("statement_timeout", "whenever")
        .expect_err("junk must not be stored");
    assert_eq!(error.sqlstate(), "22023");
    assert!(error.to_string().contains("whenever"), "{error}");
}

#[test]
fn every_validated_knob_refuses_junk() {
    for name in [
        "nodedb.consistency",
        "default_read_consistency",
        "cross_shard_txn",
        "nodedb.force_shuffle_join",
        "nodedb.force_shuffle_agg",
        "nodedb.shuffle_num_parts",
        "nodedb.shuffle_agg_num_parts",
        "nodedb.broadcast_threshold_bytes",
        "nodedb.shuffle_agg_threshold",
    ] {
        match validate_set_parameter(name, "not-a-value") {
            Ok(()) => panic!("{name} must refuse junk"),
            Err(error) => assert_eq!(error.sqlstate(), "22023", "{name}"),
        }
    }
}

#[test]
fn identity_keys_pass_the_allowlist_for_their_own_dispatch_branch() {
    // Each protocol claims these before validation. The allowlist must
    // still know them, or that branch never runs.
    for name in [
        "tenant",
        "nodedb.tenant_id",
        "role",
        "session_authorization",
    ] {
        assert!(
            validate_set_parameter(name, "value").is_ok(),
            "{name} must be a known name"
        );
    }
}

#[test]
fn show_of_an_unknown_parameter_is_refused() {
    let error =
        validate_show_parameter("not_a_parameter").expect_err("an unknown name has no value");
    assert_eq!(error.sqlstate(), "42704");
}

#[test]
fn show_of_a_read_only_server_parameter_resolves() {
    // `SHOW` reaches names `SET` refuses, so the two allowlists differ.
    assert!(validate_show_parameter("server_version").is_ok());
    assert!(validate_set_parameter("server_version", "99").is_err());
}
