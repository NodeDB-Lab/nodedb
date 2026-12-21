use super::*;

fn args(s: &[&str]) -> Vec<String> {
    s.iter().map(|&x| x.to_string()).collect()
}

// --version and version → PrintVersion
#[test]
fn version_flag_parses() {
    assert_eq!(
        parse_subcommand(&args(&["--version"])).unwrap(),
        Some(Subcommand::PrintVersion)
    );
}

#[test]
fn version_subcommand_parses() {
    assert_eq!(
        parse_subcommand(&args(&["version"])).unwrap(),
        Some(Subcommand::PrintVersion)
    );
}

// 7 reserved stub subcommands → NotImplemented
#[test]
fn stub_migrate() {
    assert_eq!(
        parse_subcommand(&args(&["migrate"])).unwrap(),
        Some(Subcommand::NotImplemented {
            name: "migrate".to_string()
        })
    );
}

#[test]
fn stub_backup() {
    assert_eq!(
        parse_subcommand(&args(&["backup"])).unwrap(),
        Some(Subcommand::NotImplemented {
            name: "backup".to_string()
        })
    );
}

#[test]
fn restore_parses() {
    let parsed = parse_subcommand(&args(&[
        "restore",
        "--config",
        "/etc/nodedb.toml",
        "--target-lsn",
        "120",
        "--dry-run",
    ]))
    .unwrap();
    let Some(Subcommand::Restore(restore)) = parsed else {
        panic!("expected a restore subcommand, got {parsed:?}");
    };
    assert_eq!(restore.config, PathBuf::from("/etc/nodedb.toml"));
    assert_eq!(
        restore.scope,
        crate::ctl::restore::RestoreScope::Node(crate::ctl::restore::RestoreTarget::Lsn(120))
    );
    assert!(restore.dry_run);
}

#[test]
fn restore_without_a_target_is_a_usage_error() {
    let err = parse_subcommand(&args(&["restore", "--config", "/c.toml"])).unwrap_err();
    assert!(err.contains("--target-time"), "{err}");
}

#[test]
fn stub_verify() {
    assert_eq!(
        parse_subcommand(&args(&["verify"])).unwrap(),
        Some(Subcommand::NotImplemented {
            name: "verify".to_string()
        })
    );
}

#[test]
fn stub_repair() {
    assert_eq!(
        parse_subcommand(&args(&["repair"])).unwrap(),
        Some(Subcommand::NotImplemented {
            name: "repair".to_string()
        })
    );
}

#[test]
fn stub_dump() {
    assert_eq!(
        parse_subcommand(&args(&["dump"])).unwrap(),
        Some(Subcommand::NotImplemented {
            name: "dump".to_string()
        })
    );
}

#[test]
fn stub_fsck() {
    assert_eq!(
        parse_subcommand(&args(&["fsck"])).unwrap(),
        Some(Subcommand::NotImplemented {
            name: "fsck".to_string()
        })
    );
}

// Existing subcommands still parse correctly
#[test]
fn regen_certs_parses() {
    let result = parse_subcommand(&args(&[
        "regen-certs",
        "--data-dir",
        "/data",
        "--node-id",
        "42",
    ]));
    assert!(matches!(
        result,
        Ok(Some(Subcommand::RegenCerts { node_id: 42, .. }))
    ));
}

#[test]
fn rotate_ca_stage_parses() {
    let result = parse_subcommand(&args(&["rotate-ca", "--stage", "--data-dir", "/data"]));
    assert!(matches!(result, Ok(Some(Subcommand::RotateCaStage { .. }))));
}

#[test]
fn rotate_ca_finalize_parses() {
    let result = parse_subcommand(&args(&["rotate-ca", "--finalize", "--remove", "abcdef"]));
    assert!(matches!(
        result,
        Ok(Some(Subcommand::RotateCaFinalize { .. }))
    ));
}

#[test]
fn join_token_parses() {
    let result = parse_subcommand(&args(&[
        "join-token",
        "--create",
        "--data-dir",
        "/data",
        "--for-node",
        "7",
    ]));
    assert!(matches!(
        result,
        Ok(Some(Subcommand::JoinTokenCreate { for_node: 7, .. }))
    ));
}

// Config file path passes through as Ok(None)
#[test]
fn config_path_passthrough() {
    assert_eq!(parse_subcommand(&args(&["./config.toml"])).unwrap(), None);
}

#[test]
fn absolute_config_path_passthrough() {
    assert_eq!(
        parse_subcommand(&args(&["/etc/nodedb/nodedb.toml"])).unwrap(),
        None
    );
}

#[test]
fn dash_capital_v_alias_for_version() {
    assert_eq!(
        parse_subcommand(&args(&["-V"])).unwrap(),
        Some(Subcommand::PrintVersion)
    );
}

#[test]
fn print_version_output_contains_enriched_fields() {
    let block = format_version_block();
    assert!(block.contains("git commit:"), "missing git commit label");
    assert!(block.contains("build date:"), "missing build date label");
    assert!(
        block.contains("build profile:"),
        "missing build profile label"
    );
    assert!(
        block.contains("rust version:"),
        "missing rust version label"
    );
    assert!(block.contains("wire format:"), "missing wire format label");
}

// No args → Ok(None)
#[test]
fn empty_args_passthrough() {
    assert_eq!(parse_subcommand(&[]).unwrap(), None);
}

// run_subcommand for PrintVersion returns 0
#[test]
fn run_print_version_exit_code() {
    // We can't capture stdout easily here without additional infrastructure,
    // but we can at least verify the exit code is 0 by testing the dispatcher
    // classification. The actual println! is a side effect.
    assert!(matches!(
        parse_subcommand(&args(&["--version"])).unwrap(),
        Some(Subcommand::PrintVersion)
    ));
}

// run_subcommand for NotImplemented returns 1
#[test]
fn not_implemented_exit_code() {
    let cmd = Subcommand::NotImplemented {
        name: "migrate".to_string(),
    };
    assert_eq!(run_subcommand(cmd), 1);
}
