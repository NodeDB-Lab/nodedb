use super::*;

#[test]
fn same_version_compatible() {
    assert!(check_wire_compatibility(WIRE_FORMAT_VERSION).is_ok());
}

#[test]
fn newer_version_rejected() {
    assert!(check_wire_compatibility(WIRE_FORMAT_VERSION + 1).is_err());
}

#[test]
fn version_string_valid() {
    assert!(!VERSION.is_empty());
}

#[test]
fn git_commit_env_present() {
    let commit = env!("NODEDB_GIT_COMMIT");
    assert!(!commit.is_empty(), "NODEDB_GIT_COMMIT must not be empty");
}

#[test]
fn build_date_env_format() {
    let date = env!("NODEDB_BUILD_DATE");
    assert_eq!(
        date.len(),
        10,
        "NODEDB_BUILD_DATE must be YYYY-MM-DD (10 chars)"
    );
    let bytes = date.as_bytes();
    assert_eq!(bytes[4], b'-', "position 4 must be '-'");
    assert_eq!(bytes[7], b'-', "position 7 must be '-'");
    for (i, &b) in bytes.iter().enumerate() {
        if i == 4 || i == 7 {
            continue;
        }
        assert!(
            b.is_ascii_digit(),
            "position {i} must be a digit, got '{}'",
            b as char
        );
    }
}

#[test]
fn features_str_contains_observability_capabilities() {
    let s = features_str();
    assert!(s.contains("promql"), "features_str must include promql");
    assert!(s.contains("otel"), "features_str must include otel");
    assert!(s.contains("kafka"), "features_str must include kafka");
}

#[test]
fn hostname_is_non_empty() {
    let h = hostname();
    assert!(
        !h.is_empty(),
        "hostname() must never return an empty string"
    );
}

#[test]
fn build_profile_is_debug_or_release() {
    let p = BUILD_PROFILE;
    assert!(
        p == "debug" || p == "release",
        "BUILD_PROFILE must be 'debug' or 'release', got '{p}'"
    );
}

#[test]
fn rust_version_format() {
    let v = RUST_VERSION;
    assert!(
        v.starts_with("rustc "),
        "RUST_VERSION must start with 'rustc ', got '{v}'"
    );
}

#[test]
fn format_banner_contains_all_required_fields() {
    let banner = format_banner(5432, 8080, 7700, "single-node", "/data/nodedb", "password");

    // version
    assert!(banner.contains(VERSION), "missing version");
    // git_commit
    assert!(banner.contains(GIT_COMMIT), "missing git_commit");
    // build_date
    assert!(banner.contains(BUILD_DATE), "missing build_date");
    // build_profile
    assert!(banner.contains(BUILD_PROFILE), "missing build_profile");
    // rust_version — first token "rustc" must appear
    assert!(banner.contains("rustc"), "missing rust_version");
    // wire_format_version
    assert!(
        banner.contains(&WIRE_FORMAT_VERSION.to_string()),
        "missing wire_format_version"
    );
    // ports
    assert!(banner.contains("5432"), "missing pgwire_port");
    assert!(banner.contains("8080"), "missing http_port");
    assert!(banner.contains("7700"), "missing native_port");
    // cluster_mode
    assert!(banner.contains("single-node"), "missing cluster_mode");
    // pid
    assert!(
        banner.contains(&std::process::id().to_string()),
        "missing pid"
    );
    // hostname
    assert!(!hostname().is_empty(), "hostname must not be empty");
    assert!(banner.contains(&hostname()), "missing hostname");
    // data_dir
    assert!(banner.contains("/data/nodedb"), "missing data_dir");
    // auth_mode
    assert!(banner.contains("password"), "missing auth_mode");
}

#[test]
fn tracing_span_u64_field_captured() {
    // Validates that entering a span with a u64 field compiles and does
    // not panic — the same pattern used for `node_id` in main.rs.
    //
    // `entered()` consumes the span, so we use `enter()` (borrows) here
    // to retain the span handle for the subsequent `record` call.
    let span = tracing::info_span!("test_service", node_id = 0u64);
    let _guard = span.enter();
    // Record an updated value — mirrors the late-record call for cluster mode.
    span.record("node_id", 42u64);
    // If we reach here without panic the pattern is valid.
}
