use super::*;

fn opts(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

fn refusal(engine: Option<&str>, options: &[(&str, &str)]) -> String {
    match validate_engine_name(engine, &opts(options)) {
        Ok(engine) => panic!("expected a refusal, got {engine:?}"),
        Err(e) => format!("{}: {}", e.sqlstate, e.message),
    }
}

#[test]
fn every_canonical_engine_is_accepted() {
    for name in CANONICAL_ENGINES.iter().copied() {
        assert_eq!(
            validate_engine_name(Some(name), &[]).expect("canonical"),
            Some(name)
        );
        let upper = name.to_uppercase();
        assert_eq!(
            validate_engine_name(Some(&upper), &[]).expect("case-insensitive"),
            Some(name)
        );
    }
}

#[test]
fn no_engine_leaves_the_default_to_the_caller() {
    assert_eq!(validate_engine_name(None, &[]).expect("no engine"), None);
}

#[test]
fn profile_option_is_refused_with_the_engine_to_use() {
    let e = refusal(None, &[("profile", "timeseries")]);
    assert!(
        e.starts_with("0A000") && e.contains("engine='timeseries'"),
        "{e}"
    );
    let e = refusal(Some("columnar"), &[("profile", "spatial")]);
    assert!(e.contains("engine='spatial'"), "{e}");
    let e = refusal(None, &[("profile", "other")]);
    assert!(e.starts_with("0A000"), "{e}");
}

#[test]
fn vector_field_without_an_engine_is_refused() {
    let e = refusal(None, &[("vector_field", "emb")]);
    assert!(
        e.starts_with("0A000") && e.contains("engine='vector'"),
        "{e}"
    );
    assert_eq!(
        validate_engine_name(Some("vector"), &opts(&[("vector_field", "emb")]))
            .expect("vector with its field"),
        Some("vector")
    );
}

#[test]
fn engine_aliases_are_refused_with_the_canonical_name() {
    for (alias, hint) in [
        ("strict", "document_strict"),
        ("document", "document_schemaless"),
        ("key_value", "'kv'"),
        ("fts", "FULLTEXT"),
        ("graph", "MATCH"),
    ] {
        let e = refusal(Some(alias), &[]);
        assert!(e.starts_with("42601") && e.contains(hint), "{alias}: {e}");
    }
}

#[test]
fn unknown_engine_is_refused_with_the_supported_list() {
    let e = refusal(Some("nonsense"), &[]);
    assert!(e.starts_with("42601"), "{e}");
    assert!(
        e.contains("nonsense") && e.contains("document_schemaless"),
        "{e}"
    );
}
