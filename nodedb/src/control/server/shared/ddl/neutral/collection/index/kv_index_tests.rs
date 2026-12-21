use super::*;

fn plain() -> KvIndexOptions<'static> {
    KvIndexOptions {
        unique: false,
        case_insensitive: false,
        predicate: None,
    }
}

#[test]
fn a_top_level_field_is_indexed_by_its_name() {
    assert_eq!(
        kv_field("sessions", "$.region", &plain()).expect("plain field"),
        "region"
    );
}

#[test]
fn options_and_paths_the_engine_cannot_index_are_refused() {
    for path in ["$.a.b", "$.tags[]", "$"] {
        let error = kv_field("sessions", path, &plain()).expect_err(path);
        assert_eq!(error.sqlstate, "0A000", "{path}");
    }
    let unique = KvIndexOptions {
        unique: true,
        ..plain()
    };
    assert_eq!(
        kv_field("sessions", "$.region", &unique)
            .expect_err("unique")
            .sqlstate,
        "0A000"
    );
    let partial = KvIndexOptions {
        predicate: Some("region = 'eu'"),
        ..plain()
    };
    assert!(kv_field("sessions", "$.region", &partial).is_err());
}
