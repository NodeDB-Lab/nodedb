use super::*;
use nodedb_types::protocol::BatchVector;

fn empty_fields() -> TextFields {
    TextFields::default()
}

// ── Passing cases ─────────────────────────────────────────────────────

#[test]
fn no_caps_always_pass() {
    let limits = Limits::default();
    let mut fields = empty_fields();
    fields.query_vector = Some(vec![0.1; 2048]);
    fields.top_k = Some(u32::MAX);
    fields.limit = Some(u32::MAX as u64);
    assert!(check_limits(&limits, &fields).is_ok());
}

#[test]
fn under_all_caps_pass() {
    let limits = Limits {
        max_vector_dim: Some(1536),
        max_top_k: Some(1000),
        max_scan_limit: Some(5000),
        max_batch_size: Some(256),
        max_crdt_delta_bytes: Some(1_048_576),
        max_query_text_bytes: Some(4096),
        max_graph_depth: Some(8),
    };
    let mut fields = empty_fields();
    fields.query_vector = Some(vec![0.0; 1536]);
    fields.top_k = Some(1000);
    fields.limit = Some(5000);
    fields.depth = Some(8);
    assert!(check_limits(&limits, &fields).is_ok());
}

// ── Rejection cases ───────────────────────────────────────────────────

#[test]
fn vector_dim_exceeded() {
    let limits = Limits {
        max_vector_dim: Some(768),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.query_vector = Some(vec![0.0; 769]);
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(
        matches!(err, Error::LimitExceeded { limit_name, value, max }
        if limit_name == "max_vector_dim" && value == 769 && max == 768)
    );
}

#[test]
fn top_k_exceeded() {
    let limits = Limits {
        max_top_k: Some(100),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.top_k = Some(101);
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(
        matches!(err, Error::LimitExceeded { limit_name, value, max }
        if value == 101 && max == 100 && limit_name.contains("top_k"))
    );
}

#[test]
fn scan_limit_exceeded() {
    let limits = Limits {
        max_scan_limit: Some(1000),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.limit = Some(1001);
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(matches!(
        err,
        Error::LimitExceeded {
            limit_name: "max_scan_limit",
            value: 1001,
            max: 1000
        }
    ));
}

#[test]
fn crdt_delta_bytes_exceeded() {
    let limits = Limits {
        max_crdt_delta_bytes: Some(128),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.delta = Some(vec![0u8; 129]);
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(matches!(
        err,
        Error::LimitExceeded {
            limit_name: "max_crdt_delta_bytes",
            value: 129,
            max: 128
        }
    ));
}

#[test]
fn query_text_bytes_exceeded() {
    let limits = Limits {
        max_query_text_bytes: Some(10),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.query_text = Some("hello world!".into()); // 12 bytes
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(matches!(
        err,
        Error::LimitExceeded {
            limit_name: "max_query_text_bytes",
            value: 12,
            max: 10
        }
    ));
}

#[test]
fn graph_depth_exceeded() {
    let limits = Limits {
        max_graph_depth: Some(4),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.depth = Some(5);
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(matches!(
        err,
        Error::LimitExceeded {
            value: 5,
            max: 4,
            ..
        }
    ));
}

#[test]
fn batch_size_exceeded() {
    let limits = Limits {
        max_batch_size: Some(2),
        ..Limits::default()
    };
    let mut fields = empty_fields();
    fields.vectors = Some(vec![
        BatchVector {
            id: "a".into(),
            embedding: vec![0.0],
            metadata: None,
        },
        BatchVector {
            id: "b".into(),
            embedding: vec![0.0],
            metadata: None,
        },
        BatchVector {
            id: "c".into(),
            embedding: vec![0.0],
            metadata: None,
        },
    ]);
    let err = check_limits(&limits, &fields).unwrap_err();
    assert!(matches!(
        err,
        Error::LimitExceeded {
            value: 3,
            max: 2,
            ..
        }
    ));
}
