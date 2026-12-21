use super::*;
use crate::engine::timeseries::columnar_memtable::{ColumnType, TimeKind};

#[test]
fn a_column_the_line_does_not_name_is_absent() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("value".into(), ColumnType::Float64),
            ("extra".into(), ColumnType::Symbol),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let parsed = ilp::parse_batch("cpu,host=a value=1.5 1000000000")
        .expect("parse line")
        .into_lines();
    let line = parsed.first().expect("one line");
    assert_eq!(unnamed_columns(&schema, line, false), vec![3]);
}

/// A line whose row renders past the row image limit refuses the
/// resolve with SQLSTATE 54000, so its ingest stores nothing.
#[test]
fn a_row_over_the_row_limit_refuses_the_resolve() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let task = crate::data::executor::core_loop::tests::make_default_task();
    let lines = vec![format!(
        "cpu,host={} value=1.5 1000000000",
        "h".repeat(MAX_ROW_IMAGE_BYTES)
    )];
    let refused = core
        .resolve_ts_batch(
            &task,
            TsResolveInput {
                tid: TenantId::new(1),
                collection: "metrics",
                lines: &lines,
                now_ms: 1_000,
                drift: TsDriftPolicy::Refuse,
                needs_images: false,
                base: None,
            },
        )
        .expect_err("a row over the limit refuses");
    assert!(
        matches!(
            refused,
            crate::Error::DataPlane(
                crate::bridge::envelope::ErrorCode::ProgramLimitExceeded { .. }
            )
        ),
        "{refused:?}"
    );
}
