use super::*;
use crate::engine::timeseries::columnar_memtable::TimeKind;

fn schema() -> ColumnarSchema {
    ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("extra".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    }
}

#[test]
fn a_written_schema_reads_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_ts_schema(dir.path(), &schema()).expect("write schema");
    let read = read_ts_schema(dir.path())
        .expect("read schema")
        .expect("a schema is present");
    assert_eq!(read.columns, schema().columns);
    assert_eq!(read.timestamp_idx, 0);
    assert_eq!(read.codecs, schema().codecs);
}

#[test]
fn a_missing_file_names_no_schema() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(read_ts_schema(dir.path()).expect("read").is_none());
}

#[test]
fn a_corrupt_file_is_an_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(
        dir.path().join(TS_SCHEMA_FILE),
        [TS_SCHEMA_FORMAT_VERSION, 0xc1],
    )
    .expect("write corrupt file");
    assert!(read_ts_schema(dir.path()).is_err());
}
