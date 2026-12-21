use nodedb_types::columnar::ColumnDef;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("doc", ColumnType::Json),
    ])
    .expect("valid")
}

fn engine_key(collection: &str) -> ColumnarEngineKey {
    (
        crate::types::DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        collection.to_string(),
    )
}

/// 2100 rows of `(id, v = id)` flushed into one segment: block 0
/// stamped 10, blocks 1 and 2 stamped 20. Returns the engine and the
/// segment bytes.
fn flushed_three_blocks(core: &CoreLoop) -> (MutationEngine, Vec<u8>) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid");
    let mut engine = MutationEngine::new("blocks".into(), schema);
    for i in 0..2100i64 {
        let stamp = if i < 1024 { 10 } else { 20 };
        engine
            .insert(&[Value::Integer(i), Value::Integer(i)], stamp)
            .expect("insert");
    }
    let segment_id = engine.next_segment_id();
    let (seg_schema, columns, row_count) = engine.memtable_mut().drain_optimized();
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        crate::types::DatabaseId::DEFAULT,
        crate::types::TenantId::new(1),
        nodedb_mem::EngineId::Columnar,
    );
    let blob = nodedb_columnar::SegmentWriter::new(nodedb_columnar::writer::PROFILE_PLAIN, memory)
        .write_segment(&seg_schema, &columns, row_count, None)
        .expect("write_segment");
    engine
        .on_memtable_flushed(segment_id)
        .expect("on_memtable_flushed");
    (engine, blob)
}

/// A read decodes only the blocks its cut and its predicates can match,
/// and a decoded row reads as a whole-segment read reads it.
#[test]
fn a_read_decodes_only_the_blocks_it_can_return() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = make_core_with_dir(dir.path());
    let (engine, blob) = flushed_three_blocks(&core);
    let schema = engine.schema().clone();
    let key = engine_key("blocks");
    let decode = |cut, predicates: &[ScanPredicate]| {
        core.decode_flushed_segment(
            &key,
            1,
            &blob,
            &schema,
            SegmentBlocks::Visible {
                engine: &engine,
                cut,
                predicates,
            },
            "test",
        )
        .expect("decode")
    };

    let whole = decode(VersionCut::Current, &[]);
    assert_eq!(whole.selection.selected_count(), 3);

    let early = decode(VersionCut::At(15), &[]);
    assert_eq!(
        early.selection.selected_count(),
        1,
        "blocks 1 and 2 start at 20"
    );
    assert!(early.holds_row(0) && !early.holds_row(1500));
    assert!(
        early.row(&schema, 1500).is_err(),
        "row outside the decoded blocks"
    );

    let filtered = decode(VersionCut::Current, &[ScanPredicate::gte_i64(1, 2050)]);
    assert_eq!(filtered.selection.selected_count(), 1);
    for row in [2048, 2060, 2099] {
        assert_eq!(
            filtered.row(&schema, row).expect("row"),
            whole.row(&schema, row).expect("row"),
            "row {row}"
        );
    }
}

#[test]
fn unopenable_segment_bytes_are_refused_as_corruption() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = engine_key("m");
    let result =
        core.decode_flushed_segment(&key, 1, &[], &schema(), SegmentBlocks::Row(0), "test");
    assert!(
        matches!(result, Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("segment 1 of 'm'"))
    );
}

#[test]
fn a_cell_that_does_not_fit_its_type_is_refused_as_corruption() {
    let segment = DecodedFlushedSegment {
        collection: "m",
        segment_id: 2,
        site: "test",
        row_count: 1,
        selection: BlockSelection::all(1),
        columns: vec![
            DecodedColumn::Int64 {
                values: vec![1],
                valid: vec![true],
            },
            DecodedColumn::Binary {
                data: vec![0xC1],
                offsets: vec![0, 1],
                valid: vec![true],
            },
        ],
    };
    let result = segment.row(&schema(), 0);
    assert!(
        matches!(result, Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("segment 2 of 'm'"))
    );
}
