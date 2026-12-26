// SPDX-License-Identifier: BUSL-1.1

use std::collections::{BTreeMap, HashMap};

use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind, MergeClauseOp,
};
use nodedb_physical::physical_plan::{
    DocumentOp, DocumentPageSource, DocumentResolvedMutation, MetaOp, ReturningColumns,
    ReturningItem, ReturningSpec, RowSource, StagedClassifyPage, StorageMode, UpdateValue,
};
use nodedb_query::expr::SqlExpr;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{
    DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope, TenantId, Value,
};

use super::super::cursor::classify_spill_path;
use super::super::store::source_spill_dir;
use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::handlers::document::write::batch_insert_params::DocumentBatchInsertParams;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::handlers::transaction::overlay_reap::OVERLAY_LEASE_NS;
use crate::data::executor::response_codec::RowsPayload;
use crate::engine::document::store::{CollectionConfig, IndexPath};
use crate::types::TxnId;

const TID: u64 = 1;

fn row_bytes(pairs: Vec<(&str, Value)>) -> Vec<u8> {
    let map: HashMap<String, Value> = pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("msgpack row")
}

fn seed_base(core: &mut CoreLoop, coll: &str, sur: u32, pairs: Vec<(&str, Value)>) {
    let m = DocumentResolvedMutation::Put {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, coll),
        document_id: format!("r{sur}"),
        surrogate: Surrogate::new(sur),
        pk_bytes: Vec::new(),
        value: row_bytes(pairs),
        precondition: None,
        precondition_valid_time: None,
        resolved_sum_targets: Vec::new(),
        valid_time: Default::default(),
    };
    let r = core.execute_document_resolved_write(
        &make_default_task(),
        TID,
        &[m],
        b"seed",
        &RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
}

fn dummy_source() -> RowSource {
    RowSource::DocumentPages(DocumentPageSource {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: SystemTimeScope::Current,
        offset: 0,
        limit: None,
        column_map: Vec::new(),
    })
}

fn stage_pages(
    core: &mut CoreLoop,
    txn_id: TxnId,
    stage_id: u64,
    join_col: &str,
    pages: Vec<Vec<Vec<u8>>>,
) {
    let task = make_default_task();
    for (idx, rows) in pages.into_iter().enumerate() {
        let resp = core.dispatch_meta(
            &task,
            TID,
            &MetaOp::StageSourcePage {
                txn_id,
                stage_id,
                source_label: "src".into(),
                join_col: join_col.into(),
                page_index: idx as u32,
                rows,
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }
}

fn collect_classify_pages(
    core: &mut CoreLoop,
    txn_id: TxnId,
    stage_id: u64,
    op: DocumentOp,
    max_part_bytes: u64,
    stage_direct: bool,
) -> Result<Vec<StagedClassifyPage>, Option<ErrorCode>> {
    let task = make_default_task();
    let boxed = Box::new(op);
    let mut part = 0u32;
    let mut out = Vec::new();
    loop {
        let resp = core.dispatch_meta(
            &task,
            TID,
            &MetaOp::ClassifyStagedWrite {
                txn_id,
                stage_id,
                op: boxed.clone(),
                part,
                max_part_bytes,
                stage_direct,
            },
        );
        if resp.status != Status::Ok {
            return Err(resp.error_code.map(|b| *b));
        }
        let page: StagedClassifyPage =
            zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode StagedClassifyPage");
        let eof = page.eof;
        out.push(page);
        if eof {
            break;
        }
        part += 1;
    }
    Ok(out)
}

fn uf_op(coll: &str, filters: Vec<ScanFilter>, returning: Option<ReturningSpec>) -> DocumentOp {
    DocumentOp::UpdateFromJoin {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, coll),
        source: dummy_source(),
        source_alias: "s".into(),
        target_join_col: "k".into(),
        source_join_col: "sk".into(),
        updates: vec![(
            "v".into(),
            UpdateValue::Expr(SqlExpr::Column("s.sv".into())),
        )],
        target_filters: zerompk::to_msgpack_vec(&filters).expect("filters"),
        returning,
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: SystemTimeScope::Current,
    }
}

fn merge_op(coll: &str) -> DocumentOp {
    DocumentOp::Merge {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, coll),
        source: dummy_source(),
        source_alias: "s".into(),
        target_join_col: "k".into(),
        source_join_col: "sk".into(),
        clauses: vec![
            MergeClauseOp {
                kind: MergeClauseKind::Matched,
                extra_predicate: zerompk::to_msgpack_vec(&vec![ScanFilter {
                    field: "s.act".into(),
                    op: FilterOp::Eq,
                    value: Value::String("del".into()),
                    clauses: Vec::new(),
                    expr: None,
                }])
                .expect("pred"),
                action: MergeActionOp::Delete,
            },
            MergeClauseOp {
                kind: MergeClauseKind::Matched,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Update {
                    updates: vec![(
                        "v".into(),
                        UpdateValue::Expr(SqlExpr::Column("s.sv".into())),
                    )],
                },
            },
            MergeClauseOp {
                kind: MergeClauseKind::NotMatched,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Insert {
                    columns: vec!["k".into(), "v".into()],
                    values: vec![
                        UpdateValue::Expr(SqlExpr::Column("s.sk".into())),
                        UpdateValue::Expr(SqlExpr::Column("s.sv".into())),
                    ],
                },
            },
            MergeClauseOp {
                kind: MergeClauseKind::NotMatchedBySource,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Delete,
            },
        ],
        returning: None,
        resolved_inserts: None,
        resolved_insert_identities: Vec::new(),
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: SystemTimeScope::Current,
    }
}

fn extract_updates_map(pages: &[StagedClassifyPage]) -> BTreeMap<u32, i64> {
    let mut out = BTreeMap::new();
    for p in pages {
        for (_, sur, body, _, _) in &p.updates {
            let doc = doc_format::decode_document_value(body).expect("doc");
            out.insert(*sur, doc.get("v").and_then(Value::as_i64).expect("v"));
        }
    }
    out
}

#[test]
fn update_from_join_fast_vs_forced_spill_parity_and_cursor_cleanup() {
    let (mut core, _req, _resp, _dir) = make_core();
    let coll = "uf_t";
    seed_base(
        &mut core,
        coll,
        1,
        vec![("k", Value::String("1".into())), ("v", Value::Integer(10))],
    );
    seed_base(
        &mut core,
        coll,
        2,
        vec![("k", Value::Integer(2)), ("v", Value::Integer(20))],
    );
    seed_base(
        &mut core,
        coll,
        3,
        vec![("k", Value::Null), ("v", Value::Integer(30))],
    );
    seed_base(
        &mut core,
        coll,
        4,
        vec![("k", Value::Integer(99)), ("v", Value::Integer(40))],
    );

    let pad = "p".repeat(70 * 1024);
    let src_rows = vec![
        row_bytes(vec![
            ("sk", Value::Integer(1)),
            ("sv", Value::Integer(101)),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::String("2".into())),
            ("sv", Value::Integer(202)),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Null),
            ("sv", Value::Integer(999)),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(11)),
            ("sv", Value::Integer(111)),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(12)),
            ("sv", Value::Integer(112)),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(13)),
            ("sv", Value::Integer(113)),
            ("pad", Value::String(pad)),
        ]),
    ];

    core.query_tuning.max_scan_result_bytes = 0;
    stage_pages(&mut core, TxnId::new(1), 1, "sk", vec![src_rows.clone()]);
    let fast_pages = collect_classify_pages(
        &mut core,
        TxnId::new(1),
        1,
        uf_op(coll, Vec::new(), None),
        32,
        false,
    )
    .expect("fast");
    assert!(
        fast_pages.len() > 1,
        "small max_part_bytes must page cursor"
    );

    // 80 KiB cap: per-partition budget is 64 KiB (< 70 KiB row -> forces spill),
    // while each 1-row partition fits under the 80 KiB materialize cap.
    core.query_tuning.max_scan_result_bytes = 80 * 1024;
    stage_pages(&mut core, TxnId::new(2), 2, "sk", vec![src_rows]);
    assert!(
        core.staged_sources
            .get(&(TxnId::new(2), 2))
            .expect("s")
            .any_spilled
    );
    let spill_pages = collect_classify_pages(
        &mut core,
        TxnId::new(2),
        2,
        uf_op(coll, Vec::new(), None),
        32,
        false,
    )
    .expect("spill");

    let expected = BTreeMap::from([(1, 101), (2, 202)]);
    assert_eq!(extract_updates_map(&fast_pages), expected);
    assert_eq!(extract_updates_map(&spill_pages), expected);
    assert!(!classify_spill_path(&core.data_dir, core.core_id, TxnId::new(2), 2).exists());
    assert!(core.classify_cursors.is_empty());
}

#[test]
fn merge_fast_vs_forced_spill_parity_and_stage_direct() {
    let (mut core, _req, _resp, _dir) = make_core();
    let coll = "mg_t";
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), coll.to_owned());
    seed_base(
        &mut core,
        coll,
        1,
        vec![("k", Value::Integer(1)), ("v", Value::Integer(10))],
    ); // matched update
    seed_base(
        &mut core,
        coll,
        2,
        vec![("k", Value::Integer(2)), ("v", Value::Integer(20))],
    ); // matched delete
    seed_base(
        &mut core,
        coll,
        3,
        vec![("k", Value::Integer(3)), ("v", Value::Integer(30))],
    ); // nmbs delete
    seed_base(
        &mut core,
        coll,
        4,
        vec![("k", Value::Null), ("v", Value::Integer(40))],
    ); // nmbs null-key delete

    let pad = "m".repeat(16 * 1024);
    let src_rows = vec![
        row_bytes(vec![
            ("sk", Value::String("1".into())),
            ("sv", Value::Integer(100)),
            ("act", Value::String("upd".into())),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(2)),
            ("sv", Value::Integer(0)),
            ("act", Value::String("del".into())),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(5)),
            ("sv", Value::Integer(500)),
            ("act", Value::String("ins".into())),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Null),
            ("sv", Value::Integer(600)),
            ("act", Value::String("ins".into())),
            ("pad", Value::String(pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(7)),
            ("sv", Value::Integer(700)),
            ("act", Value::String("ins".into())),
            ("pad", Value::String(pad)),
        ]),
    ];

    core.query_tuning.max_scan_result_bytes = 0;
    stage_pages(&mut core, TxnId::new(10), 1, "sk", vec![src_rows.clone()]);
    let fast = collect_classify_pages(
        &mut core,
        TxnId::new(10),
        1,
        merge_op(coll),
        64 * 1024,
        false,
    )
    .expect("fast merge");

    core.query_tuning.max_scan_result_bytes = 64 * 1024;
    stage_pages(&mut core, TxnId::new(11), 2, "sk", vec![src_rows.clone()]);
    let spill = collect_classify_pages(
        &mut core,
        TxnId::new(11),
        2,
        merge_op(coll),
        64 * 1024,
        false,
    )
    .expect("spill merge");

    let deletes_set = |pages: &[StagedClassifyPage]| -> Vec<u32> {
        let mut s: Vec<u32> = pages
            .iter()
            .flat_map(|p| p.deletes.iter().map(|(_, sur, _, _)| *sur))
            .collect();
        s.sort_unstable();
        s
    };
    let inserts_map = |pages: &[StagedClassifyPage]| -> BTreeMap<u64, i64> {
        pages
            .iter()
            .flat_map(|p| {
                p.inserts.iter().map(|(_, b, ord)| {
                    let v = doc_format::decode_document_value(b)
                        .expect("doc")
                        .get("v")
                        .and_then(Value::as_i64)
                        .expect("v");
                    (*ord, v)
                })
            })
            .collect()
    };

    assert_eq!(extract_updates_map(&fast), BTreeMap::from([(1, 100)]));
    assert_eq!(extract_updates_map(&spill), BTreeMap::from([(1, 100)]));
    assert_eq!(deletes_set(&fast), vec![2, 3, 4]);
    assert_eq!(deletes_set(&spill), vec![2, 3, 4]);
    let expected_ins = BTreeMap::from([(2, 500), (3, 600), (4, 700)]);
    assert_eq!(inserts_map(&fast), expected_ins);
    assert_eq!(inserts_map(&spill), expected_ins);

    // `stage_direct == true`: updates & deletes go into txn_overlays; inserts page back.
    stage_pages(&mut core, TxnId::new(12), 3, "sk", vec![src_rows]);
    let direct = collect_classify_pages(
        &mut core,
        TxnId::new(12),
        3,
        merge_op(coll),
        64 * 1024,
        true,
    )
    .expect("direct merge");
    let direct_affected: u64 = direct.iter().map(|p| p.direct_affected).sum();
    assert_eq!(direct_affected, 4);
    assert_eq!(inserts_map(&direct), expected_ins);
    let ov = core.txn_overlays.get(&TxnId::new(12)).expect("overlay");
    assert!(matches!(
        ov.get(&coll_key, 1).expect("g1").as_deref(),
        Some(Staged::Put(_))
    ));
    assert!(matches!(
        ov.get(&coll_key, 2).expect("g2").as_deref(),
        Some(Staged::Tombstone)
    ));
    assert!(matches!(
        ov.get(&coll_key, 3).expect("g3").as_deref(),
        Some(Staged::Tombstone)
    ));
    assert!(matches!(
        ov.get(&coll_key, 4).expect("g4").as_deref(),
        Some(Staged::Tombstone)
    ));
}

#[test]
fn grace_repartition_and_max_depth_and_duplicate_key_parity() {
    let (mut core, _req, _resp, _dir) = make_core();
    core.query_tuning.max_scan_result_bytes = 64 * 1024;
    let coll = "rep_t";
    // Find two distinct keys landing in the same bucket mod 64.
    let target_bucket =
        nodedb_query::partition_hash(&row_bytes(vec![("sk", Value::Integer(0))]), &["sk"]).unwrap()
            % 64;
    let k1 = 0i64;
    let mut k2 = 1i64;
    while (nodedb_query::partition_hash(&row_bytes(vec![("sk", Value::Integer(k2))]), &["sk"])
        .unwrap()
        % 64)
        != target_bucket
    {
        k2 += 1;
    }
    seed_base(
        &mut core,
        coll,
        1,
        vec![("k", Value::Integer(k1)), ("v", Value::Integer(1))],
    );
    seed_base(
        &mut core,
        coll,
        2,
        vec![("k", Value::Integer(k2)), ("v", Value::Integer(2))],
    );

    let pad40 = "r".repeat(40 * 1024);
    let colliding = vec![
        row_bytes(vec![
            ("sk", Value::Integer(k1)),
            ("sv", Value::Integer(11)),
            ("pad", Value::String(pad40.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(k2)),
            ("sv", Value::Integer(22)),
            ("pad", Value::String(pad40)),
        ]),
    ];
    stage_pages(&mut core, TxnId::new(20), 1, "sk", vec![colliding]);
    let pages = collect_classify_pages(
        &mut core,
        TxnId::new(20),
        1,
        uf_op(coll, Vec::new(), None),
        64 * 1024,
        false,
    )
    .expect("repartitioned join succeeds");
    assert_eq!(
        extract_updates_map(&pages),
        BTreeMap::from([(1, 11), (2, 22)])
    );

    // One single 70 KiB row > 64 KiB cap exceeds MAX_DEPTH -> ResourcesExhausted + cleans spill dir.
    let too_big = vec![row_bytes(vec![
        ("sk", Value::Integer(1)),
        ("sv", Value::Integer(9)),
        ("pad", Value::String("x".repeat(70 * 1024))),
    ])];
    stage_pages(&mut core, TxnId::new(21), 1, "sk", vec![too_big]);
    let err = collect_classify_pages(
        &mut core,
        TxnId::new(21),
        1,
        uf_op(coll, Vec::new(), None),
        64 * 1024,
        false,
    )
    .unwrap_err();
    assert_eq!(err, Some(ErrorCode::ResourcesExhausted));
    assert!(!source_spill_dir(&core.data_dir, core.core_id, TxnId::new(21), 1).exists());

    // Cross-type duplicate keys (`5` and `'5'`) fail identically on fast path & spill path even on empty target.
    let dup_pad = "d".repeat(20 * 1024);
    let dups = vec![
        row_bytes(vec![
            ("sk", Value::Integer(5)),
            ("sv", Value::Integer(1)),
            ("pad", Value::String(dup_pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::String("5".into())),
            ("sv", Value::Integer(2)),
            ("pad", Value::String(dup_pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(99)),
            ("sv", Value::Integer(3)),
            ("pad", Value::String(dup_pad.clone())),
        ]),
        row_bytes(vec![
            ("sk", Value::Integer(100)),
            ("sv", Value::Integer(4)),
            ("pad", Value::String(dup_pad)),
        ]),
    ];
    core.query_tuning.max_scan_result_bytes = 0;
    stage_pages(&mut core, TxnId::new(22), 1, "sk", vec![dups.clone()]);
    assert!(
        collect_classify_pages(
            &mut core,
            TxnId::new(22),
            1,
            uf_op("empty_dst", Vec::new(), None),
            64 * 1024,
            false
        )
        .is_err()
    );

    core.query_tuning.max_scan_result_bytes = 64 * 1024;
    stage_pages(&mut core, TxnId::new(23), 1, "sk", vec![dups]);
    assert!(
        collect_classify_pages(
            &mut core,
            TxnId::new(23),
            1,
            uf_op("empty_dst", Vec::new(), None),
            64 * 1024,
            false
        )
        .is_err()
    );
}

#[test]
fn strict_unique_returning_direct_and_reaper_cleanup() {
    let (mut core, _req, _resp, _dir) = make_core();
    let coll = "strict_u";
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("k", ColumnType::Int64),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("schema");
    let mut cfg = CollectionConfig::new(coll).with_storage_mode(StorageMode::Strict { schema });
    cfg.index_paths.push(IndexPath {
        unique: true,
        ..IndexPath::new("v")
    });
    core.seed_doc_configs(&[(
        (DatabaseId::DEFAULT, TenantId::new(TID), coll.to_owned()),
        cfg,
    )]);
    core.maintain_registered_paths_for_test();

    let docs = vec![
        (
            "r1".into(),
            row_bytes(vec![
                ("id", Value::String("r1".into())),
                ("k", Value::Integer(1)),
                ("v", Value::Integer(10)),
            ]),
        ),
        (
            "r2".into(),
            row_bytes(vec![
                ("id", Value::String("r2".into())),
                ("k", Value::Integer(2)),
                ("v", Value::Integer(20)),
            ]),
        ),
    ];
    let resp = core.execute_document_batch_insert(
        &make_default_task(),
        DocumentBatchInsertParams {
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            tid: TID,
            collection: coll,
            documents: &docs,
            surrogates: &[Surrogate(1), Surrogate(2)],
            if_absent: false,
            returning: None,
            rls_filters: &[],
            resolved_sum_targets: &[],
            deferred_sum_targets: &[],
            valid_times: &[Default::default(); 2],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    // Valid RETURNING update on strict row 1.
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
            ReturningItem::Column {
                name: "v".into(),
                alias: None,
            },
        ]),
        precommit: None,
    };
    stage_pages(
        &mut core,
        TxnId::new(30),
        1,
        "sk",
        vec![vec![row_bytes(vec![
            ("sk", Value::Integer(1)),
            ("sv", Value::Integer(30)),
        ])]],
    );
    let pages = collect_classify_pages(
        &mut core,
        TxnId::new(30),
        1,
        uf_op(coll, Vec::new(), Some(spec)),
        64 * 1024,
        true,
    )
    .expect("direct returning");
    assert_eq!(pages[0].direct_affected, 1);
    let ret: RowsPayload =
        zerompk::from_msgpack(&pages[0].direct_returning[0]).expect("rows payload");
    assert_eq!(ret.rows.len(), 1);
    assert_eq!(ret.rows[0][0].0, Value::String("r1".into()));
    assert_eq!(ret.rows[0][1].0, Value::Integer(30));

    // Conflict against committed unique row 2 (v = 20) triggers RejectedConstraint.
    stage_pages(
        &mut core,
        TxnId::new(31),
        1,
        "sk",
        vec![vec![row_bytes(vec![
            ("sk", Value::Integer(1)),
            ("sv", Value::Integer(20)),
        ])]],
    );
    let err = collect_classify_pages(
        &mut core,
        TxnId::new(31),
        1,
        uf_op(coll, Vec::new(), None),
        64 * 1024,
        true,
    )
    .unwrap_err();
    assert!(
        matches!(err, Some(ErrorCode::RejectedConstraint { ref constraint, .. }) if constraint == "unique")
    );

    // Lease reaper collects expired source-only stage & unread ClassifyCursor.
    core.query_tuning.max_scan_result_bytes = 64 * 1024;
    let src_pad = "l".repeat(70 * 1024);
    stage_pages(
        &mut core,
        TxnId::new(40),
        1,
        "sk",
        vec![vec![row_bytes(vec![
            ("sk", Value::Integer(1)),
            ("pad", Value::String(src_pad)),
        ])]],
    );

    core.query_tuning.max_scan_result_bytes = 0;
    stage_pages(
        &mut core,
        TxnId::new(41),
        1,
        "sk",
        vec![vec![
            row_bytes(vec![("sk", Value::Integer(1)), ("sv", Value::Integer(51))]),
            row_bytes(vec![("sk", Value::Integer(2)), ("sv", Value::Integer(52))]),
        ]],
    );
    let task = make_default_task();
    let p0_resp = core.dispatch_meta(
        &task,
        TID,
        &MetaOp::ClassifyStagedWrite {
            txn_id: TxnId::new(41),
            stage_id: 1,
            op: Box::new(uf_op(coll, Vec::new(), None)),
            part: 0,
            max_part_bytes: 16, // tiny cap forces ClassifyCursor spill
            stage_direct: false,
        },
    );
    assert_eq!(p0_resp.status, Status::Ok);
    assert!(core.classify_cursors.contains_key(&(TxnId::new(41), 1)));

    let stamp = core.hlc.peek();
    core.hlc.update_from_remote(stamp + OVERLAY_LEASE_NS + 1);
    core.reap_expired_overlays();
    assert!(!core.staged_sources.contains_key(&(TxnId::new(40), 1)));
    assert!(!core.classify_cursors.contains_key(&(TxnId::new(41), 1)));
    assert!(!source_spill_dir(&core.data_dir, core.core_id, TxnId::new(40), 1).exists());
    assert!(!classify_spill_path(&core.data_dir, core.core_id, TxnId::new(41), 1).exists());
}

#[test]
fn grace_merge_repartition_preserves_not_matched_by_source_rows() {
    let (mut core, _req, _resp, _dir) = make_core();
    let coll = "merge_nmbs_repart";
    // Target has distinct keys so after grace repartitioning some target rows
    // fall into sub-partitions whose source sub-partition is empty.
    for i in 1..=20u32 {
        seed_base(
            &mut core,
            coll,
            i,
            vec![
                ("id", Value::Integer(i as i64)),
                ("state", Value::String("old".into())),
            ],
        );
    }

    // Only a subset of keys exist on the source, padded to force repartitioning
    // under a tight memory budget.
    let pad = "p".repeat(1024);
    let src_rows: Vec<Vec<u8>> = (1..=4i64)
        .map(|k| {
            row_bytes(vec![
                ("id", Value::Integer(k)),
                ("pad", Value::String(pad.clone())),
            ])
        })
        .collect();
    core.query_tuning.max_scan_result_bytes = 2048;
    let txn_id = TxnId::new(77);
    stage_pages(&mut core, txn_id, 1, "id", vec![src_rows]);

    let merge_op = DocumentOp::Merge {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, coll),
        source: dummy_source(),
        source_alias: "s".into(),
        target_join_col: "id".into(),
        source_join_col: "id".into(),
        clauses: vec![MergeClauseOp {
            kind: MergeClauseKind::NotMatchedBySource,
            extra_predicate: Vec::new(),
            action: MergeActionOp::Update {
                updates: vec![(
                    "state".into(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::String("nmbs".into())).expect("lit"),
                    ),
                )],
            },
        }],
        returning: None,
        resolved_inserts: None,
        resolved_insert_identities: Vec::new(),
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time: SystemTimeScope::Current,
    };

    let pages = collect_classify_pages(&mut core, txn_id, 1, merge_op, 0, false).expect("classify");
    let mut updated_ids: Vec<u32> = pages
        .into_iter()
        .flat_map(|p| p.updates)
        .map(|(_, sur, _, _, _)| sur)
        .collect();
    updated_ids.sort();
    // Every target row 5..=20 has no matching source row and must be classified.
    assert_eq!(updated_ids.len(), 16, "got {updated_ids:?}");
}
