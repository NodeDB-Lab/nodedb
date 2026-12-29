// SPDX-License-Identifier: BUSL-1.1

//! Resolved document statements commit and publish one installed unit.

use nodedb_physical::physical_plan::{
    DocumentOp, DocumentResolvedMutation, MaterializedSumBinding, PhysicalPlan, ResolvedSumTarget,
};
use nodedb_query::expr::SqlExpr;
use nodedb_types::{
    DatabaseId, QualifiedCollection, RlsWriteCheck, StorageKey, Surrogate, TenantId,
};

use crate::bridge::dispatch::JournalGroup;
use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{
    make_core_with_dir, make_default_task, make_request,
};
use crate::data::executor::doc_format;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{CollectionConfig, IndexPath};
use crate::types::Lsn;
use crate::wal::WriteSetCapture;

const SOURCE: &str = "point_txns";
const TARGET: &str = "point_holders";
const TARGET_ID: Surrogate = Surrogate(4001);

fn key(id: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(id))
}

fn config_key(collection: &str) -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(1), collection.to_owned())
}

fn targets() -> Vec<ResolvedSumTarget> {
    vec![ResolvedSumTarget::new(TARGET, "a1", TARGET_ID)]
}

fn put(
    collection: &str,
    id: u32,
    value: serde_json::Value,
    precondition: Option<Vec<u8>>,
) -> DocumentResolvedMutation {
    DocumentResolvedMutation::Put {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: format!("row-{id}"),
        surrogate: Surrogate::new(id),
        pk_bytes: Vec::new(),
        value: doc_format::encode_to_msgpack(&value),
        precondition,
        precondition_valid_time: None,
        resolved_sum_targets: if collection == SOURCE {
            targets()
        } else {
            Vec::new()
        },
        valid_time: Default::default(),
    }
}

fn seed(core: &mut CoreLoop, mutations: &[DocumentResolvedMutation]) {
    let response = core.execute_document_resolved_write(
        &make_default_task(),
        1,
        mutations,
        b"seed",
        &RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(response.status, Status::Ok, "{response:?}");
}

fn apply(
    core: &mut CoreLoop,
    collection: &str,
    mutations: Vec<DocumentResolvedMutation>,
) -> Response {
    let mut request = make_request(PhysicalPlan::Document(DocumentOp::ResolvedWrite {
        mutations,
        response_payload: b"accepted".to_vec(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    }));
    request.wal_lsn = Some(Lsn::new(99));
    let task = ExecutionTask::new(request);
    let permit = core.begin_task_journal(
        &task,
        JournalGroup {
            origin: Lsn::new(99),
            collection: collection.to_owned(),
            apply_key: 0,
            commit_hlc: None,
            change_position: None,
        },
    );
    let mut response = core.execute_with_journal(&task, permit);
    core.finish_journalled_task(&task, &mut response)
        .expect("finish capture");
    response
}

fn versions(core: &CoreLoop, collection: &str) -> Vec<(StorageKey, i64, Option<Vec<u8>>)> {
    let mut rows = Vec::new();
    core.sparse
        .versioned_for_each_version(0, 1, collection, |key, ordinal, body| {
            rows.push((*key, ordinal, body.map(<[u8]>::to_vec)));
            Ok(())
        })
        .expect("history");
    rows
}

fn owners(core: &CoreLoop, collection: &str, field: &str, value: &str) -> Vec<StorageKey> {
    let encoded = crate::engine::sparse::btree_versioned::encode_text(value);
    core.sparse
        .versioned_index_lookup_as_of(0, 1, collection, field, &encoded, None)
        .expect("index")
}

#[test]
fn resolved_unique_handover_uses_the_complete_installed_statement() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _requests, _responses) = make_core_with_dir(directory.path());
    let collection = "resolved_codes";
    let mut config = CollectionConfig::new(collection);
    config.bitemporal = true;
    config.index_paths.push(IndexPath {
        unique: true,
        ..IndexPath::new("code")
    });
    core.doc_configs.insert(config_key(collection), config);
    core.maintain_registered_paths_for_test();
    seed(
        &mut core,
        &[
            put(collection, 1, serde_json::json!({"code": "A"}), None),
            put(collection, 2, serde_json::json!({"code": "B"}), None),
        ],
    );
    let first = core
        .sparse
        .get(0, 1, collection, &key(1))
        .expect("first row");
    let second = core
        .sparse
        .get(0, 1, collection, &key(2))
        .expect("second row");
    let response = apply(
        &mut core,
        collection,
        vec![
            put(collection, 1, serde_json::json!({"code": "B"}), first),
            put(collection, 2, serde_json::json!({"code": "A"}), second),
        ],
    );
    assert_eq!(response.status, Status::Ok, "{response:?}");
    assert_eq!(response.payload.as_bytes(), b"accepted");
    assert_eq!(response.write_set.len(), 2);
    assert_eq!(owners(&core, collection, "code", "A"), vec![key(2)]);
    assert_eq!(owners(&core, collection, "code", "B"), vec![key(1)]);
}

#[test]
fn resolved_late_refusal_restores_source_target_history_indexes_and_publication() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _requests, _responses) = make_core_with_dir(directory.path());
    assert!(crate::query::sum_target_is_co_resident(
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, SOURCE),
        TARGET,
    ));
    let mut config = CollectionConfig::new(SOURCE).with_index("amount");
    config.bitemporal = true;
    config.enforcement.hash_chain = true;
    config.enforcement.append_only = true;
    config.enforcement.materialized_sum_sources = vec![MaterializedSumBinding {
        target_collection: TARGET.to_owned(),
        target_column: "balance".into(),
        join_column: "account_id".into(),
        value_expr: SqlExpr::Column("amount".into()),
        declared_primary_key: None,
    }];
    core.doc_configs.insert(config_key(SOURCE), config);
    core.doc_configs.insert(
        config_key(TARGET),
        CollectionConfig::new(TARGET).with_index("balance"),
    );
    core.maintain_registered_paths_for_test();
    core.sparse
        .put(
            0,
            1,
            TARGET,
            &StorageKey::for_surrogate(TARGET_ID),
            &doc_format::encode_to_msgpack(&serde_json::json!({"id": "a1", "balance": "0"})),
            1,
        )
        .expect("target seed");
    seed(
        &mut core,
        &[put(
            SOURCE,
            1,
            serde_json::json!({"account_id": "a1", "amount": 10}),
            None,
        )],
    );
    let source_before = versions(&core, SOURCE);
    let target_before = versions(&core, TARGET);
    let heads_before = core.chain.heads.clone();
    let head_before = core.sparse.get_chain_head(0, 1, SOURCE).expect("head");
    let source_indexes: Vec<_> = ["10", "5"]
        .into_iter()
        .map(|value| owners(&core, SOURCE, "amount", value))
        .collect();
    let target_indexes: Vec<_> = ["10", "15"]
        .into_iter()
        .map(|value| owners(&core, TARGET, "balance", value))
        .collect();
    let prior = core.sparse.get(0, 1, SOURCE, &key(1)).expect("prior");
    let (mut producers, mut consumers) = crate::event::bus::create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    let mut events = consumers.pop().expect("consumer");
    let response = apply(
        &mut core,
        SOURCE,
        vec![
            put(
                SOURCE,
                2,
                serde_json::json!({"account_id": "a1", "amount": 5}),
                None,
            ),
            DocumentResolvedMutation::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, SOURCE),
                document_id: "row-1".into(),
                surrogate: Surrogate::new(1),
                pk_bytes: Vec::new(),
                precondition: prior,
                precondition_valid_time: None,
                resolved_sum_targets: targets(),
            },
        ],
    );
    assert_eq!(response.status, Status::Error, "{response:?}");
    assert!(matches!(
        response.error_code.as_deref(),
        Some(ErrorCode::AppendOnlyViolation { .. })
    ));
    assert!(response.write_set.is_empty());
    assert!(events.try_recv().is_none());
    assert_eq!(versions(&core, SOURCE), source_before);
    assert_eq!(versions(&core, TARGET), target_before);
    assert_eq!(core.chain.heads, heads_before);
    assert!(core.chain.intents.is_empty());
    assert_eq!(
        core.sparse.get_chain_head(0, 1, SOURCE).expect("head"),
        head_before
    );
    assert_eq!(
        ["10", "5"]
            .into_iter()
            .map(|value| owners(&core, SOURCE, "amount", value))
            .collect::<Vec<_>>(),
        source_indexes
    );
    assert_eq!(
        ["10", "15"]
            .into_iter()
            .map(|value| owners(&core, TARGET, "balance", value))
            .collect::<Vec<_>>(),
        target_indexes
    );
    assert!(core.doc_cache.get(0, 1, SOURCE, &key(2)).is_none());
    assert!(
        core.doc_cache
            .get(0, 1, TARGET, &StorageKey::for_surrogate(TARGET_ID))
            .is_none()
    );
    let captures = core.sparse.load_write_set_captures().expect("captures");
    assert_eq!(captures.len(), 1);
    let capture = WriteSetCapture::from_bytes(&captures[0].1).expect("capture");
    assert!(capture.entries.is_empty());
}

#[test]
fn resolve_point_update_matched_nothing_returns_empty_returning_payload() {
    use nodedb_physical::physical_plan::{ReturningColumns, ReturningItem, ReturningSpec};

    let directory = tempfile::tempdir().expect("directory");
    let (core, _requests, _responses) = make_core_with_dir(directory.path());
    let task = make_default_task();
    let returning = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
            ReturningItem::Column {
                name: "n".into(),
                alias: None,
            },
        ]),
        precommit: None,
    };

    for surrogate in [None, Some(Surrogate::new(999))] {
        let outcome = core
            .resolve_point_update(
                &task,
                super::point::ResolvePointUpdate {
                    tid: 1,
                    collection: "items",
                    document_id: "missing",
                    surrogate,
                    updates: &[],
                    returning: Some(&returning),
                    rls_filters: &[],
                    rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                    resolved_sum_targets: &[],
                    declared_primary_key: None,
                    valid_time: Default::default(),
                },
            )
            .expect("resolve point update");
        assert!(outcome.mutations.is_empty());
        let reply: crate::data::executor::response_codec::ReturningRowsReply =
            zerompk::from_msgpack(&outcome.response_payload).expect("RowsPayload");
        assert_eq!(reply.columns, ["id", "n"]);
        assert!(reply.rows.is_empty());
    }

    let plain = core
        .resolve_point_update(
            &task,
            super::point::ResolvePointUpdate {
                tid: 1,
                collection: "items",
                document_id: "missing",
                surrogate: None,
                updates: &[],
                returning: None,
                rls_filters: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                valid_time: Default::default(),
            },
        )
        .expect("resolve plain point update");
    assert!(plain.mutations.is_empty());
    let decoded: std::collections::HashMap<String, i64> =
        zerompk::from_msgpack(&plain.response_payload).expect("affected map");
    assert_eq!(decoded.get("affected"), Some(&0));
}

#[test]
fn resolved_write_refuses_concurrent_valid_time_drift_with_same_body() {
    use nodedb_physical::physical_plan::{UpdateValue, ValidTimeBounds, ValidTimeChange};

    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _requests, _responses) = make_core_with_dir(directory.path());
    let collection = "resolved_vt_drift";
    let mut config = CollectionConfig::new(collection);
    config.bitemporal = true;
    core.doc_configs.insert(config_key(collection), config);
    core.maintain_registered_paths_for_test();

    let initial_valid_time = ValidTimeBounds::new(1_000, 2_000).expect("valid interval");
    let concurrent_valid_time = ValidTimeBounds::new(3_000, 4_000).expect("valid interval");
    let body = serde_json::json!({"title": "unchanged"});
    seed(
        &mut core,
        &[DocumentResolvedMutation::Put {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            document_id: "row-1".into(),
            surrogate: Surrogate::new(1),
            pk_bytes: Vec::new(),
            value: doc_format::encode_to_msgpack(&body),
            precondition: None,
            precondition_valid_time: None,
            resolved_sum_targets: Vec::new(),
            valid_time: initial_valid_time,
        }],
    );

    let task = make_default_task();
    let updates = vec![(
        "title".to_owned(),
        UpdateValue::Literal(doc_format::encode_to_msgpack(&serde_json::json!("updated"))),
    )];
    let resolved = core
        .resolve_point_update(
            &task,
            super::point::ResolvePointUpdate {
                tid: 1,
                collection,
                document_id: "row-1",
                surrogate: Some(Surrogate::new(1)),
                updates: &updates,
                returning: None,
                rls_filters: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                valid_time: ValidTimeChange::default(),
            },
        )
        .expect("resolve point update");
    assert_eq!(resolved.mutations.len(), 1);
    assert_eq!(
        resolved.mutations[0].precondition_valid_time(),
        Some(initial_valid_time)
    );

    // Concurrent write keeps identical body bytes and changes only valid time.
    let stored_before = core
        .sparse
        .get(0, 1, collection, &key(1))
        .expect("stored row");
    seed(
        &mut core,
        &[DocumentResolvedMutation::Put {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            document_id: "row-1".into(),
            surrogate: Surrogate::new(1),
            pk_bytes: Vec::new(),
            value: doc_format::encode_to_msgpack(&body),
            precondition: stored_before.clone(),
            precondition_valid_time: Some(initial_valid_time),
            resolved_sum_targets: Vec::new(),
            valid_time: concurrent_valid_time,
        }],
    );
    assert_eq!(
        core.sparse
            .get(0, 1, collection, &key(1))
            .expect("stored row after valid-time change"),
        stored_before,
        "body bytes must be identical for this drift test"
    );

    let response = apply(&mut core, collection, resolved.mutations);
    assert_eq!(response.status, Status::Error, "{response:?}");
    assert!(matches!(
        response.error_code.as_deref(),
        Some(ErrorCode::OllpRetryRequired)
    ));
    assert_eq!(
        core.sparse
            .versioned_current_validity(0, 1, collection, &key(1))
            .expect("validity"),
        Some((
            concurrent_valid_time.from_ms,
            concurrent_valid_time.until_ms
        ))
    );
}
