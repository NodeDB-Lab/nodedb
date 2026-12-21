use super::*;
use crate::bridge::envelope::RowVersion;
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use nodedb_physical::physical_plan::ReturningSpec;
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_types::{QualifiedCollection, RowIdentity, Surrogate};

fn test_body(payload: Vec<u8>) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({"payload": payload})).expect("body")
}

fn installed_entry(
    surrogate: u32,
    identity: RowIdentity,
    payload: Vec<u8>,
    version: RowVersion,
) -> WriteSetEntry {
    let value = test_body(payload);
    let valid_interval = (version.valid_from_ms, version.valid_until_ms);
    WriteSetEntry::installed_put(
        surrogate,
        identity,
        InstalledDocument {
            canonical: value.clone(),
            stored: value.clone(),
            version,
            schema: std::sync::Arc::new(StorageMode::Schemaless),
            chain_head: None,
        },
        crate::types::document_event::DocumentPutEvent {
            new_value: value,
            old_value: None,
            valid_interval,
        },
    )
}

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

fn appender(wal: &WalManager) -> WalAppender<'_> {
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
}

/// Every `WriteGroup` record replay reads, with its LSN.
fn groups(wal: &WalManager) -> Vec<(u64, WriteGroupRecord)> {
    wal.sync().expect("sync wal");
    wal.replay()
        .expect("read wal")
        .into_iter()
        .filter(|r| RecordType::from_raw(r.logical_record_type()) == Some(RecordType::WriteGroup))
        .map(|r| {
            (
                r.header.lsn,
                WriteGroupRecord::from_bytes(&r.payload).expect("decode group record"),
            )
        })
        .collect()
}

/// The origin of a write whose forward record is at `lsn`.
fn forward(lsn: Lsn) -> GroupOrigin {
    GroupOrigin { lsn }
}

fn docs_target(origin: GroupOrigin) -> WriteSetTarget<'static> {
    WriteSetTarget {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        collection: "docs",
        origin,
    }
}

fn put_forward(wal: &WalManager) -> Lsn {
    appender(wal)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"forward",
        )
        .expect("append forward")
}

#[test]
fn point_update_is_post_apply_redo() {
    let plan = PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: Vec::new(),
        updates: Vec::new(),
        returning: None::<ReturningSpec>,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    });
    assert_eq!(plan_post_apply_redo(&plan).as_deref(), Some("docs"));
}

#[test]
fn bulk_update_is_post_apply_redo() {
    let plan = PhysicalPlan::Document(DocumentOp::BulkUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        filters: Vec::new(),
        updates: Vec::new(),
        returning: None::<ReturningSpec>,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_time: Default::default(),
    });
    assert_eq!(plan_post_apply_redo(&plan).as_deref(), Some("docs"));
}

#[test]
fn point_get_is_not_post_apply_redo() {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });
    assert!(plan_post_apply_redo(&plan).is_none());
}

/// A put and a delete journal in one part, in the shapes the document
/// replay decodes, naming the forward record as origin.
#[test]
fn row_entries_journal_as_one_part_of_the_forward_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    let entries = vec![
        installed_entry(
            9,
            RowIdentity::from_user_key("order-1"),
            vec![1, 2, 3],
            crate::bridge::envelope::RowVersion::open(30),
        ),
        WriteSetEntry::delete(10, RowIdentity::for_surrogate(Surrogate::new(10)), 31),
    ];
    append_group_parts(appender(&wal), docs_target(forward(origin)), &entries)
        .expect("append")
        .expect("a part is appended");

    let parts = groups(&wal);
    assert_eq!(parts.len(), 1);
    let (_, part) = &parts[0];
    assert_eq!(part.group, WriteGroup::part_of(origin.as_u64(), 1, 1));
    let row = InstalledDocumentRedo::<u32>::decode(&part.ops[0].payload)
        .expect("decode")
        .expect("installed")
        .resolve(&part.schemas)
        .expect("witness");
    assert_eq!(
        (
            row.collection.as_str(),
            row.document_id.as_str(),
            row.image.stored,
            row.surrogate
        ),
        ("docs", "order-1", test_body(vec![1, 2, 3]), 9),
        "a declared key journals verbatim"
    );
    let (_, document_id, _prov, surrogate, sys_from) =
        zerompk::from_msgpack::<(String, String, Option<SyncProvenance>, u32, i64)>(
            &part.ops[1].payload,
        )
        .expect("decode delete");
    assert_eq!((document_id.as_str(), surrogate, sys_from), ("10", 10, 31));
}

/// An empty write set closes its group with one part with no rows.
#[test]
fn an_empty_write_set_closes_its_group() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    append_group_parts(appender(&wal), docs_target(forward(origin)), &[])
        .expect("append")
        .expect("the closing part is appended");
    let records = groups(&wal);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].1.group,
        WriteGroup::part_of(origin.as_u64(), 1, 1)
    );
    assert!(records[0].1.ops.is_empty());
}

/// A plan with a forward record journals it, then announces its group. A
/// point put that folds no sum target carries its row in its forward
/// record.
#[test]
fn a_forward_origin_is_announced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        value: vec![0x80],
        surrogate: Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None::<ReturningSpec>,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });
    let appended = append_group_origin(WalAppendRequest {
        wal: appender(&wal),
        event_source: crate::event::EventSource::User,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: &plan,
        credentials: None,
        now_override: None,
    })
    .expect("origin");
    let records = groups(&wal);
    assert_eq!(
        records.len(),
        1,
        "the announcement follows the forward record"
    );
    assert!(records[0].0 > appended.origin.lsn.as_u64());
    assert_eq!(
        records[0].1.group,
        WriteGroup::announcing(appended.origin.lsn.as_u64())
    );
    let mut membership = crate::wal::GroupMembership::default();
    membership.observe(records[0].0, records[0].1.group);
    assert_eq!(
        membership.broken_through(u64::MAX),
        vec![appended.origin.lsn.as_u64(), records[0].0],
        "an announced group without parts is broken, its announcement with it"
    );
}

/// Appending a planned group again with its present parts skipped adds
/// only the missing ones, with the same numbering.
#[test]
fn only_missing_parts_are_appended_again() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    let target = docs_target(forward(origin));
    let entries = vec![
        installed_entry(
            1,
            RowIdentity::from_user_key("a"),
            vec![1; 8],
            RowVersion::open(1),
        ),
        installed_entry(
            2,
            RowIdentity::from_user_key("t"),
            vec![2; 8],
            RowVersion::open(1),
        )
        .in_collection("totals".to_string()),
    ];
    let parts = plan_group_parts(&target, &entries, wal.max_payload()).expect("plan");
    let count = parts.count().expect("count");
    append_planned_parts(appender(&wal), &target, parts, |part| part == 1).expect("append");
    let records = groups(&wal);
    let expected = if count == 1 { 0 } else { 1 };
    assert_eq!(records.len(), expected);
    if let Some((_, record)) = records.first() {
        assert_eq!(record.group, WriteGroup::part_of(origin.as_u64(), 2, count));
    }
}

/// An opening origin always gets a part, which closes its group.
#[test]
fn an_opening_origin_with_no_rows_gets_a_closing_part() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::BulkUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        filters: Vec::new(),
        updates: Vec::new(),
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_time: Default::default(),
    });
    let appended = append_group_origin(WalAppendRequest {
        wal: appender(&wal),
        event_source: crate::event::EventSource::User,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: &plan,
        credentials: None,
        now_override: None,
    })
    .expect("origin");
    append_group_parts(appender(&wal), docs_target(appended.origin), &[]).expect("parts");

    let records = groups(&wal);
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].0, appended.origin.lsn.as_u64());
    assert!(records[0].1.group.opens() && records[0].1.ops.is_empty());
    assert_eq!(
        records[1].1.group,
        WriteGroup::part_of(appended.origin.lsn.as_u64(), 1, 1)
    );
    assert!(records[1].1.ops.is_empty());
}

/// A point delete journals its forward record inside the opening record.
#[test]
fn a_point_delete_opens_its_group_with_its_forward_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".into(),
        surrogate: Some(Surrogate::new(4)),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    });
    let appended = append_group_origin(WalAppendRequest {
        wal: appender(&wal),
        event_source: crate::event::EventSource::User,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: &plan,
        credentials: None,
        now_override: None,
    })
    .expect("origin");
    let records = groups(&wal);
    assert_eq!(records.len(), 1);
    assert_eq!(
        records[0].0,
        appended.origin.lsn.as_u64(),
        "the opening record is the group's origin"
    );
    assert!(appended.resolved_now_ms.is_none());
    let opening = &records[0].1;
    assert!(opening.group.opens());
    assert_eq!(opening.ops[0].record_type, RecordType::Delete as u32);
    let (_, document_id, _prov, surrogate) =
        zerompk::from_msgpack::<(String, String, Option<SyncProvenance>, u32)>(
            &opening.ops[0].payload,
        )
        .expect("decode delete");
    assert_eq!((document_id.as_str(), surrogate), ("d1", 4));
}

/// Entries of two vShards journal as two parts, each announcing both.
#[test]
fn entries_of_another_vshard_take_their_own_part() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    let target_collection = "totals";
    let entries = vec![
        installed_entry(
            1,
            RowIdentity::from_user_key("a"),
            vec![1],
            RowVersion::open(1),
        ),
        installed_entry(
            2,
            RowIdentity::from_user_key("t"),
            vec![2],
            RowVersion::open(1),
        )
        .in_collection(target_collection.to_string()),
    ];
    let expected =
        nodedb_types::CollectionKey::from_qualified_str(DatabaseId::DEFAULT, target_collection)
            .expect("key")
            .vshard();
    append_group_parts(appender(&wal), docs_target(forward(origin)), &entries).expect("append");
    wal.sync().expect("sync");
    let headers: Vec<(u32, WriteGroup)> = wal
        .replay()
        .expect("read")
        .into_iter()
        .filter(|r| RecordType::from_raw(r.logical_record_type()) == Some(RecordType::WriteGroup))
        .map(|r| {
            (
                r.header.vshard_id,
                WriteGroupRecord::from_bytes(&r.payload)
                    .expect("decode")
                    .group,
            )
        })
        .collect();
    let expected_parts = if expected == VShardId::new(0) { 1 } else { 2 };
    assert_eq!(headers.len(), expected_parts);
    assert!(
        headers
            .iter()
            .all(|(_, group)| group.parts as usize == expected_parts)
    );
    assert_eq!(headers.last().map(|(v, _)| *v), Some(expected.as_u32()));
}

/// A versioned image journals its version key, so replay installs the row
/// at the key the live write used.
#[test]
fn a_versioned_image_journals_its_version_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    let entries = vec![
        installed_entry(
            9,
            RowIdentity::from_user_key("r"),
            vec![1],
            RowVersion::open(1_000),
        ),
        WriteSetEntry::delete(10, RowIdentity::from_user_key("s"), 2_000),
    ];
    append_group_parts(appender(&wal), docs_target(forward(origin)), &entries).expect("append");

    let parts = groups(&wal);
    let row = InstalledDocumentRedo::<u32>::decode(&parts[0].1.ops[0].payload)
        .expect("decode")
        .expect("installed")
        .resolve(&parts[0].1.schemas)
        .expect("witness");
    assert_eq!(
        (
            row.surrogate,
            row.image.version.sys_from,
            row.image.version.valid_from_ms,
            row.image.version.valid_until_ms
        ),
        (9, 1_000, i64::MIN, i64::MAX)
    );
    let (_, _, _, surrogate, sys) =
        zerompk::from_msgpack::<(String, String, Option<SyncProvenance>, u32, i64)>(
            &parts[0].1.ops[1].payload,
        )
        .expect("decode versioned delete");
    assert_eq!((surrogate, sys), (10, 2_000));
}

/// A cancelled forward record is dropped from replay, and the part that
/// replaces it is appended before the marker.
#[test]
fn a_cancelled_forward_record_is_dropped_after_its_part() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    let entries = vec![
        installed_entry(
            9,
            RowIdentity::from_user_key("r"),
            vec![7],
            RowVersion::open(5),
        ),
        WriteSetEntry::cancel_forward(9, RowIdentity::from_user_key("r")),
    ];
    let last = append_group_parts(appender(&wal), docs_target(forward(origin)), &entries)
        .expect("append")
        .expect("the part and the marker are appended");
    assert!(last > origin);

    wal.sync().expect("sync wal");
    let replayed = wal.replay().expect("read wal");
    assert!(
        !replayed.iter().any(|r| r.header.lsn == origin.as_u64()),
        "the forward record is cancelled"
    );
    assert_eq!(groups(&wal).len(), 1, "the part replays in its place");
}

/// A write that reports only a cancel closes its group and cancels its
/// origin.
#[test]
fn an_unapplied_write_closes_its_group_and_cancels_its_origin() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let origin = put_forward(&wal);
    append_group_parts(
        appender(&wal),
        docs_target(forward(origin)),
        &[WriteSetEntry::cancel_forward(
            9,
            RowIdentity::from_user_key("r"),
        )],
    )
    .expect("append");
    wal.sync().expect("sync wal");
    let replayed = wal.replay().expect("read wal");
    assert!(!replayed.iter().any(|r| r.header.lsn == origin.as_u64()));
    let records = groups(&wal);
    assert_eq!(records.len(), 1, "one closing part");
    assert!(records[0].1.ops.is_empty());
}
#[test]
fn installed_parts_carry_only_their_referenced_schema_witnesses() {
    let target = docs_target(forward(Lsn::new(4)));
    let schema = std::sync::Arc::new(StorageMode::Schemaless);
    let entries: Vec<_> = (1..=6)
        .map(|surrogate| {
            WriteSetEntry::installed_put(
                surrogate,
                RowIdentity::from_user_key(format!("r{surrogate}")),
                InstalledDocument {
                    canonical: vec![1; 200],
                    stored: vec![2; 200],
                    version: RowVersion::open(i64::from(surrogate)),
                    schema: schema.clone(),
                    chain_head: None,
                },
                crate::types::document_event::DocumentPutEvent {
                    new_value: vec![0x80],
                    old_value: None,
                    valid_interval: (i64::MIN, i64::MAX),
                },
            )
        })
        .collect();
    let parts = plan_group_parts(&target, &entries, 1800).expect("parts");
    assert!(parts.runs.len() > 1);
    let mut rows = Vec::new();
    for (_, ops, schemas) in parts.runs {
        assert_eq!(schemas, vec![StorageMode::Schemaless]);
        for op in ops {
            let row = InstalledDocumentRedo::<u32>::decode(&op.payload)
                .expect("decode")
                .expect("installed");
            assert_eq!(row.image.schema, 0);
            rows.push(row.resolve(&schemas).expect("witness").surrogate);
        }
    }
    assert_eq!(rows, vec![1, 2, 3, 4, 5, 6]);
}

/// A committed record that names no collection, such as one that only
/// publishes, opens a group, so its finished install leaves a part. It
/// is no row write. A Calvin slice that names none opens none.
#[test]
fn a_redo_with_no_collection_opens_a_group_and_writes_no_row() {
    let plan = |calvin: Option<nodedb_physical::physical_plan::CalvinInstall>| {
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
            redo: Vec::new(),
            collections: Vec::new(),
            sum_targets: Vec::new(),
            origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
            calvin,
            reads: Vec::new(),
            snapshot_ordinal: None,
            pins: Default::default(),
        })
    };
    assert_eq!(plan_record_group(&plan(None)), Some(String::new()));
    assert_eq!(plan_post_apply_redo(&plan(None)), None, "no row write");
    let calvin = nodedb_physical::physical_plan::CalvinInstall {
        epoch: 1,
        position: 0,
        epoch_system_ms: 1,
        reply: nodedb_physical::physical_plan::CalvinReplySpec::Frozen,
        user_write: false,
        mirror: false,
    };
    assert_eq!(plan_record_group(&plan(Some(calvin))), None);
}
