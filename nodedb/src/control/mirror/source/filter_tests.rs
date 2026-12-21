use nodedb_cluster::encode_entry;
use nodedb_types::{MirrorCutMark, MirrorEntryStamp};

use super::*;
use crate::control::wal_replication::types::MirrorBarrier;

const DB: u64 = 1500;
const OTHER: u64 = 1501;

fn entry(database: u64, write: ReplicatedWrite) -> Vec<u8> {
    ReplicatedEntry::new(1, database, 2, write)
        .encode()
        .expect("encode")
}

fn put(database: u64) -> Vec<u8> {
    entry(
        database,
        ReplicatedWrite::PointPut {
            collection: "c".into(),
            document_id: "d".into(),
            value: vec![1],
            surrogate: 1,
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    )
}

fn barrier(mirror: Option<MirrorBarrier>) -> Vec<u8> {
    entry(
        DatabaseId::DEFAULT.as_u64(),
        ReplicatedWrite::CutBarrier {
            hlc: 1,
            restore_point: 0,
            capture: None,
            mirror,
        },
    )
}

#[test]
fn only_the_links_database_leaves() {
    assert!(data_entry_leaves(&put(DB), DB));
    assert!(!data_entry_leaves(&put(OTHER), DB));
}

#[test]
fn a_calvin_read_result_and_timeout_stay_home() {
    let result = entry(
        DB,
        ReplicatedWrite::CalvinReadResult {
            epoch: 1,
            position: 0,
            passive_vshard: 2,
            tenant_id: 1,
            values: Vec::new(),
            refused: false,
        },
    );
    assert!(!data_entry_leaves(&result, DB));
    let timeout = entry(
        DB,
        ReplicatedWrite::CalvinReadTimeout {
            epoch: 1,
            position: 0,
            tenant_id: 1,
        },
    );
    assert!(!data_entry_leaves(&timeout, DB));
}

#[test]
fn only_a_mirror_cuts_barrier_leaves() {
    let mark = MirrorCutMark {
        seq: 1,
        cap_ordinal: 1,
        metadata_index: 1,
        surrogate_hwm: 1,
    };
    assert!(data_entry_leaves(
        &barrier(Some(MirrorBarrier {
            mark,
            calvin_floors: Vec::new(),
        })),
        DB
    ));
    assert!(!data_entry_leaves(&barrier(None), DB));
}

#[test]
fn a_no_op_and_foreign_bytes_stay_home() {
    assert!(!data_entry_leaves(&[], DB));
    assert!(!data_entry_leaves(b"not an entry", DB));
}

/// This cluster is no source of a mirror's own entries.
#[test]
fn a_stamped_entry_and_a_seal_stay_home() {
    let mut stamped = ReplicatedEntry::new(
        1,
        DB,
        2,
        ReplicatedWrite::MirrorSeal {
            last: false,
            calvin_floors: Vec::new(),
        },
    );
    assert!(!data_entry_leaves(&stamped.encode().expect("encode"), DB));
    stamped.mirror = Some(MirrorEntryStamp {
        source_group: 0,
        source_index: 0,
        cut: 1,
        epoch: 1,
    });
    assert!(!data_entry_leaves(&stamped.encode().expect("encode"), DB));
}

fn drop_collection(database: u64) -> Vec<u8> {
    catalog_entry::encode(&CatalogEntry::DeactivateCollection {
        database_id: database,
        tenant_id: 1,
        name: "c".into(),
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    })
    .expect("encode")
}

fn ddl(payload: Vec<u8>) -> MetadataEntry {
    MetadataEntry::CatalogDdl { payload }
}

#[test]
fn only_the_databases_ddl_leaves_and_every_envelope_unwraps() {
    let mine = drop_collection(DB);
    let theirs = drop_collection(OTHER);
    let plain = encode_entry(&ddl(mine.clone())).expect("encode");
    assert_eq!(metadata_payloads(&plain, DB), vec![mine.clone()]);
    assert!(metadata_payloads(&plain, OTHER).is_empty());

    let batch = encode_entry(&MetadataEntry::Batch {
        entries: vec![
            ddl(theirs.clone()),
            MetadataEntry::DdlPrepared {
                token: 1,
                entry: Box::new(ddl(mine.clone())),
            },
        ],
    })
    .expect("encode");
    assert_eq!(metadata_payloads(&batch, DB), vec![mine]);
}

/// The audit envelope names who ran the DDL. Only the catalog entry leaves.
#[test]
fn an_audited_ddl_leaves_without_its_audit_fields() {
    let mine = drop_collection(DB);
    let audited = encode_entry(&MetadataEntry::CatalogDdlAudited {
        payload: mine.clone(),
        auth_user_id: "1".into(),
        auth_user_name: "operator".into(),
        sql_text: "DROP COLLECTION c".into(),
    })
    .expect("encode");
    let leaving = metadata_payloads(&audited, DB);
    assert_eq!(leaving, vec![mine]);
    assert!(
        !leaving[0]
            .windows(b"operator".len())
            .any(|window| window == b"operator")
    );
}

#[test]
fn a_source_drop_leaves_and_another_entry_stays_home() {
    let drop = catalog_entry::encode(&CatalogEntry::DeleteDatabase { db_id: DB }).expect("encode");
    let entry = encode_entry(&ddl(drop.clone())).expect("encode");
    assert_eq!(metadata_payloads(&entry, DB), vec![drop]);
    assert!(metadata_payloads(&entry, OTHER).is_empty());
    let mark = encode_entry(&MetadataEntry::ArchiveMark).expect("encode");
    assert!(metadata_payloads(&mark, DB).is_empty());
    assert!(metadata_payloads(b"not an entry", DB).is_empty());
}
