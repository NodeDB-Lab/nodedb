use nodedb_physical::physical_plan::{EnforcementOptions, StorageMode, TimeseriesSchema};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::timeseries::{TimeseriesApplyMode, TimeseriesIngestExec};
use crate::types::{DatabaseId, TenantId};

const TID: u64 = 1;
const COLLECTION: &str = "metrics";

fn key() -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    )
}

fn register(core: &mut CoreLoop, last_value_cache: bool, hlc: u64) -> Status {
    register_with_policy(core, last_value_cache, hlc, None)
}

fn register_with_policy(
    core: &mut CoreLoop,
    last_value_cache: bool,
    hlc: u64,
    conflict_policy: Option<&str>,
) -> Status {
    let schema = TimeseriesSchema {
        time_key: "timestamp".into(),
        columns: Vec::new(),
        partition_interval: "1h".into(),
        last_value_cache,
    };
    let task = make_default_task();
    core.execute_register_document_collection(
        &task,
        RegisterDocumentCollectionParams {
            tid: TID,
            collection: COLLECTION,
            indexes: &[],
            crdt_enabled: false,
            storage_mode: &StorageMode::Schemaless,
            enforcement: &EnforcementOptions::default(),
            bitemporal: false,
            conflict_policy,
            timeseries: Some(&schema),
            vector_primary: None,
            vector_fields: &[],
            declared_columns: &[],
            declared_key: None,
            text_fields: &nodedb_physical::physical_plan::TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::new(hlc, 0),
            digest: 0,
            added_columns: &[],
            pending: None,
        },
    )
    .status
}

/// One flushed partition, with its directory then removed: the registry
/// lists it, so a last-value cache build does not read.
fn unreadable_partition(core: &mut CoreLoop) {
    let task = make_default_task();
    let ingested = core.execute_timeseries_ingest(TimeseriesIngestExec {
        task: &task,
        tid: TenantId::new(TID),
        collection: COLLECTION,
        payload: b"metrics,host=a value=1i 1000000000",
        format: "ilp",
        wal_lsn: Some(1),
        provenance: None,
        mode: TimeseriesApplyMode::Immediate,
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: &[],
    });
    assert_eq!(ingested.status, Status::Ok, "{:?}", ingested.error_code);
    core.flush_ts_collection(TenantId::new(TID), DatabaseId::DEFAULT, COLLECTION, 0)
        .expect("flush");
    let ts_dir = core.ts_dir_of(&key());
    let dirs: Vec<String> = core
        .ts_registries
        .get(&key())
        .expect("registry")
        .current_partitions()
        .map(|entry| entry.dir_name.clone())
        .collect();
    assert!(!dirs.is_empty(), "the flush wrote a partition");
    for dir in dirs {
        std::fs::remove_dir_all(ts_dir.join(dir)).expect("remove partition");
    }
}

/// A register refused by its cache build leaves the prior config. The new
/// config stays out, with its cache flag and incarnation.
#[test]
fn a_refused_register_restores_the_prior_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    assert_eq!(register(&mut core, false, 1), Status::Ok);
    unreadable_partition(&mut core);

    assert_ne!(register(&mut core, true, 2), Status::Ok);

    let config = core.doc_configs.get(&key()).expect("prior config");
    assert_eq!(config.incarnation, nodedb_types::Hlc::new(1, 0));
    let schema = config.timeseries.as_ref().expect("timeseries schema");
    assert!(!schema.last_value_cache);
}

fn policy_json(policy: nodedb_crdt::policy::CollectionPolicy) -> String {
    sonic_rs::to_string(&policy).expect("policy json")
}

fn registered_policy(core: &CoreLoop) -> Option<String> {
    core.crdt_engines
        .get(&(DatabaseId::DEFAULT, TenantId::new(TID)))
        .expect("the register made the engine")
        .registered_collection_policy(COLLECTION)
        .map(policy_json)
}

/// A refused register leaves the policy it found. Every refusal after the
/// policy applies runs this one undo, a failed incarnation bind included.
#[test]
fn a_refused_register_restores_the_prior_policy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let prior = policy_json(nodedb_crdt::policy::CollectionPolicy::ephemeral());
    let refused = policy_json(nodedb_crdt::policy::CollectionPolicy::strict());
    assert_ne!(prior, refused);
    assert_eq!(
        register_with_policy(&mut core, false, 1, Some(&prior)),
        Status::Ok
    );
    unreadable_partition(&mut core);

    assert_ne!(
        register_with_policy(&mut core, true, 2, Some(&refused)),
        Status::Ok
    );

    assert_eq!(registered_policy(&core), Some(prior));
}

/// A refused register that found no policy leaves none.
#[test]
fn a_refused_register_removes_the_policy_it_set() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    assert_eq!(register(&mut core, false, 1), Status::Ok);
    unreadable_partition(&mut core);
    let refused = policy_json(nodedb_crdt::policy::CollectionPolicy::strict());

    assert_ne!(
        register_with_policy(&mut core, true, 2, Some(&refused)),
        Status::Ok
    );

    assert_eq!(registered_policy(&core), None);
}

/// Register a CRDT document collection named `COLLECTION` with the given
/// bitemporal flag.
fn register_crdt(core: &mut CoreLoop, bitemporal: bool) -> Status {
    let task = make_default_task();
    core.execute_register_document_collection(
        &task,
        RegisterDocumentCollectionParams {
            tid: TID,
            collection: COLLECTION,
            indexes: &[],
            crdt_enabled: true,
            storage_mode: &StorageMode::Schemaless,
            enforcement: &EnforcementOptions::default(),
            bitemporal,
            conflict_policy: None,
            timeseries: None,
            vector_primary: None,
            vector_fields: &[],
            declared_columns: &[],
            declared_key: None,
            text_fields: &nodedb_physical::physical_plan::TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::new(1, 0),
            digest: 0,
            added_columns: &[],
            pending: None,
        },
    )
    .status
}

fn config_marks_bitemporal(core: &CoreLoop) -> bool {
    core.doc_configs
        .get(&key())
        .expect("registered config")
        .bitemporal
}

/// The bitemporal flag lives on the collection config only. A register on
/// a present engine records it, and a re-register with `false` clears it.
/// The undo puts the replaced config back.
#[test]
fn register_records_the_bitemporal_flag_on_the_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("crdt engine");

    assert_eq!(register_crdt(&mut core, true), Status::Ok);
    assert!(config_marks_bitemporal(&core));
    let bitemporal_config = core.doc_configs.get(&key()).cloned();

    assert_eq!(register_crdt(&mut core, false), Status::Ok);
    assert!(!config_marks_bitemporal(&core));

    core.undo_register(key(), bitemporal_config, None);
    assert!(config_marks_bitemporal(&core));
}

/// A first register refused by its cache build installs no config.
#[test]
fn a_refused_first_register_installs_no_config() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    assert_eq!(register(&mut core, false, 1), Status::Ok);
    unreadable_partition(&mut core);
    core.doc_configs.remove(&key());

    assert_ne!(register(&mut core, true, 2), Status::Ok);

    assert!(!core.doc_configs.contains_key(&key()));
}
