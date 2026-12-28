use super::{ConvertContext, PlanningPurpose, is_metadata_refusal};
use std::sync::{Arc, RwLock};

use crate::control::security::credential::CredentialStore;
use crate::control::surrogate::SurrogateAssigner;
use crate::control::surrogate::registry::SurrogateRegistry;
use crate::control::surrogate::wal_appender::{NoopWalAppender, SurrogateWalAppender};
use crate::types::{DatabaseId, TenantId};

fn context(purpose: PlanningPurpose, assigner: Arc<SurrogateAssigner>) -> ConvertContext {
    ConvertContext {
        purpose,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: assigner,
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 0,
        shuffle_agg_threshold: 0,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
    }
}

#[test]
fn require_execute_in_metadata_planning_answers_the_deferral_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials =
        Arc::new(CredentialStore::open(&dir.path().join("system.redb")).expect("credential store"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    let assigner = Arc::new(SurrogateAssigner::new(registry, credentials, wal));
    let metadata = context(PlanningPurpose::Metadata, Arc::clone(&assigner));
    let error = metadata.require_execute("CREATE ARRAY").unwrap_err();
    assert!(is_metadata_refusal(&error));
    assert!(!is_metadata_refusal(&crate::Error::PlanError {
        detail: "syntax error".into()
    }));
    let execute = context(PlanningPurpose::Execute, assigner);
    assert!(execute.require_execute("CREATE ARRAY").is_ok());
}

#[test]
fn metadata_surrogate_planning_never_creates_a_mapping_or_advances_counter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials =
        Arc::new(CredentialStore::open(&dir.path().join("system.redb")).expect("credential store"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    let assigner = Arc::new(SurrogateAssigner::new(
        Arc::clone(&registry),
        credentials,
        wal,
    ));
    let metadata = context(PlanningPurpose::Metadata, Arc::clone(&assigner));

    assert_eq!(
        metadata
            .surrogate_for_pk(metadata.collection_key("users"), b"new-user")
            .unwrap()
            .as_u32(),
        0
    );
    assert_eq!(
        metadata
            .fresh_surrogate(metadata.collection_key("users"))
            .unwrap()
            .0
            .as_u32(),
        0
    );
    assert_eq!(
        assigner
            .lookup_bound(
                nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users"),
                TenantId::new(1),
                b"new-user",
            )
            .unwrap(),
        None
    );
    assert_eq!(registry.read().expect("registry").current_hwm(), 0);
    assert!(metadata.prefetched.take_misses().is_empty());
}

/// Execute conversion never draws: an unanswered key plans with the
/// placeholder and is recorded for the bind step, and the registry stays
/// untouched.
#[test]
fn execute_conversion_records_unanswered_keys_instead_of_drawing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials =
        Arc::new(CredentialStore::open(&dir.path().join("system.redb")).expect("credential store"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    let assigner = Arc::new(SurrogateAssigner::new(
        Arc::clone(&registry),
        credentials,
        wal,
    ));
    let execute = context(PlanningPurpose::Execute, Arc::clone(&assigner));
    let users = execute.collection_key("users");

    assert_eq!(
        execute
            .surrogate_for_pk(users, b"new-user")
            .unwrap()
            .as_u32(),
        0
    );
    assert_eq!(execute.fresh_surrogate(users).unwrap().0.as_u32(), 0);
    // A single node's catalog miss is the answer: no lookup is recorded.
    assert_eq!(
        execute.surrogate_for_existing_pk(users, b"ghost").unwrap(),
        None
    );
    assert_eq!(registry.read().expect("registry").current_hwm(), 0);

    let misses = execute.prefetched.take_misses();
    assert_eq!(misses.len(), 2);
    let (key, recorded) = misses.iter().next().expect("one collection");
    assert_eq!(key.name(), "users");
    assert!(recorded.binds.contains(b"new-user".as_slice()));
    assert!(recorded.lookups.is_empty());
    assert_eq!(recorded.fresh, 1);
    assert!(execute.prefetched.take_misses().is_empty());
}

#[test]
fn unresolved_dml_selection_fails_closed_on_execute_conversion() {
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials =
        Arc::new(CredentialStore::open(&dir.path().join("system.redb")).expect("credential store"));
    let registry = Arc::new(RwLock::new(SurrogateRegistry::new()));
    let wal: Arc<dyn SurrogateWalAppender> = Arc::new(NoopWalAppender);
    let assigner = Arc::new(SurrogateAssigner::new(registry, credentials, wal));
    let execute = context(PlanningPurpose::Execute, assigner);
    let sel = nodedb_sql::types::DmlSelectionQuery {
        query: Box::new(nodedb_sql::types::SqlPlan::ConstantResult {
            columns: vec!["id".into()],
            values: vec![nodedb_sql::types::SqlValue::String("a".into())],
            cast_types: vec![None],
            volatile: false,
        }),
        key_columns: vec!["id".into()],
        residual_filters: Vec::new(),
    };
    let plan = nodedb_sql::types::SqlPlan::Update {
        collection: "users".into(),
        engine: nodedb_sql::types::EngineType::DocumentStrict,
        assignments: Vec::new(),
        valid_time: Default::default(),
        filters: Vec::new(),
        target_keys: Vec::new(),
        returning: None,
        volatile_defaults: false,
        selection_query: Some(sel),
    };
    let err = super::convert_one(&plan, TenantId::new(1), &execute)
        .expect_err("unresolved selection_query must fail closed");
    assert!(matches!(err, crate::Error::PlanError { .. }), "{err:?}");
}
