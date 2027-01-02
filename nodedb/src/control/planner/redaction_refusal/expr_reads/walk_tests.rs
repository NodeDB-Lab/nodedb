use nodedb_physical::physical_plan::{ClusterArrayOp, QueryOp};
use nodedb_types::SystemTimeScope;

use super::*;
use crate::control::security::credential::CredentialStore;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

/// The walk reaches an array read under a post-processing tail, the shape
/// `SELECT x FROM ARRAY_SLICE(...) WHERE secret > 0` plans to.
#[test]
fn the_walk_refuses_an_array_read_under_a_tail() {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "p".to_string(),
        tenant_id: 1,
        collection: "grid".to_string(),
        display_collection: "grid".to_string(),
        for_role: "support".to_string(),
        rules: vec![RedactionRule {
            field: "secret".to_string(),
            mode: RedactionMode::Hash,
        }],
    });
    let slice = PhysicalPlan::ClusterArray(ClusterArrayOp::Slice {
        array_id: nodedb_array::types::ArrayId::new(TenantId::new(1), "grid"),
        slice_msgpack: Vec::new(),
        attr_projection: Vec::new(),
        limit: None,
        slice_tile_keys: Vec::new(),
        prefix_bits: 8,
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        zone_msgpack: Vec::new(),
        physical: false,
    });
    let tail = PhysicalPlan::Query(QueryOp::PostProcess {
        input: Box::new(slice),
        input_rows: Default::default(),
        filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
    });

    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let roles = vec!["support".to_string()];
    let ctx = RefusalCtx {
        store: &store,
        tenant_id: 1,
        roles: &roles,
        database_id: nodedb_types::DatabaseId::DEFAULT,
    };
    assert!(matches!(
        walk(&tail, &ctx, credentials.catalog()),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn nested_path_and_dot_prefixes_refuse_when_parent_field_is_redacted() {
    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};
    use nodedb_types::{DatabaseId, QualifiedCollection, Value};

    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "mask_profile".into(),
        tenant_id: 1,
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: "profile".into(),
            mode: RedactionMode::Hash,
        }],
    });
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let roles = vec!["support".to_string()];
    let ctx = RefusalCtx {
        store: &store,
        tenant_id: 1,
        roles: &roles,
        database_id: DatabaseId::DEFAULT,
    };

    for path in [
        "profile.ssn",
        "$.profile.ssn",
        "profile.contact.email",
        "u.profile.ssn",
        "profile[0].ssn",
    ] {
        assert!(
            ctx.field_is_redacted("users", path),
            "expected '{path}' to be treated as redacted under rule on 'profile'"
        );
    }
    assert!(!ctx.field_is_redacted("users", "public.name"));

    // A document scan filtering on nested `profile.ssn` must be refused.
    let filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "profile.ssn".into(),
        op: FilterOp::Eq,
        value: Value::String("123".into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode");
    let scan = PhysicalPlan::Document(DocumentOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        filters,
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: 0,
        offset: 0,
        distinct: false,
        system_time: SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    });
    assert!(matches!(
        walk(&scan, &ctx, credentials.catalog()),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn document_insert_and_upsert_ops_refuse_when_key_column_is_redacted() {
    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "mask_id".into(),
        tenant_id: 1,
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: nodedb_types::DEFAULT_IDENTITY_COLUMN.into(),
            mode: RedactionMode::Hash,
        }],
    });
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let roles = vec!["support".to_string()];
    let ctx = RefusalCtx {
        store: &store,
        tenant_id: 1,
        roles: &roles,
        database_id: DatabaseId::DEFAULT,
    };
    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "users");

    let ops = [
        DocumentOp::PointInsert {
            collection: coll.clone(),
            document_id: "k1".into(),
            value: Vec::new(),
            if_absent: false,
            surrogate: Surrogate(1),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_time: Default::default(),
        },
        DocumentOp::BatchInsert {
            collection: coll.clone(),
            documents: vec![("k1".into(), Vec::new())],
            if_absent: false,
            surrogates: vec![Surrogate(1)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_times: vec![Default::default()],
        },
        DocumentOp::Upsert {
            collection: coll.clone(),
            document_id: "k1".into(),
            value: Vec::new(),
            on_conflict_updates: Vec::new(),
            surrogate: Surrogate(1),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            valid_time: None,
            on_conflict_valid_time: Default::default(),
        },
        DocumentOp::BatchUpsert {
            collection: coll,
            documents: vec![("k1".into(), Vec::new())],
            surrogates: vec![Surrogate(1)],
            on_conflict_updates: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            valid_times: vec![None],
            on_conflict_valid_time: Default::default(),
        },
    ];
    for op in ops {
        let plan = PhysicalPlan::Document(op);
        assert!(matches!(
            walk(&plan, &ctx, credentials.catalog()),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }
}

#[test]
fn columnar_inserts_that_report_key_existence_refuse_when_key_column_is_redacted() {
    use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp, UpdateValue};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck};

    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "mask_id".into(),
        tenant_id: 1,
        collection: "metrics".into(),
        display_collection: "metrics".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: nodedb_types::DEFAULT_IDENTITY_COLUMN.into(),
            mode: RedactionMode::Hash,
        }],
    });
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let roles = vec!["support".to_string()];
    let ctx = RefusalCtx {
        store: &store,
        tenant_id: 1,
        roles: &roles,
        database_id: DatabaseId::DEFAULT,
    };
    let insert = |intent: ColumnarInsertIntent, on_conflict_updates: Vec<(String, UpdateValue)>| {
        PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
            payload: Vec::new(),
            format: "msgpack".into(),
            intent,
            on_conflict_updates,
            surrogates: Vec::new(),
            schema_bytes: Vec::new(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        })
    };

    let literal = UpdateValue::Literal(zerompk::to_msgpack_vec(&1i64).expect("encode"));
    for plan in [
        insert(ColumnarInsertIntent::InsertUnique, Vec::new()),
        insert(ColumnarInsertIntent::InsertIfAbsent, Vec::new()),
        insert(ColumnarInsertIntent::Put, vec![("v".into(), literal)]),
    ] {
        assert!(matches!(
            walk(&plan, &ctx, credentials.catalog()),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    // A plain insert or a whole-row overwrite reports nothing about the key.
    for intent in [ColumnarInsertIntent::Insert, ColumnarInsertIntent::Put] {
        assert!(walk(&insert(intent, Vec::new()), &ctx, credentials.catalog()).is_ok());
    }
}

#[test]
fn a_nested_path_under_a_renamed_column_names_it() {
    let renamed = ["p".to_string()];
    for path in [
        "p",
        "p.ssn",
        "p[0].ssn",
        "sub.p.ssn",
        "sub.p[0].ssn",
        "sub.p",
    ] {
        assert!(names_one_of(&renamed, path), "{path}");
    }
    for path in ["pp.ssn", "sub.q.ssn", "q[0]"] {
        assert!(!names_one_of(&renamed, path), "{path}");
    }
}
