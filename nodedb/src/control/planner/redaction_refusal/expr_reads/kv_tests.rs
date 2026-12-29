use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, SortKeySpec};
use nodedb_query::expr::SqlExpr;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{
    CollectionType, DatabaseId, QualifiedCollection, SystemTimeScope, TenantId, Value,
};

use super::super::{RedactionReadCheck, refuse_redacted_expression_reads};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::credential::CredentialStore;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::redaction::{
    RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
};

fn readwrite_auth() -> AuthContext {
    let ident = AuthenticatedIdentity::new_regular(
        1,
        "tester",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    AuthContext::from_identity(&ident, "test".into())
}

fn scan_plan(
    db: DatabaseId,
    collection: &str,
    cursor: Vec<u8>,
    match_pattern: Option<&str>,
    filters: Vec<u8>,
    sort_keys: Vec<SortKeySpec>,
) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(db, collection),
        cursor,
        count: 10,
        filters,
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: match_pattern.map(str::to_string),
        sort_keys,
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
        sync_envelopes: false,
        include_cursor: false,
    })
}

fn policy(db: DatabaseId, collection: &str, field: &str) -> RedactionPolicy {
    let qualified = QualifiedCollection::new(db, collection);
    RedactionPolicy {
        name: format!("{collection}_{field}"),
        tenant_id: 1,
        collection: qualified.as_str().to_string(),
        display_collection: collection.to_string(),
        for_role: "readwrite".to_string(),
        rules: vec![RedactionRule {
            field: field.to_string(),
            mode: RedactionMode::Mask("***".to_string()),
        }],
    }
}

fn seed_declared_kv(catalog: &crate::control::security::catalog::SystemCatalog, db: DatabaseId) {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("email", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("note", ColumnType::String),
    ])
    .expect("kv schema");
    let mut coll = StoredCollection::stamped_for_test(1, "accounts", "owner");
    coll.collection_type = CollectionType::kv(schema);
    coll.declared_primary_key = vec!["email".to_string()];
    catalog.put_collection(db, &coll).expect("put accounts");
}

#[test]
fn literal_key_redaction_refuses_cursors_and_match_patterns() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let store = RedactionStore::new();
    let db = DatabaseId::new(3);
    store.create_policy(policy(db, "kv_raw", "key"));

    let auth = readwrite_auth();
    let check = RedactionReadCheck {
        auth: &auth,
        store: &store,
        catalog: credentials.catalog(),
    };

    // Unfiltered scan with empty cursor and None / "*" succeeds.
    assert!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "kv_raw", vec![], None, vec![], vec![]),
            TenantId::new(1),
            db,
            &check,
        )
        .is_ok()
    );
    assert!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "kv_raw", vec![], Some("*"), vec![], vec![]),
            TenantId::new(1),
            db,
            &check,
        )
        .is_ok()
    );

    // Both 4-byte slot-index cursor and 8-byte position cursor are refused.
    assert!(matches!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "kv_raw", vec![0, 0, 0, 1], None, vec![], vec![]),
            TenantId::new(1),
            db,
            &check,
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));
    assert!(matches!(
        refuse_redacted_expression_reads(
            &scan_plan(
                db,
                "kv_raw",
                vec![0, 0, 0, 0, 0, 0, 0, 1],
                None,
                vec![],
                vec![]
            ),
            TenantId::new(1),
            db,
            &check,
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    // Any match_pattern other than None / Some("*") is refused.
    for pattern in ["sec*", "?", ""] {
        assert!(matches!(
            refuse_redacted_expression_reads(
                &scan_plan(db, "kv_raw", vec![], Some(pattern), vec![], vec![]),
                TenantId::new(1),
                db,
                &check,
            ),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    // Point lookup on an unregistered KV collection with redacted "key" is refused.
    let get = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(db, "kv_raw"),
        key: b"k1".to_vec(),
        rls_filters: vec![],
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
    });
    assert!(matches!(
        refuse_redacted_expression_reads(&get, TenantId::new(1), db, &check),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

#[test]
fn declared_pk_redaction_refuses_cursors_patterns_and_key_aliases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let db = DatabaseId::DEFAULT;
    seed_declared_kv(credentials.catalog(), db);

    let store = RedactionStore::new();
    store.create_policy(policy(db, "accounts", "email"));
    let auth = readwrite_auth();
    let check = RedactionReadCheck {
        auth: &auth,
        store: &store,
        catalog: credentials.catalog(),
    };

    assert!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "accounts", vec![], Some("*"), vec![], vec![]),
            TenantId::new(1),
            db,
            &check,
        )
        .is_ok()
    );
    assert!(matches!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "accounts", vec![0, 0, 0, 2], None, vec![], vec![]),
            TenantId::new(1),
            db,
            &check,
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));
    assert!(matches!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "accounts", vec![], Some("alice*"), vec![], vec![]),
            TenantId::new(1),
            db,
            &check,
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    // Filter on either declared PK ("email") or its KV alias ("key") is refused.
    for field in ["email", "key"] {
        let filter_bytes = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: field.to_string(),
            op: FilterOp::Eq,
            value: Value::String("alice".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode filter");
        assert!(matches!(
            refuse_redacted_expression_reads(
                &scan_plan(db, "accounts", vec![], None, filter_bytes, vec![]),
                TenantId::new(1),
                db,
                &check,
            ),
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    // Sort on "key" alias is refused when declared PK is redacted.
    let sort_key = SortKeySpec {
        expr: SqlExpr::Column("key".into()),
        ascending: true,
        nulls_first: false,
    };
    assert!(matches!(
        refuse_redacted_expression_reads(
            &scan_plan(db, "accounts", vec![], None, vec![], vec![sort_key]),
            TenantId::new(1),
            db,
            &check,
        ),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    // Redaction on a non-key column permits key cursors and match patterns.
    let note_store = RedactionStore::new();
    note_store.create_policy(policy(db, "accounts", "note"));
    let note_check = RedactionReadCheck {
        auth: &auth,
        store: &note_store,
        catalog: credentials.catalog(),
    };
    assert!(
        refuse_redacted_expression_reads(
            &scan_plan(
                db,
                "accounts",
                vec![0, 0, 0, 1],
                Some("alice*"),
                vec![],
                vec![],
            ),
            TenantId::new(1),
            db,
            &note_check,
        )
        .is_ok()
    );

    let getset = PhysicalPlan::Kv(KvOp::GetSet {
        collection: QualifiedCollection::new(db, "accounts"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        new_value: b"v2".to_vec(),
        surrogate: nodedb_types::Surrogate(1),
        rls_filters: vec![],
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    // Redacted declared PK refuses GetSet key lookup; redacted value column permits it.
    assert!(matches!(
        refuse_redacted_expression_reads(&getset, TenantId::new(1), db, &check),
        Err(crate::Error::RejectedAuthz { .. })
    ));
    assert!(refuse_redacted_expression_reads(&getset, TenantId::new(1), db, &note_check).is_ok());

    // KV_CAS compares expected and returns current_value: refuses redacted key OR value.
    let cas = PhysicalPlan::Kv(KvOp::Cas {
        collection: QualifiedCollection::new(db, "accounts"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        expected: b"v1".to_vec(),
        new_value: b"v2".to_vec(),
        surrogate: nodedb_types::Surrogate(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(matches!(
        refuse_redacted_expression_reads(&cas, TenantId::new(1), db, &check),
        Err(crate::Error::RejectedAuthz { .. })
    ));
    assert!(matches!(
        refuse_redacted_expression_reads(&cas, TenantId::new(1), db, &note_check),
        Err(crate::Error::RejectedAuthz { .. })
    ));

    // Conditional KV inserts probe key existence and must refuse when the key is redacted.
    let kv_insert = PhysicalPlan::Kv(KvOp::Insert {
        collection: QualifiedCollection::new(db, "accounts"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: b"v1".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate(1),
        returning: None,
        rls_filters: vec![],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    });
    let kv_insert_if_absent = PhysicalPlan::Kv(KvOp::InsertIfAbsent {
        collection: QualifiedCollection::new(db, "accounts"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: b"v1".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate(1),
        returning: None,
        rls_filters: vec![],
    });
    let kv_upsert = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        collection: QualifiedCollection::new(db, "accounts"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        value: b"v1".to_vec(),
        ttl_ms: 0,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        updates: vec![],
        surrogate: nodedb_types::Surrogate(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: vec![],
    });
    for op in [&kv_insert, &kv_insert_if_absent, &kv_upsert] {
        assert!(matches!(
            refuse_redacted_expression_reads(op, TenantId::new(1), db, &check),
            Err(crate::Error::RejectedAuthz { .. })
        ));
        assert!(refuse_redacted_expression_reads(op, TenantId::new(1), db, &note_check).is_ok());
    }
}

#[test]
fn counter_transfer_and_ttl_ops_refuse_a_redacted_key() {
    use nodedb_physical::physical_plan::{KvCounterShape, KvDeclaredColumns, TransferAmount};

    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let db = DatabaseId::new(3);
    let key_store = RedactionStore::new();
    key_store.create_policy(policy(db, "kv_raw", "key"));
    let note_store = RedactionStore::new();
    note_store.create_policy(policy(db, "kv_raw", "note"));
    let auth = readwrite_auth();
    let key_check = RedactionReadCheck {
        auth: &auth,
        store: &key_store,
        catalog: credentials.catalog(),
    };
    let note_check = RedactionReadCheck {
        auth: &auth,
        store: &note_store,
        catalog: credentials.catalog(),
    };

    let coll = || QualifiedCollection::new(db, "kv_raw");
    let write_check = nodedb_types::RlsWriteCheck::NoPolicyApplies;
    // A raw counter reads any column, so a rule on `note` refuses it too.
    let counter = || KvCounterShape::Typed {
        column: Some("hits".to_string()),
        template: Vec::new(),
    };
    let ops = [
        KvOp::Incr {
            collection: coll(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            delta: 1,
            ttl_ms: 0,
            ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
            surrogate: nodedb_types::Surrogate(1),
            rls_write_check: write_check.clone(),
            shape: counter(),
        },
        KvOp::IncrFloat {
            collection: coll(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            delta: "1.5".to_string(),
            surrogate: nodedb_types::Surrogate(1),
            rls_write_check: write_check.clone(),
            shape: counter(),
        },
        KvOp::Transfer {
            collection: coll(),
            declared_columns: KvDeclaredColumns::none(),
            source_key: b"k1".to_vec(),
            dest_key: b"k2".to_vec(),
            field: "balance".to_string(),
            amount: TransferAmount::Float(1.0),
            debit_surrogate: nodedb_types::Surrogate(1),
            credit_surrogate: nodedb_types::Surrogate(2),
            rls_write_check: write_check.clone(),
        },
        KvOp::TransferItem {
            source_collection: coll(),
            dest_collection: coll(),
            declared_columns: KvDeclaredColumns::none(),
            item_key: b"k1".to_vec(),
            dest_key: b"k2".to_vec(),
            surrogate: nodedb_types::Surrogate(2),
            source_rls_write_check: write_check.clone(),
            dest_rls_write_check: write_check.clone(),
        },
        KvOp::Expire {
            collection: coll(),
            key: b"k1".to_vec(),
            ttl_ms: 1_000,
            rls_write_check: write_check.clone(),
        },
        KvOp::Persist {
            collection: coll(),
            key: b"k1".to_vec(),
            rls_write_check: write_check,
        },
    ];
    for op in ops {
        let plan = PhysicalPlan::Kv(op);
        assert!(
            matches!(
                refuse_redacted_expression_reads(&plan, TenantId::new(1), db, &key_check),
                Err(crate::Error::RejectedAuthz { .. })
            ),
            "{plan:?}"
        );
        assert!(
            refuse_redacted_expression_reads(&plan, TenantId::new(1), db, &note_check).is_ok(),
            "{plan:?}"
        );
    }
}

#[test]
fn a_move_refuses_a_redacted_destination_key_and_a_transfer_a_redacted_amount() {
    use nodedb_physical::physical_plan::{KvDeclaredColumns, TransferAmount};

    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let db = DatabaseId::new(3);
    let store = RedactionStore::new();
    store.create_policy(policy(db, "kv_dest", "key"));
    store.create_policy(policy(db, "kv_bank", "balance"));
    let auth = readwrite_auth();
    let check = RedactionReadCheck {
        auth: &auth,
        store: &store,
        catalog: credentials.catalog(),
    };
    let write_check = nodedb_types::RlsWriteCheck::NoPolicyApplies;
    let ops = [
        KvOp::TransferItem {
            source_collection: QualifiedCollection::new(db, "kv_open"),
            dest_collection: QualifiedCollection::new(db, "kv_dest"),
            declared_columns: KvDeclaredColumns::none(),
            item_key: b"k1".to_vec(),
            dest_key: b"k2".to_vec(),
            surrogate: nodedb_types::Surrogate(2),
            source_rls_write_check: write_check.clone(),
            dest_rls_write_check: write_check.clone(),
        },
        KvOp::Transfer {
            collection: QualifiedCollection::new(db, "kv_bank"),
            declared_columns: KvDeclaredColumns::none(),
            source_key: b"k1".to_vec(),
            dest_key: b"k2".to_vec(),
            field: "balance".to_string(),
            amount: TransferAmount::Float(1.0),
            debit_surrogate: nodedb_types::Surrogate(1),
            credit_surrogate: nodedb_types::Surrogate(2),
            rls_write_check: write_check,
        },
    ];
    for op in ops {
        let plan = PhysicalPlan::Kv(op);
        assert!(
            matches!(
                refuse_redacted_expression_reads(&plan, TenantId::new(1), db, &check),
                Err(crate::Error::RejectedAuthz { .. })
            ),
            "{plan:?}"
        );
    }
}

/// Whether `op` is refused for a role with `field` of collection `kv_raw`
/// redacted.
fn refused(op: KvOp, field: &str) -> bool {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let credentials =
        CredentialStore::open(&tmp.path().join("system.redb")).expect("credential store");
    let db = DatabaseId::new(3);
    let store = RedactionStore::new();
    store.create_policy(policy(db, "kv_raw", field));
    let auth = readwrite_auth();
    let check = RedactionReadCheck {
        auth: &auth,
        store: &store,
        catalog: credentials.catalog(),
    };
    let plan = PhysicalPlan::Kv(op);
    match refuse_redacted_expression_reads(&plan, TenantId::new(1), db, &check) {
        Ok(()) => false,
        Err(crate::Error::RejectedAuthz { .. }) => true,
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

fn copy_secret() -> Vec<(String, nodedb_physical::physical_plan::UpdateValue)> {
    vec![(
        "note".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Expr(SqlExpr::Column("secret".into())),
    )]
}

/// Two rows or more lower to one batch, which answers as the one-row insert
/// does.
#[test]
fn a_batch_that_reports_key_existence_refuses_a_redacted_key() {
    use nodedb_physical::physical_plan::{KvBatchIntent, KvDeclaredColumns};

    let batch = |intent: KvBatchIntent| KvOp::BatchPut {
        collection: QualifiedCollection::new(DatabaseId::new(3), "kv_raw"),
        declared_columns: KvDeclaredColumns::none(),
        entries: vec![
            (b"k1".to_vec(), b"v1".to_vec()),
            (b"k2".to_vec(), b"v2".to_vec()),
        ],
        entry_ttls_ms: Vec::new(),
        intent,
        surrogates: vec![nodedb_types::Surrogate(1), nodedb_types::Surrogate(2)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
    };
    let merge = || KvBatchIntent::Merge {
        updates: copy_secret(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        zero_ttls: Vec::new(),
    };
    for intent in [
        KvBatchIntent::Insert,
        KvBatchIntent::InsertIfAbsent,
        KvBatchIntent::UpdateIfPresent,
        merge(),
    ] {
        assert!(refused(batch(intent.clone()), "key"), "{intent:?}");
        assert!(!refused(batch(intent.clone()), "other"), "{intent:?}");
    }
    assert!(!refused(batch(KvBatchIntent::Upsert), "key"));
    assert!(refused(batch(merge()), "secret"));
}

#[test]
fn a_keyed_update_refuses_a_redacted_key() {
    let update = || KvOp::FieldSet {
        collection: QualifiedCollection::new(DatabaseId::new(3), "kv_raw"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        updates: copy_secret(),
        surrogate: nodedb_types::Surrogate(1),
        if_present: true,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    };
    assert!(refused(update(), "key"));
    assert!(refused(update(), "secret"));
    assert!(!refused(update(), "other"));
}

/// `KV_INCR(coll, key, 0)` answers the stored value.
#[test]
fn a_counter_refuses_the_redacted_column_it_answers() {
    use nodedb_physical::physical_plan::{KvCounterShape, KvDeclaredColumns, KvTtlMode};

    let counter = |shape: KvCounterShape| KvOp::Incr {
        collection: QualifiedCollection::new(DatabaseId::new(3), "kv_raw"),
        declared_columns: KvDeclaredColumns::none(),
        key: b"k1".to_vec(),
        delta: 0,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: nodedb_types::Surrogate(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        shape,
    };
    let typed = || KvCounterShape::Typed {
        column: Some("balance".to_string()),
        template: Vec::new(),
    };
    assert!(refused(counter(typed()), "balance"));
    assert!(!refused(counter(typed()), "note"));
    for field in ["value", "balance"] {
        assert!(refused(counter(KvCounterShape::Raw), field), "{field}");
    }
}
