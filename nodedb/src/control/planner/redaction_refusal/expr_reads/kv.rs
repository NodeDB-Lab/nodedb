// SPDX-License-Identifier: BUSL-1.1

//! Column reads of the key-value engine's operations.

use nodedb_physical::physical_plan::KvOp;

use super::reads::{Clause, NodeReads};

pub(super) fn reads(op: &KvOp, out: &mut NodeReads) -> crate::Result<()> {
    match op {
        KvOp::Scan {
            cursor,
            filters,
            computed_columns,
            match_pattern,
            sort_keys,
            ..
        } => {
            out.kv_key_op = true;
            if !cursor.is_empty() {
                out.kv_key_reads.push(Clause::KeyCursor);
            }
            if match_pattern.as_deref().is_some_and(|p| p != "*") {
                out.kv_key_reads.push(Clause::KeyPattern);
            }
            out.filter_bytes(filters)?;
            out.computed_bytes(computed_columns)?;
            out.sort_keys(sort_keys);
        }
        KvOp::InsertOnConflictUpdate { updates, .. } | KvOp::FieldSet { updates, .. } => {
            out.kv_key_op = true;
            out.updates(updates);
        }
        KvOp::PredicateUpdate {
            filters, updates, ..
        } => {
            out.kv_key_op = true;
            out.filter_bytes(filters)?;
            out.updates(updates);
        }
        KvOp::PredicateDelete { filters, .. } => {
            out.kv_key_op = true;
            out.filter_bytes(filters)?;
        }
        KvOp::ResolveWrite(inner) => reads(inner, out)?,
        // A read or delete by key reports whether the key exists.
        KvOp::Get { .. }
        | KvOp::Delete { .. }
        | KvOp::GetTtl { .. }
        | KvOp::BatchGet { .. }
        | KvOp::FieldGet { .. }
        | KvOp::GetSet { .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
        }
        // `KV_CAS` looks up by key, compares `expected` against the stored
        // bytes/column, and returns `current_value`, so any redacted key or
        // stored column must refuse rather than acting as an oracle.
        KvOp::Cas { .. } => {
            out.kv_key_op = true;
            out.key_lookup = true;
            out.every_column = Some(super::reads::Clause::Filter);
        }
        // Writes of a caller-supplied entry, counters, sorted-index reads,
        // DDL, and maintenance read no value column in a predicate or an
        // expression.
        KvOp::Put { .. }
        | KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. }
        | KvOp::Expire { .. }
        | KvOp::Persist { .. }
        | KvOp::BatchPut { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::Truncate { .. }
        | KvOp::Incr { .. }
        | KvOp::IncrFloat { .. }
        | KvOp::Transfer { .. }
        | KvOp::TransferItem { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. }
        | KvOp::MaterializeScan { .. }
        | KvOp::ResolvedWrite { .. } => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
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
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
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

    fn seed_declared_kv(
        catalog: &crate::control::security::catalog::SystemCatalog,
        db: DatabaseId,
    ) {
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
        assert!(
            refuse_redacted_expression_reads(&getset, TenantId::new(1), db, &note_check).is_ok()
        );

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
    }
}
