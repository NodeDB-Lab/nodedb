use super::*;
use crate::control::wal_replication::decode;
use crate::control::wal_replication::types::{ReplicatedEntry, ReplicatedWrite};
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_types::{QualifiedCollection, Surrogate};

/// Decide + encode in one call, so each test names only the plan it encodes.
fn to_replicated_entry(
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: &PhysicalPlan,
) -> crate::Result<Option<ReplicatedEntry>> {
    let write = crate::control::wal_replication::ReplicableWrite::decide_for_replication(plan)?;
    crate::control::wal_replication::encode::to_replicated_entry(
        tenant_id,
        database_id,
        vshard_id,
        &write,
    )
}

#[test]
fn materialized_document_write_checks_survive_replication() {
    let check = nodedb_types::RlsWriteCheck::from_injected(vec![1, 2, 3]);
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "orders");
    let plans = [
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection: collection.clone(),
            document_id: "a".into(),
            value: vec![0x80],
            surrogate: Surrogate::new(1),
            pk_bytes: b"a".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: check.clone(),
            resolved_sum_targets: Vec::new(),
            valid_time: Default::default(),
            expected_version: None,
        }),
        PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: collection.clone(),
            document_id: "a".into(),
            value: vec![0x80],
            surrogate: Surrogate::new(1),
            if_absent: false,
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: check.clone(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_time: Default::default(),
        }),
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection,
            documents: vec![("a".into(), vec![0x80])],
            surrogates: vec![Surrogate::new(1)],
            if_absent: false,
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: check.clone(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_times: vec![Default::default()],
        }),
    ];
    for plan in plans {
        let committed =
            crate::control::wal_replication::ReplicableWrite::for_already_committed_entry(&plan);
        let entry = crate::control::wal_replication::encode::to_replicated_entry(
            TenantId::new(1),
            DatabaseId::DEFAULT,
            VShardId::new(0),
            &committed,
        )
        .expect("encode materialized write")
        .expect("replicated document write");
        let (_, _, decoded, _) = decode::decode_replicated_entry(&entry.to_bytes())
            .expect("decode materialized write")
            .expect("document plan");
        assert_eq!(decoded.sole_rls_write_check(), Some(&check));
    }
}

/// The materialized-sum resolution survives the wire on the insert and
/// predicate shapes. A lost resolution fails the fold silently; a lost
/// deferral double-counts against the sibling `ApplyBalanceDelta` entry.
#[test]
fn materialized_sum_resolution_roundtrips() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);

    let plan = PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".into(),
        value: vec![1, 2, 3],
        if_absent: false,
        surrogate: Surrogate::new(900),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: vec![
            ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
            ResolvedSumTarget::new("accounts", "acc-2", Surrogate::new(4243)),
            // A second binding on the same join column, different target.
            ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
        ],
        deferred_sum_targets: vec!["accounts_elsewhere".to_string()],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: ValidTimeBounds {
            from_ms: 100,
            until_ms: 200,
        },
    });
    let bytes = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
        .expect("encode must not error")
        .expect("a document insert must replicate")
        .to_bytes();
    let (_, _, decoded, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded {
        PhysicalPlan::Document(DocumentOp::PointInsert {
            resolved_sum_targets,
            deferred_sum_targets,
            valid_time,
            ..
        }) => {
            assert_eq!(
                valid_time,
                ValidTimeBounds {
                    from_ms: 100,
                    until_ms: 200
                },
                "every replica stores the interval the leader stored"
            );
            assert_eq!(
                resolved_sum_targets,
                vec![
                    ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
                    ResolvedSumTarget::new("accounts", "acc-2", Surrogate::new(4243)),
                    ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
                ],
                "a replica cannot resolve a join key itself — the table must arrive with \
                 the write, and each entry must arrive with the TARGET it was resolved \
                 against"
            );
            assert_eq!(
                deferred_sum_targets,
                vec!["accounts_elsewhere".to_string()],
                "a lost deferral is a double count, not a missing one"
            );
        }
        other => panic!("expected PointInsert, got {other:?}"),
    }

    let bulk = PhysicalPlan::Document(DocumentOp::BulkDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        filters: vec![7, 7],
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: vec![ResolvedSumTarget::new(
            "accounts",
            "acc-1",
            Surrogate::new(4242),
        )],
        declared_primary_key: Some("sku".to_string()),
        system_time: nodedb_types::SystemTimeScope::Current,
        limit: None,
    });
    let bytes = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &bulk)
        .expect("encode must not error")
        .expect("a single-shard bulk delete must replicate")
        .to_bytes();
    let (_, _, decoded, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded {
        PhysicalPlan::Document(DocumentOp::BulkDelete {
            resolved_sum_targets,
            declared_primary_key,
            ..
        }) => {
            assert_eq!(
                resolved_sum_targets,
                vec![ResolvedSumTarget::new(
                    "accounts",
                    "acc-1",
                    Surrogate::new(4242)
                )],
                "a replica re-derives which rows matched, never which target they credit"
            );
            assert_eq!(
                declared_primary_key.as_deref(),
                Some("sku"),
                "the declared primary key travels on the record"
            );
        }
        other => panic!("expected BulkDelete, got {other:?}"),
    }
}

/// Two bindings on one join column into different targets travel as two
/// entries, and each decodes with its own target collection.
#[test]
fn a_record_carries_each_binding_with_its_target() {
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".into(),
        surrogate: Some(Surrogate::new(900)),
        pk_bytes: b"e1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: vec![
            ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
            ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
        ],
    });
    let entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("a point delete must replicate");
    match &entry.write {
        ReplicatedWrite::PointDelete {
            resolved_sum_targets,
            ..
        } => {
            assert_eq!(resolved_sum_targets.len(), 2, "both bindings must travel");
        }
        other => panic!("expected PointDelete, got {other:?}"),
    }

    let (_, _, decoded, _) = decode::decode_replicated_entry(&entry.to_bytes())
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded {
        PhysicalPlan::Document(DocumentOp::PointDelete {
            resolved_sum_targets,
            ..
        }) => assert_eq!(
            resolved_sum_targets,
            vec![
                ResolvedSumTarget::new("accounts", "acc-1", Surrogate::new(4242)),
                ResolvedSumTarget::new("audit_totals", "acc-1", Surrogate::new(9001)),
            ],
            "the second binding keeps its own target row"
        ),
        other => panic!("expected PointDelete, got {other:?}"),
    }
}

#[test]
fn doc_batch_insert_roundtrip() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);

    let documents = vec![
        ("d1".to_string(), vec![1u8, 2, 3]),
        ("d2".to_string(), vec![4u8, 5]),
        ("d3".to_string(), vec![6u8, 7, 8, 9]),
    ];
    let surrogates = vec![Surrogate::new(11), Surrogate::new(22), Surrogate::new(33)];

    let plan = PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        documents: documents.clone(),
        // A replica must skip the rows the leader skipped.
        if_absent: true,
        surrogates: surrogates.clone(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![ValidTimeBounds::default(); 3],
    });
    let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
        .expect("encode must not error")
        .expect("DocumentOp::BatchInsert should produce a ReplicatedEntry");
    let bytes = entry.to_bytes();
    // No assigner: carried surrogates fall through verbatim.
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection,
            documents: decoded_docs,
            surrogates: decoded_surrogates,
            if_absent,
            ..
        }) => {
            assert!(if_absent, "the skip mode must round-trip");
            assert_eq!(collection.as_str(), "docs");
            assert_eq!(
                decoded_docs, documents,
                "every (doc_id, body) pair must round-trip"
            );
            assert_eq!(
                decoded_surrogates, surrogates,
                "every surrogate must round-trip in order, none dropped"
            );
        }
        other => panic!("expected Document(BatchInsert), got {other:?}"),
    }
}

#[test]
fn doc_truncate_roundtrip() {
    let tenant = TenantId::new(1);
    let vshard = VShardId::new(0);

    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        restart_identity: true,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: Some("sku".to_string()),
    });
    let entry = to_replicated_entry(tenant, DatabaseId::DEFAULT, vshard, &plan)
        .expect("encode must not error")
        .expect("DocumentOp::Truncate should produce a ReplicatedEntry");
    let bytes = entry.to_bytes();
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection,
            restart_identity,
            resolved_sum_targets: _,
            declared_primary_key,
        }) => {
            assert_eq!(collection.as_str(), "docs");
            assert!(restart_identity, "restart_identity must round-trip");
            assert_eq!(
                declared_primary_key.as_deref(),
                Some("sku"),
                "declared_primary_key must round-trip"
            );
        }
        other => panic!("expected Document(Truncate), got {other:?}"),
    }
}

/// Encode must not drop `returning` / `rls_filters` on a document write —
/// the leader re-derives its own plan from the committed entry, so this
/// drops `RETURNING` for the originating request too.
#[test]
fn document_point_put_returning_and_rls_filters_roundtrip() {
    let spec = ReturningSpec {
        columns: nodedb_physical::physical_plan::ReturningColumns::Star,
        precommit: None,
    };
    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        document_id: "u1".into(),
        value: b"alice".to_vec(),
        surrogate: Surrogate::new(1),
        pk_bytes: b"u1".to_vec(),
        returning: Some(spec.clone()),
        rls_filters: b"rls-predicate".to_vec(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: ValidTimeChange::replace_with(
            ValidTimeBounds::new(100, 200).expect("non-empty"),
        ),
        expected_version: None,
    });
    let entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("PointPut should produce a ReplicatedEntry");
    let bytes = entry.to_bytes();
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::PointPut {
            returning,
            rls_filters,
            valid_time,
            ..
        }) => {
            assert_eq!(
                valid_time,
                ValidTimeChange {
                    from_ms: Some(100),
                    until_ms: Some(200),
                },
                "every replica stores the put's interval"
            );
            assert_eq!(
                returning,
                Some(spec),
                "a RETURNING insert must not silently yield no rows on replication"
            );
            assert_eq!(
                rls_filters,
                b"rls-predicate".to_vec(),
                "the RETURNING read-policy filter must survive replication"
            );
        }
        other => panic!("expected Document(PointPut), got {other:?}"),
    }
}

/// See `document_point_put_returning_and_rls_filters_roundtrip`; same bug,
/// `DocumentOp::PointUpdate`.
#[test]
fn document_point_update_returning_and_rls_filters_roundtrip() {
    let spec = ReturningSpec {
        columns: nodedb_physical::physical_plan::ReturningColumns::Named(vec![
            nodedb_physical::physical_plan::ReturningItem::Column {
                name: "balance".into(),
                alias: None,
            },
        ]),
        precommit: None,
    };
    let plan = PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "a1".into(),
        surrogate: Some(Surrogate::new(2)),
        pk_bytes: b"a1".to_vec(),
        updates: vec![("balance".into(), UpdateValue::Literal(b"5".to_vec()))],
        returning: Some(spec.clone()),
        rls_filters: b"rls-predicate".to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: ValidTimeChange {
            from_ms: None,
            until_ms: Some(500),
        },
    });
    let entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("PointUpdate should produce a ReplicatedEntry");
    let bytes = entry.to_bytes();
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::PointUpdate {
            returning,
            rls_filters,
            valid_time,
            ..
        }) => {
            assert_eq!(
                valid_time,
                ValidTimeChange {
                    from_ms: None,
                    until_ms: Some(500)
                },
                "a partial valid-time change survives replication"
            );
            assert_eq!(
                returning,
                Some(spec),
                "a RETURNING update must not silently yield no rows on replication"
            );
            assert_eq!(
                rls_filters,
                b"rls-predicate".to_vec(),
                "the RETURNING read-policy filter must survive replication"
            );
        }
        other => panic!("expected Document(PointUpdate), got {other:?}"),
    }
}

/// See `document_point_put_returning_and_rls_filters_roundtrip`; same bug,
/// `DocumentOp::PointDelete`.
#[test]
fn document_point_delete_returning_and_rls_filters_roundtrip() {
    let spec = ReturningSpec {
        columns: nodedb_physical::physical_plan::ReturningColumns::Star,
        precommit: None,
    };
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "a1".into(),
        surrogate: Some(Surrogate::new(3)),
        pk_bytes: b"a1".to_vec(),
        returning: Some(spec.clone()),
        rls_filters: b"rls-predicate".to_vec(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    });
    let entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("PointDelete should produce a ReplicatedEntry");
    let bytes = entry.to_bytes();
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::PointDelete {
            returning,
            rls_filters,
            ..
        }) => {
            assert_eq!(
                returning,
                Some(spec),
                "a RETURNING delete must not silently yield no rows on replication"
            );
            assert_eq!(
                rls_filters,
                b"rls-predicate".to_vec(),
                "the RETURNING read-policy filter must survive replication"
            );
        }
        other => panic!("expected Document(PointDelete), got {other:?}"),
    }
}

/// See `document_point_put_returning_and_rls_filters_roundtrip`; same bug,
/// `DocumentOp::Upsert` (`INSERT ... ON CONFLICT DO UPDATE`).
#[test]
fn document_upsert_returning_and_rls_filters_roundtrip() {
    let spec = ReturningSpec {
        columns: nodedb_physical::physical_plan::ReturningColumns::Star,
        precommit: None,
    };
    let plan = PhysicalPlan::Document(DocumentOp::Upsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "a1".into(),
        value: b"{}".to_vec(),
        on_conflict_updates: vec![("balance".into(), UpdateValue::Literal(b"5".to_vec()))],
        surrogate: Surrogate::new(4),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: Some(spec.clone()),
        rls_filters: b"rls-predicate".to_vec(),
        resolved_sum_targets: Vec::new(),
        valid_time: None,
        on_conflict_valid_time: ValidTimeChange::default(),
    });
    let entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("Upsert should produce a ReplicatedEntry");
    let bytes = entry.to_bytes();
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    match decoded_plan {
        PhysicalPlan::Document(DocumentOp::Upsert {
            returning,
            rls_filters,
            ..
        }) => {
            assert_eq!(
                returning,
                Some(spec),
                "a RETURNING upsert must not silently yield no rows on replication"
            );
            assert_eq!(
                rls_filters,
                b"rls-predicate".to_vec(),
                "the RETURNING read-policy filter must survive replication"
            );
        }
        other => panic!("expected Document(Upsert), got {other:?}"),
    }
}

/// The config pins the proposer stamps travel with the entry's bytes,
/// and the entry's write still decodes.
#[test]
fn config_pins_roundtrip_with_the_entry() {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{ConfigPin, ConfigPinKey, CrsPin, RedoPins};

    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        document_id: "u1".into(),
        value: b"alice".to_vec(),
        surrogate: Surrogate::new(1),
        pk_bytes: b"u1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    });
    let mut entry = to_replicated_entry(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        &plan,
    )
    .expect("encode must not error")
    .expect("PointPut produces a ReplicatedEntry");
    assert!(entry.config_pins.is_empty(), "a fresh entry carries no pin");
    let pins = RedoPins {
        configs: vec![Arc::new(ConfigPin {
            key: ConfigPinKey {
                database_id: DatabaseId::DEFAULT,
                tenant_id: TenantId::new(1),
                collection: "users".into(),
            },
            digest: 11,
            wire: vec![0x80].into(),
        })],
        crs: Some(Arc::new(CrsPin {
            digest: 12,
            bytes: vec![0x90].into(),
        })),
    };
    entry.config_pins = pins.clone();

    let bytes = entry.to_bytes();
    let decoded = ReplicatedEntry::from_bytes(&bytes).expect("decode entry");
    assert_eq!(decoded.config_pins, pins);
    let (_, _, decoded_plan, _) = decode::decode_replicated_entry(&bytes)
        .expect("decode_replicated_entry error")
        .expect("decode_replicated_entry returned None");
    assert!(matches!(
        decoded_plan,
        PhysicalPlan::Document(DocumentOp::PointPut { .. })
    ));
}
