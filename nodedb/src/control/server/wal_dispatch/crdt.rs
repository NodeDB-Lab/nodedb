// SPDX-License-Identifier: BUSL-1.1

//! WAL append dispatch for `PhysicalPlan::Crdt(CrdtOp)`.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::CrdtOp;
use nodedb_wal::record::RecordType;

use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::WalAppender;

/// Which CRDT WAL record class a `CrdtOp` write journals as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrdtRecordKind {
    /// A Loro delta or snapshot import.
    Delta,
    /// A block-list mutation intent.
    ListOp,
    /// A document-row mutation intent.
    DocOp,
}

impl CrdtRecordKind {
    /// The WAL record type this class is journalled under.
    pub(crate) fn record_type(self) -> RecordType {
        match self {
            Self::Delta => RecordType::CrdtDelta,
            Self::ListOp => RecordType::CrdtListOp,
            Self::DocOp => RecordType::CrdtDocOp,
        }
    }
}

/// Append the WAL record for a single `CrdtOp`, returning the allocated LSN for
/// the delta / snapshot-import / block-list write variants (`Some`) or `None`
/// for every read / constraint / policy variant that carries no durable
/// per-write effect on THIS path.
pub(super) fn wal_append_crdt_op(
    wal: WalAppender<'_>,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    op: &CrdtOp,
) -> crate::Result<Option<Lsn>> {
    let Some((kind, payload)) = encode_crdt_op_record(op)? else {
        return Ok(None);
    };
    let lsn = match kind {
        CrdtRecordKind::Delta => {
            wal.append_crdt_delta(tenant_id, vshard_id, database_id, &payload)?
        }
        CrdtRecordKind::ListOp => {
            wal.append_crdt_list_op(tenant_id, vshard_id, database_id, &payload)?
        }
        CrdtRecordKind::DocOp => {
            wal.append_crdt_doc_op(tenant_id, vshard_id, database_id, &payload)?
        }
    };
    Ok(Some(lsn))
}

/// Encode the WAL record a single `CrdtOp` write journals as: its record class
/// and payload. `None` for every read / constraint / policy variant that
/// carries no durable per-write effect on this path.
///
/// The match over [`CrdtOp`] is **exhaustive** (`wildcard_enum_match_arm` is
/// denied), so a future write variant cannot silently become non-durable.
/// Shared by the autocommit WAL append and the transaction resolver, so a
/// CRDT write inside a transaction journals the exact record its autocommit
/// form does.
pub(crate) fn encode_crdt_op_record(
    op: &CrdtOp,
) -> crate::Result<Option<(CrdtRecordKind, Vec<u8>)>> {
    let appended = match op {
        CrdtOp::Apply {
            collection,
            document_id,
            delta,
            surrogate,
            provenance,
            expected_frontier_digest,
            peer_id,
            valid_time,
            ..
        } => {
            // The versioned payload keeps the admission fence, the row's
            // bound surrogate and its valid time, so crash replay rebuilds
            // the row's projection. An apply carrying `Surrogate::ZERO` is
            // refused here.
            let payload = crate::wal::CrdtDeltaWalPayload::new(
                delta.clone(),
                collection.to_string(),
                provenance.clone(),
                *expected_frontier_digest,
                crate::wal::CrdtDeltaTarget::document(document_id.clone(), *surrogate)?,
            )
            .with_peer_id(*peer_id)
            .with_valid_time(*valid_time);
            let crdt_payload = payload.encode()?;
            Some((CrdtRecordKind::Delta, crdt_payload))
        }
        CrdtOp::ApplyAuthenticated {
            collection,
            document_id,
            delta,
            surrogate,
            provenance,
            expected_frontier_digest,
            auth_user_id,
            auth_device_id,
            auth_seq_no,
            delta_signature,
            signing_required,
            peer_id,
            valid_time,
            interval_only,
            ..
        } => {
            // An interval-only delta journals its flag, so replay moves the
            // row's interval without importing anything.
            let payload = crate::wal::CrdtDeltaWalPayload::new(
                delta.clone(),
                collection.to_string(),
                Some(provenance.clone()),
                *expected_frontier_digest,
                crate::wal::CrdtDeltaTarget::document(document_id.clone(), *surrogate)?,
            )
            .with_signing(crate::wal::CrdtDeltaSigning {
                auth_user_id: *auth_user_id,
                auth_device_id: *auth_device_id,
                auth_seq_no: *auth_seq_no,
                delta_signature: *delta_signature,
                required: *signing_required,
            })
            .with_peer_id(*peer_id)
            .with_valid_time(*valid_time)
            .with_interval_only(*interval_only);
            let crdt_payload = payload.encode()?;
            Some((CrdtRecordKind::Delta, crdt_payload))
        }
        CrdtOp::ImportSnapshot {
            collection, bytes, ..
        } => {
            // Per-collection snapshot import. `import_snapshot_bytes` and
            // `apply_committed_delta` are the same idempotent Loro `state.import`,
            // so the snapshot rides the CRDT delta record and replays identically,
            // routed to the same collection. No provenance (not a per-doc sync
            // op) and no row identity: a snapshot import is collection-wide.
            let payload = crate::wal::CrdtDeltaWalPayload::new(
                bytes.clone(),
                collection.to_string(),
                None,
                None,
                crate::wal::CrdtDeltaTarget::Collection,
            );
            let crdt_payload = payload.encode()?;
            Some((CrdtRecordKind::Delta, crdt_payload))
        }
        CrdtOp::ListInsert {
            collection,
            document_id,
            list_path,
            index,
            fields,
            surrogate,
        } => {
            // The Data Plane never appends to the WAL and the Control Plane
            // has no `LoroDoc` to compute a delta from, so the intent is
            // logged here and re-executed deterministically at replay
            // (see `CrdtListOpWalRecord`'s doc comment).
            let payload = crate::wal::CrdtListOpWalRecord::Insert {
                collection: collection.to_string(),
                document_id: document_id.clone(),
                surrogate: bound_document_surrogate(collection.as_str(), document_id, *surrogate)?,
                list_path: list_path.clone(),
                index: *index as u64,
                fields: fields.clone(),
            };
            let bytes = encode_crdt_list_op_payload(payload)?;
            Some((CrdtRecordKind::ListOp, bytes))
        }
        CrdtOp::ListDelete {
            collection,
            document_id,
            list_path,
            index,
            surrogate,
        } => {
            let payload = crate::wal::CrdtListOpWalRecord::Delete {
                collection: collection.to_string(),
                document_id: document_id.clone(),
                surrogate: bound_document_surrogate(collection.as_str(), document_id, *surrogate)?,
                list_path: list_path.clone(),
                index: *index as u64,
            };
            let bytes = encode_crdt_list_op_payload(payload)?;
            Some((CrdtRecordKind::ListOp, bytes))
        }
        CrdtOp::ListMove {
            collection,
            document_id,
            list_path,
            from_index,
            to_index,
            surrogate,
        } => {
            let payload = crate::wal::CrdtListOpWalRecord::Move {
                collection: collection.to_string(),
                document_id: document_id.clone(),
                surrogate: bound_document_surrogate(collection.as_str(), document_id, *surrogate)?,
                list_path: list_path.clone(),
                from_index: *from_index as u64,
                to_index: *to_index as u64,
            };
            let bytes = encode_crdt_list_op_payload(payload)?;
            Some((CrdtRecordKind::ListOp, bytes))
        }
        CrdtOp::DocUpsert {
            collection,
            document_id,
            fields,
            surrogate,
            partial,
            verb: _,
            valid_time,
            returning: _,
            rls_filters: _,
        } => {
            // Intent-logged like the block-list ops: the Data Plane builds the
            // Loro mutation and the Control Plane has no `LoroDoc`, so the
            // record carries the fields + partial flag and replay re-executes
            // the live handler (see `CrdtDocOpWalRecord`'s doc comment).
            let payload = crate::wal::CrdtDocOpWalRecord::Upsert {
                collection: collection.to_string(),
                document_id: document_id.clone(),
                surrogate: bound_document_surrogate(collection.as_str(), document_id, *surrogate)?,
                fields: fields.clone(),
                partial: *partial,
                valid_time: *valid_time,
            };
            let bytes = encode_crdt_doc_op_payload(payload)?;
            Some((CrdtRecordKind::DocOp, bytes))
        }
        // A delete of a key unbound in its database removes no row, so it
        // has no durable effect to journal.
        CrdtOp::DocDelete {
            surrogate: None, ..
        } => None,
        CrdtOp::DocDelete {
            collection,
            document_id,
            surrogate: Some(surrogate),
            returning: _,
            rls_filters: _,
        } => {
            let payload = crate::wal::CrdtDocOpWalRecord::Delete {
                collection: collection.to_string(),
                document_id: document_id.clone(),
                surrogate: bound_document_surrogate(collection.as_str(), document_id, *surrogate)?,
            };
            let bytes = encode_crdt_doc_op_payload(payload)?;
            Some((CrdtRecordKind::DocOp, bytes))
        }
        CrdtOp::DocDeleteMany {
            collection,
            targets,
            returning: _,
            rls_filters: _,
        } => {
            let mut bound_targets = Vec::new();
            for target in targets {
                if let Some(surrogate) = target.surrogate {
                    let s = bound_document_surrogate(
                        collection.as_str(),
                        &target.document_id,
                        surrogate,
                    )?;
                    bound_targets.push((target.document_id.clone(), s));
                }
            }
            if bound_targets.is_empty() {
                None
            } else {
                let payload = crate::wal::CrdtDocOpWalRecord::DeleteMany {
                    collection: collection.to_string(),
                    targets: bound_targets,
                };
                let bytes = encode_crdt_doc_op_payload(payload)?;
                Some((CrdtRecordKind::DocOp, bytes))
            }
        }
        // `restart_identity` is applied by the Control Plane after commit,
        // so the record carries only what the row removal reads.
        CrdtOp::DocTruncate {
            collection,
            restart_identity: _,
            declared_primary_key,
        } => {
            let payload = crate::wal::CrdtDocOpWalRecord::Truncate {
                collection: collection.to_string(),
                declared_primary_key: declared_primary_key.clone(),
            };
            let bytes = encode_crdt_doc_op_payload(payload)?;
            Some((CrdtRecordKind::DocOp, bytes))
        }
        // NotAWrite — reads / query ops / DDL that produces no engine mutation here
        CrdtOp::Read { .. }
        | CrdtOp::PreviewApply { .. }
        | CrdtOp::BuildMergeDelta { .. }
        | CrdtOp::ReadConstraints { .. }
        | CrdtOp::GetPolicy { .. }
        | CrdtOp::SetPolicy { .. }
        | CrdtOp::ReadAtVersion { .. }
        | CrdtOp::GetVersionVector { .. }
        | CrdtOp::ExportDelta { .. } => None,
        // DurableElsewhere — the op discards durable oplog entries, and it
        // replicates as a `CompactHistory` catalog entry that every node
        // dispatches from post-apply, never through this oracle
        CrdtOp::CompactAtVersion { .. } => None,
        // DurableElsewhere — installed set is Raft-log-replay durable in cluster
        // mode; applied via SPSC from the distributed applier, never through this
        // oracle
        CrdtOp::SetConstraints { .. } | CrdtOp::DropConstraints { .. } => None,
        // DurableElsewhere — dispatched only to compute a forward delta; the delta
        // is logged+replicated via a follow-up CrdtOp::Apply
        CrdtOp::RestoreToVersion { .. } => None,
    };
    Ok(appended)
}

/// The document surrogate a list-op or doc-op record carries. Refuses
/// `Surrogate::ZERO`: every such op names a bound document.
fn bound_document_surrogate(
    collection: &str,
    document_id: &str,
    surrogate: nodedb_types::Surrogate,
) -> crate::Result<u32> {
    if surrogate == nodedb_types::Surrogate::ZERO {
        return Err(crate::Error::Internal {
            detail: format!(
                "CRDT op on '{document_id}' in '{collection}' carries no surrogate; every \
                 document op carries its document's bound surrogate"
            ),
        });
    }
    Ok(surrogate.as_u32())
}

/// Encode a `CrdtListOpWalRecord` for a `CrdtOp::ListInsert` / `ListDelete` /
/// `ListMove` append. Shared by all three arms above so the msgpack encode +
/// error-mapping logic is written once.
fn encode_crdt_list_op_payload(payload: crate::wal::CrdtListOpWalRecord) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&payload).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal crdt list op: {e}"),
    })
}

/// Encode a `CrdtDocOpWalRecord` for a `CrdtOp::DocUpsert` / `DocDelete`
/// append. Shared by both arms above so the msgpack encode + error-mapping
/// logic is written once.
fn encode_crdt_doc_op_payload(payload: crate::wal::CrdtDocOpWalRecord) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&payload).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("wal crdt doc op: {e}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::manager::WalManager;
    use nodedb_physical::physical_plan::PhysicalPlan;
    use nodedb_types::{QualifiedCollection, Surrogate};

    fn open_wal(dir: &std::path::Path) -> WalManager {
        WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
    }

    fn has_record_of_type(wal: &WalManager, record_type: nodedb_wal::record::RecordType) -> bool {
        wal.sync().expect("sync wal");
        wal.replay().expect("read wal").into_iter().any(|r| {
            nodedb_wal::record::RecordType::from_raw(r.logical_record_type()) == Some(record_type)
        })
    }

    #[test]
    fn apply_appends_crdt_delta_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_string(),
            delta: vec![9, 9, 9],
            peer_id: 1,
            mutation_id: 1,
            surrogate: Surrogate::new(3),
            provenance: None,
            constraint_version_required: 0,
            expected_frontier_digest: None,
            valid_time: Default::default(),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(outcome.lsn.is_some(), "Apply must produce a durable LSN");
        assert!(has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtDelta
        ));
    }

    /// A CRDT truncate journals a document-op record, so replay removes the
    /// rows from the Loro document and its projection.
    #[test]
    fn doc_truncate_appends_crdt_doc_op_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::DocTruncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            restart_identity: true,
            declared_primary_key: Some("id".to_string()),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(
            outcome.lsn.is_some(),
            "DocTruncate must produce a durable LSN"
        );
        assert!(has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtDocOp
        ));
    }

    /// An apply without its row's surrogate is refused before any record is
    /// written, so replay never meets a document delta it cannot project.
    #[test]
    fn apply_without_surrogate_is_refused_and_appends_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_string(),
            delta: vec![9, 9, 9],
            peer_id: 1,
            mutation_id: 1,
            surrogate: Surrogate::ZERO,
            provenance: None,
            constraint_version_required: 0,
            expected_frontier_digest: None,
            valid_time: Default::default(),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        );
        assert!(outcome.is_err(), "an unbound apply must be refused");
        assert!(!has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtDelta
        ));
    }

    #[test]
    fn list_insert_appends_crdt_list_op_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::ListInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_string(),
            list_path: "blocks".to_string(),
            index: 0,
            fields: Vec::new(),
            surrogate: Surrogate::new(3),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(
            outcome.lsn.is_some(),
            "ListInsert must produce a durable LSN"
        );
        assert!(has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtListOp
        ));
    }

    /// A list op without its document's surrogate is refused before any
    /// record is written.
    #[test]
    fn list_op_without_surrogate_is_refused_and_appends_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::ListDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_string(),
            list_path: "blocks".to_string(),
            index: 0,
            surrogate: Surrogate::ZERO,
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        );
        assert!(outcome.is_err(), "an unbound list op must be refused");
        assert!(!has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtListOp
        ));
    }

    #[test]
    fn doc_upsert_appends_crdt_doc_op_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_string(),
            fields: nodedb_physical::physical_plan::encode_fields_body(
                &std::collections::HashMap::from([(
                    "a".to_string(),
                    nodedb_types::Value::Integer(1),
                )]),
            )
            .expect("fields body encodes"),
            surrogate: Surrogate::new(3),
            partial: false,
            verb: nodedb_physical::physical_plan::CrdtWriteVerb::Insert,
            valid_time: Default::default(),
            returning: None,
            rls_filters: Vec::new(),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(
            outcome.lsn.is_some(),
            "DocUpsert must produce a durable LSN"
        );
        assert!(has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtDocOp
        ));
    }

    #[test]
    fn read_op_appends_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::Read {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_string(),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(outcome.lsn.is_none(), "read op must produce no durable LSN");
    }

    #[test]
    fn doc_delete_many_logs_only_bound_targets() {
        use nodedb_physical::physical_plan::CrdtDeleteTarget;

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            targets: vec![
                CrdtDeleteTarget {
                    document_id: "d1".to_string(),
                    surrogate: Some(Surrogate::new(3)),
                },
                CrdtDeleteTarget {
                    document_id: "ghost".to_string(),
                    surrogate: None,
                },
            ],
            returning: None,
            rls_filters: Vec::new(),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(
            outcome.lsn.is_some(),
            "DocDeleteMany with bound targets must produce a durable LSN"
        );
        wal.sync().expect("sync wal");
        let recs = wal.replay().expect("read wal");
        assert_eq!(recs.len(), 1);
        assert_eq!(
            nodedb_wal::record::RecordType::from_raw(recs[0].logical_record_type()),
            Some(nodedb_wal::record::RecordType::CrdtDocOp)
        );
        let decoded: crate::wal::CrdtDocOpWalRecord =
            zerompk::from_msgpack(&recs[0].payload).expect("decode");
        assert_eq!(
            decoded,
            crate::wal::CrdtDocOpWalRecord::DeleteMany {
                collection: "docs".to_string(),
                targets: vec![("d1".to_string(), 3)],
            }
        );
    }

    #[test]
    fn doc_delete_many_with_no_bound_targets_appends_nothing() {
        use nodedb_physical::physical_plan::CrdtDeleteTarget;

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = open_wal(dir.path());
        let plan = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            targets: vec![
                CrdtDeleteTarget {
                    document_id: "g1".to_string(),
                    surrogate: None,
                },
                CrdtDeleteTarget {
                    document_id: "g2".to_string(),
                    surrogate: None,
                },
            ],
            returning: None,
            rls_filters: Vec::new(),
        });

        let outcome = super::super::wal_append_if_write(
            &wal,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &plan,
        )
        .expect("append");
        assert!(
            outcome.lsn.is_none(),
            "all-unbound DocDeleteMany must write no WAL record"
        );
        assert!(!has_record_of_type(
            &wal,
            nodedb_wal::record::RecordType::CrdtDocOp
        ));
    }
}
