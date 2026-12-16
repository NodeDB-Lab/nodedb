// SPDX-License-Identifier: BUSL-1.1

//! Resolve + emit the concrete point ops for one in-transaction `UPDATE ... FROM <source>`.
//!
//! Must not replay the raw plan through the legacy Data-Plane passthrough, which
//! writes outside the COMMIT undo log. Resolves at statement time instead via
//! `MetaOp::StageSourcePage` and paged `MetaOp::ClassifyStagedWrite`.

use nodedb_types::TenantId;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::maintenance::clone_materializer::dispatch_on_this_node;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::source_read::{
    ClassifyPageInput, StageSourceInput, dispatch_classify_page, next_stage_id, stage_source_pages,
    staging_gate_to_error,
};
use crate::control::state::SharedState;
use crate::control::target_identity::{derive_document_id, resolve_target_pk};
use crate::query::ResolvedUpdateRowWire;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// Resolve one in-transaction `UpdateFromJoin` task into the concrete,
/// surrogate-carrying `PointPut` tasks its matched target rows expand to.
/// `task.txn_id` must be the active transaction. The ops carry no sum or
/// period-lock resolution: the caller runs the statement pass on them, then
/// stages + buffers each one.
pub(crate) async fn resolve_and_emit_update_from_join_ops(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    task: &PhysicalTask,
) -> crate::Result<Vec<PhysicalTask>> {
    let PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_collection,
        rls_write_check,
        returning,
        rls_filters,
        ..
    }) = &task.plan
    else {
        return Err(crate::Error::PlanError {
            detail: "resolve_and_emit_update_from_join_ops: non-UPDATE-FROM task".into(),
        });
    };
    let target_collection = target_collection.clone();
    let rls_write_check = rls_write_check.clone();
    let returning = returning.clone();
    let rls_filters = rls_filters.clone();

    crate::control::security::rls::admit_write_gate_images(
        &rls_write_check,
        std::iter::empty(),
        tenant_id.as_u64(),
        target_collection.as_str(),
        &crate::control::crs_context::crs_context_for(state),
    )?;

    let resolved = resolve_update_rows(state, identity, tenant_id, task).await?;

    crate::control::security::rls::admit_write_gate_images(
        &rls_write_check,
        resolved.iter().map(|(_, _, body, _)| body.as_slice()),
        tenant_id.as_u64(),
        target_collection.as_str(),
        &crate::control::crs_context::crs_context_for(state),
    )?;

    let catalog = state.credentials.catalog();
    let target_bare =
        nodedb_types::CollectionKey::from_qualified(task.database_id, &target_collection)?.name();
    let target = catalog
        .get_collection(task.database_id, tenant_id.as_u64(), target_bare)?
        .ok_or_else(|| crate::Error::CollectionNotFound {
            tenant_id,
            collection: target_collection.to_string(),
        })?;
    let target_pk = resolve_target_pk(&target, "UPDATE ... FROM")?;

    let vshard_id = nodedb_types::CollectionKey::from_qualified_str(
        task.database_id,
        target_collection.as_str(),
    )?
    .vshard();

    let mut out: Vec<PhysicalTask> = Vec::with_capacity(resolved.len());
    for (_doc_id, surrogate_u32, body, _old_body) in resolved {
        let surrogate = nodedb_types::Surrogate::new(surrogate_u32);
        let document_id = derive_document_id(&target_pk, &body, surrogate);
        let pk_bytes = document_id.clone().into_bytes();
        out.push(PhysicalTask {
            tenant_id: task.tenant_id,
            vshard_id,
            database_id: task.database_id,
            plan: PhysicalPlan::Document(DocumentOp::PointPut {
                collection: target_collection.clone(),
                document_id,
                value: body,
                surrogate,
                pk_bytes,
                returning: returning.clone(),
                rls_filters: rls_filters.clone(),
                rls_write_check: rls_write_check.clone(),
                resolved_sum_targets: Vec::new(),
                valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
                expected_version: None,
            }),
            post_set_op: PostSetOp::None,
            txn_id: task.txn_id,
        });
    }
    Ok(out)
}

/// Stream source batches and run paged `MetaOp::ClassifyStagedWrite`
/// (`stage_direct: false`) on the target's core.
async fn resolve_update_rows(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    task: &PhysicalTask,
) -> crate::Result<Vec<ResolvedUpdateRowWire>> {
    let PhysicalPlan::Document(
        ref op @ DocumentOp::UpdateFromJoin {
            ref target_collection,
            ref source,
            ref source_join_col,
            ..
        },
    ) = task.plan
    else {
        return Err(crate::Error::PlanError {
            detail: "resolve_update_rows: resolve on non-UPDATE-FROM task".into(),
        });
    };
    let txn_id = task.txn_id.ok_or_else(|| crate::Error::Internal {
        detail: "resolve_update_rows requires active txn_id".into(),
    })?;
    let target_vshard = nodedb_types::CollectionKey::from_qualified_str(
        task.database_id,
        target_collection.as_str(),
    )?
    .vshard();
    let stage_id = next_stage_id();
    let dispatch = |t: PhysicalTask| async move {
        dispatch_on_this_node(
            state,
            t.tenant_id,
            t.database_id,
            t.vshard_id,
            t.plan,
            t.txn_id,
        )
        .await
    };

    stage_source_pages(
        StageSourceInput {
            state,
            identity,
            tenant_id,
            database_id: task.database_id,
            target_vshard,
            txn_id,
            stage_id,
            source,
            source_label: source.label(),
            source_join_col,
            source_read_txn_id: Some(txn_id),
            local_only: false,
        },
        &dispatch,
    )
    .await
    .map_err(staging_gate_to_error)?;

    let max_part_bytes = state.redo_chunks.limits().max_entry_bytes as u64;
    let mut rows = Vec::new();
    let mut part: u32 = 0;
    loop {
        let page = dispatch_classify_page(
            ClassifyPageInput {
                state,
                tenant_id,
                database_id: task.database_id,
                target_vshard,
                txn_id,
                stage_id,
                op,
                part,
                max_part_bytes,
                stage_direct: false,
                local_only: false,
            },
            &dispatch,
        )
        .await
        .map_err(staging_gate_to_error)?;

        for (doc_id, surrogate, body, old_body, _ordinal) in page.updates {
            rows.push((doc_id, surrogate, body, old_body));
        }
        if page.eof {
            break;
        }
        part = part.checked_add(1).ok_or_else(|| crate::Error::Internal {
            detail: "ClassifyStagedWrite part overflow".into(),
        })?;
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{DocumentPageSource, RowSource, UpdateValue};
    use nodedb_query::SqlExpr;
    use nodedb_types::{
        CollectionKey, DatabaseId, QualifiedCollection, RlsWriteCheck, SystemTimeScope,
    };

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::wal::WalManager;

    #[tokio::test]
    async fn pending_injection_is_rejected_before_resolve() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("expand-staged-uf.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        for name in ["dst", "src"] {
            let c = StoredCollection::stamped_for_test(1, name, "owner");
            state
                .credentials
                .catalog()
                .put_collection(DatabaseId::DEFAULT, &c)
                .expect("put collection");
        }
        let identity = AuthenticatedIdentity::new_internal_service(
            0,
            "_expand_staged_uf_test",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        let vshard_id = CollectionKey::from_qualified_str(DatabaseId::DEFAULT, "dst")
            .expect("key")
            .vshard();
        let task = PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id,
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
                target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
                source: RowSource::DocumentPages(DocumentPageSource {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
                    filters: Vec::new(),
                    rls_filters: Vec::new(),
                    system_time: SystemTimeScope::Current,
                    offset: 0,
                    limit: Some(0),
                    column_map: Vec::new(),
                }),
                source_alias: "s".into(),
                target_join_col: "id".into(),
                source_join_col: "id".into(),
                updates: vec![("v".into(), UpdateValue::Expr(SqlExpr::Column("s.v".into())))],
                target_filters: Vec::new(),
                returning: None,
                source_rows: None,
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::pending_injection(),
                resolved_sum_targets: Vec::new(),
                declared_primary_key: None,
                target_system_time: SystemTimeScope::Current,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        };

        let res =
            resolve_and_emit_update_from_join_ops(&state, &identity, TenantId::new(1), &task).await;
        assert!(
            matches!(res, Err(crate::Error::Internal { .. })),
            "expected Error::Internal for PendingInjection, got {res:?}"
        );
    }
}
