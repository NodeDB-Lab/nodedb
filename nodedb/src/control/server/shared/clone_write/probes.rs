// SPDX-License-Identifier: BUSL-1.1

//! Shared Data-Plane read helpers used by both the Document and KV clone
//! write-interception paths: presence probes on the target collection, and
//! source-row/value fetches for copy-up.

use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate, SystemTimeScope, TenantId};

use crate::bridge::envelope::{Priority, Request, Response, Status};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::{ReadConsistency, RequestId, TraceId, TxnId, VShardId};
use nodedb_physical::physical_plan::{DocumentOp, KvOp, PhysicalPlan};

/// The clone collection a presence probe reads, and the transaction it runs
/// in.
#[derive(Clone, Copy)]
pub(super) struct ProbeTarget<'a> {
    pub tenant_id: TenantId,
    pub db_id: DatabaseId,
    pub collection_qualified: &'a str,
    /// The transaction whose overlay the probe reads, `None` outside one.
    pub txn_id: Option<TxnId>,
}

/// Fetch the raw normalized bytes for a row in target storage, as the caller
/// may see it. Returns `None` when the key is unbound or absent/hidden.
pub(super) async fn fetch_target_row(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    target: ProbeTarget<'_>,
    document_id: &str,
    surrogate: Option<Surrogate>,
) -> crate::Result<Option<Vec<u8>>> {
    if surrogate.is_none() {
        return Ok(None);
    }
    fetch_document_row(
        state,
        identity,
        DocRowFetch {
            tenant_id: target.tenant_id,
            db_id: target.db_id,
            collection_qualified: target.collection_qualified,
            document_id,
            surrogate,
            system_time: SystemTimeScope::Current,
            txn_id: target.txn_id,
        },
    )
    .await
}

/// Probe whether `document_id` exists in target storage.
///
/// Issues a synchronous PointGet to the local Data Plane and returns `true`
/// if the row is present. A key with no target binding (`None`) names no
/// target row, so it is absent without a read. Inside transaction `txn_id`
/// the probe reads the transaction's overlay: a row it staged is present,
/// and a row it deleted is absent.
pub(super) async fn probe_row_in_target(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    target: ProbeTarget<'_>,
    document_id: &str,
    surrogate: Option<Surrogate>,
) -> crate::Result<bool> {
    Ok(
        fetch_target_row(state, identity, target, document_id, surrogate)
            .await?
            .is_some(),
    )
}

/// The source collection a clone reads, and the cut it reads it at.
#[derive(Clone, Copy)]
pub(super) struct SourceView<'a> {
    pub tenant_id: TenantId,
    pub source_db_id: DatabaseId,
    pub source_coll_qualified: &'a str,
    /// The cut the clone reads its source at: `AsOf` the clone's source
    /// time for a bitemporal source, `Current` otherwise.
    pub system_time: SystemTimeScope,
    /// The source surrogate high-water a KV clone read applies.
    pub kv_surrogate_ceiling: Option<u32>,
}

/// Fetch the raw msgpack bytes for a row from the source collection, as the
/// caller may see it at `view.system_time`.
///
/// Returns `None` when the row is absent in source (PointGet returned empty).
pub(super) async fn fetch_source_row(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    view: SourceView<'_>,
    document_id: &str,
    surrogate: Surrogate,
) -> crate::Result<Option<Vec<u8>>> {
    fetch_document_row(
        state,
        identity,
        DocRowFetch {
            tenant_id: view.tenant_id,
            db_id: view.source_db_id,
            collection_qualified: view.source_coll_qualified,
            document_id,
            surrogate: Some(surrogate),
            system_time: view.system_time,
            txn_id: None,
        },
    )
    .await
}

struct DocRowFetch<'a> {
    tenant_id: TenantId,
    db_id: DatabaseId,
    collection_qualified: &'a str,
    document_id: &'a str,
    surrogate: Option<Surrogate>,
    system_time: SystemTimeScope,
    txn_id: Option<TxnId>,
}

async fn fetch_document_row(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    fetch: DocRowFetch<'_>,
) -> crate::Result<Option<Vec<u8>>> {
    let DocRowFetch {
        tenant_id,
        db_id,
        collection_qualified,
        document_id,
        surrogate,
        system_time,
        txn_id,
    } = fetch;
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::from_stored(db_id, collection_qualified.to_string())?,
        document_id: document_id.to_string(),
        surrogate,
        pk_bytes: document_id.as_bytes().to_vec(),
        rls_filters: Vec::new(),
        system_time,
        valid_at_ms: None,
    });
    let plan = with_caller_rls(state, identity, tenant_id, db_id, plan).await?;
    let vshard_id =
        nodedb_types::CollectionKey::from_qualified_str(db_id, collection_qualified)?.vshard();
    let resp = dispatch_data_plane_raw(
        state,
        RawTarget {
            tenant_id,
            vshard_id,
            database_id: db_id,
            txn_id,
        },
        plan,
    )
    .await?;
    if resp.payload.is_empty() || resp.status != Status::Ok {
        return Ok(None);
    }
    Ok(Some(resp.payload.as_ref().to_vec()))
}

/// Fetch the raw value bytes for a KV row from target storage, as the caller
/// may see it. Inside a transaction the fetch reads its overlay.
pub(super) async fn fetch_kv_target_value(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    target: ProbeTarget<'_>,
    kv_key: &[u8],
) -> crate::Result<Option<Vec<u8>>> {
    fetch_kv_row(
        state,
        identity,
        KvRowFetch {
            tenant_id: target.tenant_id,
            db_id: target.db_id,
            collection_qualified: target.collection_qualified,
            kv_key,
            // Internal probe of the clone's own target collection — never
            // delegated to source, so no isolation ceiling applies.
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
            txn_id: target.txn_id,
        },
    )
    .await
}

/// Fetch the raw value bytes for a KV row from the source collection, as the
/// caller may see it through the clone at `view.system_time`.
///
/// Returns `None` when the key is absent in source (KvOp::Get returned empty).
pub(super) async fn fetch_kv_source_value(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    view: SourceView<'_>,
    kv_key: &[u8],
) -> crate::Result<Option<Vec<u8>>> {
    fetch_kv_row(
        state,
        identity,
        KvRowFetch {
            tenant_id: view.tenant_id,
            db_id: view.source_db_id,
            collection_qualified: view.source_coll_qualified,
            kv_key,
            // A key bound in the source after the clone point is not part of
            // the clone, so a copy-up or a delete count never reaches it.
            surrogate_ceiling: view.kv_surrogate_ceiling,
            system_time: view.system_time,
            txn_id: None,
        },
    )
    .await
}

struct KvRowFetch<'a> {
    tenant_id: TenantId,
    db_id: DatabaseId,
    collection_qualified: &'a str,
    kv_key: &'a [u8],
    surrogate_ceiling: Option<u32>,
    system_time: SystemTimeScope,
    txn_id: Option<TxnId>,
}

async fn fetch_kv_row(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    fetch: KvRowFetch<'_>,
) -> crate::Result<Option<Vec<u8>>> {
    let KvRowFetch {
        tenant_id,
        db_id,
        collection_qualified,
        kv_key,
        surrogate_ceiling,
        system_time,
        txn_id,
    } = fetch;
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::from_stored(db_id, collection_qualified.to_string())?,
        key: kv_key.to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling,
        system_time,
    });
    let plan = with_caller_rls(state, identity, tenant_id, db_id, plan).await?;
    let vshard_id =
        nodedb_types::CollectionKey::from_qualified_str(db_id, collection_qualified)?.vshard();
    let resp = dispatch_data_plane_raw(
        state,
        RawTarget {
            tenant_id,
            vshard_id,
            database_id: db_id,
            txn_id,
        },
        plan,
    )
    .await?;
    if resp.payload.is_empty() || resp.status != Status::Ok {
        return Ok(None);
    }
    Ok(Some(resp.payload.as_ref().to_vec()))
}

/// Apply the requesting principal's row-level security, redaction refusal, and
/// fenced permission-tree filter to a probe plan.
///
/// Copy-up reads a row out of the source collection and writes it into the
/// clone, where the source's policies no longer govern it. Without this the
/// clone will launder policy-excluded rows into readable ones. Presence probes
/// carry the same filters so a row the caller cannot see is not reported as
/// present either.
///
/// `database_id` is the database the probe plan actually targets (the
/// source database for copy-up reads, the clone's own database for presence
/// probes) — `RequestAuthScope::for_database` stamps it into `$auth.database_id`
/// in lockstep with the scalar so a database-scoped RLS predicate evaluates
/// against the database this probe reads, not the caller's session default.
async fn with_caller_rls(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    database_id: DatabaseId,
    mut plan: PhysicalPlan,
) -> crate::Result<PhysicalPlan> {
    let scope = crate::control::security::request_scope::RequestAuthScope::for_database(
        identity,
        state.auth_stores(),
        database_id,
    )?;
    crate::control::planner::rls_injection::inject_rls_for_single_plan(
        tenant_id.as_u64(),
        database_id,
        &mut plan,
        &state.rls,
        state.credentials.catalog(),
        scope.auth(),
    )?;
    crate::control::planner::redaction_refusal::refuse_unredactable_plan(
        &plan,
        tenant_id,
        database_id,
        scope.auth(),
        &state.redaction,
    )?;
    let cache = crate::control::security::auth_fence::permission_view(state, tenant_id).await?;
    let res = crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
        tenant_id.as_u64(),
        database_id,
        &mut plan,
        &cache,
        scope.auth(),
    );
    drop(cache);
    res?;
    Ok(plan)
}

/// Where [`dispatch_data_plane_raw`] sends a plan.
pub(super) struct RawTarget {
    pub tenant_id: TenantId,
    pub vshard_id: VShardId,
    pub database_id: DatabaseId,
    /// The transaction whose overlay a read consults, `None` outside one.
    pub txn_id: Option<TxnId>,
}

/// Dispatch a plan directly to the local Data Plane, bypassing WAL and Raft.
/// Used for the read probes and the autocommit KV delete inside the clone
/// write helper.
pub(super) async fn dispatch_data_plane_raw(
    state: &SharedState,
    target: RawTarget,
    plan: PhysicalPlan,
) -> crate::Result<Response> {
    let RawTarget {
        tenant_id,
        vshard_id,
        database_id,
        txn_id,
    } = target;
    let req_id = RequestId::new(
        state
            .request_id_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    );
    let deadline = crate::control::server::shared::session::StatementDeadline::of_statement(state);
    let req = Request {
        request_id: req_id,
        tenant_id,
        vshard_id,
        database_id,
        stream: crate::control::server::shared::session::connection_stream::current(),
        plan,
        deadline: deadline.instant(),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: crate::bridge::envelope::Admission::Exempt(
            crate::bridge::envelope::ExemptReason::Read,
        ),
    };
    let mut rx = state.tracker.register(req_id);
    match state.dispatcher.lock() {
        Ok(mut d) => d.dispatch(req)?,
        Err(p) => p.into_inner().dispatch(req)?,
    }
    tokio::time::timeout_at(deadline.tokio_instant(), rx.recv())
        .await
        .map_err(|_| crate::Error::DeadlineExceeded { request_id: req_id })?
        .ok_or(crate::Error::Dispatch {
            detail: "clone write probe: response channel closed".into(),
        })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use crate::control::security::auth_lease::LeaseTiming;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::permission_tree::TreeScope;
    use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
    use crate::wal::WalManager;

    fn probe_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("clone-probes.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (state, dir)
    }

    fn probe_identity(tenant: TenantId, db: DatabaseId) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            42,
            "clone-probe-user",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            Some(db),
            DatabaseSet::Some(smallvec::smallvec![db]),
        )
    }

    async fn seed_probe_tree(
        state: &SharedState,
        tenant: TenantId,
        db: DatabaseId,
        collection: &str,
        resource: &str,
    ) {
        let scope = TreeScope::new(db, tenant.as_u64());
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(
            scope.collection(collection),
            PermissionTreeDef {
                resource_column: "doc_id".into(),
                graph_index: format!("{collection}_tree"),
                permission_table: format!("{collection}_grants"),
                levels: ["none", "viewer", "commenter", "editor", "owner"]
                    .iter()
                    .map(|l| (*l).to_owned())
                    .collect(),
                read_level: "viewer".into(),
                write_level: "editor".into(),
                delete_level: "owner".into(),
            },
        );
        cache.put_grant(
            scope,
            &PermissionGrant {
                resource_id: resource.into(),
                grantee: "42".into(),
                level: "viewer".into(),
                inherited: false,
            },
        );
        cache.progress_mut().install_reload(&[]);
    }

    #[tokio::test]
    async fn with_caller_rls_injects_fenced_permission_tree_into_doc_and_kv_probes() {
        let tenant = TenantId::new(1);
        let db = DatabaseId::new(7);
        let (state, _dir) = probe_state();
        let identity = probe_identity(tenant, db);

        seed_probe_tree(&state, tenant, db, "docs", "doc_allowed").await;
        seed_probe_tree(&state, tenant, db, "kv_src", "kv_allowed").await;

        let doc_plan = with_caller_rls(
            &state,
            &identity,
            tenant,
            db,
            PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(db, "docs"),
                document_id: "doc_hidden".into(),
                surrogate: Some(Surrogate::new(1)),
                pk_bytes: b"doc_hidden".to_vec(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
                valid_at_ms: None,
            }),
        )
        .await
        .expect("document probe plan must receive permission-tree filter");

        match doc_plan {
            PhysicalPlan::Document(DocumentOp::PointGet { rls_filters, .. }) => {
                let filters: Vec<ScanFilter> =
                    zerompk::from_msgpack(&rls_filters).expect("decode doc filters");
                assert!(filters.iter().any(|f| {
                    f.field == "doc_id"
                        && matches!(f.op, FilterOp::In)
                        && matches!(&f.value, nodedb_types::Value::Array(vals) if vals.contains(&nodedb_types::Value::String("doc_allowed".into())))
                }));
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        let kv_plan = with_caller_rls(
            &state,
            &identity,
            tenant,
            db,
            PhysicalPlan::Kv(KvOp::Get {
                collection: QualifiedCollection::new(db, "kv_src"),
                key: b"k1".to_vec(),
                rls_filters: Vec::new(),
                surrogate_ceiling: None,
                system_time: SystemTimeScope::Current,
            }),
        )
        .await
        .expect("kv probe plan must receive permission-tree filter");

        match kv_plan {
            PhysicalPlan::Kv(KvOp::Get { rls_filters, .. }) => {
                let filters: Vec<ScanFilter> =
                    zerompk::from_msgpack(&rls_filters).expect("decode kv filters");
                assert!(filters.iter().any(|f| {
                    f.field == "doc_id"
                        && matches!(f.op, FilterOp::In)
                        && matches!(&f.value, nodedb_types::Value::Array(vals) if vals.contains(&nodedb_types::Value::String("kv_allowed".into())))
                }));
            }
            other => panic!("unexpected plan: {other:?}"),
        }

        // Lapsed cluster authorization lease fails closed.
        let timing = LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1))
            .expect("timing");
        assert!(state.authorization_fence.install_timing(timing));
        let behind = with_caller_rls(
            &state,
            &identity,
            tenant,
            db,
            PhysicalPlan::Document(DocumentOp::PointGet {
                collection: QualifiedCollection::new(db, "docs"),
                document_id: "doc_allowed".into(),
                surrogate: Some(Surrogate::new(1)),
                pk_bytes: b"doc_allowed".to_vec(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
                valid_at_ms: None,
            }),
        )
        .await
        .expect_err("lapsed cluster lease must fail closed");
        assert!(matches!(
            behind,
            crate::Error::AuthorizationStateBehind { .. }
        ));
    }
}
