use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::control::planner::context::QueryContext;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::collection_constraints::FieldDefinition;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::security::risk::RiskConfig;
use crate::control::server::shared::session::SessionStore;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;
use nodedb_physical::physical_plan::decode_fields_body;
use nodedb_types::protocol::BatchDocument;
use nodedb_types::{CollectionKey, Surrogate};

use super::*;

struct TestFixture {
    state: Arc<SharedState>,
    identity: AuthenticatedIdentity,
    query_ctx: QueryContext,
    sessions: SessionStore,
    peer_addr: std::net::SocketAddr,
    _dir: tempfile::TempDir,
}

impl TestFixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("doc-plan.wal")).expect("wal"));
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new_with_risk_config(dispatcher, wal, RiskConfig::default())
            .expect("shared state");
        {
            let catalog = state.credentials.catalog();
            let plain = StoredCollection::stamped_for_test(1, "plain", "owner");
            catalog
                .put_collection(DatabaseId::DEFAULT, &plain)
                .expect("put plain");

            let mut crdt = StoredCollection::stamped_for_test(1, "crdt_coll", "owner");
            crdt.crdt = true;
            catalog
                .put_collection(DatabaseId::DEFAULT, &crdt)
                .expect("put crdt");

            let mut crdt_gen = StoredCollection::stamped_for_test(1, "crdt_gen", "owner");
            crdt_gen.crdt = true;
            crdt_gen.declared_primary_key = vec!["sku".to_string()];
            crdt_gen.field_defs.push(FieldDefinition {
                name: "tax".to_string(),
                field_type: String::new(),
                default_expr: String::new(),
                value_expr: String::new(),
                assert_expr: String::new(),
                readonly: false,
                sequence_name: None,
                is_generated: true,
                generated_deps: Vec::new(),
            });
            catalog
                .put_collection(DatabaseId::DEFAULT, &crdt_gen)
                .expect("put crdt_gen");
        }
        for coll in ["plain", "crdt_coll", "crdt_gen"] {
            state
                .surrogate_assigner
                .bind_many(
                    CollectionKey::from_bare(DatabaseId::DEFAULT, coll),
                    TenantId::new(1),
                    &[(b"d1", Surrogate::new(10)), (b"d2", Surrogate::new(11))],
                )
                .expect("bind surrogates");
        }
        let identity = AuthenticatedIdentity::new_regular(
            1,
            "owner",
            TenantId::new(1),
            AuthMethod::ApiKey,
            vec![Role::ReadWrite],
            Some(DatabaseId::DEFAULT),
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );
        let query_ctx = QueryContext::for_state_with_lease(&state);
        let sessions = SessionStore::new();
        let peer_addr = "127.0.0.1:40000".parse().expect("socket addr");
        Self {
            state,
            identity,
            query_ctx,
            sessions,
            peer_addr,
            _dir: dir,
        }
    }

    fn ctx(&self) -> DispatchCtx<'_> {
        let scope = RequestAuthScope::for_database(
            &self.identity,
            self.state.auth_stores(),
            DatabaseId::DEFAULT,
        )
        .expect("scope");
        DispatchCtx {
            state: &self.state,
            identity: &self.identity,
            scope,
            query_ctx: &self.query_ctx,
            sessions: &self.sessions,
            peer_addr: &self.peer_addr,
        }
    }
}

#[tokio::test]
async fn batch_insert_refuses_crdt_collection_and_keeps_plain_collection() {
    let fx = TestFixture::new();
    let ctx = fx.ctx();
    let fields = TextFields {
        documents: Some(vec![
            BatchDocument {
                id: "d1".into(),
                fields: Value::Object([("name".into(), Value::String("Alice".into()))].into()),
            },
            BatchDocument {
                id: "d2".into(),
                fields: Value::Object([("name".into(), Value::String("Bob".into()))].into()),
            },
        ]),
        ..Default::default()
    };

    let err = build_batch_insert(&ctx, &fields, "crdt_coll")
        .await
        .unwrap_err();
    assert!(
        matches!(err, crate::Error::BadRequest { ref detail } if detail.contains("CRDT collection")),
        "expected BadRequest refusing batch insert on CRDT, got {err:?}"
    );

    let plan = build_batch_insert(&ctx, &fields, "plain")
        .await
        .expect("plain batch insert");
    assert!(matches!(
        plan,
        PhysicalPlan::Document(DocumentOp::BatchInsert { .. })
    ));
}

#[tokio::test]
async fn update_routes_to_partial_crdt_doc_upsert_and_guards_pk_and_generated() {
    let fx = TestFixture::new();
    let ctx = fx.ctx();
    let title_bytes = nodedb_types::value_to_msgpack(&Value::String("updated".into()))
        .expect("encode update value");
    let fields = TextFields {
        document_id: Some("d1".into()),
        updates: Some(vec![("title".into(), title_bytes)]),
        ..Default::default()
    };

    let crdt_plan = build_update(&ctx, &fields, "crdt_coll")
        .await
        .expect("crdt update");
    match crdt_plan {
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            document_id,
            fields: body,
            surrogate,
            partial,
            verb,
            ..
        }) => {
            assert_eq!(document_id, "d1");
            assert_eq!(surrogate, Surrogate::new(10));
            assert!(partial);
            assert_eq!(verb, CrdtWriteVerb::Update);
            let decoded = decode_fields_body(&body).expect("decode fields");
            assert_eq!(decoded.get("title"), Some(&Value::String("updated".into())));
        }
        other => panic!("expected partial CrdtOp::DocUpsert, got {other:?}"),
    }

    // Plain collection stays on DocumentOp::PointUpdate.
    let plain_plan = build_update(&ctx, &fields, "plain")
        .await
        .expect("plain update");
    assert!(matches!(
        plain_plan,
        PhysicalPlan::Document(DocumentOp::PointUpdate { .. })
    ));

    // Changing identity column on CRDT update is refused.
    let bad_id_bytes =
        nodedb_types::value_to_msgpack(&Value::String("d2".into())).expect("encode bad pk");
    let bad_pk = TextFields {
        document_id: Some("d1".into()),
        updates: Some(vec![("id".into(), bad_id_bytes)]),
        ..Default::default()
    };
    assert!(matches!(
        build_update(&ctx, &bad_pk, "crdt_coll").await,
        Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "primary_key_immutable"
    ));

    // Setting declared PRIMARY KEY to NULL on CRDT update is refused as not_null.
    let null_pk_bytes = nodedb_types::value_to_msgpack(&Value::Null).expect("encode null pk");
    let null_pk = TextFields {
        document_id: Some("d1".into()),
        updates: Some(vec![("sku".into(), null_pk_bytes)]),
        ..Default::default()
    };
    assert!(matches!(
        build_update(&ctx, &null_pk, "crdt_gen").await,
        Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "not_null"
    ));

    // Updating a generated column on CRDT update is refused.
    let tax_bytes = nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode tax");
    let gen_update = TextFields {
        document_id: Some("d1".into()),
        updates: Some(vec![("tax".into(), tax_bytes)]),
        ..Default::default()
    };
    assert!(matches!(
        build_update(&ctx, &gen_update, "crdt_gen").await,
        Err(crate::Error::RejectedConstraint { ref constraint, .. }) if constraint == "generated_always"
    ));
}

#[tokio::test]
async fn upsert_routes_to_full_crdt_doc_upsert() {
    let fx = TestFixture::new();
    let ctx = fx.ctx();
    let body = br#"{"name":"Alice","count":3}"#.to_vec();
    let fields = TextFields {
        document_id: Some("d1".into()),
        data: Some(body),
        ..Default::default()
    };

    let crdt_plan = build_upsert(&ctx, &fields, "crdt_coll")
        .await
        .expect("crdt upsert");
    match crdt_plan {
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            document_id,
            fields: encoded,
            surrogate,
            partial,
            verb,
            ..
        }) => {
            assert_eq!(document_id, "d1");
            assert_eq!(surrogate, Surrogate::new(10));
            assert!(!partial);
            assert_eq!(verb, CrdtWriteVerb::Upsert);
            let decoded = decode_fields_body(&encoded).expect("decode fields");
            assert_eq!(decoded.get("id"), Some(&Value::String("d1".into())));
            assert_eq!(decoded.get("name"), Some(&Value::String("Alice".into())));
        }
        other => panic!("expected full CrdtOp::DocUpsert, got {other:?}"),
    }

    // Plain collection stays on DocumentOp::Upsert.
    let plain_plan = build_upsert(&ctx, &fields, "plain")
        .await
        .expect("plain upsert");
    assert!(matches!(
        plain_plan,
        PhysicalPlan::Document(DocumentOp::Upsert { .. })
    ));
}

#[tokio::test]
async fn insert_select_reads_a_mixed_case_or_own_qualified_source() {
    use nodedb_physical::physical_plan::RowSource;

    let fx = TestFixture::new();
    let ctx = fx.ctx();
    for source in ["PLAIN", "0/plain"] {
        let fields = TextFields {
            source_collection: Some(source.into()),
            ..Default::default()
        };
        let plan = super::super::document_bulk::build_insert_select(&ctx, &fields, "plain")
            .await
            .unwrap_or_else(|e| panic!("{source}: {e}"));
        let PhysicalPlan::Document(DocumentOp::InsertSelect {
            source: RowSource::DocumentPages(page),
            ..
        }) = &plan
        else {
            panic!("{source}: expected a document page source, got {plan:?}");
        };
        assert_eq!(
            page.collection,
            QualifiedCollection::new(DatabaseId::DEFAULT, "plain"),
            "{source}"
        );
    }
}
