use super::*;
use tempfile::TempDir;

fn cat() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&tmp.path().join("system.redb")).unwrap();
    (cat, tmp)
}

#[test]
fn empty_catalog_has_no_dependents() {
    let (c, _t) = cat();
    let mut visited = HashSet::new();
    let deps = collect_dependents(&c, DatabaseId::DEFAULT, 1, "users", &mut visited).unwrap();
    assert!(deps.is_empty());
}

#[test]
fn visited_suppresses_duplicates_across_calls() {
    let (c, _t) = cat();
    use crate::control::security::catalog::sequence_types::StoredSequence;
    let mut sequence = StoredSequence::new(
        DatabaseId::DEFAULT.as_u64(),
        1,
        "users_id_seq".into(),
        "o".into(),
    );
    sequence.owned_by_collection = Some("users".into());
    c.put_sequence(&sequence).unwrap();

    let mut visited = HashSet::new();
    let first = collect_dependents(&c, DatabaseId::DEFAULT, 1, "users", &mut visited).unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].kind, DependentKind::Sequence);

    let second = collect_dependents(&c, DatabaseId::DEFAULT, 1, "users", &mut visited).unwrap();
    assert!(second.is_empty(), "visited set must suppress re-emission");
}

#[test]
fn streaming_mvs_are_database_scoped_in_collection_cascades() {
    use crate::control::security::catalog::StoredMaterializedView;
    use crate::event::cdc::stream_def::{
        ChangeStreamDef, CompactionConfig, LateDataPolicy, OpFilter, RetentionConfig, StreamFormat,
    };
    use crate::event::kafka::KafkaDeliveryConfig;
    use crate::event::streaming_mv::StreamingMvDef;
    use crate::event::webhook::WebhookConfig;

    let (catalog, _tmp) = cat();
    for database_id in [DatabaseId::new(1), DatabaseId::new(2)] {
        catalog
            .put_change_stream(&ChangeStreamDef {
                database_id,
                tenant_id: 7,
                name: "orders_stream".into(),
                collection: "orders".into(),
                op_filter: OpFilter::all(),
                format: StreamFormat::Json,
                retention: RetentionConfig::default(),
                compaction: CompactionConfig::default(),
                webhook: WebhookConfig::default(),
                late_data: LateDataPolicy::default(),
                kafka: KafkaDeliveryConfig::default(),
                owner: "admin".into(),
                created_at: 0,
                subscriber_roles: Vec::new(),
                modification_hlc: nodedb_types::Hlc::ZERO,
            })
            .unwrap();
        catalog
            .put_streaming_mv(&StreamingMvDef {
                database_id,
                tenant_id: 7,
                name: "orders_summary".into(),
                source_stream: "orders_stream".into(),
                group_by_columns: Vec::new(),
                aggregates: Vec::new(),
                filter_expr: None,
                owner: "admin".into(),
                created_at: 0,
            })
            .unwrap();
    }

    // Periodic and streaming MVs live in separate catalogs and can share a
    // name. The cascade must retain both instead of collapsing them in the
    // visited set.
    catalog
        .put_materialized_view(&StoredMaterializedView {
            database_id: 1,
            tenant_id: 7,
            name: "orders_summary".into(),
            source: "orders".into(),
            query_sql: "SELECT 1".into(),
            refresh_mode: "auto".into(),
            owner: "admin".into(),
            created_at: 0,
            descriptor_version: 0,
            modification_hlc: Default::default(),
        })
        .unwrap();

    let mut visited = HashSet::new();
    let deps = collect_dependents(&catalog, DatabaseId::new(1), 7, "orders", &mut visited).unwrap();
    assert_eq!(
        deps,
        vec![
            Dependent {
                kind: DependentKind::MaterializedView,
                name: "orders_summary".into(),
            },
            Dependent {
                kind: DependentKind::StreamingMaterializedView,
                name: "orders_summary".into(),
            },
            Dependent {
                kind: DependentKind::ChangeStream,
                name: "orders_stream".into(),
            },
        ]
    );
}

#[test]
fn dependents_error_names_every_dependent() {
    let deps = vec![
        Dependent {
            kind: DependentKind::Trigger,
            name: "t1".into(),
        },
        Dependent {
            kind: DependentKind::Sequence,
            name: "s1".into(),
        },
    ];
    let e = dependents_error(1, "users", &deps);
    match e {
        crate::Error::DependentObjectsExist {
            dependent_count,
            dependents,
            root_name,
            ..
        } => {
            assert_eq!(dependent_count, 2);
            assert_eq!(root_name, "users");
            assert!(dependents.iter().any(|(k, n)| k == "trigger" && n == "t1"));
            assert!(dependents.iter().any(|(k, n)| k == "sequence" && n == "s1"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}
