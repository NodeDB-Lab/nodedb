use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::{
    ArrayOp, DocumentOp, ExchangeMode, ExchangeOp, QueryOp, VectorOp,
};
use nodedb_types::calvin::EngineTag;
use nodedb_types::vector_distance::DistanceMetric;
use nodedb_types::{QualifiedCollection, SystemTimeScope};

use super::*;
use crate::control::server::shared::session::read_set::ReadKey;

const TENANT: TenantId = TenantId::new(1);

fn qualified(collection: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, collection)
}

fn home_of(collection: &str) -> VShardId {
    nodedb_types::CollectionKey::from_qualified_str(DatabaseId::DEFAULT, collection)
        .expect("collection key")
        .vshard()
}

fn index_lookup(collection: &str, path: &str, value: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::IndexLookup {
        collection: qualified(collection),
        path: path.to_owned(),
        value: value.to_owned(),
        system_time: SystemTimeScope::Current,
    })
}

fn indexed_fetch(collection: &str, path: &str, value: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::IndexedFetch {
        collection: qualified(collection),
        path: path.to_owned(),
        value: value.to_owned(),
        also: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        limit: usize::MAX,
        offset: 0,
        sort_keys: Vec::new(),
        system_time: SystemTimeScope::Current,
    })
}

fn array_scan(array: &str) -> PhysicalPlan {
    PhysicalPlan::Array(ArrayOp::SurrogateBitmapScan {
        array_id: ArrayId::new(TENANT, array),
        slice_msgpack: Vec::new(),
        system_time: SystemTimeScope::Current,
    })
}

fn search(collection: &str, prefilter: Option<PhysicalPlan>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::Search {
        collection: qualified(collection),
        query_vector: vec![1.0, 0.0, 0.0],
        top_k: Some(10),
        ef_search: 0,
        metric: Some(DistanceMetric::L2),
        filter_bitmap: None,
        field_name: String::new(),
        rls_filters: Vec::new(),
        filters: Vec::new(),
        inline_prefilter_plan: prefilter.map(Box::new),
        ann_options: Default::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        system_time: SystemTimeScope::Current,
    })
}

/// A join whose sides are embedded, so it names no collection itself,
/// with one bitmap producer per side.
fn embedded_join(left_bitmap: PhysicalPlan, right_bitmap: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: qualified(""),
        right_collection: qualified(""),
        left_alias: None,
        right_alias: None,
        on: vec![("id".to_owned(), "id".to_owned())],
        join_type: "inner".to_owned(),
        limit: 0,
        projection: Vec::new(),
        computed_projection: Vec::new(),
        join_filters: Vec::new(),
        post_filters: Vec::new(),
        left_input: None,
        right_input: None,
        left_bitmap: Some(Box::new(left_bitmap)),
        right_bitmap: Some(Box::new(right_bitmap)),
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters: Vec::new(),
        right_scan_filters: Vec::new(),
    })
}

fn tree<'a>(plan: &'a PhysicalPlan, read_vshards: &'a ReadShards) -> ReadTree<'a> {
    ReadTree {
        plan,
        read_vshards,
        found: true,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TENANT,
    }
}

#[test]
fn an_index_prefilter_records_its_collection_with_its_index_key() {
    let plan = search("memo", Some(index_lookup("agents", "agent_id", "a")));
    let reported = ReadShards::single(home_of("memo"));
    let entries = tree(&plan, &reported).entries();

    let prefilter: Vec<&ReadSetEntry> = entries
        .iter()
        .filter(|entry| entry.collection == "agents")
        .collect();
    assert_ne!(home_of("agents"), home_of("memo"), "the names home apart");
    assert_eq!(prefilter.len(), 2, "{entries:?}");
    assert!(prefilter.iter().all(|entry| {
        entry.engine == EngineTag::Document
            && entry.key
                == ReadKey::IndexEq {
                    field: "agent_id".to_owned(),
                    value: "a".to_owned(),
                }
            && entry.observed_at.is_none()
    }));
    // One entry on its own vShard, one homed on the search's vShard.
    assert_eq!(prefilter[0].home, None);
    assert_eq!(prefilter[1].home, Some(home_of("memo")));
    assert!(
        entries
            .iter()
            .any(|entry| entry.collection == "memo" && entry.engine == EngineTag::Vector),
        "the search records its own collection"
    );
}

#[test]
fn an_array_prefilter_records_the_array_as_a_slice_does() {
    let plan = search("genes", Some(array_scan("genome")));
    let reported = ReadShards::single(home_of("genes"));
    let entries = tree(&plan, &reported).entries();

    let array: Vec<&ReadSetEntry> = entries
        .iter()
        .filter(|entry| entry.collection == "genome")
        .collect();
    assert!(!array.is_empty(), "{entries:?}");
    assert!(
        array
            .iter()
            .all(|entry| entry.engine == EngineTag::Array && entry.key == ReadKey::Predicate)
    );
    assert!(
        array
            .iter()
            .any(|entry| entry.validation_vshard() == Some(home_of("genes"))),
        "the scan ran on the search's vShard"
    );
}

#[test]
fn nested_entries_leave_out_the_root_read() {
    let plan = search("memo", Some(index_lookup("agents", "agent_id", "a")));
    let reported = ReadShards::single(home_of("memo"));
    let entries = tree(&plan, &reported).nested_entries();
    assert!(!entries.is_empty());
    assert!(entries.iter().all(|entry| entry.collection == "agents"));
}

#[test]
fn a_plan_with_no_nested_read_records_only_itself() {
    let plan = search("memo", None);
    let reported = ReadShards::single(home_of("memo"));
    let read = tree(&plan, &reported);
    assert!(read.nested_entries().is_empty());
    let entries = read.entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].collection, "memo");
    assert_eq!(entries[0].home, None);
}

#[test]
fn join_bitmap_producers_record_and_a_collectionless_join_records_nothing() {
    let plan = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(embedded_join(
            indexed_fetch("orders", "status", "open"),
            indexed_fetch("users", "tier", "gold"),
        )),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }));
    let reported = ReadShards::new();
    let entries = tree(&plan, &reported).nested_entries();
    assert_eq!(
        entries,
        vec![
            ReadSetEntry {
                engine: EngineTag::Document,
                database_id: DatabaseId::DEFAULT,
                tenant_id: TENANT,
                collection: "orders".to_owned(),
                key: ReadKey::IndexEq {
                    field: "status".to_owned(),
                    value: "open".to_owned(),
                },
                observed_at: None,
                home: None,
            },
            ReadSetEntry {
                engine: EngineTag::Document,
                database_id: DatabaseId::DEFAULT,
                tenant_id: TENANT,
                collection: "users".to_owned(),
                key: ReadKey::IndexEq {
                    field: "tier".to_owned(),
                    value: "gold".to_owned(),
                },
                observed_at: None,
                home: None,
            },
        ],
        "the join names no collection, so it adds no whole-vShard entry"
    );
}

#[test]
fn a_repeated_nested_read_records_once() {
    let plan = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(embedded_join(
            indexed_fetch("orders", "status", "open"),
            indexed_fetch("orders", "status", "open"),
        )),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }));
    let reported = ReadShards::new();
    assert_eq!(tree(&plan, &reported).nested_entries().len(), 1);
}
