use super::*;
use crate::control::server::shared::plan_util::plan_engine;
use nodedb_physical::physical_plan::{DocumentOp, KvOp};
use nodedb_types::QualifiedCollection;

fn session_id() -> SessionId {
    SessionId::from(
        "127.0.0.1:5599"
            .parse::<std::net::SocketAddr>()
            .expect("test address"),
    )
}

fn kv_get(collection: &str, key: &[u8]) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        key: key.to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn kv_batch_get(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::BatchGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        keys: vec![b"a".to_vec(), b"b".to_vec()],
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn begun_session() -> (SessionStore, SessionId) {
    let sessions = SessionStore::new();
    let session_id = session_id();
    sessions.ensure_session(match session_id {
        SessionId::LegacySocket(addr) => addr,
        SessionId::Connection(_) => unreachable!("legacy test identity"),
    });
    sessions.begin(session_id).expect("begin");
    (sessions, session_id)
}

/// Build a minimal `SharedState` for the read-capture seam. The hot-key
/// table starts empty, so `is_hot` is always false here and the
/// reserve-at-read path is a no-op — these tests exercise read-set capture,
/// not reservation. The returned `TempDir` must outlive the state (it backs
/// the test WAL).
fn test_state() -> (std::sync::Arc<SharedState>, tempfile::TempDir) {
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (state, dir)
}

/// The vShard a read of `collection` validates on.
fn home_of(collection: &str) -> VShardId {
    nodedb_types::CollectionKey::from_qualified_str(DatabaseId::DEFAULT, collection)
        .expect("collection key")
        .vshard()
}

/// `collection`'s home vShard, as a read of it reports it.
fn observed(collection: &str) -> ReadShards {
    ReadShards::single(home_of(collection))
}

#[tokio::test]
async fn point_read_records_point_key() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &kv_get("c", b"k1"),
            read_vshards: &observed("c"),
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0].engine, EngineTag::Kv);
    assert_eq!(rs[0].collection, "c");
    assert_eq!(rs[0].observed_at, None);
    assert_eq!(rs[0].home, None);
    assert_eq!(rs[0].validation_vshard(), Some(home_of("c")));
    assert_eq!(
        rs[0].key,
        ReadKey::Point {
            repr: ReadPoint::KvKey(Box::from(b"k1".as_slice())),
        }
    );
}

#[tokio::test]
async fn predicate_read_records_predicate_key() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    // A batch get spans multiple keys — recorded as a collection-scoped
    // predicate (never under-approximated to a single key).
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &kv_batch_get("c"),
            read_vshards: &observed("c"),
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0].key, ReadKey::Predicate);
}

/// A distributed capture of a collection the catalog no longer holds
/// records a collection-scoped predicate on the name's vShard, so commit
/// validates it like any other read of that collection.
#[tokio::test]
async fn an_absence_read_records_a_predicate_on_the_name() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    let plan = crate::control::server::exchange::full_scan::read_set_scan_plan(
        &state,
        DatabaseId::DEFAULT,
        TenantId::new(1),
        crate::control::server::exchange::full_scan::ScanSide::read_set_only("gone"),
    )
    .expect("absence read");
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &plan,
            read_vshards: &observed("gone"),
            found: false,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0].collection, "gone");
    assert_eq!(rs[0].key, ReadKey::Predicate);
    assert_eq!(rs[0].validation_vshard(), Some(home_of("gone")));
}

#[tokio::test]
async fn a_read_records_every_vshard_it_reported() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    // The collection's own vShard validates the unhomed entry. Another
    // reported vShard validates an entry homed there.
    let other = VShardId::new((home_of("c").as_u32() + 1) % VShardId::COUNT);
    let mut versions = observed("c");
    versions.note(other);
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &kv_batch_get("c"),
            read_vshards: &versions,
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 2);
    assert_eq!(rs[0].home, None);
    assert_eq!(rs[1].home, Some(other));
    assert_eq!(rs[1].collection, "c");
}

#[tokio::test]
async fn a_read_with_no_reported_vshard_records_its_collection() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &kv_get("c", b"k1"),
            read_vshards: &ReadShards::new(),
            found: false,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0].home, None);
    assert_eq!(rs[0].validation_vshard(), Some(home_of("c")));
}

fn snapshot_read(observed_at: Option<i64>) -> ReadSetEntry {
    ReadSetEntry {
        engine: EngineTag::Document,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: "c".to_owned(),
        key: ReadKey::Predicate,
        observed_at,
        home: None,
    }
}

#[test]
fn a_block_validates_at_its_snapshot() {
    assert_eq!(
        read_snapshot_ordinal(Some(40), &[snapshot_read(None)]).expect("snapshot"),
        Some(40)
    );
    // A write-only block still validates its write keys at its snapshot.
    assert_eq!(
        read_snapshot_ordinal(Some(40), &[]).expect("snapshot"),
        Some(40)
    );
    assert_eq!(read_snapshot_ordinal(None, &[]).expect("snapshot"), None);
}

#[test]
fn a_pinned_read_lowers_the_snapshot_to_its_cut() {
    let reads = [snapshot_read(None), snapshot_read(Some(25))];
    assert_eq!(
        read_snapshot_ordinal(Some(40), &reads).expect("snapshot"),
        Some(25)
    );
    // Outside a block only pinned reads carry an ordinal.
    assert_eq!(
        read_snapshot_ordinal(None, &[snapshot_read(Some(25)), snapshot_read(Some(31))])
            .expect("snapshot"),
        Some(25)
    );
}

#[test]
fn a_read_with_no_ordinal_outside_a_snapshot_is_refused() {
    assert!(read_snapshot_ordinal(None, &[snapshot_read(None)]).is_err());
}

#[tokio::test]
async fn absent_key_point_read_is_recorded() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    // A "not found" is a validatable phantom observation: the KV point entry
    // is recorded (as `found = false`). KV keeps the
    // precise byte key — the identity any future insert of that key reuses.
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &kv_get("c", b"missing"),
            read_vshards: &observed("c"),
            found: false,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(
        rs[0].key,
        ReadKey::Point {
            repr: ReadPoint::KvKey(Box::from(b"missing".as_slice())),
        }
    );
}

fn doc_point_get(collection: &str, surrogate: u32) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: "d".to_string(),
        surrogate: Some(nodedb_types::Surrogate::new(surrogate)),
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        include_version: false,
    })
}

#[tokio::test]
async fn document_point_read_hit_records_precise_surrogate() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    // A hit keeps the precise cross-engine surrogate so the common case is
    // validated per-key (no over-abort).
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &doc_point_get("docs", 42),
            read_vshards: &observed("docs"),
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(
        rs[0].key,
        ReadKey::Point {
            repr: ReadPoint::Surrogate(42),
        }
    );
}

#[tokio::test]
async fn absent_document_point_read_records_predicate() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    // A miss degrades to the collection-scoped predicate: the placeholder
    // surrogate will never collide with a phantom insert's fresh surrogate,
    // so the collection floor is the only safe read identity.
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &doc_point_get("docs", 999),
            read_vshards: &observed("docs"),
            found: false,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 1);
    assert_eq!(rs[0].key, ReadKey::Predicate);
}

#[tokio::test]
async fn autocommit_reads_are_not_recorded() {
    let (state, _dir) = test_state();
    let sessions = SessionStore::new();
    let a = session_id();
    sessions.ensure_session(std::net::SocketAddr::from(([127, 0, 0, 1], 5599)));
    // No BEGIN: outside a transaction block the read-set stays empty.
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &kv_get("c", b"k1"),
            read_vshards: &observed("c"),
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    assert!(sessions.take_read_set(a).is_empty());
}

#[tokio::test]
async fn a_read_of_no_collection_records_one_homed_entry_per_vshard() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    // A read that names no collection observed every collection on each
    // vShard it reported.
    let plan = PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::CreateSnapshot);
    let mut versions = ReadShards::single(VShardId::new(3));
    versions.note(VShardId::new(8));
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &plan,
            read_vshards: &versions,
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert_eq!(rs.len(), 2);
    assert_eq!(rs[0].home, Some(VShardId::new(3)));
    assert_eq!(rs[1].home, Some(VShardId::new(8)));
    assert!(rs.iter().all(|entry| entry.collection.is_empty()));
}

/// A vector search prefiltered by an index lookup on another collection.
fn prefiltered_search() -> PhysicalPlan {
    PhysicalPlan::Vector(nodedb_physical::physical_plan::VectorOp::Search {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "memo"),
        query_vector: vec![1.0, 0.0],
        top_k: Some(2),
        ef_search: 0,
        metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
        filter_bitmap: None,
        field_name: String::new(),
        rls_filters: Vec::new(),
        filters: Vec::new(),
        inline_prefilter_plan: Some(Box::new(PhysicalPlan::Document(DocumentOp::IndexLookup {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "agents"),
            path: "agent_id".to_string(),
            value: "a".to_string(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }))),
        ann_options: Default::default(),
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn agents_index_read() -> ReadKey {
    // Secondary-index reads validate at collection-predicate scope to prevent
    // write skew on unindexed columns (#758).
    ReadKey::Predicate
}

#[tokio::test]
async fn a_read_records_the_reads_nested_in_it() {
    let (state, _dir) = test_state();
    let (sessions, a) = begun_session();
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &prefiltered_search(),
            read_vshards: &observed("memo"),
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    let rs = sessions.take_read_set(a);
    assert!(
        rs.iter()
            .any(|e| e.collection == "memo" && e.key == ReadKey::Predicate)
    );
    assert!(
        rs.iter()
            .any(|e| e.collection == "agents" && e.key == agents_index_read() && e.home.is_none())
    );
}

#[tokio::test]
async fn nested_recording_skips_the_root_read() {
    let (sessions, a) = begun_session();
    record_nested_read_set(
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &prefiltered_search(),
            read_vshards: &observed("memo"),
            found: true,
            read_surrogates: None,
        },
    );
    let rs = sessions.take_read_set(a);
    assert!(!rs.is_empty());
    assert!(rs.iter().all(|e| e.collection == "agents"));
}

#[tokio::test]
async fn autocommit_nested_reads_are_not_recorded() {
    let (state, _dir) = test_state();
    let sessions = SessionStore::new();
    let a = session_id();
    sessions.ensure_session(std::net::SocketAddr::from(([127, 0, 0, 1], 5599)));
    record_read_set(
        &state,
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &prefiltered_search(),
            read_vshards: &observed("memo"),
            found: true,
            read_surrogates: None,
        },
    )
    .await;
    record_nested_read_set(
        &sessions,
        a,
        TenantId::new(1),
        ReadCapture {
            plan: &prefiltered_search(),
            read_vshards: &observed("memo"),
            found: true,
            read_surrogates: None,
        },
    );
    assert!(sessions.take_read_set(a).is_empty());
}

#[test]
fn point_get_document_uses_surrogate_identity() {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".to_string(),
        surrogate: Some(nodedb_types::Surrogate::new(42)),
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        include_version: false,
    });
    assert_eq!(
        read_key_of(&plan, true),
        ReadKey::Point {
            repr: ReadPoint::Surrogate(42),
        }
    );
    assert_eq!(plan_engine(&plan), EngineTag::Document);
}

fn indexed_fetch(collection: &str, path: &str, value: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::IndexedFetch {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        path: path.to_string(),
        value: value.to_string(),
        values: Vec::new(),
        also: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        limit: 0,
        offset: 0,
        sort_keys: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn range_scan(
    collection: &str,
    field: &str,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::RangeScan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        field: field.to_string(),
        lower: lower.map(|b| b.to_vec()),
        upper: upper.map(|b| b.to_vec()),
        limit: 0,
        rls_filters: Vec::new(),
        with_valid_time: false,
        lower_inclusive: true,
        upper_inclusive: false,
        ascending: true,
        codec_encoded: false,
        filters: Vec::new(),
        offset: 0,
        sys_cutoff: None,
        projection: Vec::new(),
    })
}

#[test]
fn indexed_fetch_records_predicate() {
    // A secondary-index equality read returns unindexed columns too, so it
    // validates at collection-predicate scope to prevent write skew (#758).
    let plan = indexed_fetch("users", "$.email", "a@b.c");
    assert_eq!(read_key_of(&plan, true), ReadKey::Predicate);
}

#[test]
fn range_scan_records_predicate() {
    // A secondary-index range read validates at collection-predicate scope to
    // prevent write skew on unindexed columns (#758).
    let plan = range_scan("users", "$.age", Some(b"18"), Some(b"65"));
    assert_eq!(read_key_of(&plan, true), ReadKey::Predicate);
}

#[test]
fn indexed_read_keys_narrows_with_surrogates_and_bounds_at_cap() {
    use crate::bridge::envelope::MAX_TRACKED_INDEX_POINTS;
    use crate::control::server::shared::plan_util::indexed_read_keys;

    let plan = indexed_fetch("users", "$.grp", "g1");
    assert_eq!(indexed_read_keys(&plan, None), None);

    // Empty candidate list still emits IndexEq so disjoint empty reads stay concurrent.
    assert_eq!(
        indexed_read_keys(&plan, Some(&[])),
        Some(vec![ReadKey::IndexEq {
            field: "$.grp".into(),
            value: "g1".into(),
        }])
    );

    // Bounded candidates emit IndexEq + one Point per candidate surrogate.
    assert_eq!(
        indexed_read_keys(&plan, Some(&[10, 20])),
        Some(vec![
            ReadKey::IndexEq {
                field: "$.grp".into(),
                value: "g1".into(),
            },
            ReadKey::Point {
                repr: ReadPoint::Surrogate(10),
            },
            ReadKey::Point {
                repr: ReadPoint::Surrogate(20),
            },
        ])
    );

    // Over-cap degrades cleanly to None (caller keeps ReadKey::Predicate).
    let over: Vec<u32> = (0..=(MAX_TRACKED_INDEX_POINTS as u32)).collect();
    assert_eq!(indexed_read_keys(&plan, Some(&over)), None);

    let rplan = range_scan("users", "$.age", Some(b"18"), Some(b"65"));
    assert_eq!(
        indexed_read_keys(&rplan, Some(&[7])),
        Some(vec![
            ReadKey::IndexRange {
                field: "$.age".into(),
                lo: Some("18".into()),
                hi: Some("65".into()),
            },
            ReadKey::Point {
                repr: ReadPoint::Surrogate(7),
            },
        ])
    );

    // Multi-key IndexedFetch emits one IndexEq per distinct value + Points.
    let mut multi_plan = indexed_fetch("users", "$.grp", "g1");
    if let PhysicalPlan::Document(DocumentOp::IndexedFetch { values, .. }) = &mut multi_plan {
        *values = vec!["g1".into(), "g2".into()];
    }
    assert_eq!(
        indexed_read_keys(&multi_plan, Some(&[11, 22])),
        Some(vec![
            ReadKey::IndexEq {
                field: "$.grp".into(),
                value: "g1".into(),
            },
            ReadKey::IndexEq {
                field: "$.grp".into(),
                value: "g2".into(),
            },
            ReadKey::Point {
                repr: ReadPoint::Surrogate(11),
            },
            ReadKey::Point {
                repr: ReadPoint::Surrogate(22),
            },
        ])
    );
    if let PhysicalPlan::Document(DocumentOp::IndexedFetch { values, .. }) = &mut multi_plan {
        *values = (0..=(MAX_TRACKED_INDEX_POINTS))
            .map(|i| format!("g{i}"))
            .collect();
    }
    assert_eq!(indexed_read_keys(&multi_plan, Some(&[])), None);
}
