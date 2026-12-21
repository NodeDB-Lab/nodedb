use super::*;

/// A resolve part's KV op with pending columns classifies like any
/// other: its collection is collected and no columns are read.
#[test]
fn a_pending_kv_op_classifies_by_its_collection() {
    let op = KvOp::Put {
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "c"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    };
    let mut collections = BTreeSet::new();
    classify_kv_op(&op, &mut collections).expect("a pending op classifies");
    assert_eq!(
        collections.into_iter().collect::<Vec<_>>(),
        vec!["c".to_string()]
    );
}

#[test]
fn classify_overlay_only_collections_routes_by_engine_without_cp_plans() {
    use nodedb_types::{RowIdentity, VectorPrimaryConfig};

    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::transaction::overlay::StagedTtl;
    use crate::engine::document::store::CollectionConfig;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
    let db = DatabaseId::DEFAULT;
    let tid = 1u64;
    let tenant = TenantId::new(tid);
    let txn = TxnId::new(91);

    let key = |name: &str| (db, tenant, name.to_string());
    core.txn_overlay_mut(txn)
        .insert_put(key("docs"), 1, &RowIdentity::from_user_key("d1"), vec![1])
        .expect("stage doc");
    core.txn_overlay_mut(txn)
        .note_base_pk(&key("col_tbl"), 2, vec![2])
        .expect("stage columnar base pk");
    core.txn_overlay_mut(txn)
        .insert_put(key("vecs"), 3, &RowIdentity::from_user_key("v1"), vec![3])
        .expect("stage vector primary");
    core.txn_overlay_mut(txn)
        .set_ttl(
            key("kv_tbl"),
            4,
            &RowIdentity::from_user_key("6b"),
            StagedTtl::ExpireAt(5000),
        )
        .expect("stage kv ttl");
    core.txn_overlay_mut(txn)
        .insert_put(
            key("crdt_tbl"),
            5,
            &RowIdentity::from_user_key("c1"),
            vec![5],
        )
        .expect("stage crdt");

    let mut vp_cfg = CollectionConfig::new("vecs");
    vp_cfg.vector_primary = Some(Box::new(VectorPrimaryConfig {
        vector_field: "emb".to_owned(),
        ..Default::default()
    }));
    core.doc_configs.insert(key("vecs"), vp_cfg);
    core.doc_configs.insert(
        key("crdt_tbl"),
        CollectionConfig::new("crdt_tbl").with_crdt(),
    );

    let (mut kv, mut doc) = (BTreeSet::new(), BTreeSet::new());
    let (mut columnar, mut vector_primary) = (BTreeMap::new(), BTreeMap::new());
    core.classify_overlay_only_collections(
        db,
        tid,
        txn,
        &[],
        &mut OverlayResolveTargets {
            kv: &mut kv,
            doc: &mut doc,
            columnar: &mut columnar,
            vector_primary: &mut vector_primary,
        },
    );
    assert_eq!(doc.into_iter().collect::<Vec<_>>(), vec!["docs"]);
    assert_eq!(kv.into_iter().collect::<Vec<_>>(), vec!["kv_tbl"]);
    assert!(columnar.contains_key("col_tbl"));
    assert_eq!(
        vector_primary.get("vecs").map(|w| w.field.as_str()),
        Some("emb")
    );
    assert!(!vector_primary.contains_key("crdt_tbl"));
}
