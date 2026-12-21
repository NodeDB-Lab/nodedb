use std::sync::Arc;

use nodedb_array::types::ArrayId;

use super::*;
use crate::control::security::credential::CredentialStore;

fn catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open"));
    (store, tmp)
}

fn open_plan(name: &str) -> PhysicalPlan {
    PhysicalPlan::Array(ArrayOp::OpenArray {
        array_id: ArrayId::in_database(TenantId::new(1), DatabaseId::DEFAULT, name),
        schema_msgpack: vec![0x90],
        schema_hash: 7,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
    })
}

fn entry(catalog: &SystemCatalog, plan: &PhysicalPlan) -> crate::Result<CatalogEntry> {
    entry_for(catalog, TenantId::new(1), DatabaseId::DEFAULT, plan)
}

/// A policy on a name refuses an array of that name in the same database.
#[test]
fn an_array_named_by_a_redaction_policy_is_refused() {
    use crate::control::security::redaction::{
        RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
    };
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "p".to_string(),
        tenant_id: 1,
        collection: "grid".to_string(),
        display_collection: "grid".to_string(),
        for_role: "support".to_string(),
        rules: vec![RedactionRule {
            field: "secret".to_string(),
            mode: RedactionMode::Hash,
        }],
    });
    let array =
        |database: DatabaseId, name: &str| ArrayId::in_database(TenantId::new(1), database, name);

    let err = refuse_name_under_redaction(&store, &array(DatabaseId::DEFAULT, "grid"))
        .expect_err("a policy names the array");
    assert!(
        matches!(err, crate::Error::FeatureNotSupported { .. }),
        "{err:?}"
    );
    assert!(refuse_name_under_redaction(&store, &array(DatabaseId::DEFAULT, "other")).is_ok());
    assert!(refuse_name_under_redaction(&store, &array(DatabaseId::new(7), "grid")).is_ok());
}

#[test]
fn a_collection_name_refuses_an_array_even_once_dropped() {
    let (store, _tmp) = catalog();
    let catalog = store.catalog();
    let mut collection =
        crate::control::security::catalog::StoredCollection::stamped_for_test(1, "grid", "admin");
    for is_active in [true, false] {
        collection.is_active = is_active;
        catalog
            .put_collection(DatabaseId::DEFAULT, &collection)
            .expect("put collection");
        assert!(entry(catalog, &open_plan("grid")).is_err(), "{is_active}");
    }
}

#[test]
fn create_requires_absence_and_drop_requires_presence() {
    let (store, _tmp) = catalog();
    let catalog = store.catalog();
    let drop = PhysicalPlan::Array(ArrayOp::DropArray {
        array_id: ArrayId::in_database(TenantId::new(1), DatabaseId::DEFAULT, "grid"),
    });
    assert!(entry(catalog, &drop).is_err());

    let CatalogEntry::PutArray(created) = entry(catalog, &open_plan("grid")).expect("create")
    else {
        unreachable!("CREATE ARRAY builds a put");
    };
    catalog.put_array(&created).expect("apply the create");
    assert!(entry(catalog, &open_plan("grid")).is_err());
    assert!(matches!(
        entry(catalog, &drop).expect("drop"),
        CatalogEntry::DeleteArray { moved_to: None, .. }
    ));
}

/// ALTER rewrites only the retention fields it names.
#[test]
fn alter_keeps_every_field_it_does_not_name() {
    let (store, _tmp) = catalog();
    let catalog = store.catalog();
    let CatalogEntry::PutArray(created) = entry(catalog, &open_plan("grid")).expect("create")
    else {
        unreachable!("CREATE ARRAY builds a put");
    };
    catalog.put_array(&created).expect("apply the create");

    let alter = PhysicalPlan::Meta(MetaOp::AlterArray {
        array_id: "grid".to_string(),
        audit_retain_ms: Some(Some(60_000)),
        minimum_audit_retain_ms: None,
        schema_msgpack: None,
    });
    let CatalogEntry::PutArray(altered) = entry(catalog, &alter).expect("alter") else {
        unreachable!("ALTER ARRAY builds a put");
    };
    assert_eq!(altered.audit_retain_ms, Some(60_000));
    assert_eq!(altered.minimum_audit_retain_ms, None);
    assert_eq!(altered.schema_hash, created.schema_hash);
    assert_eq!(altered.schema_msgpack, created.schema_msgpack);
    assert_eq!(altered.array_id, created.array_id);
}

fn raster_schema() -> nodedb_array::schema::ArraySchema {
    use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, DimType};
    use nodedb_array::types::domain::{Domain, DomainBound};
    let dim = |name: &str| {
        DimSpec::new(
            name,
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(1023)),
        )
    };
    ArraySchemaBuilder::new("scene")
        .dim(dim("row"))
        .dim(dim("col"))
        .attr(AttrSpec::new("b1", AttrType::UInt16, true))
        .tile_extents(vec![256, 256])
        .build()
        .expect("raster schema")
}

fn put_raster(catalog: &SystemCatalog) -> ArrayCatalogEntry {
    let plan = PhysicalPlan::Array(ArrayOp::OpenArray {
        array_id: ArrayId::in_database(TenantId::new(1), DatabaseId::DEFAULT, "scene"),
        schema_msgpack: zerompk::to_msgpack_vec(&raster_schema()).expect("encode"),
        schema_hash: 0xFEED,
        prefix_bits: 8,
        audit_retain_ms: Some(1_000),
        minimum_audit_retain_ms: Some(10),
    });
    let CatalogEntry::PutArray(created) = entry(catalog, &plan).expect("create") else {
        unreachable!("CREATE ARRAY builds a put");
    };
    catalog.put_array(&created).expect("apply the create");
    *created
}

fn alter_schema(schema_msgpack: Vec<u8>) -> PhysicalPlan {
    PhysicalPlan::Meta(MetaOp::AlterArray {
        array_id: "scene".to_string(),
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        schema_msgpack: Some(schema_msgpack),
    })
}

/// A georef change replaces the schema bytes and keeps every other field.
#[test]
fn alter_georef_keeps_hash_and_every_other_field() {
    let (store, _tmp) = catalog();
    let catalog = store.catalog();
    let created = put_raster(catalog);
    let georef = nodedb_array::schema::ArrayGeoref {
        srid: nodedb_types::geometry::Srid::new(32647).expect("srid"),
        x_dim: 1,
        y_dim: 0,
        transform: Some(nodedb_array::schema::GeoTransform([
            600_000.0, 10.0, 0.0, 700_000.0, 0.0, -10.0,
        ])),
    };
    let with_georef = raster_schema()
        .with_georef(Some(georef.clone()))
        .expect("georef");
    let bytes = zerompk::to_msgpack_vec(&with_georef).expect("encode");
    let CatalogEntry::PutArray(altered) =
        entry(catalog, &alter_schema(bytes.clone())).expect("alter")
    else {
        unreachable!("ALTER ARRAY builds a put");
    };
    assert_eq!(altered.schema_msgpack, bytes);
    assert_eq!(altered.schema_hash, created.schema_hash);
    assert_eq!(altered.prefix_bits, created.prefix_bits);
    assert_eq!(altered.audit_retain_ms, created.audit_retain_ms);
    assert_eq!(
        altered.minimum_audit_retain_ms,
        created.minimum_audit_retain_ms
    );
    assert_eq!(altered.array_id, created.array_id);
    assert_eq!(altered.created_at_ms, created.created_at_ms);
    let decoded: nodedb_array::schema::ArraySchema =
        zerompk::from_msgpack(&altered.schema_msgpack).expect("decode");
    assert_eq!(decoded.georef, Some(georef));
}

/// The apply refuses a schema that changes a field `schema_hash` covers.
#[test]
fn alter_refuses_a_content_change() {
    let (store, _tmp) = catalog();
    let catalog = store.catalog();
    put_raster(catalog);
    let mut changed = raster_schema();
    changed.tile_extents = vec![128, 128];
    let bytes = zerompk::to_msgpack_vec(&changed).expect("encode");
    assert!(entry(catalog, &alter_schema(bytes)).is_err());
}

#[test]
fn only_array_ddl_takes_the_catalog_path() {
    assert!(is_array_ddl(&open_plan("grid")));
    assert!(!is_array_ddl(&PhysicalPlan::Array(
        ArrayOp::PurgeArrayDrop {
            array_id: ArrayId::in_database(TenantId::new(1), DatabaseId::DEFAULT, "grid"),
        }
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_array_emits_msgpack_encode_count_acknowledgement() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;

    let open_task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: open_plan("grid"),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    };
    let open_resp = run_trusted_array_ddl(state, open_task)
        .await
        .expect("open array");
    assert_eq!(open_resp.status, Status::Ok);

    let alter_task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Meta(MetaOp::AlterArray {
            array_id: "grid".to_string(),
            audit_retain_ms: Some(Some(60_000)),
            minimum_audit_retain_ms: None,
            schema_msgpack: None,
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    };
    let resp = run_trusted_array_ddl(state, alter_task)
        .await
        .expect("alter array");
    let decoded = crate::data::executor::response_codec::decode_payload_value(&resp.payload)
        .expect("ALTER ARRAY acknowledgement must decode cleanly as MessagePack");
    let map = decoded.as_object().expect("count map");
    assert_eq!(
        map.get("altered"),
        Some(&nodedb_types::Value::Integer(60_000))
    );
    cluster.shutdown().await;
}
