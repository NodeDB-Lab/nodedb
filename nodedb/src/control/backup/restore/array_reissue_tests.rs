use nodedb_types::DatabaseId;
use nodedb_types::backup_envelope::{EnvelopeMeta, Section};

use super::*;

#[test]
fn array_row_of_another_tenant_refuses_validation() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let entry = ArrayCatalogEntry {
        array_id: ArrayId::in_database(TenantId::new(2), DatabaseId::DEFAULT, "grid"),
        name: "grid".into(),
        schema_msgpack: vec![0x80],
        schema_hash: 1,
        created_at_ms: 1,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: Hlc::ZERO,
        incarnation: Hlc::ZERO,
    };
    let blob = ArrayCatalogBlob {
        database_id: 0,
        name: "grid".into(),
        bytes: zerompk::to_msgpack_vec(&entry).expect("entry bytes"),
    };
    let env = Envelope {
        meta: EnvelopeMeta {
            tenant_id: 1,
            source_vshard_count: 1,
            hash_seed: 0,
            snapshot_watermark: 0,
        },
        sections: vec![Section {
            origin_node_id: SECTION_ORIGIN_ARRAY_CATALOG,
            body: zerompk::to_msgpack_vec(&vec![blob]).expect("section"),
        }],
    };
    let dbs = vec![DatabaseBlob {
        database_id: 0,
        name: "default".into(),
        descriptor: Vec::new(),
        database_quota: None,
        tenant_quota: None,
    }];
    let err = validate_array_rows(&catalog, TenantId::new(1), &env, &dbs, &BTreeMap::new())
        .expect_err("foreign tenant array row must refuse");
    assert!(err.to_string().contains("not tenant 1"), "{err}");
}
