// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::transaction::overlay::TxnOverlay;
use crate::engine::document::store::{CollectionConfig, IndexPath};
use nodedb_types::RowIdentity;

fn unique_core(
    dir: &std::path::Path,
) -> (
    CoreLoop,
    Box<dyn std::any::Any>,
    Box<dyn std::any::Any>,
    CollectionConfig,
) {
    let (mut core, req, resp) = make_core_with_dir(dir);
    let mut config = CollectionConfig::new("u");
    config.index_paths.push(IndexPath {
        unique: true,
        ..IndexPath::new("k")
    });
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(1), "u".to_string()),
        config.clone(),
    );
    core.maintain_registered_paths_for_test();
    (core, Box::new(req), Box::new(resp), config)
}

fn body(k: &str) -> Vec<u8> {
    doc_format::encode_to_msgpack(&serde_json::json!({ "k": k }))
}

fn check(
    core: &CoreLoop,
    txn_id: TxnId,
    config: &CollectionConfig,
    surr: u32,
    k: &str,
) -> crate::Result<()> {
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(1), "u".to_string());
    let doc = doc_format::decode_document_value(&body(k))?;
    core.stage_statement_unique_check(
        &StagedStatement {
            database_id: 0,
            tid: 1,
            txn_id,
            coll_key: &coll_key,
        },
        config,
        &[(surr, &doc)],
    )
}

#[test]
fn incremental_staged_unique_handles_dup_overwrite_savepoint_and_truncate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp, config) = unique_core(dir.path());
    let txn_id = TxnId::new(77);
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(1), "u".to_string());
    let mut ov = TxnOverlay::new();
    ov.insert_put(
        coll_key.clone(),
        1,
        &RowIdentity::from_user_key("r1"),
        body("k1"),
    )
    .expect("put r1");
    core.txn_overlays.insert(txn_id, ov);

    // Duplicate rejected, distinct accepted.
    assert!(check(&core, txn_id, &config, 2, "k1").is_err());
    check(&core, txn_id, &config, 2, "k2").expect("k2 free");
    core.txn_overlays
        .get_mut(&txn_id)
        .expect("ov")
        .insert_put(
            coll_key.clone(),
            2,
            &RowIdentity::from_user_key("r2"),
            body("k2"),
        )
        .expect("put r2");

    // Overwrite r1 k1 -> k3 releases k1 for r3.
    core.txn_overlays
        .get_mut(&txn_id)
        .expect("ov")
        .insert_put(
            coll_key.clone(),
            1,
            &RowIdentity::from_user_key("r1"),
            body("k3"),
        )
        .expect("update r1");
    check(&core, txn_id, &config, 3, "k1").expect("k1 released");
    assert!(check(&core, txn_id, &config, 3, "k3").is_err());

    // Savepoint rollback releases k4.
    let sp = core.txn_overlays.get(&txn_id).expect("ov").journal_len();
    core.txn_overlays
        .get_mut(&txn_id)
        .expect("ov")
        .insert_put(
            coll_key.clone(),
            4,
            &RowIdentity::from_user_key("r4"),
            body("k4"),
        )
        .expect("put r4");
    assert!(check(&core, txn_id, &config, 5, "k4").is_err());
    core.txn_overlays
        .get_mut(&txn_id)
        .expect("ov")
        .rollback_to(sp)
        .expect("rollback");
    check(&core, txn_id, &config, 5, "k4").expect("k4 freed by rollback");

    // Truncate clears staged claims so k2 can be reclaimed.
    core.txn_overlays
        .get_mut(&txn_id)
        .expect("ov")
        .mark_truncated(coll_key)
        .expect("truncate");
    check(&core, txn_id, &config, 6, "k2").expect("k2 freed by truncate");
}
