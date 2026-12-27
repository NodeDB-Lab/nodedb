// SPDX-License-Identifier: BUSL-1.1

//! Every checkpoint loader refuses a path it cannot look up. A file in the
//! place of a directory makes each lookup below it fail.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;

type Load = fn(&mut CoreLoop) -> crate::Result<()>;

#[test]
fn a_loader_refuses_a_checkpoint_it_cannot_look_up() {
    let loaders: [(&str, Load); 9] = [
        ("crdt-ckpt/core-0", |core| core.load_crdt_checkpoints()),
        ("kv-ckpt/core-0", |core| core.load_kv_checkpoints()),
        ("vector-ckpt/core-0", |core| core.load_vector_checkpoints()),
        ("columnar-ckpt/core-0", |core| {
            core.load_columnar_checkpoints()
        }),
        ("spatial-ckpt/core-0", |core| {
            core.load_spatial_checkpoints()
        }),
        ("sparse-vector-ckpt/core-0", |core| {
            core.load_sparse_vector_checkpoints()
        }),
        ("sync-hwm-ckpt/core-0", |core| {
            core.load_sync_hwm_checkpoint()
        }),
        ("graph-label-ckpt/core-0", |core| {
            core.load_graph_label_checkpoint()
        }),
        ("ts", |core| core.load_ts_registries()),
    ];
    for (path, load) in loaders {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        load(&mut core).unwrap_or_else(|e| panic!("{path} is absent: {e}"));

        let place = dir.path().join(path);
        std::fs::create_dir_all(place.parent().expect("parent")).expect("create parent");
        std::fs::write(&place, b"not a directory").expect("write file");
        assert!(load(&mut core).is_err(), "{path} cannot be read");
    }
}
