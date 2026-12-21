use super::super::cagg_test_support::{ROWS_A, flush, host_def, image_path, ingest, register};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::timeseries::continuous_agg::{RefreshPolicy, decode_image};

/// Boot registered only one of the two aggregates the image holds: the
/// other was dropped. Its entry leaves the image.
#[test]
fn boot_registration_prunes_entries_of_dropped_aggregates() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        register(&mut core, host_def("kept", RefreshPolicy::OnFlush));
        register(&mut core, host_def("dropped", RefreshPolicy::OnFlush));
        core.fold_pending_cagg_partitions(0);
        assert_eq!(ingest(&mut core, ROWS_A, 1), Status::Ok);
        flush(&mut core);
        core.persist_dirty_cagg_images();
    }
    let names = || -> Vec<String> {
        let bytes = std::fs::read(image_path(dir.path())).expect("read image");
        let mut names: Vec<String> = decode_image(&bytes)
            .expect("decode image")
            .entries
            .into_iter()
            .map(|e| e.def.name)
            .collect();
        names.sort();
        names
    };
    assert_eq!(names(), vec!["dropped".to_string(), "kept".to_string()]);

    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.load_ts_registries().expect("load registries");
    register(&mut core, host_def("kept", RefreshPolicy::OnFlush));
    core.finish_cagg_boot_registration();
    assert_eq!(names(), vec!["kept".to_string()]);
}
