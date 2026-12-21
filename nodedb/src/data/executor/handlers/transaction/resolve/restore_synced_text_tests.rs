use nodedb_types::sync::wire::SyncProvenance;
use nodedb_types::{DatabaseId, StorageKey};

use super::super::restore_changes::RestoreChanges;
use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::fts_sync::SyncedFrame;

const TID: u64 = 1;

fn declare_notes(core: &mut CoreLoop) {
    let mut config = crate::engine::document::store::CollectionConfig::new("notes");
    config.text_fields =
        nodedb_physical::physical_plan::TextFieldSet::all_readable(vec!["body".to_string()]);
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), "notes".to_string()),
        config,
    );
}

fn body(text: &str) -> Vec<(String, String)> {
    vec![("body".to_string(), text.to_string())]
}

fn hits(core: &CoreLoop, query: &str) -> Vec<u32> {
    let mut ids: Vec<u32> = core
        .inverted
        .search(
            DatabaseId::DEFAULT.as_u64(),
            TenantId::new(TID),
            "notes",
            nodedb_fts::FtsSearchParams {
                query,
                top_k: 10,
                fuzzy_enabled: false,
                mode: nodedb_fts::QueryMode::And,
                prefilter: None,
            },
        )
        .expect("search")
        .into_iter()
        .map(|r| r.doc_id.as_u32())
        .collect();
    ids.sort_unstable();
    ids
}

fn backed_up(surrogate: u32, ordinal: i64, text: &str) -> RedoSubRecord {
    let doc_id = StorageKey::for_surrogate(Surrogate::new(surrogate)).to_string();
    let payload = FtsIndexPayload::new(SyncProvenance::default(), "notes", doc_id, body(text))
        .at_sys_from(ordinal)
        .to_bytes()
        .expect("encode");
    RedoSubRecord {
        record_type: RecordType::FtsIndex as u32,
        payload,
    }
}

/// A destination frame written after the backup and before the cut
/// loses to the backup's frame: the backup's text is the newest version
/// and the live postings. Its own text stays readable below the stamp.
/// A destination frame above the cut stays current.
#[test]
fn a_newer_destination_frame_loses_to_the_backups_frame() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    declare_notes(&mut core);
    let task = make_default_task();
    let db = DatabaseId::DEFAULT.as_u64();
    core.write_synced_text(
        db,
        TID,
        "notes",
        Surrogate::new(5),
        &body("destination"),
        2_500,
    )
    .expect("destination frame of row 5");
    core.write_synced_text(db, TID, "notes", Surrogate::new(6), &body("later"), 3_500)
        .expect("destination frame of row 6");

    let scope = RestoreScope {
        database_id: DatabaseId::DEFAULT,
        tid: TID,
        applied: 5_000,
        cut: 3_000,
    };
    let ops = vec![backed_up(5, 10, "backup"), backed_up(6, 10, "older")];
    let mut changes = RestoreChanges::default();
    let ops = core
        .reassert_restored_rows(scope, ops, &mut changes)
        .expect("resolve");
    assert_eq!(ops.len(), 3, "only row 5 is set again");
    let again = FtsIndexPayload::from_bytes(&ops[2].payload).expect("decode");
    assert_eq!(again.sys_from, Some(5_000));
    assert_eq!(again.fields, body("backup"));

    for op in &ops {
        let frame = FtsIndexPayload::from_bytes(&op.payload).expect("decode");
        let surrogate = frame_surrogate("notes", &frame.doc_id).expect("surrogate");
        let response = core.execute_fts_index_doc_at(
            &task,
            TID,
            SyncedFrame {
                collection: "notes",
                surrogate,
                fields: &frame.fields,
                sys_from: frame.sys_from,
            },
            None,
        );
        assert_eq!(response.status, Status::Ok);
    }

    let head = core
        .inverted
        .synced_text_head(db, TenantId::new(TID), "notes", Surrogate::new(5))
        .expect("head")
        .expect("row 5 holds frames");
    assert_eq!(head.ordinal, 5_000);
    assert_eq!(hits(&core, "backup"), vec![5]);
    assert!(hits(&core, "destination").is_empty());
    assert_eq!(hits(&core, "later"), vec![6], "a write after the cut stays");
    assert!(hits(&core, "older").is_empty());

    let at_3000 = core
        .inverted
        .text_cut_view(db, TenantId::new(TID), "notes".into(), 3_000)
        .expect("cut view");
    let readers: Vec<u32> = at_3000.docs.iter().map(|d| d.doc_id.as_u32()).collect();
    assert_eq!(
        readers,
        vec![5],
        "row 5 reads the destination text below the stamp"
    );
}
