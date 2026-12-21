use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_types::Value;

use super::super::fixtures::{
    TID, coll, columnar_delete, columnar_insert, columnar_insert_row, columnar_update, doc_delete,
    doc_insert, kv_delete, kv_put, kv_put_at, text, ts_ingest, vector_insert,
};
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::control::calvin::{CalvinExecCtx, CalvinSnapshot};
use crate::data::executor::response_codec::{StagedPlanImages, StagedReturningImages};
use crate::types::TenantId;

/// Stage `plans` as one static Calvin slice on a fresh core and return
/// the images its stage response carries.
fn stage(plans: &[PhysicalPlan]) -> StagedReturningImages {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let response = core.execute_calvin_execute_static(
        &make_default_task(),
        CalvinExecCtx {
            epoch: 1,
            position: 0,
            epoch_system_ms: 0,
        },
        &TenantId::new(TID),
        plans,
        CalvinSnapshot::NONE,
        &[],
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    if response.payload.is_empty() {
        return StagedReturningImages::default();
    }
    zerompk::from_msgpack(response.payload.as_bytes()).expect("stage images")
}

/// The only plan's images of a slice.
fn only(images: StagedReturningImages) -> StagedPlanImages {
    assert_eq!(images.plans.len(), 1, "{images:?}");
    images.plans.into_iter().next().expect("one plan")
}

fn field<'a>(fields: &'a Value, name: &str) -> Option<&'a Value> {
    fields.get(name)
}

/// A KV put `plan` with its `RETURNING` clause removed.
fn without_returning(mut plan: PhysicalPlan) -> PhysicalPlan {
    if let PhysicalPlan::Kv(KvOp::Put { returning, .. }) = &mut plan {
        *returning = None;
    }
    plan
}

#[test]
fn a_kv_put_stages_its_row_under_its_identity() {
    let images = only(stage(&[kv_put("put")]));
    assert_eq!(images.plan, 0);
    assert_eq!(images.collection, coll("cache").as_str());
    assert_eq!(images.rows.len(), 1);
    let row = &images.rows[0];
    assert_eq!(row.key, hex::encode(b"k").into_bytes());
    assert_eq!(row.ordinal, 0);
    assert_eq!(field(&row.fields, "v"), Some(&text("put")));
}

/// Two `RETURNING` plans stage two sets, each keyed by its own slice
/// index. The delete's set is its before-image: the row the put staged.
#[test]
fn two_returning_plans_stage_two_keyed_sets() {
    let images = stage(&[kv_put("put"), kv_delete()]);
    let plans: Vec<u32> = images.plans.iter().map(|plan| plan.plan).collect();
    assert_eq!(plans, vec![0, 1]);
    for plan in &images.plans {
        assert_eq!(plan.rows.len(), 1, "{plan:?}");
        assert_eq!(plan.rows[0].key, hex::encode(b"k").into_bytes());
        assert_eq!(plan.rows[0].ordinal, 0);
        assert_eq!(field(&plan.rows[0].fields, "v"), Some(&text("put")));
    }
}

/// Rows of one plan take ordinals in write order. A plan without
/// `RETURNING` stages no set but still takes a slice index.
#[test]
fn rows_take_ordinals_and_plans_keep_slice_indexes() {
    let ingest = ts_ingest(&["cpu value=1i 1000000000", "cpu value=2i 2000000000"]);
    let images = only(stage(&[
        without_returning(kv_put_at(b"a", 4, "plain")),
        ingest,
    ]));
    assert_eq!(images.plan, 1);
    let rows: Vec<(Vec<u8>, u32, Option<&Value>)> = images
        .rows
        .iter()
        .map(|row| (row.key.clone(), row.ordinal, field(&row.fields, "value")))
        .collect();
    assert_eq!(
        rows,
        vec![
            (0u32.to_be_bytes().to_vec(), 0, Some(&Value::Integer(1))),
            (1u32.to_be_bytes().to_vec(), 1, Some(&Value::Integer(2))),
        ]
    );
}

#[test]
fn a_vector_primary_insert_stages_its_payload_and_vector() {
    let images = only(stage(&[vector_insert()]));
    assert_eq!(images.collection, coll("vp").as_str());
    assert_eq!(images.rows.len(), 1);
    let row = &images.rows[0];
    assert!(!row.key.is_empty());
    assert_eq!(row.ordinal, 0);
    assert_eq!(field(&row.fields, "label"), Some(&text("tagged")));
    assert!(field(&row.fields, "vec").is_some(), "{:?}", row.fields);
}

#[test]
fn a_columnar_insert_stages_its_row() {
    let images = only(stage(&[columnar_insert()]));
    assert_eq!(images.collection, coll("metrics_col").as_str());
    assert_eq!(images.rows.len(), 1);
    let row = &images.rows[0];
    assert!(!row.key.is_empty());
    assert_eq!(row.ordinal, 0);
    assert_eq!(field(&row.fields, "id"), Some(&text("c1")));
    assert_eq!(field(&row.fields, "note"), Some(&text("noted")));
}

/// A document insert stages the row its install stores. A delete
/// stages its before-image: the row the insert staged.
#[test]
fn a_document_insert_stages_its_row_and_a_delete_its_before_image() {
    let images = stage(&[
        doc_insert("o1", 7, "first", false, true),
        doc_delete("o1", 7),
    ]);
    let plans: Vec<u32> = images.plans.iter().map(|plan| plan.plan).collect();
    assert_eq!(plans, vec![0, 1]);
    for plan in &images.plans {
        assert_eq!(plan.rows.len(), 1, "{plan:?}");
        let row = &plan.rows[0];
        assert_eq!(row.key, b"o1".to_vec());
        assert_eq!(field(&row.fields, "a"), Some(&text("first")));
    }
}

#[test]
fn a_slice_without_returning_answers_an_empty_payload() {
    assert!(stage(&[without_returning(kv_put("put"))]).plans.is_empty());
}

/// Staging helper that runs on an already-seeded `CoreLoop` so tests can
/// verify both committed base rows and earlier-staged rows in the same slice.
fn stage_on(core: &mut CoreLoop, plans: &[PhysicalPlan]) -> StagedReturningImages {
    let response = core.execute_calvin_execute_static(
        &make_default_task(),
        CalvinExecCtx {
            epoch: 2,
            position: 0,
            epoch_system_ms: 0,
        },
        &TenantId::new(TID),
        plans,
        CalvinSnapshot::NONE,
        &[],
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    if response.payload.is_empty() {
        return StagedReturningImages::default();
    }
    zerompk::from_msgpack(response.payload.as_bytes()).expect("stage images")
}

#[test]
fn columnar_update_stages_its_post_images_and_zero_row_stages_empty() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    // Seed a committed base row ("base1", "initial").
    let seed_resp = core.execute_plan(
        &make_default_task(),
        &columnar_insert_row("base1", "initial", 81),
    );
    assert_eq!(seed_resp.status, Status::Ok, "{:?}", seed_resp.error_code);

    let images = stage_on(
        &mut core,
        &[
            columnar_update(Some("base1"), "updated"),
            columnar_update(Some("missing"), "ignored"),
        ],
    );
    assert_eq!(images.plans.len(), 2);
    assert_eq!(images.plans[0].rows.len(), 1);
    assert_eq!(
        field(&images.plans[0].rows[0].fields, "id"),
        Some(&text("base1"))
    );
    assert_eq!(
        field(&images.plans[0].rows[0].fields, "note"),
        Some(&text("updated"))
    );
    assert!(images.plans[1].rows.is_empty());
}

#[test]
fn columnar_delete_stages_before_images_over_base_and_staged_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    // Seed committed base row ("base1", "initial").
    let seed_resp = core.execute_plan(
        &make_default_task(),
        &columnar_insert_row("base1", "initial", 81),
    );
    assert_eq!(seed_resp.status, Status::Ok, "{:?}", seed_resp.error_code);

    // Plan 0 deletes committed base row (slot.before == None -> base_pk lookup).
    // Plan 1 inserts a fresh staged row, Plan 2 deletes it (slot.before == Some(Put)).
    // Plan 3 matches nothing -> empty rows.
    let images = stage_on(
        &mut core,
        &[
            columnar_delete(Some("base1")),
            columnar_insert_row("staged1", "from_stage", 82),
            columnar_delete(Some("staged1")),
            columnar_delete(Some("ghost")),
        ],
    );
    assert_eq!(images.plans.len(), 4);
    assert_eq!(images.plans[0].rows.len(), 1);
    assert_eq!(
        field(&images.plans[0].rows[0].fields, "id"),
        Some(&text("base1"))
    );
    assert_eq!(
        field(&images.plans[0].rows[0].fields, "note"),
        Some(&text("initial"))
    );
    assert_eq!(images.plans[2].rows.len(), 1);
    assert_eq!(
        field(&images.plans[2].rows[0].fields, "id"),
        Some(&text("staged1"))
    );
    assert_eq!(
        field(&images.plans[2].rows[0].fields, "note"),
        Some(&text("from_stage"))
    );
    assert!(images.plans[3].rows.is_empty());
}
