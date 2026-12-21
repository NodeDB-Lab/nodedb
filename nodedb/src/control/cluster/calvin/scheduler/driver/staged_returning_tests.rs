use nodedb_types::Value;

use super::*;
use crate::data::executor::response_codec::StagedImageRow;

fn image(key: &[u8], ordinal: u32, v: i64) -> StagedImageRow {
    StagedImageRow {
        key: key.to_vec(),
        ordinal,
        fields: Value::Object(std::collections::HashMap::from([(
            "v".to_string(),
            Value::Integer(v),
        )])),
    }
}

fn plan(slice: u32, rows: Vec<StagedImageRow>) -> StagedPlanImages {
    StagedPlanImages {
        plan: slice,
        collection: "cache".into(),
        rows,
        rejected: 0,
    }
}

/// Local slice plans 0 and 1 sit at class indexes 2 and 5. Each keeps
/// its own rows, under its class index.
#[test]
fn images_key_by_class_plan_index() {
    let mut staged = StagedReturning::of_slice(vec![2, 5]);
    staged
        .absorb(StagedReturningImages {
            plans: vec![
                plan(0, vec![image(b"a", 0, 1), image(b"b", 1, 2)]),
                plan(1, vec![image(b"a", 3, 9)]),
            ],
        })
        .expect("absorb");
    assert_eq!(
        staged.images.keys().copied().collect::<Vec<_>>(),
        vec![2, 5]
    );
    assert_eq!(staged.row_count(), 3);
    let first = &staged.images[&2];
    assert_eq!(
        first
            .iter()
            .map(|row| row.identity.operation_index)
            .collect::<Vec<_>>(),
        vec![2 << 32, (2 << 32) | 1]
    );
    let second = &staged.images[&5][0];
    assert_eq!(
        second.identity,
        PreparedRowIdentity {
            collection: "cache".into(),
            stable_row_key: b"a".to_vec(),
            operation_index: (5 << 32) | 3,
        }
    );
    assert_eq!(second.fields.get("v"), Some(&Value::Integer(9)));
}

/// A plan that rejected lines keeps them under its class index, and a
/// reset drops them with the images.
#[test]
fn rejected_lines_key_by_class_plan_index_and_reset_drops_them() {
    let mut staged = StagedReturning::of_slice(vec![2, 5]);
    let mut ingest = plan(1, vec![image(b"a", 0, 1)]);
    ingest.rejected = 3;
    staged
        .absorb(StagedReturningImages {
            plans: vec![plan(0, vec![image(b"b", 0, 2)]), ingest],
        })
        .expect("absorb");
    assert_eq!(
        staged.rejections.into_iter().collect::<Vec<_>>(),
        vec![(
            5,
            FrozenRejection {
                collection: "cache".into(),
                lines: 3,
            }
        )]
    );

    let mut staged = StagedReturning::of_slice(vec![0]);
    let mut ingest = plan(0, vec![image(b"a", 0, 1)]);
    ingest.rejected = 1;
    staged
        .absorb(StagedReturningImages {
            plans: vec![ingest],
        })
        .expect("absorb");
    staged.reset_stage();
    assert!(staged.rejections.is_empty());
}

#[test]
fn an_image_for_a_plan_outside_the_slice_is_refused() {
    let mut staged = StagedReturning::of_slice(vec![0]);
    let result = staged.absorb(StagedReturningImages {
        plans: vec![plan(1, vec![image(b"a", 0, 1)])],
    });
    assert!(result.is_err());
    assert!(staged.images.is_empty());
}

#[test]
fn a_row_that_is_not_an_object_is_refused() {
    let mut staged = StagedReturning::of_slice(vec![0]);
    let mut row = image(b"a", 0, 1);
    row.fields = Value::Integer(1);
    let result = staged.absorb(StagedReturningImages {
        plans: vec![plan(0, vec![row])],
    });
    assert!(result.is_err());
}

fn txn(local_plans: Option<Vec<u32>>) -> SequencedTxn {
    use nodedb_cluster::calvin::types::{
        EngineKeySet, LocalPlans, ReadWriteSet, SortedVec, TxClass, VersionedReadSet,
    };
    let write_set = ReadWriteSet::new(vec![EngineKeySet::Document {
        collection: "cache".to_string(),
        surrogates: SortedVec::new(vec![1]),
    }]);
    let tx_class = TxClass::new_single_vshard(
        ReadWriteSet::new(vec![]),
        write_set,
        vec![],
        nodedb_types::TenantId::new(1),
        None,
        VersionedReadSet::default(),
    )
    .expect("valid TxClass");
    SequencedTxn {
        epoch: 9,
        position: 0,
        tx_class: Arc::new(tx_class),
        epoch_system_ms: 1_700_000_000_000,
        epoch_vshard_txn_count: 1,
        lock_owner: None,
        local_plans: local_plans.map(|task_indexes| {
            Arc::new(LocalPlans {
                plans: Vec::new(),
                body_plans: Vec::new(),
                task_indexes,
            })
        }),
    }
}

/// An assembled multi-part txn runs its local tasks only. Local plans 0
/// and 1 are tasks 3 and 8 of the whole txn, the indexes the contract
/// names. A txn with no assembled plans keeps its own indexes.
#[test]
fn a_multi_part_slice_keys_by_the_whole_txn_task_index() {
    let staged = StagedReturning::of_txn_slice(&txn(Some(vec![3, 8])), vec![0, 1], Arc::default());
    assert_eq!(staged.plan_indexes, vec![3, 8]);
    assert!(staged.failed.is_none());

    let staged = StagedReturning::of_txn_slice(&txn(None), vec![0, 2], Arc::default());
    assert_eq!(staged.plan_indexes, vec![0, 2]);

    let staged = StagedReturning::of_txn_slice(&txn(Some(vec![3])), vec![1], Arc::default());
    assert!(staged.plan_indexes.is_empty());
    assert!(staged.failed.is_some());
}
