use nodedb_physical::physical_plan::RestoredEdgeVersion;
use nodedb_types::Surrogate;

use super::*;
use crate::types::RecordHomes;
use crate::wal::RedoSubRecord;

fn unit(ops: usize, payload_len: usize, pk: &str) -> RowUnit {
    RowUnit {
        ops: (0..ops)
            .map(|_| RedoSubRecord {
                record_type: 0,
                payload: vec![0; payload_len],
            })
            .collect(),
        identities: vec![CarriedIdentity {
            collection: "c".into(),
            pk_bytes: pk.as_bytes().to_vec(),
            surrogate: Surrogate::new(1),
        }],
        changes: Vec::new(),
        rows: Vec::new(),
        kv_keys: Vec::new(),
        columnar_keys: Vec::new(),
        vector_rows: Vec::new(),
        synced_text: Vec::new(),
        timeseries: Vec::new(),
    }
}

/// The edge `n0 -> dst` with one version at each of `system_from`.
fn edge_versions(dst: &str, system_from: &[i64]) -> EdgeUnit {
    EdgeUnit {
        versions: system_from
            .iter()
            .map(|&system_from| RestoredEdgeVersion {
                collection: "follows".into(),
                src_id: "n0".into(),
                label: "L".into(),
                dst_id: dst.into(),
                edge_id: String::new(),
                src_surrogate: 1,
                dst_surrogate: 2,
                system_from,
                properties: Some(Vec::new()),
                valid_time: Some((0, i64::MAX)),
            })
            .collect(),
        identities: vec![
            CarriedIdentity {
                collection: "follows".into(),
                pk_bytes: b"n0".to_vec(),
                surrogate: Surrogate::new(1),
            },
            CarriedIdentity {
                collection: "follows".into(),
                pk_bytes: dst.as_bytes().to_vec(),
                surrogate: Surrogate::new(2),
            },
        ],
        homes: RecordHomes::edge("n0", dst),
    }
}

fn edge(dst: &str, system_from: i64) -> EdgeUnit {
    edge_versions(dst, &[system_from])
}

fn cross_shard_peer() -> String {
    (1..4096)
        .map(|i| format!("n{i}"))
        .find(|peer| !RecordHomes::edge("n0", peer).is_single())
        .expect("a cross-shard edge")
}

#[test]
fn batches_cut_between_units_at_the_unit_limit() {
    let units = (0..3)
        .map(|i| unit(MAX_UNITS_PER_BATCH / 2, 1, &i.to_string()))
        .collect();
    let batches = batch_units(units, |unit: &RowUnit| (unit.ops.len(), unit.byte_len()));
    let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
    assert_eq!(sizes, vec![2, 1]);
}

#[test]
fn an_oversized_unit_commits_alone() {
    let units = vec![
        unit(1, 1, "a"),
        unit(1, MAX_BYTES_PER_BATCH + 1, "b"),
        unit(1, 1, "c"),
    ];
    let sizes: Vec<usize> = batch_units(units, |unit: &RowUnit| (unit.ops.len(), unit.byte_len()))
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(sizes, vec![1, 1, 1]);
}

#[test]
fn a_row_batch_carries_each_identity_once() {
    let plan = row_batch(
        "c",
        VShardId::new(3),
        vec![unit(1, 1, "a"), unit(1, 1, "a")],
        77,
    )
    .expect("row batch");
    assert_eq!(plan.vshard, 3);
    assert_eq!(plan.restore_cut, 77, "the batch carries the RESTORE's cut");
    assert_eq!(plan.identities.len(), 1);
    let redo = RedoRecord::from_bytes(&plan.rows_redo).expect("decode rows");
    assert_eq!(redo.ops.len(), 2);
    assert!(plan.edges.is_empty());
}

/// A cross-shard edge's versions go to both endpoint homes, each in
/// order, within one transaction's plans.
#[test]
fn a_cross_shard_edge_batch_writes_both_homes() {
    let peer = cross_shard_peer();
    let homes = RecordHomes::edge("n0", &peer);
    let plans = edge_batch("follows", vec![edge_versions(&peer, &[1, 2])], i64::MAX);
    let mut want: Vec<u32> = homes.iter().map(VShardId::as_u32).collect();
    want.sort();
    let targets: Vec<u32> = plans.iter().map(|plan| plan.vshard).collect();
    assert_eq!(targets, want);
    for plan in &plans {
        let order: Vec<i64> = plan.edges.iter().map(|v| v.system_from).collect();
        assert_eq!(order, vec![1, 2], "versions keep their order");
        assert_eq!(plan.identities.len(), 2, "each endpoint binds once");
    }
}

/// Every version of one edge lands in one batch: a unit never splits,
/// so a later batch never meets a version an earlier batch of the
/// RESTORE wrote.
#[test]
fn an_edges_versions_never_split_across_batches() {
    let many: Vec<i64> = (0..MAX_UNITS_PER_BATCH as i64).collect();
    let units = vec![
        edge_versions("a", &[1]),
        edge_versions("b", &many),
        edge_versions("c", &[1]),
    ];
    let batches = batch_units(units, |unit: &EdgeUnit| {
        (unit.versions.len(), unit.byte_len())
    });
    let sizes: Vec<Vec<usize>> = batches
        .iter()
        .map(|batch| batch.iter().map(|unit| unit.versions.len()).collect())
        .collect();
    assert_eq!(sizes, vec![vec![1], vec![MAX_UNITS_PER_BATCH], vec![1]]);
}

#[test]
fn a_same_shard_edge_batch_writes_one_home() {
    let plans = edge_batch("follows", vec![edge("n0", 1)], i64::MAX);
    assert_eq!(plans.len(), 1);
    assert_eq!(
        plans[0].vshard,
        RecordHomes::edge("n0", "n0").owner().as_u32()
    );
}

/// Every plan of a restore transaction names its batch's vShard, and
/// the transaction's write set locks the batch's edges on both homes.
#[test]
fn a_restore_transaction_locks_its_edges_on_both_homes() {
    let peer = cross_shard_peer();
    let plans = edge_batch("follows", vec![edge(&peer, 1)], i64::MAX);
    let tasks: Vec<PhysicalTask> = plans
        .into_iter()
        .map(|plan| PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(plan.vshard),
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Meta(MetaOp::RestoreRedo(Box::new(plan))),
            post_set_op: PostSetOp::None,
            txn_id: None,
        })
        .collect();
    let tx_class = build_single_vshard_tx_class(&tasks, TenantId::new(1), &[]).expect("tx class");
    let mut participants: Vec<u32> = tx_class
        .participating_vshards()
        .iter()
        .map(|v| v.as_u32())
        .collect();
    participants.sort();
    let mut homes: Vec<u32> = RecordHomes::edge("n0", &peer)
        .iter()
        .map(VShardId::as_u32)
        .collect();
    homes.sort();
    assert_eq!(participants, homes);
}
