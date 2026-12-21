use nodedb_cluster::calvin::types::PartTasks;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_plan::wire as plan_wire;
use nodedb_types::QualifiedCollection;

use super::*;
use crate::types::DatabaseId;

const LIMITS: PartLimits = PartLimits {
    max_bytes: 1 << 20,
    max_targets: 64,
};

fn truncate(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    })
}

fn homes(plan: &PhysicalPlan) -> BTreeSet<u32> {
    task_homes(plan, DatabaseId::DEFAULT, 0).expect("routes")
}

/// Every part is within both caps, the parts carry every task in order,
/// each part targets exactly the homes of its tasks, and the manifest
/// counts the parts of each vShard.
fn assert_parts_cover(plans: &[PhysicalPlan], manifest: &MultiPartPlans, parts: &[StreamedPart]) {
    assert_eq!(manifest.part_count as usize, parts.len());
    let mut decoded_tasks: Vec<PhysicalPlan> = Vec::new();
    let mut spanning: Vec<u8> = Vec::new();
    let mut counts: BTreeMap<u32, u32> = BTreeMap::new();
    for (index, streamed) in (0u32..).zip(parts) {
        assert_eq!(streamed.index, index);
        let part = &streamed.part;
        assert!(
            part.plans.len() <= LIMITS.max_bytes,
            "part over the byte cap"
        );
        assert!(
            streamed.targets.len() <= LIMITS.max_targets,
            "over the target cap"
        );
        assert!(
            streamed.targets.windows(2).all(|w| w[0] < w[1]),
            "targets sorted"
        );
        for target in &streamed.targets {
            *counts.entry(*target).or_insert(0) += 1;
        }
        let first = part.first_task as usize;
        match part.chunk {
            None => {
                assert_eq!(first, decoded_tasks.len(), "parts are consecutive");
                let tasks = PartTasks::decode(&part.plans).expect("part decodes");
                let mut want: BTreeSet<u32> = BTreeSet::new();
                for (bytes, named) in tasks.iter() {
                    let task = plan_wire::decode(bytes).expect("task decodes");
                    let routed: Vec<u32> = homes(&task).into_iter().collect();
                    assert_eq!(named, routed.as_slice(), "task homes are its routed homes");
                    want.extend(named.iter().copied());
                    decoded_tasks.push(task);
                }
                assert_eq!(
                    streamed.targets.iter().copied().collect::<BTreeSet<u32>>(),
                    want
                );
            }
            Some(chunk) => {
                assert_eq!(
                    chunk.offset as usize,
                    spanning.len(),
                    "chunks are contiguous"
                );
                spanning.extend_from_slice(&part.plans);
                if spanning.len() as u64 == chunk.total_len {
                    assert_eq!(first, decoded_tasks.len(), "the task is next");
                    let task = plan_wire::decode(&spanning).expect("task decodes");
                    assert_eq!(
                        streamed.targets,
                        homes(&task).into_iter().collect::<Vec<_>>()
                    );
                    decoded_tasks.push(task);
                    spanning.clear();
                }
            }
        }
    }
    assert!(spanning.is_empty(), "no task is left part way");
    assert_eq!(decoded_tasks.as_slice(), plans, "every task, in order");
    let manifest_counts: BTreeMap<u32, u32> = manifest
        .per_vshard
        .iter()
        .map(|entry| (entry.vshard, entry.parts))
        .collect();
    assert_eq!(manifest_counts, counts);
}

#[test]
fn tasks_over_many_vshards_split_at_the_target_cap() {
    let plans: Vec<PhysicalPlan> = (0..400).map(|i| truncate(&format!("c_{i}"))).collect();
    let distinct: BTreeSet<u32> = plans.iter().flat_map(homes).collect();
    assert!(
        distinct.len() > LIMITS.max_targets,
        "the tasks span over one entry"
    );

    let (manifest, parts) = plan_parts(&plans, DatabaseId::DEFAULT, &[], LIMITS).expect("splits");
    assert!(parts.len() >= 2);
    assert_parts_cover(&plans, &manifest, &parts);
    assert!(manifest.user_write);
    assert!(manifest.client_write);
}

#[test]
fn plan_bytes_over_one_entry_split_at_the_byte_cap() {
    let name = "x".repeat(10_000);
    let plans: Vec<PhysicalPlan> = (0..300).map(|_| truncate(&name)).collect();
    let (manifest, parts) = plan_parts(&plans, DatabaseId::DEFAULT, &[], LIMITS).expect("splits");
    assert!(parts.len() >= 3);
    assert_parts_cover(&plans, &manifest, &parts);
}

/// A single task over one entry travels as a run of chunk parts
/// between whole-task parts. Nothing refuses it.
#[test]
fn a_task_over_one_entry_is_split_across_chunk_parts() {
    let plans = vec![
        truncate("before"),
        truncate(&"x".repeat((5 << 20) / 2)),
        truncate("after"),
    ];
    let (manifest, parts) = plan_parts(&plans, DatabaseId::DEFAULT, &[], LIMITS).expect("splits");
    let chunks = parts.iter().filter(|p| p.part.chunk.is_some()).count();
    assert!(chunks >= 3, "a 2.5 MiB task over three chunk parts");
    assert_parts_cover(&plans, &manifest, &parts);
}

/// Plans over the 64 MiB RPC limit split, with no ceiling.
#[test]
fn plans_over_64_mib_split_with_no_ceiling() {
    let name = "y".repeat(100_000);
    let plans: Vec<PhysicalPlan> = (0..700).map(|_| truncate(&name)).collect();
    let (manifest, parts) = plan_parts(&plans, DatabaseId::DEFAULT, &[], LIMITS).expect("splits");
    let bytes: usize = parts.iter().map(|p| p.part.plans.len()).sum();
    assert!(bytes > 64 << 20, "the plans exceed 64 MiB");
    assert_parts_cover(&plans, &manifest, &parts);
}

/// Tasks a trigger body buffered do not make a client write.
#[test]
fn body_tasks_alone_are_not_a_client_write() {
    let plans = vec![truncate("a"), truncate("b")];
    let (manifest, parts) =
        plan_parts(&plans, DatabaseId::DEFAULT, &[0, 1], LIMITS).expect("packs");
    assert!(!manifest.client_write);
    assert_eq!(parts.len(), 1);
}
