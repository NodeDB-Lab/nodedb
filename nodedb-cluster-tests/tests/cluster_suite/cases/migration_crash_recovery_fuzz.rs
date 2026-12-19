// SPDX-License-Identifier: BUSL-1.1

//! Fixed-seed state-machine fuzz over migration crash recovery: a checkpoint
//! at a random phase, fresh or stale, recovers to the one decision its phase
//! and age allow.

use std::sync::Arc;

use uuid::Uuid;

use nodedb_cluster::{
    MetadataEntry, MigrationCheckpointPayload, MigrationPhaseTag, PersistedMigrationCheckpoint,
    metadata_group::migration_recovery::{
        DEFAULT_ABORT_TIMEOUT, RecoveryDecision, recover_in_flight_migrations,
    },
};

use super::migration_crash_recovery::{
    RecordingProposer, empty_topology, now_ms, shared_table, temp_db,
};

// ── Fixed-seed state-machine fuzz ────────────────────────────────────────────

fn xorshift32(state: &mut u32) -> u32 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    x
}

#[tokio::test]
async fn state_machine_fuzz_fixed_seed() {
    const SEED: u32 = 0xDEAD_BEEF;
    let mut rng;

    let phases = [
        MigrationPhaseTag::AddLearner,
        MigrationPhaseTag::CatchUp,
        MigrationPhaseTag::PromoteLearner,
        MigrationPhaseTag::LeadershipTransfer,
        MigrationPhaseTag::Cutover,
        MigrationPhaseTag::Complete,
    ];

    for seed_offset in 0..32_u32 {
        rng = SEED.wrapping_add(seed_offset).max(1); // xorshift32 requires non-zero seed
        let (db, _dir) = temp_db();
        let table = shared_table(Arc::clone(&db));
        let id = Uuid::new_v4();

        let crash_phase_idx = (xorshift32(&mut rng) as usize) % phases.len();
        let crash_phase = phases[crash_phase_idx];
        let is_stale = xorshift32(&mut rng).is_multiple_of(3);
        let ts_ms = if is_stale { 0 } else { now_ms() };

        let payload = match crash_phase {
            MigrationPhaseTag::AddLearner => MigrationCheckpointPayload::AddLearner {
                vshard_id: 1,
                source_node: 1,
                target_node: 2,
                source_group: 0,
                write_pause_budget_us: 500_000,
                started_at_hlc: nodedb_types::Hlc::default(),
            },
            MigrationPhaseTag::CatchUp => MigrationCheckpointPayload::CatchUp {
                vshard_id: 1,
                target_node: 2,
                learner_log_index_at_add: 5,
            },
            MigrationPhaseTag::PromoteLearner => MigrationCheckpointPayload::PromoteLearner {
                vshard_id: 1,
                target_node: 2,
                source_group: 0,
            },
            MigrationPhaseTag::LeadershipTransfer => {
                MigrationCheckpointPayload::LeadershipTransfer {
                    vshard_id: 1,
                    target_is_voter: true,
                    new_leader_node_id: 2,
                    source_group: 0,
                }
            }
            MigrationPhaseTag::Cutover => MigrationCheckpointPayload::Cutover {
                vshard_id: 1,
                new_leader_node_id: 2,
                source_group: 0,
            },
            MigrationPhaseTag::Complete => MigrationCheckpointPayload::Complete {
                vshard_id: 1,
                actual_pause_us: 1000,
                ghost_stub_installed: true,
            },
        };
        let crc = payload.crc32c().unwrap();
        {
            let mut g = table.lock().unwrap();
            g.upsert(PersistedMigrationCheckpoint {
                migration_id: id.hyphenated().to_string(),
                attempt: 0,
                payload,
                crc32c: crc,
                ts_ms,
            })
            .unwrap();
        }

        let proposer = RecordingProposer::new();
        let decisions = recover_in_flight_migrations(
            Arc::clone(&table),
            empty_topology(),
            Arc::new(proposer.clone()),
            DEFAULT_ABORT_TIMEOUT,
        )
        .await
        .unwrap();

        assert_eq!(
            decisions.len(),
            1,
            "seed_offset={seed_offset} crash_phase={crash_phase:?}"
        );

        match &decisions[0] {
            RecoveryDecision::CleanedUp { migration_id } => {
                assert_eq!(crash_phase, MigrationPhaseTag::Complete);
                assert_eq!(*migration_id, id);
                assert!(table.lock().unwrap().get(&id).is_none());
            }
            RecoveryDecision::Aborted { migration_id, .. } => {
                assert_eq!(*migration_id, id);
                let entries = proposer.take();
                assert!(
                    entries
                        .iter()
                        .any(|e| matches!(e, MetadataEntry::MigrationAbort { .. })),
                    "seed_offset={seed_offset}: expected MigrationAbort in proposals"
                );
            }
            RecoveryDecision::Resumed { migration_id } => {
                assert_eq!(*migration_id, id);
                assert!(proposer.take().is_empty());
            }
        }
    }
}
