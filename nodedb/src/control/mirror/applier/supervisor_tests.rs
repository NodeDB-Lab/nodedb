use nodedb_types::{MirrorFailure, MirrorStatus};

use super::*;

fn decision(id: u64, status: MirrorStatus) -> MirrorRestartDecision {
    MirrorRestartDecision {
        database: DatabaseId::new(id),
        database_name: format!("db{id}"),
        source_cluster: "source".to_string(),
        source_database_name: format!("db{id}"),
        mode: nodedb_types::MirrorMode::Async,
        status,
        ready_cut: 0,
        positions: Vec::new(),
        needs_bootstrap: true,
    }
}

fn pending_ids(supervised: &mut Supervised, decisions: &[MirrorRestartDecision]) -> Vec<u64> {
    supervised
        .pending(decisions)
        .iter()
        .map(|d| d.database.as_u64())
        .collect()
}

#[test]
fn a_started_mirror_is_not_started_again() {
    let mut supervised = Supervised::default();
    let decisions = [decision(1, MirrorStatus::Following)];
    assert_eq!(pending_ids(&mut supervised, &decisions), vec![1]);
    supervised.started.insert(DatabaseId::new(1));
    assert!(pending_ids(&mut supervised, &decisions).is_empty());
}

#[test]
fn a_failed_mirror_gets_no_applier() {
    let mut supervised = Supervised::default();
    let decisions = [decision(
        2,
        MirrorStatus::Failed {
            failure: MirrorFailure::SourceDropped,
        },
    )];
    assert!(pending_ids(&mut supervised, &decisions).is_empty());
}

/// A drop clears the place, so a mirror created under the id again starts.
#[test]
fn a_dropped_mirror_clears_its_place() {
    let mut supervised = Supervised::default();
    let decisions = [decision(3, MirrorStatus::Following)];
    supervised.started.insert(DatabaseId::new(3));
    assert!(pending_ids(&mut supervised, &[]).is_empty());
    assert_eq!(pending_ids(&mut supervised, &decisions), vec![3]);
}
