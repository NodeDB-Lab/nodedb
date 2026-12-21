use super::*;

fn mark(incarnation: u64, through_minute: u64) -> StoredBackupScheduleMark {
    StoredBackupScheduleMark {
        job: "backup:sales:s3://b/p".into(),
        incarnation,
        through_minute,
    }
}

#[test]
fn a_mark_only_moves_forward_within_its_incarnation() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let job = "backup:sales:s3://b/p";
    assert_eq!(catalog.backup_schedule_mark(job, 7).unwrap(), None);
    assert!(catalog.raise_backup_schedule_mark(&mark(7, 100)).unwrap());
    assert!(!catalog.raise_backup_schedule_mark(&mark(7, 90)).unwrap());
    assert!(!catalog.raise_backup_schedule_mark(&mark(7, 100)).unwrap());
    assert_eq!(
        catalog.backup_schedule_mark(job, 7).unwrap(),
        Some(mark(7, 100))
    );
    assert!(catalog.raise_backup_schedule_mark(&mark(7, 101)).unwrap());

    // Another incarnation has its own mark.
    assert_eq!(catalog.backup_schedule_mark(job, 8).unwrap(), None);
    assert!(catalog.raise_backup_schedule_mark(&mark(8, 5)).unwrap());
    assert_eq!(
        catalog
            .backup_schedule_mark(job, 7)
            .unwrap()
            .map(|m| m.through_minute),
        Some(101)
    );
}
