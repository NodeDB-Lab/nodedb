use super::*;
use crate::event::sink_ledger::SinkEventKey;
use crate::event::sink_ledger::audit::detail_suffix;

fn dml_row(seq: u64, core: u32, lsn: u64) -> AuditEntry {
    let key = SinkEventKey {
        core,
        lsn,
        occurrence: 0,
        delete: false,
        collection: "orders".into(),
        row_kind: 0,
        row: format!("o-{lsn}"),
    };
    AuditEntry {
        seq,
        timestamp_us: seq,
        event: AuditEvent::DmlAudit,
        tenant_id: None,
        database_id: None,
        auth_user_id: String::new(),
        auth_user_name: String::new(),
        session_id: String::new(),
        source: "alice".into(),
        detail: format!("INSERT orders:o-{lsn} lsn={lsn}{}", detail_suffix(&key)),
        prev_hash: String::new(),
    }
}

#[test]
fn reads_only_rows_above_each_floor() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    // 1000 old rows on core 0 and 1000 on core 1, then 20 new rows on each.
    let mut rows = Vec::new();
    let mut seq = 0u64;
    for lsn in 1..=1020u64 {
        for core in 0..2u32 {
            seq += 1;
            rows.push(dml_row(seq, core, lsn));
        }
    }
    catalog.append_audit_entries(&rows).expect("append");

    let before = catalog.dml_audit_rows_read_for_test();
    let above = catalog.load_dml_audits_above(&[1000, 1010]).expect("read");
    let read = catalog.dml_audit_rows_read_for_test() - before;

    assert_eq!(
        above.len(),
        30,
        "20 rows above core 0's floor, 10 above core 1's"
    );
    assert_eq!(
        read, 30,
        "the read must touch only the rows above the floors"
    );
    for entry in &above {
        let (core, lsn) = dml_event_position(&entry.detail).expect("position");
        let floor = if core == 0 { 1000 } else { 1010 };
        assert!(lsn > floor);
    }
}

#[test]
fn pruned_rows_leave_the_index() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let rows: Vec<AuditEntry> = (1..=10).map(|i| dml_row(i, 0, i)).collect();
    catalog.append_audit_entries(&rows).expect("append");
    catalog.delete_audit_through(6).expect("prune");
    let above = catalog.load_dml_audits_above(&[0]).expect("read");
    let seqs: Vec<u64> = above.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![7, 8, 9, 10]);
}

#[test]
fn cores_past_the_floor_list_keep_every_row() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog
        .append_audit_entries(&[dml_row(1, 0, 5), dml_row(2, 3, 5)])
        .expect("append");
    let above = catalog.load_dml_audits_above(&[10]).expect("read");
    let seqs: Vec<u64> = above.iter().map(|e| e.seq).collect();
    assert_eq!(seqs, vec![2]);
}
