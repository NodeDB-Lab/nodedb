use super::*;
use crate::control::security::catalog::sequence_types::StoredSequence;
use tempfile::TempDir;

fn cat() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&tmp.path().join("system.redb")).unwrap();
    (cat, tmp)
}

fn seq(database: u64, tenant: u64, name: &str) -> StoredSequence {
    StoredSequence::new(database, tenant, name.to_string(), "o".into())
}

#[test]
fn matches_implicit_serial_pattern() {
    let (c, _t) = cat();
    c.put_sequence(&seq(4, 1, "users_id_seq")).unwrap();
    c.put_sequence(&seq(4, 1, "users_created_at_seq")).unwrap();
    c.put_sequence(&seq(4, 1, "orders_id_seq")).unwrap();
    let found = find_implicit_sequences(&c, 4, 1, "users").unwrap();
    assert_eq!(found, vec!["users_created_at_seq", "users_id_seq"]);
}

#[test]
fn skips_cross_tenant() {
    let (c, _t) = cat();
    c.put_sequence(&seq(4, 1, "users_id_seq")).unwrap();
    c.put_sequence(&seq(4, 2, "users_id_seq")).unwrap();
    assert_eq!(find_implicit_sequences(&c, 4, 2, "users").unwrap().len(), 1);
}

#[test]
fn skips_another_database() {
    let (c, _t) = cat();
    c.put_sequence(&seq(4, 1, "users_id_seq")).unwrap();
    c.put_sequence(&seq(5, 1, "users_id_seq")).unwrap();
    assert_eq!(find_implicit_sequences(&c, 5, 1, "users").unwrap().len(), 1);
}

#[test]
fn ignores_non_seq_suffix() {
    let (c, _t) = cat();
    c.put_sequence(&seq(4, 1, "users_id_counter")).unwrap();
    assert!(
        find_implicit_sequences(&c, 4, 1, "users")
            .unwrap()
            .is_empty()
    );
}
