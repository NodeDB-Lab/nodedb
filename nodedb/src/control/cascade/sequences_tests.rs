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

fn owned(database: u64, tenant: u64, name: &str, collection: &str) -> StoredSequence {
    let mut sequence = seq(database, tenant, name);
    sequence.owned_by_collection = Some(collection.to_string());
    sequence
}

#[test]
fn lists_the_serial_sequences_of_the_collection() {
    let (c, _t) = cat();
    c.put_sequence(&owned(4, 1, "users_id_seq", "users"))
        .unwrap();
    c.put_sequence(&owned(4, 1, "users_created_at_seq", "users"))
        .unwrap();
    c.put_sequence(&owned(4, 1, "orders_id_seq", "orders"))
        .unwrap();
    let found = find_implicit_sequences(&c, 4, 1, "users").unwrap();
    assert_eq!(found, vec!["users_created_at_seq", "users_id_seq"]);
}

#[test]
fn skips_cross_tenant() {
    let (c, _t) = cat();
    c.put_sequence(&owned(4, 1, "users_id_seq", "users"))
        .unwrap();
    c.put_sequence(&owned(4, 2, "users_id_seq", "users"))
        .unwrap();
    assert_eq!(find_implicit_sequences(&c, 4, 2, "users").unwrap().len(), 1);
}

#[test]
fn skips_another_database() {
    let (c, _t) = cat();
    c.put_sequence(&owned(4, 1, "users_id_seq", "users"))
        .unwrap();
    c.put_sequence(&owned(5, 1, "users_id_seq", "users"))
        .unwrap();
    assert_eq!(find_implicit_sequences(&c, 5, 1, "users").unwrap().len(), 1);
}

/// `orders` owns neither the sequence of `orders_archive` nor a sequence a user
/// named with its prefix.
#[test]
fn a_shared_name_prefix_is_not_ownership() {
    let (c, _t) = cat();
    c.put_sequence(&owned(4, 1, "orders_archive_id_seq", "orders_archive"))
        .unwrap();
    c.put_sequence(&seq(4, 1, "orders_invoice_seq")).unwrap();
    assert!(
        find_implicit_sequences(&c, 4, 1, "orders")
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        find_implicit_sequences(&c, 4, 1, "orders_archive").unwrap(),
        vec!["orders_archive_id_seq"]
    );
}
