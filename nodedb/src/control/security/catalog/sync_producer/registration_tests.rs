use super::*;

fn open() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, cat)
}

fn reg(producer_id: u64, epoch: u64, tenant_id: u64) -> StoredProducerRegistration {
    StoredProducerRegistration {
        producer_id,
        current_epoch: epoch,
        tenant_id,
        user_id: 7,
        created_ms: 1_700_000_000_000,
    }
}

#[test]
fn put_then_get_roundtrip() {
    let (_dir, cat) = open();
    let r = reg(1, 0, 99);
    cat.put_producer_registration("device-abc", &r).unwrap();
    let got = cat
        .get_producer_registration("device-abc")
        .unwrap()
        .unwrap();
    assert_eq!(got, r);
}

#[test]
fn missing_lite_id_returns_none() {
    let (_dir, cat) = open();
    assert!(cat.get_producer_registration("nobody").unwrap().is_none());
}

#[test]
fn put_is_idempotent_overwrite() {
    let (_dir, cat) = open();
    cat.put_producer_registration("dev", &reg(1, 0, 1)).unwrap();
    cat.put_producer_registration("dev", &reg(1, 1, 1)).unwrap();
    let got = cat.get_producer_registration("dev").unwrap().unwrap();
    assert_eq!(got.current_epoch, 1);
}

#[test]
fn registrations_persist_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.put_producer_registration("dev-1", &reg(10, 3, 5))
            .unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    let got = cat.get_producer_registration("dev-1").unwrap().unwrap();
    assert_eq!(got.producer_id, 10);
    assert_eq!(got.current_epoch, 3);
    assert_eq!(got.tenant_id, 5);
}
