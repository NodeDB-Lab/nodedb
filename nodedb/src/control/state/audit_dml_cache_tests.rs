use super::*;

#[test]
fn an_audited_database_consumes_every_collection() {
    let cache = AuditDmlCache::new();
    let interest = cache.interest();
    let db = DatabaseId::new(3);
    cache.set(db, AuditDmlMode::Writes);
    assert!(interest.contains(db, "3/metrics"));
    assert!(!interest.contains(DatabaseId::DEFAULT, "metrics"));
    cache.set(db, AuditDmlMode::None);
    assert!(!interest.contains(db, "3/metrics"));
}
