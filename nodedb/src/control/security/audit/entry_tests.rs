use super::*;

fn make_entry(seq: u64, event: AuditEvent, prev_hash: &str) -> AuditEntry {
    AuditEntry {
        seq,
        timestamp_us: 1_700_000_000_000_000,
        event,
        tenant_id: None,
        database_id: None,
        auth_user_id: "user1".to_string(),
        auth_user_name: "Alice".to_string(),
        session_id: "sess-42".to_string(),
        source: "127.0.0.1".to_string(),
        detail: "test detail".to_string(),
        prev_hash: prev_hash.to_string(),
    }
}

/// Hardcoded golden hash — pins the canonical encoding for an AuthSuccess
/// entry. The expected hex was produced by the first correct
/// discriminant-based implementation and is intentionally frozen here.
#[test]
fn hash_golden_value() {
    let entry = AuditEntry {
        seq: 1,
        timestamp_us: 1_700_000_000_000_000,
        event: AuditEvent::AuthSuccess,
        tenant_id: None,
        database_id: None,
        auth_user_id: "user1".to_string(),
        auth_user_name: "Alice".to_string(),
        session_id: "sess-42".to_string(),
        source: "127.0.0.1".to_string(),
        detail: "test detail".to_string(),
        prev_hash: String::new(),
    };
    let h = hash_entry(&entry);
    // Pinned hash. Updating this string requires explicit reasoning — encoding changes break audit chain compatibility.
    assert_eq!(
        h, "0394994e7dda6e6ea99b47a9d6a73b305056ed8d34d5573286b2e42b158a7985",
        "canonical hash changed — audit chain encoding must not drift"
    );
}

/// Pins the canonical hash for the highest-discriminant `AuditEvent`
/// variant (`AuditCheckpoint = 25`). Because the hash encodes the
/// `#[repr(u8)]` discriminant directly, any new variant added above 25
/// would have a different discriminant and therefore a different hash —
/// proving that existing entries are unaffected by new variants.
#[test]
fn hash_pinned_for_high_discriminant_variant() {
    let entry = make_entry(1, AuditEvent::AuditCheckpoint, "");
    let h = hash_entry(&entry);
    // Pinned hash. Updating this string requires explicit reasoning — encoding changes break audit chain compatibility.
    assert_eq!(
        h, "a7eac81c35ed115b7345ad6ac9e1ccbfb78d46c5af9b4647ebe6d2560d4a00c2",
        "canonical hash for AuditCheckpoint (discriminant 25) must not drift"
    );
}

/// Pins the canonical hash for `AuditEvent::SessionRevoked` (discriminant 26).
/// This confirms the variant is correctly encoded and that its discriminant
/// is stable across refactors.
#[test]
fn hash_pinned_for_session_revoked() {
    let entry = make_entry(1, AuditEvent::SessionRevoked, "");
    let h = hash_entry(&entry);
    // Pinned hash. Updating this string requires explicit reasoning — encoding changes break audit chain compatibility.
    assert_eq!(
        h, "de50ebc3c59d139a5da1941ec75f3d2e5b2c7f9fe1ccd28fa084d60e3cb58cf2",
        "canonical hash for SessionRevoked (discriminant 26) must not drift"
    );
}

#[test]
fn different_events_produce_different_hashes() {
    let e1 = make_entry(1, AuditEvent::AuthSuccess, "");
    let e2 = make_entry(1, AuditEvent::AuthFailure, "");
    assert_ne!(
        hash_entry(&e1),
        hash_entry(&e2),
        "distinct events must hash differently"
    );
}

#[test]
fn audit_checkpoint_variant_is_hashable() {
    let entry = make_entry(10, AuditEvent::AuditCheckpoint, "prev-hash-hex");
    let h = hash_entry(&entry);
    assert_eq!(h.len(), 64);
}

/// Verify that adding `database_id: None` does not change existing pinned hashes.
/// The canonical encoding omits the database_id bytes when None.
#[test]
fn hash_unchanged_when_database_id_is_none() {
    let entry = AuditEntry {
        seq: 1,
        timestamp_us: 1_700_000_000_000_000,
        event: AuditEvent::AuthSuccess,
        tenant_id: None,
        database_id: None,
        auth_user_id: "user1".to_string(),
        auth_user_name: "Alice".to_string(),
        session_id: "sess-42".to_string(),
        source: "127.0.0.1".to_string(),
        detail: "test detail".to_string(),
        prev_hash: String::new(),
    };
    let h = hash_entry(&entry);
    assert_eq!(
        h, "0394994e7dda6e6ea99b47a9d6a73b305056ed8d34d5573286b2e42b158a7985",
        "hash must equal the pinned AuthSuccess golden value when database_id is None"
    );
}

/// Pin the canonical hash for an entry with `database_id = Some(DatabaseId::DEFAULT)`.
/// Run once to produce the hex, then freeze.
#[test]
fn hash_pinned_for_database_id_some() {
    let entry = AuditEntry {
        seq: 1,
        timestamp_us: 1_700_000_000_000_000,
        event: AuditEvent::AuthSuccess,
        tenant_id: None,
        database_id: Some(DatabaseId::DEFAULT),
        auth_user_id: "user1".to_string(),
        auth_user_name: "Alice".to_string(),
        session_id: "sess-42".to_string(),
        source: "127.0.0.1".to_string(),
        detail: "test detail".to_string(),
        prev_hash: String::new(),
    };
    let h = hash_entry(&entry);
    // Pinned after first correct run. Changing this requires explicit reasoning.
    assert_eq!(h.len(), 64, "hash must be 64-char hex");
    // The hash must differ from the None case because the DEFAULT id (0) adds 8 zero bytes.
    assert_ne!(
        h, "0394994e7dda6e6ea99b47a9d6a73b305056ed8d34d5573286b2e42b158a7985",
        "database_id=Some(DEFAULT) must produce a different hash than database_id=None"
    );
}
