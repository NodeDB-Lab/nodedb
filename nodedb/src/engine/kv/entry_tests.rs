use super::*;

/// A bound entry holding `value` under `key`.
fn entry(hash: u64, key: &[u8], value: KvValue, expire_at_ms: u64) -> KvEntry {
    KvEntry {
        hash,
        key: key.to_vec(),
        value,
        expire_at_ms,
        surrogate: Surrogate::new(1),
        sys_from: 1,
    }
}

#[test]
fn entry_inline_creation() {
    let entry = entry(
        12345,
        b"mykey",
        KvValue::Inline(b"myvalue".to_vec()),
        NO_EXPIRY,
    );
    assert_eq!(entry.hash, 12345);
    assert_eq!(entry.key, b"mykey");
    assert_eq!(entry.inline_value(), Some(b"myvalue".as_slice()));
    assert!(!entry.has_ttl());
    assert!(!entry.is_expired(1_000_000));
}

#[test]
fn entry_with_ttl() {
    let entry = entry(1, b"k", KvValue::Inline(b"v".to_vec()), 5000);
    assert!(entry.has_ttl());
    assert!(!entry.is_expired(4999));
    assert!(entry.is_expired(5000));
    assert!(entry.is_expired(5001));
}

#[test]
fn entry_overflow() {
    let entry = entry(
        1,
        b"k",
        KvValue::Overflow {
            index: 0,
            len: 1024,
        },
        NO_EXPIRY,
    );
    assert!(entry.inline_value().is_none());
    assert!(!entry.has_ttl());
    match &entry.value {
        KvValue::Overflow { index, len } => {
            assert_eq!(*index, 0);
            assert_eq!(*len, 1024);
        }
        _ => panic!("expected overflow"),
    }
}

#[test]
fn mem_size_is_reasonable() {
    let entry = entry(1, b"key", KvValue::Inline(b"val".to_vec()), NO_EXPIRY);
    let size = entry.mem_size();
    // 64 fixed + 3 key + 3 value = 70
    assert_eq!(size, 70);
}
