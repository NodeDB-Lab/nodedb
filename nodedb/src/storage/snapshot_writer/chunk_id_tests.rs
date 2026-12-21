use super::*;
use nodedb_wal::crypto::WalEncryptionKey;

fn keyer(byte: u8) -> ChunkKeyer {
    ChunkKeyer::new(&WalEncryptionKey::from_bytes(&[byte; 32]).unwrap()).unwrap()
}

#[test]
fn equal_content_gets_one_id_under_one_key() {
    let a = keyer(1);
    let id = a.id(b"chunk").unwrap();
    assert!(is_chunk_id(&id), "{id}");
    assert_eq!(id, a.id(b"chunk").unwrap());
    assert_ne!(id, a.id(b"other").unwrap());
}

#[test]
fn another_key_gets_another_id() {
    assert_ne!(
        keyer(1).id(b"chunk").unwrap(),
        keyer(2).id(b"chunk").unwrap()
    );
}

#[test]
fn the_id_is_not_a_plain_digest() {
    use sha2::Digest;
    let plain = hex::encode(Sha256::digest(b"chunk"));
    assert_ne!(keyer(1).id(b"chunk").unwrap(), plain);
}

#[test]
fn malformed_ids_are_refused() {
    assert!(!is_chunk_id("../manifest"));
    assert!(!is_chunk_id(&"A".repeat(64)));
    assert!(!is_chunk_id(&"a".repeat(63)));
}
