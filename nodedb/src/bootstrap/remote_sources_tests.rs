use nodedb_wal::crypto::WalEncryptionKey;

use super::*;

const KEY: [u8; 32] = [0x11; 32];
const OTHER: [u8; 32] = [0x22; 32];

fn wal_key(bytes: &[u8; 32]) -> WalEncryptionKey {
    WalEncryptionKey::with_epoch(bytes, [7u8; 4])
}

#[test]
fn a_wal_key_from_any_source_is_found_by_its_bytes() {
    let kek = CredentialKek::from_bytes(KEY);
    let same = wal_key(&KEY);
    let other = wal_key(&OTHER);
    assert!(key_bytes_are_reused(&kek, Some((&same, None)), None).expect("compare"));
    assert!(
        key_bytes_are_reused(&kek, Some((&other, Some(&same))), None).expect("compare"),
        "the previous WAL key still reads old segments"
    );
    assert!(!key_bytes_are_reused(&kek, Some((&other, None)), None).expect("compare"));
    assert!(!key_bytes_are_reused(&kek, None, None).expect("compare"));
}

#[test]
fn a_backup_key_is_found_by_its_bytes() {
    let kek = CredentialKek::from_bytes(KEY);
    assert!(key_bytes_are_reused(&kek, None, Some(&KEY)).expect("compare"));
    assert!(!key_bytes_are_reused(&kek, None, Some(&OTHER)).expect("compare"));
}

#[test]
fn two_spellings_of_one_path_are_one_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("wal.key");
    std::fs::write(&file, KEY).expect("write key");
    let spelled = dir.path().join(".").join("wal.key");
    assert!(same_file(&file, &spelled));
    assert!(!same_file(&file, &dir.path().join("cred.key")));
}
