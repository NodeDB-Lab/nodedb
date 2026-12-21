use super::*;

fn key(parts: &[&str]) -> CheckpointKey {
    CheckpointKey::new(
        CheckpointEngine::Vector,
        3,
        9,
        parts.iter().map(|p| p.to_string()).collect(),
    )
}

#[test]
fn encode_roundtrips() {
    let cases: [&[&str]; 5] = [&[], &["docs"], &["docs:emb"], &["a/b", "../c"], &[""]];
    for parts in cases {
        let k = key(parts);
        assert_eq!(CheckpointKey::decode(&k.encode()).expect("decode"), k);
    }
}

#[test]
fn decode_refuses_truncation_and_trailing_bytes() {
    let bytes = key(&["docs"]).encode();
    assert!(CheckpointKey::decode(&bytes[..bytes.len() - 1]).is_err());
    let mut long = bytes.clone();
    long.push(0);
    assert!(CheckpointKey::decode(&long).is_err());
    let mut bad_tag = bytes;
    bad_tag[0] = 0xEE;
    assert!(CheckpointKey::decode(&bad_tag).is_err());
}

/// The name has one length whatever the key holds, and stays a plain
/// path component.
#[test]
fn file_name_is_fixed_length_and_plain() {
    let long = "c".repeat(255);
    let field = "f".repeat(200);
    for k in [
        key(&["docs"]),
        key(&[long.as_str(), field.as_str()]),
        key(&["../../etc", "a/b"]),
    ] {
        let name = k.file_name();
        assert_eq!(name.len(), 32 + 1 + KEYED_CKPT_EXTENSION.len());
        assert!(nodedb_types::is_plain_path_component(&name), "{name}");
    }
}

/// Every component of the key changes the name.
#[test]
fn file_name_depends_on_every_component() {
    let base = key(&["docs", "emb"]);
    let mut other_engine = base.clone();
    other_engine.engine = CheckpointEngine::Spatial;
    let mut other_db = base.clone();
    other_db.database_id = 4;
    let mut other_tenant = base.clone();
    other_tenant.tenant_id = 10;
    // Part boundaries are length-prefixed, so moving bytes between parts
    // is a different key.
    let shifted = key(&["docse", "mb"]);
    for other in [other_engine, other_db, other_tenant, shifted] {
        assert_ne!(base.file_name(), other.file_name(), "{other}");
    }
}
