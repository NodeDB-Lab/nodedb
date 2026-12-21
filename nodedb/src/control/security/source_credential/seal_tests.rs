use super::*;

fn bearer() -> CredentialSecret {
    CredentialSecret::Bearer {
        token: "eyJ-token".into(),
    }
}

#[test]
fn a_sealed_secret_opens_only_on_its_own_row_and_key() {
    let kek = CredentialKek::from_bytes([7; 32]);
    let sealed = seal_secret(&kek, 1, "earthdata", &bearer()).expect("seals");
    assert!(!sealed.windows(9).any(|w| w == b"eyJ-token"));
    let opened = open_secret(&kek, 1, "earthdata", "bearer", &sealed).expect("opens");
    assert_eq!(opened, bearer());
    let other_key = CredentialKek::from_bytes([8; 32]);
    assert_eq!(
        open_secret(&other_key, 1, "earthdata", "bearer", &sealed),
        Err(SealError::Open)
    );
    assert_eq!(
        open_secret(&kek, 2, "earthdata", "bearer", &sealed),
        Err(SealError::Open)
    );
    assert_eq!(
        open_secret(&kek, 1, "other", "bearer", &sealed),
        Err(SealError::Open)
    );
    assert_eq!(
        open_secret(&kek, 1, "earthdata", "sas", &sealed),
        Err(SealError::Open)
    );
    assert_eq!(
        open_secret(&kek, 1, "earthdata", "bearer", &sealed[..5]),
        Err(SealError::Open)
    );
}

#[test]
fn debug_never_prints_a_secret() {
    let text = format!("{:?} {:?}", bearer(), CredentialKek::from_bytes([7; 32]));
    assert!(!text.contains("eyJ"), "{text}");
}

#[test]
fn seal_bytes_round_trips_and_rejects_wrong_aad_or_key() {
    let kek = CredentialKek::from_bytes([42; 32]);
    let sealed = seal_bytes(&kek, b"ctx-a", b"private-pem-bytes").expect("seals");
    assert!(!sealed.windows(17).any(|w| w == b"private-pem-bytes"));
    let opened = open_bytes(&kek, b"ctx-a", &sealed).expect("opens");
    assert_eq!(&opened[..], b"private-pem-bytes");
    assert_eq!(open_bytes(&kek, b"ctx-b", &sealed), Err(SealError::Open));
    let other = CredentialKek::from_bytes([43; 32]);
    assert_eq!(open_bytes(&other, b"ctx-a", &sealed), Err(SealError::Open));
    assert_eq!(
        open_bytes(&kek, b"ctx-a", &sealed[..4]),
        Err(SealError::Open)
    );
}
