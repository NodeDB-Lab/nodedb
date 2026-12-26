use super::*;

fn parse(body: &str) -> EncryptionSettings {
    toml::from_str(body).expect("the [encryption] section must deserialize")
}

#[test]
fn key_path_selects_the_file_source() {
    let settings = parse(r#"key_path = "/k/wal.key""#);
    assert!(matches!(
        settings.source(),
        Ok(KeyDerivation::File { ref key_path }) if key_path == Path::new("/k/wal.key")
    ));
    assert_eq!(settings.key_file(), Some(Path::new("/k/wal.key")));
}

#[test]
fn key_derivation_selects_vault_kms_or_file() {
    let vault = parse(
        r#"
        [key_derivation]
        type = "vault"
        addr = "https://vault.internal:8200"
        token_path = "/k/token"
        key_name = "wal"
        mount = "transit"
        ciphertext_blob_path = "/k/blob"
        "#,
    );
    assert!(matches!(vault.source(), Ok(KeyDerivation::Vault { .. })));
    assert_eq!(vault.key_file(), None);

    let kms = parse(
        r#"
        [key_derivation]
        type = "aws_kms"
        key_id = "arn:aws:kms:us-east-1:1:key/k"
        region = "us-east-1"
        ciphertext_blob_path = "/k/blob"
        "#,
    );
    assert!(matches!(kms.source(), Ok(KeyDerivation::AwsKms { .. })));
    assert_eq!(kms.key_file(), None);

    let file = parse(
        r#"
        [key_derivation]
        type = "file"
        key_path = "/k/wal.key"
        "#,
    );
    assert!(matches!(file.source(), Ok(KeyDerivation::File { .. })));
    assert_eq!(file.key_file(), Some(Path::new("/k/wal.key")));
}

#[test]
fn exactly_one_source_is_required() {
    let both = parse(
        r#"
        key_path = "/k/wal.key"
        [key_derivation]
        type = "file"
        key_path = "/k/other.key"
        "#,
    );
    assert!(both.source().is_err());
    assert!(parse("").source().is_err());
    assert!(toml::from_str::<EncryptionSettings>(r#"keypath = "/k""#).is_err());
    assert!(
        toml::from_str::<BackupEncryptionSettings>(
            r#"key_path = "/k"
extra = true"#
        )
        .is_err()
    );
    assert!(
        toml::from_str::<TlsSettings>(
            r#"cert_path = "/c"
key_path = "/k"
unknown_flag = true"#
        )
        .is_err()
    );
}
