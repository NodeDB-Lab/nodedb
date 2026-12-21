use super::*;

#[test]
fn parse_token_format() {
    // Build a valid token manually: 8-byte key_id, 32-byte secret.
    let key_id_bytes = [0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe];
    let secret_bytes = [0x42u8; 32];
    let key_id_enc = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key_id_bytes);
    let secret_enc = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret_bytes);
    let token = format!("ndb_{key_id_enc}.{secret_enc}");

    let (kid, sec) = parse_token(&token).unwrap();
    assert_eq!(kid, key_id_enc);
    assert_eq!(sec, secret_enc);

    // Invalid cases.
    assert!(parse_token("not_valid").is_none());
    assert!(parse_token("ndb_.emptykeyid").is_none());
    assert!(parse_token("ndb_onlynoseparator").is_none());
    // Underscore separator (no dot) rejected.
    assert!(parse_token("ndb_abc123_secretpart").is_none());
}

#[test]
fn encode_decode_roundtrip_1000() {
    for _ in 0..1000 {
        let mut key_bytes = [0u8; 8];
        let mut secret_bytes = [0u8; 32];
        getrandom::fill(&mut key_bytes).unwrap();
        getrandom::fill(&mut secret_bytes).unwrap();

        let key_enc = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key_bytes);
        let secret_enc = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret_bytes);

        let key_dec = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&key_enc)
            .unwrap();
        let secret_dec = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&secret_enc)
            .unwrap();

        assert_eq!(key_dec.as_slice(), &key_bytes);
        assert_eq!(secret_dec.as_slice(), &secret_bytes);
    }
}

#[test]
fn entropy_coverage_10000_keys() {
    // Generate 10000 keys, collect chars at each position, assert each position
    // sees ≥ 50 distinct base64url chars (out of 64 possible).
    let key_id_len = 11usize;
    let secret_len = 43usize;

    let mut key_id_chars: Vec<std::collections::HashSet<char>> = (0..key_id_len)
        .map(|_| std::collections::HashSet::new())
        .collect();
    let mut secret_chars: Vec<std::collections::HashSet<char>> = (0..secret_len)
        .map(|_| std::collections::HashSet::new())
        .collect();

    for _ in 0..10_000 {
        let key_id = generate_key_id().unwrap();
        let secret = generate_secret().unwrap();

        assert_eq!(
            key_id.len(),
            key_id_len,
            "key_id length must be {key_id_len}"
        );
        assert_eq!(
            secret.len(),
            secret_len,
            "secret length must be {secret_len}"
        );

        for (pos, ch) in key_id.chars().enumerate() {
            key_id_chars[pos].insert(ch);
        }
        for (pos, ch) in secret.chars().enumerate() {
            secret_chars[pos].insert(ch);
        }
    }

    // 8 bytes → 11 base64url chars. Positions 0-9 encode 6 full bits each (64 possible
    // values). Position 10 encodes only the remaining 2 bits (4 possible values: A/Q/g/w).
    for (pos, chars) in key_id_chars.iter().enumerate() {
        let min_distinct = if pos < key_id_len - 1 { 50 } else { 4 };
        assert!(
            chars.len() >= min_distinct,
            "key_id position {pos} only saw {} distinct chars (expected ≥ {min_distinct})",
            chars.len()
        );
    }
    // 32 bytes → 43 base64url chars. Positions 0-41 encode 6 full bits each.
    // Position 42 encodes only 4 bits (16 possible values).
    for (pos, chars) in secret_chars.iter().enumerate() {
        let min_distinct = if pos < secret_len - 1 { 50 } else { 16 };
        assert!(
            chars.len() >= min_distinct,
            "secret position {pos} only saw {} distinct chars (expected ≥ {min_distinct})",
            chars.len()
        );
    }
}
