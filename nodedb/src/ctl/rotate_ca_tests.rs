use super::*;

#[test]
fn parse_fingerprint_accepts_short_and_full() {
    let short = "0123456789abcdef";
    let got_short = parse_fingerprint(short).unwrap();
    assert_eq!(
        &got_short[..8],
        &[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]
    );
    assert_eq!(&got_short[8..], &[0u8; 24]);

    let full = "0".repeat(64);
    let got_full = parse_fingerprint(&full).unwrap();
    assert_eq!(got_full, [0u8; 32]);
}

#[test]
fn parse_fingerprint_rejects_wrong_length() {
    assert!(parse_fingerprint("deadbeef").is_err()); // 4 bytes
    assert!(parse_fingerprint("a".repeat(65).as_str()).is_err()); // odd
    assert!(parse_fingerprint("xyz").is_err()); // not hex
}
