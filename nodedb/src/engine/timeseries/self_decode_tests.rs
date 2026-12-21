use super::*;

#[test]
fn native_codec_resolves() {
    let known = supported_codecs();
    assert_eq!(
        resolve_decode_strategy(ColumnCodec::AlpFastLanesLz4, None, &known),
        DecodeStrategy::Native
    );
}

#[test]
fn unknown_codec_with_decoder() {
    // Simulate a future codec unknown to this binary.
    let decoder = EmbeddedDecoder {
        module_id: "nodedb-codec-v3-future".into(),
        module_hash: "abc123".into(),
        module_size: 4096,
        codec: ColumnCodec::Raw, // placeholder
        min_native_version: "99.0.0".into(),
    };
    // Empty known list → codec is "unknown".
    assert_eq!(
        resolve_decode_strategy(ColumnCodec::Raw, Some(&decoder), &[]),
        DecodeStrategy::NeedWasm("nodedb-codec-v3-future".into())
    );
}

#[test]
fn unknown_codec_no_decoder() {
    assert_eq!(
        resolve_decode_strategy(ColumnCodec::Raw, None, &[]),
        DecodeStrategy::Unsupported
    );
}

#[test]
fn supported_codecs_complete() {
    let codecs = supported_codecs();
    // 15 concrete codecs — Auto is intentionally excluded.
    assert_eq!(codecs.len(), 15);
    assert!(codecs.contains(&ColumnCodec::AlpFastLanesLz4));
    assert!(codecs.contains(&ColumnCodec::FsstRans));
    assert!(
        !codecs.contains(&ColumnCodec::Auto),
        "Auto must not appear in supported_codecs"
    );
}
