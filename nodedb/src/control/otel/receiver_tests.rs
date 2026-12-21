use super::*;
use flate2::{Compression, write::GzEncoder};
use std::io::Write;

fn gzip_bytes(raw: &[u8]) -> Bytes {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(raw).unwrap();
    Bytes::from(encoder.finish().unwrap())
}

fn gzip_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert("content-encoding", "gzip".parse().unwrap());
    h
}

#[test]
fn decompress_body_accepts_valid_gzip_up_to_limit() {
    let payload = b"hello otlp";
    let gz = gzip_bytes(payload);
    let out = decompress_body(&gzip_headers(), &gz).expect("valid gzip");
    assert_eq!(out, payload);

    let exact = vec![0u8; MAX_BODY];
    let gz_exact = gzip_bytes(&exact);
    let out_exact = decompress_body(&gzip_headers(), &gz_exact).expect("exact MAX_BODY");
    assert_eq!(out_exact.len(), MAX_BODY);
}

#[test]
fn decompress_body_rejects_gzip_bomb_with_payload_too_large() {
    let oversized = vec![0u8; MAX_BODY + 1024];
    let bomb = gzip_bytes(&oversized);
    assert!(
        bomb.len() < MAX_BODY / 10,
        "test payload must compress small"
    );

    let (status, _) = decompress_body(&gzip_headers(), &bomb).expect_err("must reject bomb");
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[test]
fn decompress_body_rejects_corrupt_gzip_without_raw_fallback() {
    let raw_proto = Bytes::from_static(b"not-valid-gzip-bytes");
    let (status, _) =
        decompress_body(&gzip_headers(), &raw_proto).expect_err("corrupt gzip must fail");
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (empty_status, _) =
        decompress_body(&gzip_headers(), &Bytes::new()).expect_err("empty gzip must fail");
    assert_eq!(empty_status, StatusCode::BAD_REQUEST);
}

#[test]
fn decompress_body_bounds_uncompressed_payloads() {
    let headers = HeaderMap::new();
    let ok = Bytes::from(vec![1u8; 16]);
    assert_eq!(decompress_body(&headers, &ok).unwrap(), ok.as_ref());

    let too_big = Bytes::from(vec![0u8; MAX_BODY + 1]);
    let (status, _) = decompress_body(&headers, &too_big).expect_err("oversized raw body");
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[test]
fn decode_http_otlp_propagates_413_and_400() {
    let bomb = gzip_bytes(&vec![0u8; MAX_BODY + 1]);
    let (status, _) =
        decode_http_otlp::<proto::ExportMetricsServiceRequest>(&gzip_headers(), &bomb)
            .expect_err("gzip bomb");
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    let raw_msg = proto::ExportMetricsServiceRequest::default().encode_to_vec();
    let (status, _) = decode_http_otlp::<proto::ExportMetricsServiceRequest>(
        &gzip_headers(),
        &Bytes::from(raw_msg),
    )
    .expect_err("raw bytes with gzip header must not fall back");
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
