use crate::data::executor::response_codec;
use crate::engine::timeseries::continuous_agg::WatermarkState;

/// The watermark the retention gate reads decodes from the payload this
/// handler writes.
#[test]
fn watermark_payload_decodes() {
    let wm = WatermarkState {
        watermark_ts: 42,
        rows_aggregated: 3,
        last_refresh_ms: 9,
    };
    let payload = response_codec::encode_serde(&wm).expect("encode");
    let back: WatermarkState = response_codec::decode_payload(&payload).expect("decode");
    assert_eq!(back.watermark_ts, 42);
    assert_eq!(back.rows_aggregated, 3);
    assert_eq!(back.last_refresh_ms, 9);
}
