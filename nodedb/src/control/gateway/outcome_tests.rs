use super::*;

fn read_vshards() -> ReadShards {
    ReadShards::single(VShardId::new(3))
}

fn outcome(not_found: bool, point_not_found: bool) -> GatewayOutcome {
    GatewayOutcome {
        payloads: vec![vec![0x90]],
        shard_watermarks: vec![
            (VShardId::new(3), Lsn::new(7)),
            (VShardId::new(4), Lsn::new(9)),
        ],
        read_vshards: read_vshards(),
        not_found,
        point_not_found,
    }
}

#[test]
fn a_not_found_verdict_keeps_its_error_status_and_code() {
    let resp = outcome(true, false).into_response();
    assert_eq!(resp.status, Status::Error);
    assert_eq!(resp.error_code.as_deref(), Some(&ErrorCode::NotFound));
    assert_eq!(resp.watermark_lsn, Lsn::new(9));
    assert_eq!(resp.read_vshards, read_vshards());
}

#[test]
fn a_point_not_found_verdict_keeps_its_not_found_status() {
    let resp = outcome(false, true).into_response();
    assert_eq!(resp.status, Status::NotFound);
    assert!(resp.error_code.is_none());
    assert!(resp.payload.is_empty());
    assert_eq!(resp.watermark_lsn, Lsn::new(9));
    assert_eq!(resp.read_vshards, read_vshards());
}

#[test]
fn a_success_keeps_its_payload_watermark_and_read_vshards() {
    let resp = outcome(false, false).into_response();
    assert_eq!(resp.status, Status::Ok);
    assert!(resp.error_code.is_none());
    assert_eq!(resp.payload.to_vec(), vec![0x90u8]);
    assert_eq!(resp.watermark_lsn, Lsn::new(9));
    assert_eq!(resp.read_vshards, read_vshards());
}
