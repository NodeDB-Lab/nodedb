use super::*;
use crate::bridge::envelope::Status;
use crate::engine::timeseries::install_counts::TsInstallCount;

const PLAIN: AckSlice = AckSlice {
    primary_write: true,
    returning: false,
    vshard: 3,
};
const RETURNING: AckSlice = AckSlice {
    primary_write: true,
    returning: true,
    vshard: 3,
};

fn response(payload: Vec<u8>) -> Response {
    Response {
        request_id: crate::types::RequestId::new(1),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: crate::bridge::envelope::Payload::from_vec(payload),
        watermark_lsn: crate::types::Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

#[test]
fn a_report_carries_counts_and_rows_within_the_limit() {
    let counts = TsInstallCounts::new(vec![TsInstallCount {
        collection: "cpu".into(),
        accepted: 1,
        rejected: 2,
    }])
    .to_bytes()
    .expect("encode counts");
    let report = CalvinAckResult::of(&response(counts.clone()), PLAIN, 1024);
    assert_eq!(report.counts, counts);
    assert!(report.returning.is_none());
    assert!(report.reply.is_none(), "the counts are the answer");
    let decoded = CalvinAckResult::from_bytes(&report.to_bytes().expect("encode")).expect("decode");
    assert_eq!(decoded, report);

    let rows = CalvinAckResult::of(&response(vec![0x90; 8]), RETURNING, 1024);
    assert_eq!(
        rows.returning,
        Some(AckReturning::Rows {
            rows: vec![0x90; 8]
        })
    );
    let decoded = CalvinAckResult::from_bytes(&rows.to_bytes().expect("encode")).expect("decode");
    assert_eq!(decoded, rows);
}

#[test]
fn rows_past_the_limit_travel_as_their_size() {
    let report = CalvinAckResult::of(&response(vec![0x90; 64]), RETURNING, 16);
    assert_eq!(
        report.returning,
        Some(AckReturning::OverLimit {
            vshard: 3,
            bytes: 64,
            limit: 16
        })
    );
}

/// A derived slice, such as an implicit edge beside the statement's own
/// write, reports nothing.
#[test]
fn a_derived_slice_reports_nothing() {
    let derived = AckSlice {
        primary_write: false,
        returning: false,
        vshard: 3,
    };
    let report = CalvinAckResult::of(&response(vec![0x81]), derived, 16);
    assert!(report.to_bytes().expect("encode").is_empty());
    assert!(CalvinAckResult::from_bytes(&[]).is_none());
}

/// A primary plain write reports its answer, so a coordinator that
/// hosts no participant reads its affected count.
#[test]
fn a_primary_plain_write_reports_its_answer() {
    let count =
        crate::data::executor::response_codec::encode_count("affected", 3).expect("encode count");
    let report = CalvinAckResult::of(&response(count.clone()), PLAIN, 16);
    assert_eq!(
        report.reply,
        Some(AckReply::Payload {
            payload: count.clone()
        })
    );
    let decoded = CalvinAckResult::from_bytes(&report.to_bytes().expect("encode")).expect("decode");
    assert_eq!(decoded, report);
}
