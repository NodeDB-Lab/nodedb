use super::*;
use crate::bridge::envelope::ErrorCode;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    error_response, staged_response,
};

fn installed_with_counts(collection: &str, accepted: u64, rejected: u64) -> Response {
    use crate::engine::timeseries::install_counts::{TsInstallCount, TsInstallCounts};
    let mut response = staged_response(Status::Ok, None);
    response.payload = crate::bridge::envelope::Payload::from_vec(
        TsInstallCounts::new(vec![TsInstallCount {
            collection: collection.into(),
            accepted,
            rejected,
        }])
        .to_bytes()
        .expect("encode install counts"),
    );
    response
}

/// Two plain participants of one Calvin transaction each installed a
/// timeseries batch. The coordinator's result carries both installs'
/// apply counts, so COMMIT reports every participant's rejected rows. A
/// RETURNING answer keeps its rows beside them.
#[test]
fn plain_participants_merge_their_install_counts() {
    use crate::engine::timeseries::install_counts::TsInstallCounts;
    let mut held = CalvinApplyResult::default();
    deposit_into(&mut held, 1, installed_with_counts("cpu", 2, 1), false);
    deposit_into(&mut held, 2, installed_with_counts("mem", 3, 2), false);
    let rows = Response {
        payload: crate::bridge::envelope::Payload::from_vec(vec![0x90]),
        ..installed_with_counts("cpu", 1, 0)
    };
    deposit_into(&mut held, 3, rows, true);
    let plain = held.plain.as_ref().expect("a plain answer");
    let totals = TsInstallCounts::from_payload(plain.payload.as_bytes())
        .expect("install counts")
        .by_collection();
    assert_eq!(totals.get("cpu"), Some(&(2, 1)));
    assert_eq!(totals.get("mem"), Some(&(3, 2)));
    assert_eq!(
        held.returning
            .get(&3)
            .map(|r| r.payload.as_bytes().to_vec()),
        Some(vec![0x90])
    );
}

/// Each participant that carries `RETURNING` keeps its answer under its
/// vShard. A second deposit of the same vShard changes nothing.
#[test]
fn every_returning_participant_keeps_its_answer() {
    let answer = |byte: u8| Response {
        payload: crate::bridge::envelope::Payload::from_vec(vec![byte]),
        ..staged_response(Status::Ok, None)
    };
    let mut held = CalvinApplyResult::default();
    deposit_into(&mut held, 4, answer(0x91), true);
    deposit_into(&mut held, 2, answer(0x92), true);
    deposit_into(&mut held, 4, answer(0x93), true);
    let kept: Vec<(u32, Vec<u8>)> = held
        .returning
        .iter()
        .map(|(vshard, r)| (*vshard, r.payload.as_bytes().to_vec()))
        .collect();
    assert_eq!(kept, vec![(2, vec![0x92]), (4, vec![0x91])]);
    assert!(held.plain.is_none());
}

/// A render error on an installed slice reaches the statement as a
/// typed error.
#[test]
fn a_render_error_on_an_installed_slice_becomes_the_statement_error() {
    let mut response = error_response(ErrorCode::Internal {
        detail: "render".to_string(),
    });
    response.status = Status::Ok;

    let reply = statement_reply(response);

    assert_eq!(reply.status, Status::Error);
    assert!(matches!(
        reply.error_code.as_deref(),
        Some(ErrorCode::Internal { .. })
    ));
}
