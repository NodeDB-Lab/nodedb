use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::wal_replication::types::{CalvinFrozenReply, FrozenPlanReply};
use crate::types::{Lsn, RequestId};
use crate::wal::WalManager;

const VSHARD: u32 = 4;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    (
        SharedState::new(dispatcher, wal).expect("shared state"),
        dir,
    )
}

fn installed(payload: Vec<u8>) -> Response {
    Response {
        request_id: RequestId::new(0),
        status: Status::Ok,
        attempt: 1,
        partial: false,
        payload: Payload::from_vec(payload),
        watermark_lsn: Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn slice(epoch: u64, frozen: bool) -> AnsweredSlice {
    AnsweredSlice {
        at: CalvinPositionId {
            mirror_database: None,
            vshard: VSHARD,
            epoch,
            position: 0,
        },
        returning: true,
        frozen,
    }
}

fn frozen(epoch: u64) -> CalvinFrozenReply {
    CalvinFrozenReply {
        epoch,
        position: 0,
        vshard: VSHARD,
        plans: vec![FrozenPlanReply {
            plan_index: 0,
            payload: vec![0x93],
            column_types: vec!["text".into()],
            sequence_effects: Vec::new(),
            rejected: None,
        }],
    }
}

/// The install answers the stored frozen bytes, whatever it rendered.
#[test]
fn a_frozen_install_answers_the_stored_reply() {
    let (state, _dir) = state();
    frozen_replies::store(state.credentials.catalog(), &frozen(7)).expect("store");
    let reply = contract_answer(&state, slice(7, true), installed(Vec::new()));
    assert!(reply.error_code.is_none());
    assert_eq!(
        CalvinFrozenReply::from_bytes(reply.payload.as_bytes()).expect("decode"),
        frozen(7)
    );
}

/// A redo that answers no frozen reply keeps what its install answered.
#[test]
fn a_slice_whose_redo_is_not_frozen_keeps_its_answer() {
    let (state, _dir) = state();
    frozen_replies::store(state.credentials.catalog(), &frozen(8)).expect("store");
    let reply = contract_answer(&state, slice(8, false), installed(vec![0x90]));
    assert!(reply.error_code.is_none());
    assert_eq!(reply.payload.as_bytes(), &[0x90]);
}

#[test]
fn a_slice_with_no_contract_keeps_its_rows_and_a_missing_reply_fails() {
    let (state, _dir) = state();
    let plain = contract_answer(&state, slice(9, false), installed(vec![0x90]));
    assert_eq!(plain.payload.as_bytes(), &[0x90]);
    let missing = contract_answer(&state, slice(9, true), installed(Vec::new()));
    assert!(matches!(
        missing.error_code.as_deref(),
        Some(ErrorCode::Internal { .. })
    ));
}
