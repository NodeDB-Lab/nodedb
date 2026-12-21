use super::*;

fn stream() -> RedoStreamId {
    RedoStreamId::Session {
        vshard: 3,
        idempotency_key: 41,
    }
}

#[test]
fn a_cursor_round_trips_in_each_state() {
    for state in [
        CursorState::Installing {
            arm: RedoArm::Document,
            batch: 4,
            ops_through: 77,
        },
        CursorState::RollingBack {
            arm: RedoArm::GraphNodeLabelRedo,
            batch: 0,
        },
    ] {
        let cursor = InstallCursor {
            lsn: 900,
            stream: stream(),
            state,
        };
        let bytes = cursor.to_bytes().expect("encode");
        assert_eq!(
            InstallCursor::from_bytes(900, &bytes).expect("decode"),
            cursor
        );
    }
}

#[test]
fn a_cursor_stored_under_another_lsn_is_refused() {
    let cursor = InstallCursor {
        lsn: 900,
        stream: stream(),
        state: CursorState::RollingBack {
            arm: RedoArm::Kv,
            batch: 1,
        },
    };
    let bytes = cursor.to_bytes().expect("encode");
    assert!(InstallCursor::from_bytes(901, &bytes).is_err());
    assert!(InstallCursor::from_bytes(900, b"\x01").is_err());
}
