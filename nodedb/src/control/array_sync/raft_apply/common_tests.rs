use super::*;
use crate::bridge::envelope::{ErrorCode, Payload};
use crate::types::{Lsn, RequestId};

fn refusal(code: Option<ErrorCode>) -> Response {
    Response {
        request_id: RequestId::new(1),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: code.map(Box::new),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// A coded refusal of a committed array write keeps its code, so the
/// final-refusal check sees it.
#[test]
fn a_coded_refusal_keeps_its_code() {
    let code = ErrorCode::RejectedPrevalidation {
        reason: "cell out of bounds".into(),
    };
    let error = apply_refusal("array cell write", &refusal(Some(code.clone())));
    match &error {
        crate::Error::DataPlane(kept) => assert_eq!(kept, &code),
        other => panic!("expected the typed refusal, got {other:?}"),
    }
    assert!(crate::control::server::dispatch_utils::error_is_final_refusal(&error));
}

#[test]
fn a_refusal_with_no_code_is_internal() {
    match apply_refusal("OpenArray", &refusal(None)) {
        crate::Error::Internal { detail } => assert!(detail.starts_with("OpenArray")),
        other => panic!("expected an internal error, got {other:?}"),
    }
}

/// The Data-Plane response await keeps the code as well.
#[tokio::test]
async fn awaiting_a_coded_refusal_keeps_its_code() {
    let code = ErrorCode::Unsupported {
        detail: "not on this engine".into(),
    };
    let response = refusal(Some(code.clone()));
    let result = await_data_plane(async move { Ok::<_, ()>(response) }, "OpenArray").await;
    match result {
        Err(crate::Error::DataPlane(kept)) => assert_eq!(kept, code),
        other => panic!("expected the typed refusal, got {other:?}"),
    }
}

/// A committed write's answer is awaited however late it arrives.
#[tokio::test(start_paused = true)]
async fn a_late_answer_is_awaited() {
    let mut ok = refusal(None);
    ok.status = Status::Ok;
    let result = await_data_plane(
        async move {
            tokio::time::sleep(Duration::from_secs(600)).await;
            Ok::<_, ()>(ok)
        },
        "OpenArray",
    )
    .await;
    assert!(result.is_ok(), "a late answer is the outcome: {result:?}");
}
