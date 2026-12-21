use super::*;
use pgwire::messages::response::ErrorResponse;

fn panic_error_fields() -> Vec<(u8, String)> {
    let PgWireBackendMessage::ErrorResponse(ErrorResponse { fields, .. }) = fixed_panic_response()
    else {
        panic!("fixed panic response must be an ErrorResponse");
    };
    fields
}

#[test]
fn fixed_panic_response_is_fatal_and_does_not_disclose_payload() {
    let fields = panic_error_fields();
    assert!(
        fields
            .iter()
            .any(|(tag, value)| *tag == b'S' && value == "FATAL")
    );
    assert!(
        fields
            .iter()
            .any(|(tag, value)| *tag == b'C' && value == "XX000")
    );
    assert!(
        fields
            .iter()
            .any(|(tag, value)| *tag == b'M' && value == "internal server error")
    );
    assert!(
        !fields
            .iter()
            .any(|(_, value)| value.contains("secret panic payload"))
    );
}

#[test]
fn recovery_is_permitted_only_without_pending_output() {
    assert!(recovery_is_safe(0));
    assert!(!recovery_is_safe(1));
}

#[test]
fn handler_materialization_panic_is_caught_before_dispatch() {
    let result = materialize_handlers(|| -> () {
        panic!("secret panic payload must not reach pgwire dispatch");
    });
    assert!(result.is_err());
}

#[tokio::test]
async fn isolated_panic_leaves_the_listener_task_able_to_reap_connections() {
    let mut connections = tokio::task::JoinSet::new();
    connections.spawn(isolate_connection_future(async {
        panic!("secret panic payload must not be sent to the client");
        #[allow(unreachable_code)]
        Ok::<(), io::Error>(())
    }));
    connections.spawn(isolate_connection_future(async { Ok(()) }));

    let first = connections
        .join_next()
        .await
        .expect("first task")
        .expect("join");
    let second = connections
        .join_next()
        .await
        .expect("second task")
        .expect("join");
    assert!(
        matches!(first, ConnectionOutcome::Panicked)
            || matches!(second, ConnectionOutcome::Panicked)
    );
    assert!(
        matches!(first, ConnectionOutcome::Closed) || matches!(second, ConnectionOutcome::Closed)
    );
}
