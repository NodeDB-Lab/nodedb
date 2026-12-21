use super::*;

fn client(origin_node: u64, raw: u64) -> RequestStream {
    RequestStream::client(origin_node, ConnectionId::new(raw).expect("non-zero id"))
}

#[test]
fn a_client_stream_round_trips_through_the_wire_field() {
    let stream = client(3, 7);
    assert_eq!(from_wire(to_wire(stream)), Ok(stream));
}

#[test]
fn internal_work_carries_no_wire_field() {
    assert_eq!(to_wire(RequestStream::Internal), None);
    assert_eq!(from_wire(None), Ok(RequestStream::Internal));
}

#[test]
fn a_zero_connection_on_the_wire_is_refused() {
    let wire = ForwardedStream {
        origin_node: 1,
        connection: 0,
    };
    assert_eq!(from_wire(Some(wire)), Err(ConnectionIdError::Zero));
    assert!(matches!(
        received(Some(wire)),
        Err(TypedClusterError::Internal {
            code: PLAN_DECODE_FAILED,
            ..
        })
    ));
}

#[tokio::test]
async fn the_current_stream_goes_on_the_wire() {
    let wire = connection_stream::scoped(client(2, 5), async { current_on_wire() }).await;
    assert_eq!(
        wire,
        Some(ForwardedStream {
            origin_node: 2,
            connection: 5,
        })
    );
}
