use bytes::BytesMut;
use pgwire::messages::Message;
use pgwire::messages::response::ErrorResponse;

use super::*;

/// A phase failure keeps its SQLSTATE, and the typed cause travels in
/// `detail` with its own SQLSTATE and code.
#[test]
fn ddl_phase_failure_names_its_cause_in_detail() {
    let phase = nodedb_types::NodeDbError::move_tenant_snapshot_failed("7", "dispatch")
        .with_cause(nodedb_types::NodeDbError::division_by_zero());
    let result: Result<Vec<DdlResult>, DdlError> =
        Err(DdlError::move_tenant_snapshot_failed(phase.message()).with_cause_of(&phase));

    let err = ddl_results_to_pgwire(result, &Format::UnifiedText)
        .expect_err("must map to a pgwire error");
    let PgWireError::UserError(info) = err else {
        panic!("expected a UserError carrying ErrorInfo");
    };
    let info = *info;
    assert_eq!(info.code, "XX000");
    let detail = info.detail.expect("the cause travels in detail");
    assert!(detail.contains("22012"), "{detail}");
    assert!(detail.contains("NDB-1204"), "{detail}");
}

/// Round-trips through the actual PostgreSQL wire bytes `ErrorResponse`
/// encodes and a client's `pgwire` codec decodes — proving the code
/// reaches the wire, not just that the server set it.
#[test]
fn ddl_error_code_survives_pgwire_wire_bytes() {
    let result: Result<Vec<DdlResult>, DdlError> =
        Err(DdlError::new("42501", "write permission denied"));

    let err = ddl_results_to_pgwire(result, &Format::UnifiedText)
        .expect_err("must map to a pgwire error");
    let PgWireError::UserError(info) = err else {
        panic!("expected a UserError carrying ErrorInfo");
    };

    let response = ErrorResponse::from(*info);
    let mut buf = BytesMut::new();
    response.encode(&mut buf).expect("encode ErrorResponse");
    // Strip the wire header (1-byte type tag + 4-byte length) that
    // `encode` writes ahead of `encode_body`'s field bytes, mirroring
    // what a client's frame reader strips before decoding the body.
    bytes::Buf::advance(&mut buf, 5);
    let decoded = ErrorResponse::decode_body(&mut buf, 0, &Default::default())
        .expect("decode ErrorResponse body");
    let decoded_info: pgwire::error::ErrorInfo = decoded.into();

    assert_eq!(decoded_info.code, "42501");
    assert_eq!(decoded_info.message, "write permission denied");
    assert_eq!(
        decoded_info.routine,
        Some(nodedb_types::error::ErrorCode::AUTHORIZATION_DENIED.to_string())
    );
}

/// The first field's raw bytes of the first row of a query response,
/// with the response's per-column formats.
async fn first_cell(response: Response) -> (Vec<pgwire::api::results::FieldFormat>, Vec<u8>) {
    use futures::StreamExt;

    let Response::Query(mut qr) = response else {
        panic!("expected a Query response");
    };
    let formats = qr.row_schema.iter().map(|f| f.format()).collect();
    let row = qr
        .data_rows
        .next()
        .await
        .expect("one row")
        .expect("row encodes");
    let data = &row.data;
    let len = i32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    (formats, data[4..4 + len].to_vec())
}

fn show_rows() -> Result<Vec<DdlResult>, DdlError> {
    let row = [
        ("n".to_string(), nodedb_types::Value::Integer(42)),
        ("name".to_string(), nodedb_types::Value::String("x".into())),
    ]
    .into_iter()
    .collect();
    Ok(vec![DdlResult::Rows(ShapedRows::from_rows(
        vec!["n".into(), "name".into()],
        vec![DdlColType::Int8, DdlColType::Text],
        vec![row],
    ))])
}

/// A DDL row result honours a binary request: an `int8` column is
/// advertised binary and its cell is the 8-byte big-endian integer.
#[tokio::test]
async fn ddl_rows_honour_a_binary_request() {
    let mut responses =
        ddl_results_to_pgwire(show_rows(), &Format::UnifiedBinary).expect("encodes");
    let (formats, bytes) = first_cell(responses.remove(0)).await;
    assert_eq!(
        formats,
        vec![
            pgwire::api::results::FieldFormat::Binary,
            pgwire::api::results::FieldFormat::Binary
        ]
    );
    assert_eq!(bytes, 42i64.to_be_bytes().to_vec());
}

/// The simple-query protocol's text request renders the digits.
#[tokio::test]
async fn ddl_rows_render_text_under_a_text_request() {
    let mut responses = ddl_results_to_pgwire(show_rows(), &Format::UnifiedText).expect("encodes");
    let (formats, bytes) = first_cell(responses.remove(0)).await;
    assert_eq!(formats[0], pgwire::api::results::FieldFormat::Text);
    assert_eq!(bytes, b"42".to_vec());
}

#[test]
fn ddl_returning_sets_dml_command_tag() {
    let mut responses = ddl_results_to_pgwire(
        Ok(vec![DdlResult::Returning {
            rows: ShapedRows::from_rows(vec!["id".into()], vec![DdlColType::Text], vec![]),
            command: "UPSERT",
        }]),
        &Format::UnifiedText,
    )
    .expect("encodes");
    let Response::Query(query) = responses.remove(0) else {
        panic!("expected Query response");
    };
    assert_eq!(query.command_tag, "UPSERT");
}
