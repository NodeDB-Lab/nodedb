use super::*;

fn element(bytes: &Bytes, _: &Type, _: usize) -> PgWireResult<nodedb_sql::ParamValue> {
    let raw: [u8; 8] = bytes[..].try_into().expect("int8 element");
    Ok(nodedb_sql::ParamValue::Int64(i64::from_be_bytes(raw)))
}

fn int8_array(items: &[Option<i64>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&i32::from(items.iter().any(Option::is_none)).to_be_bytes());
    out.extend_from_slice(&20i32.to_be_bytes());
    out.extend_from_slice(&(items.len() as i32).to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes());
    for item in items {
        match item {
            Some(n) => {
                out.extend_from_slice(&8i32.to_be_bytes());
                out.extend_from_slice(&n.to_be_bytes());
            }
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    out
}

#[test]
fn a_binary_array_binds_its_elements_and_nulls() {
    let value =
        binary_array(&int8_array(&[Some(7), None]), &Type::INT8, 0, &element).expect("array");
    let nodedb_sql::ParamValue::Array(items) = value else {
        panic!("an array");
    };
    assert!(matches!(items[0], nodedb_sql::ParamValue::Int64(7)));
    assert!(matches!(items[1], nodedb_sql::ParamValue::Null));
}

#[test]
fn a_truncated_array_is_refused() {
    let mut payload = int8_array(&[Some(7)]);
    payload.pop();
    let error = binary_array(&payload, &Type::INT8, 0, &element).expect_err("truncated");
    assert!(error.to_string().contains("22P02"), "{error}");
}

/// An array header: dimension count, flags, element OID, then a
/// (length, lower bound) pair per dimension.
fn header(dims: i32, flags: i32, oid: u32, bounds: &[(i32, i32)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&dims.to_be_bytes());
    out.extend_from_slice(&flags.to_be_bytes());
    out.extend_from_slice(&oid.to_be_bytes());
    for (length, lower_bound) in bounds {
        out.extend_from_slice(&length.to_be_bytes());
        out.extend_from_slice(&lower_bound.to_be_bytes());
    }
    out
}

fn sqlstate(payload: &[u8]) -> String {
    match binary_array(payload, &Type::INT8, 0, &element) {
        Err(pgwire::error::PgWireError::UserError(info)) => info.code.clone(),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn more_than_six_dimensions_is_refused_with_54000() {
    let bounds = [(1, 1); 7];
    assert_eq!(sqlstate(&header(7, 0, 20, &bounds)), "54000");
    assert_eq!(sqlstate(&header(i32::MAX, 0, 20, &[])), "54000");
}

#[test]
fn a_negative_dimension_count_or_length_is_refused() {
    assert_eq!(sqlstate(&header(-1, 0, 20, &[])), "22P02");
    assert_eq!(sqlstate(&header(1, 0, 20, &[(-1, 1)])), "22P02");
}

#[test]
fn a_header_shorter_than_its_dimension_count_is_refused() {
    assert_eq!(sqlstate(&header(6, 0, 20, &[(1, 1)])), "22P02");
}

#[test]
fn bad_flags_or_a_foreign_element_type_is_refused() {
    let mut payload = header(1, 2, 20, &[(1, 1)]);
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    assert_eq!(sqlstate(&payload), "22P02");
    let mut payload = header(1, 1, 23, &[(1, 1)]);
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    assert_eq!(sqlstate(&payload), "42804");
}

#[test]
fn an_element_count_the_payload_cannot_hold_is_refused_before_allocating() {
    let huge = header(2, 0, 20, &[(i32::MAX, 1), (i32::MAX, 1)]);
    assert_eq!(sqlstate(&huge), "22P02");
    let mut payload = header(1, 0, 20, &[(3, 1)]);
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    assert_eq!(sqlstate(&payload), "22P02");
}

#[test]
fn a_count_that_overflows_is_refused_with_54000() {
    let bounds = [(i32::MAX, 1); 6];
    assert_eq!(sqlstate(&header(6, 0, 20, &bounds)), "54000");
}

#[test]
fn an_upper_bound_past_int4_is_refused_with_54000() {
    let mut payload = header(1, 0, 20, &[(2, i32::MAX)]);
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    payload.extend_from_slice(&(-1i32).to_be_bytes());
    assert_eq!(sqlstate(&payload), "54000");
}

#[test]
fn a_zero_length_dimension_binds_an_empty_array() {
    let value = binary_array(
        &header(2, 0, 20, &[(i32::MAX, 1), (0, 1)]),
        &Type::INT8,
        0,
        &element,
    )
    .expect("empty");
    assert!(matches!(value, nodedb_sql::ParamValue::Array(items) if items.is_empty()));
    let mut trailing = header(1, 0, 20, &[(0, 1)]);
    trailing.push(0);
    assert_eq!(sqlstate(&trailing), "22P02");
}

#[test]
fn lower_bounds_are_read_and_ignored() {
    let mut payload = header(2, 0, 20, &[(2, -5), (1, 9)]);
    for n in [3i64, 4] {
        payload.extend_from_slice(&8i32.to_be_bytes());
        payload.extend_from_slice(&n.to_be_bytes());
    }
    let nodedb_sql::ParamValue::Array(rows) =
        binary_array(&payload, &Type::INT8, 0, &element).expect("2-D array")
    else {
        panic!("an array");
    };
    assert_eq!(rows.len(), 2);
    assert!(
        matches!(&rows[1], nodedb_sql::ParamValue::Array(row) if matches!(row[..], [nodedb_sql::ParamValue::Int64(4)]))
    );
}
