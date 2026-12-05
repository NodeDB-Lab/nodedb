// SPDX-License-Identifier: BUSL-1.1

//! Text-format array parameter decoder (`{1,3}`, `{"a,b",NULL}`, `{}`).
//!
//! Converts PostgreSQL `{...}` array literals sent over pgwire text format
//! (or binary `TEXT`/`UNKNOWN` passthrough) into [`nodedb_sql::ParamValue::Array`]
//! using the shared parser in [`nodedb_types::pg_array_text`].

use nodedb_types::pg_array_text::{PgArrayItem, PgArrayTextError, parse_pg_array};
use pgwire::api::Type;
use pgwire::error::PgWireResult;

use super::param_typed::pg_error;

/// Parse a PostgreSQL `{...}` array text parameter whose element wire type is
/// `member`, decoding each non-NULL element via `element`.
pub(super) fn text_array(
    text: &str,
    member: &Type,
    index: usize,
    element: &dyn Fn(&str, &Type, usize) -> PgWireResult<nodedb_sql::ParamValue>,
) -> PgWireResult<nodedb_sql::ParamValue> {
    let items = parse_pg_array(text).map_err(|err| match err {
        PgArrayTextError::TooManyDimensions => pg_error(
            "54000",
            format!(
                "number of array dimensions exceeds the maximum allowed in parameter ${}",
                index + 1
            ),
        ),
        PgArrayTextError::Syntax { detail } => pg_error(
            "22P02",
            format!(
                "malformed array literal \"{text}\" for parameter ${}: {detail}",
                index + 1
            ),
        ),
    })?;
    convert_items(items, member, index, element)
}

fn convert_items(
    items: Vec<PgArrayItem>,
    member: &Type,
    index: usize,
    element: &dyn Fn(&str, &Type, usize) -> PgWireResult<nodedb_sql::ParamValue>,
) -> PgWireResult<nodedb_sql::ParamValue> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let val = match item {
            PgArrayItem::Null => nodedb_sql::ParamValue::Null,
            PgArrayItem::Text(s) => element(&s, member, index)?,
            PgArrayItem::Array(sub) => convert_items(sub, member, index, element)?,
        };
        out.push(val);
    }
    Ok(nodedb_sql::ParamValue::Array(out))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use pgwire::api::Type;
    use pgwire::api::portal::Format;

    use super::super::param_bind::{convert_portal_params, pgwire_text_to_param};

    fn text_array_items(text: &str, array_type: Type) -> Vec<nodedb_sql::ParamValue> {
        let params = vec![Some(Bytes::copy_from_slice(text.as_bytes()))];
        let types = vec![Some(array_type)];
        let out =
            convert_portal_params(&params, &types, &Format::UnifiedText).expect("valid text array");
        match out.into_iter().next() {
            Some(nodedb_sql::ParamValue::Array(items)) => items,
            other => panic!("expected Array ParamValue, got {other:?}"),
        }
    }

    #[test]
    fn empty_and_int4_text_arrays_decode() {
        assert!(text_array_items("{}", Type::INT4_ARRAY).is_empty());

        let items = text_array_items("{1,3}", Type::INT4_ARRAY);
        assert!(matches!(
            items.as_slice(),
            [
                nodedb_sql::ParamValue::Int32(1),
                nodedb_sql::ParamValue::Int32(3)
            ]
        ));

        let with_null = text_array_items("{1, NULL, 3}", Type::INT4_ARRAY);
        assert!(matches!(
            with_null.as_slice(),
            [
                nodedb_sql::ParamValue::Int32(1),
                nodedb_sql::ParamValue::Null,
                nodedb_sql::ParamValue::Int32(3)
            ]
        ));
    }

    #[test]
    fn quoted_and_nested_text_arrays_decode() {
        let strings = text_array_items(r#"{"a,b","c\"d","NULL",NULL}"#, Type::TEXT_ARRAY);
        assert!(matches!(
            strings.as_slice(),
            [
                nodedb_sql::ParamValue::Text(a),
                nodedb_sql::ParamValue::Text(b),
                nodedb_sql::ParamValue::Text(c),
                nodedb_sql::ParamValue::Null
            ] if a == "a,b" && b == "c\"d" && c == "NULL"
        ));

        let nested = text_array_items("{{1,2},{3,4}}", Type::INT8_ARRAY);
        assert_eq!(nested.len(), 2);
        assert!(matches!(
            &nested[0],
            nodedb_sql::ParamValue::Array(row)
                if matches!(row.as_slice(), [nodedb_sql::ParamValue::Int64(1), nodedb_sql::ParamValue::Int64(2)])
        ));
    }

    #[test]
    fn malformed_text_array_returns_22p02_and_excess_dims_returns_54000() {
        let err = pgwire_text_to_param("1,2", &Type::INT4_ARRAY, 0).expect_err("missing braces");
        assert!(err.to_string().contains("22P02"), "{err}");

        let too_deep = pgwire_text_to_param("{{{{{{{1}}}}}}}", &Type::INT4_ARRAY, 0)
            .expect_err("too many dimensions");
        assert!(too_deep.to_string().contains("54000"), "{too_deep}");
    }
}
