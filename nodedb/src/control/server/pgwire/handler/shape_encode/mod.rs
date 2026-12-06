// SPDX-License-Identifier: BUSL-1.1

//! Encode a protocol-neutral [`ShapedRows`](crate::control::server::response_shape::types::ShapedRows)
//! into pgwire `DataRow`s and a `Response::Query`.

pub mod array_text;
pub mod cell;
pub mod response;

pub(in crate::control::server::pgwire) use cell::encode_cell;
pub(in crate::control::server::pgwire) use response::{
    ReturningTail, encode_shaped_row, push_statement_tail, shaped_query_response,
    shaped_returning_query_response,
};
