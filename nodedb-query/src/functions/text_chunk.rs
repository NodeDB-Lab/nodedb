// SPDX-License-Identifier: Apache-2.0

//! `ndb_chunk_text(text, chunk_size [, overlap])` as a per-row scalar.
//!
//! The scalar form returns the chunk texts as an array, split on character
//! boundaries, the default strategy of the `SELECT * FROM NDB_CHUNK_TEXT(...)`
//! table function. `overlap` is 0 when omitted. A `NULL` argument gives `NULL`,
//! wrong argument types fail with `EvalError::ArgumentType`, and out-of-range
//! bounds give `NULL`.

use nodedb_types::Value;

use super::shared::{req_int_arg, req_text_arg};
use crate::chunk_text::{ChunkStrategy, chunk_text};
use crate::expr::EvalError;

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    if name != "ndb_chunk_text" {
        return None;
    }
    Some(eval_chunk_text(args))
}

fn eval_chunk_text(args: &[Value]) -> Result<Value, EvalError> {
    let Some(text) = req_text_arg(args, 0, "ndb_chunk_text")? else {
        return Ok(Value::Null);
    };
    let Some(chunk_size_i) = req_int_arg(args, 1, "ndb_chunk_text")? else {
        return Ok(Value::Null);
    };
    let overlap_i = if args.len() >= 3 {
        let Some(ov) = req_int_arg(args, 2, "ndb_chunk_text")? else {
            return Ok(Value::Null);
        };
        ov
    } else {
        0
    };
    let (Ok(chunk_size), Ok(overlap)) = (usize::try_from(chunk_size_i), usize::try_from(overlap_i))
    else {
        return Ok(Value::Null);
    };
    let Ok(chunks) = chunk_text(&text, chunk_size, overlap, ChunkStrategy::Character) else {
        return Ok(Value::Null);
    };
    Ok(Value::Array(
        chunks
            .into_iter()
            .map(|chunk| Value::String(chunk.text))
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    #[test]
    fn splits_into_character_chunks() {
        let out = try_eval("ndb_chunk_text", &[text("abcdef"), Value::Integer(4)]);
        assert_eq!(out, Some(Ok(Value::Array(vec![text("abcd"), text("ef")]))));
    }

    #[test]
    fn overlap_repeats_the_tail() {
        let out = try_eval(
            "ndb_chunk_text",
            &[text("abcdef"), Value::Integer(4), Value::Integer(2)],
        );
        assert_eq!(
            out,
            Some(Ok(Value::Array(vec![text("abcd"), text("cdef")])))
        );
    }

    #[test]
    fn invalid_sizes_are_null() {
        assert_eq!(
            try_eval("ndb_chunk_text", &[text("abc"), Value::Integer(0)]),
            Some(Ok(Value::Null))
        );
        assert_eq!(
            try_eval(
                "ndb_chunk_text",
                &[text("abc"), Value::Integer(2), Value::Integer(2)]
            ),
            Some(Ok(Value::Null))
        );
    }

    #[test]
    fn null_text_is_null() {
        assert_eq!(
            try_eval("ndb_chunk_text", &[Value::Null, Value::Integer(2)]),
            Some(Ok(Value::Null))
        );
    }
}
