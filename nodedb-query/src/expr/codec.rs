// SPDX-License-Identifier: Apache-2.0

//! Manual zerompk wire format for [`SqlExpr`].
//!
//! Each variant encodes as an array `[tag_u8, field1, field2, ...]`. Tags
//! are stable and MUST NOT be renumbered — they are on-wire values in
//! physical-plan envelopes. `Value`, `BinaryOp`, and `CastType` implement
//! zerompk natively so they nest transparently.
//!
//! Tags: Column=0, Literal=1, BinaryOp=2, Negate=3, Function=4, Cast=5,
//!       Case=6, Coalesce=7, NullIf=8, IsNull=9, OldColumn=10,
//!       ExcludedColumn=11, QuantifiedCompare=12.

use nodedb_types::Value;
use zerompk::FromMessagePack;

use super::types::{BinaryOp, CastType, SqlExpr};

/// Maximum recursion depth allowed when decoding [`SqlExpr`] from MessagePack.
const MAX_EXPR_DEPTH: usize = 128;
/// Maximum child collection length (`Function.args`, `Coalesce`, `Case.when_thens`).
pub const MAX_EXPR_COLLECTION_LEN: usize = 4_096;

impl zerompk::ToMessagePack for SqlExpr {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        match self {
            SqlExpr::Column(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(0)?;
                writer.write_string(s)
            }
            SqlExpr::Literal(v) => {
                writer.write_array_len(2)?;
                writer.write_u8(1)?;
                v.write(writer)
            }
            SqlExpr::BinaryOp { left, op, right } => {
                writer.write_array_len(4)?;
                writer.write_u8(2)?;
                left.write(writer)?;
                op.write(writer)?;
                right.write(writer)
            }
            SqlExpr::Negate(inner) => {
                writer.write_array_len(2)?;
                writer.write_u8(3)?;
                inner.write(writer)
            }
            SqlExpr::Function { name, args } => {
                writer.write_array_len(3)?;
                writer.write_u8(4)?;
                writer.write_string(name)?;
                args.write(writer)
            }
            SqlExpr::Cast { expr, to_type } => {
                writer.write_array_len(3)?;
                writer.write_u8(5)?;
                expr.write(writer)?;
                to_type.write(writer)
            }
            SqlExpr::Case {
                operand,
                when_thens,
                else_expr,
            } => {
                writer.write_array_len(4)?;
                writer.write_u8(6)?;
                operand.write(writer)?;
                writer.write_array_len(when_thens.len())?;
                for (cond, val) in when_thens {
                    writer.write_array_len(2)?;
                    cond.write(writer)?;
                    val.write(writer)?;
                }
                else_expr.write(writer)
            }
            SqlExpr::Coalesce(exprs) => {
                writer.write_array_len(2)?;
                writer.write_u8(7)?;
                exprs.write(writer)
            }
            SqlExpr::NullIf(e1, e2) => {
                writer.write_array_len(3)?;
                writer.write_u8(8)?;
                e1.write(writer)?;
                e2.write(writer)
            }
            SqlExpr::IsNull { expr, negated } => {
                writer.write_array_len(3)?;
                writer.write_u8(9)?;
                expr.write(writer)?;
                writer.write_boolean(*negated)
            }
            SqlExpr::OldColumn(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(10)?;
                writer.write_string(s)
            }
            SqlExpr::ExcludedColumn(s) => {
                writer.write_array_len(2)?;
                writer.write_u8(11)?;
                writer.write_string(s)
            }
            SqlExpr::QuantifiedCompare {
                left,
                op,
                all,
                right,
            } => {
                writer.write_array_len(5)?;
                writer.write_u8(12)?;
                left.write(writer)?;
                op.write(writer)?;
                writer.write_boolean(*all)?;
                right.write(writer)
            }
        }
    }
}

impl<'a> zerompk::FromMessagePack<'a> for SqlExpr {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        read_expr_depth(reader, 0)
    }
}

fn read_expr_depth<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<SqlExpr> {
    if depth >= MAX_EXPR_DEPTH {
        return Err(zerompk::Error::DepthLimitExceeded {
            max: MAX_EXPR_DEPTH,
        });
    }
    let len = reader.read_array_len()?;
    if len == 0 {
        return Err(zerompk::Error::ArrayLengthMismatch {
            expected: 1,
            actual: 0,
        });
    }
    let tag = reader.read_u8()?;
    match tag {
        0 => Ok(SqlExpr::Column(reader.read_string()?.into_owned())),
        1 => {
            let v = Value::read(reader)?;
            Ok(SqlExpr::Literal(v))
        }
        2 => {
            let left = read_expr_depth(reader, depth + 1)?;
            let op = BinaryOp::read(reader)?;
            let right = read_expr_depth(reader, depth + 1)?;
            Ok(SqlExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            })
        }
        3 => {
            let inner = read_expr_depth(reader, depth + 1)?;
            Ok(SqlExpr::Negate(Box::new(inner)))
        }
        4 => {
            let name = reader.read_string()?.into_owned();
            let args = read_expr_vec(reader, depth + 1)?;
            Ok(SqlExpr::Function { name, args })
        }
        5 => {
            let expr = read_expr_depth(reader, depth + 1)?;
            let to_type = CastType::read(reader)?;
            Ok(SqlExpr::Cast {
                expr: Box::new(expr),
                to_type,
            })
        }
        6 => {
            let operand = read_opt_expr(reader, depth + 1)?;
            let wt_len = reader.read_array_len()?;
            if wt_len > MAX_EXPR_COLLECTION_LEN {
                return Err(zerompk::Error::ArrayLengthMismatch {
                    expected: MAX_EXPR_COLLECTION_LEN,
                    actual: wt_len,
                });
            }
            let mut when_thens = Vec::with_capacity(wt_len.min(1024));
            for _ in 0..wt_len {
                let pair_len = reader.read_array_len()?;
                if pair_len != 2 {
                    return Err(zerompk::Error::ArrayLengthMismatch {
                        expected: 2,
                        actual: pair_len,
                    });
                }
                let cond = read_expr_depth(reader, depth + 1)?;
                let val = read_expr_depth(reader, depth + 1)?;
                when_thens.push((cond, val));
            }
            let else_expr = read_opt_expr(reader, depth + 1)?;
            Ok(SqlExpr::Case {
                operand,
                when_thens,
                else_expr,
            })
        }
        7 => {
            let exprs = read_expr_vec(reader, depth + 1)?;
            Ok(SqlExpr::Coalesce(exprs))
        }
        8 => {
            let e1 = read_expr_depth(reader, depth + 1)?;
            let e2 = read_expr_depth(reader, depth + 1)?;
            Ok(SqlExpr::NullIf(Box::new(e1), Box::new(e2)))
        }
        9 => {
            let expr = read_expr_depth(reader, depth + 1)?;
            let negated = reader.read_boolean()?;
            Ok(SqlExpr::IsNull {
                expr: Box::new(expr),
                negated,
            })
        }
        10 => Ok(SqlExpr::OldColumn(reader.read_string()?.into_owned())),
        11 => Ok(SqlExpr::ExcludedColumn(reader.read_string()?.into_owned())),
        12 => {
            let left = read_expr_depth(reader, depth + 1)?;
            let op = BinaryOp::read(reader)?;
            let all = reader.read_boolean()?;
            let right = read_expr_depth(reader, depth + 1)?;
            Ok(SqlExpr::QuantifiedCompare {
                left: Box::new(left),
                op,
                all,
                right: Box::new(right),
            })
        }
        _ => Err(zerompk::Error::InvalidMarker(tag)),
    }
}

fn read_expr_vec<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<Vec<SqlExpr>> {
    let len = reader.read_array_len()?;
    if len > MAX_EXPR_COLLECTION_LEN {
        return Err(zerompk::Error::ArrayLengthMismatch {
            expected: MAX_EXPR_COLLECTION_LEN,
            actual: len,
        });
    }
    let mut out = Vec::with_capacity(len.min(1024));
    for _ in 0..len {
        out.push(read_expr_depth(reader, depth)?);
    }
    Ok(out)
}

fn read_opt_expr<'a, R: zerompk::Read<'a>>(
    reader: &mut R,
    depth: usize,
) -> zerompk::Result<Option<Box<SqlExpr>>> {
    if reader.peek_marker()? == 0xc0 {
        reader.read_nil()?;
        Ok(None)
    } else {
        Ok(Some(Box::new(read_expr_depth(reader, depth)?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expr_depth_boundary_succeeds_at_max_minus_one_and_fails_at_max() {
        let mut expr = SqlExpr::Column("x".into());
        for _ in 0..(MAX_EXPR_DEPTH - 1) {
            expr = SqlExpr::Negate(Box::new(expr));
        }
        let ok_bytes = zerompk::to_msgpack_vec(&expr).unwrap();
        let decoded: SqlExpr = zerompk::from_msgpack(&ok_bytes).unwrap();
        assert_eq!(decoded, expr);

        let too_deep = SqlExpr::Negate(Box::new(expr));
        let bad_bytes = zerompk::to_msgpack_vec(&too_deep).unwrap();
        let err = zerompk::from_msgpack::<SqlExpr>(&bad_bytes).unwrap_err();
        assert!(matches!(
            err,
            zerompk::Error::DepthLimitExceeded {
                max: MAX_EXPR_DEPTH
            }
        ));
    }

    #[test]
    fn deeply_nested_case_operand_and_else_are_rejected() {
        let mut op_case = SqlExpr::Column("x".into());
        for _ in 0..(MAX_EXPR_DEPTH + 4) {
            op_case = SqlExpr::Case {
                operand: Some(Box::new(op_case)),
                when_thens: Vec::new(),
                else_expr: None,
            };
        }
        let op_bytes = zerompk::to_msgpack_vec(&op_case).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<SqlExpr>(&op_bytes),
            Err(zerompk::Error::DepthLimitExceeded {
                max: MAX_EXPR_DEPTH
            })
        ));

        let mut else_case = SqlExpr::Column("y".into());
        for _ in 0..(MAX_EXPR_DEPTH + 4) {
            else_case = SqlExpr::Case {
                operand: None,
                when_thens: Vec::new(),
                else_expr: Some(Box::new(else_case)),
            };
        }
        let else_bytes = zerompk::to_msgpack_vec(&else_case).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<SqlExpr>(&else_bytes),
            Err(zerompk::Error::DepthLimitExceeded {
                max: MAX_EXPR_DEPTH
            })
        ));
    }

    #[test]
    fn deeply_nested_literal_value_is_rejected() {
        let mut val = Value::Integer(7);
        for _ in 0..140 {
            val = Value::Array(vec![val]);
        }
        let expr = SqlExpr::Literal(val);
        let bytes = zerompk::to_msgpack_vec(&expr).unwrap();
        assert!(matches!(
            zerompk::from_msgpack::<SqlExpr>(&bytes),
            Err(zerompk::Error::DepthLimitExceeded { .. })
        ));
    }

    #[test]
    fn oversized_expr_collections_are_rejected_without_allocating() {
        let too_many = (MAX_EXPR_COLLECTION_LEN + 1) as u32;
        let len_bytes = too_many.to_be_bytes();

        // Function [tag=4, name="f", args=<array32 len=4097>]
        let mut fn_buf = vec![0x93, 0x04, 0xa1, b'f', 0xdd];
        fn_buf.extend_from_slice(&len_bytes);
        assert!(matches!(
            zerompk::from_msgpack::<SqlExpr>(&fn_buf),
            Err(zerompk::Error::ArrayLengthMismatch {
                expected: MAX_EXPR_COLLECTION_LEN,
                actual,
            }) if actual == MAX_EXPR_COLLECTION_LEN + 1
        ));

        // Coalesce [tag=7, exprs=<array32 len=4097>]
        let mut coal_buf = vec![0x92, 0x07, 0xdd];
        coal_buf.extend_from_slice(&len_bytes);
        assert!(matches!(
            zerompk::from_msgpack::<SqlExpr>(&coal_buf),
            Err(zerompk::Error::ArrayLengthMismatch {
                expected: MAX_EXPR_COLLECTION_LEN,
                actual,
            }) if actual == MAX_EXPR_COLLECTION_LEN + 1
        ));

        // Case [tag=6, operand=nil, when_thens=<array32 len=4097>]
        let mut case_buf = vec![0x94, 0x06, 0xc0, 0xdd];
        case_buf.extend_from_slice(&len_bytes);
        assert!(matches!(
            zerompk::from_msgpack::<SqlExpr>(&case_buf),
            Err(zerompk::Error::ArrayLengthMismatch {
                expected: MAX_EXPR_COLLECTION_LEN,
                actual,
            }) if actual == MAX_EXPR_COLLECTION_LEN + 1
        ));
    }
}
