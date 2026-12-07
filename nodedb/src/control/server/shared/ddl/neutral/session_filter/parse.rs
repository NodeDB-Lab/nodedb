// SPDX-License-Identifier: BUSL-1.1

//! Parser for `SHOW SESSIONS` filter clauses and `WHERE` expressions.

use nodedb_types::error::sqlstate;

use super::super::super::result::DdlError;
use super::ast::{
    CmpOp, Column, Expr, Literal, RefToken, SYNTAX, SessionQuerySpec, TypedCmp, ddl_err,
};
use super::lex::{Token, tokenize};

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn take_ref(&mut self, clause: &str) -> Result<RefToken, DdlError> {
        match self.next() {
            Some(Token::Word { text, quoted }) if !text.is_empty() => Ok(RefToken { text, quoted }),
            Some(Token::SingleQuoted(text)) if !text.is_empty() => {
                Ok(RefToken { text, quoted: true })
            }
            _ => Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                format!("expected non-empty target after {clause}; {SYNTAX}"),
            )),
        }
    }

    fn parse_query(&mut self) -> Result<SessionQuerySpec, DdlError> {
        let first = self.next();
        let second = self.next();
        if !first.as_ref().is_some_and(|t| t.is_kw("SHOW"))
            || !second.as_ref().is_some_and(|t| t.is_kw("SESSIONS"))
        {
            return Err(ddl_err(sqlstate::SYNTAX_ERROR, SYNTAX));
        }
        let mut spec = SessionQuerySpec::default();
        while let Some(tok) = self.peek() {
            if matches!(tok, Token::Semi) {
                self.next();
                if self.peek().is_some() {
                    return Err(ddl_err(
                        sqlstate::SYNTAX_ERROR,
                        format!("unexpected trailing tokens after ';'; {SYNTAX}"),
                    ));
                }
                break;
            }
            if tok.is_kw("IN") || tok.is_kw("FOR") {
                let is_for = tok.is_kw("FOR");
                self.next();
                self.parse_target_clause(is_for, &mut spec)?;
            } else if tok.is_kw("WHERE") {
                self.next();
                if spec.predicate.is_some() {
                    return Err(ddl_err(
                        sqlstate::SYNTAX_ERROR,
                        "duplicate WHERE clause in SHOW SESSIONS",
                    ));
                }
                spec.predicate = Some(self.parse_or()?);
            } else if tok.is_kw("LIMIT") {
                self.next();
                if spec.limit.is_some() {
                    return Err(ddl_err(
                        sqlstate::SYNTAX_ERROR,
                        "duplicate LIMIT clause in SHOW SESSIONS",
                    ));
                }
                spec.limit = Some(self.parse_limit()?);
            } else {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    format!("unexpected clause in SHOW SESSIONS; {SYNTAX}"),
                ));
            }
        }
        Ok(spec)
    }

    fn parse_target_clause(
        &mut self,
        is_for: bool,
        spec: &mut SessionQuerySpec,
    ) -> Result<(), DdlError> {
        let kw = if is_for { "FOR" } else { "IN" };
        let Some(next) = self.next() else {
            return Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                format!("unexpected end of statement after {kw}; {SYNTAX}"),
            ));
        };
        if next.is_kw("DATABASE") {
            if spec.database.is_some() {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "duplicate DATABASE filter in SHOW SESSIONS",
                ));
            }
            spec.database = Some(self.take_ref("DATABASE")?);
        } else if next.is_kw("TENANT") {
            if spec.tenant.is_some() {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "duplicate TENANT filter in SHOW SESSIONS",
                ));
            }
            spec.tenant = Some(self.take_ref("TENANT")?);
        } else if next.is_kw("AUTH") {
            if !self.next().is_some_and(|t| t.is_kw("USER")) {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    format!("expected USER after AUTH; {SYNTAX}"),
                ));
            }
            if spec.user.is_some() {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "duplicate USER filter in SHOW SESSIONS",
                ));
            }
            spec.user = Some(self.take_ref("AUTH USER")?);
        } else if next.is_kw("USER") {
            if spec.user.is_some() {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "duplicate USER filter in SHOW SESSIONS",
                ));
            }
            spec.user = Some(self.take_ref("USER")?);
        } else {
            return Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                format!("unsupported {kw} clause in SHOW SESSIONS; {SYNTAX}"),
            ));
        }
        Ok(())
    }

    fn parse_limit(&mut self) -> Result<usize, DdlError> {
        let Some(tok) = self.next() else {
            return Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                format!("expected non-negative integer after LIMIT; {SYNTAX}"),
            ));
        };
        match tok {
            Token::Word {
                text,
                quoted: false,
            } => text.parse::<usize>().map_err(|_| {
                ddl_err(
                    sqlstate::INVALID_LIMIT_VALUE,
                    format!("LIMIT must be a non-negative integer, got '{text}'"),
                )
            }),
            _ => Err(ddl_err(
                sqlstate::INVALID_LIMIT_VALUE,
                "LIMIT must be a non-negative integer",
            )),
        }
    }

    fn parse_or(&mut self) -> Result<Expr, DdlError> {
        let mut expr = self.parse_and()?;
        while self.peek().is_some_and(|t| t.is_kw("OR")) {
            self.next();
            let rhs = self.parse_and()?;
            expr = Expr::Or(Box::new(expr), Box::new(rhs));
        }
        Ok(expr)
    }

    fn parse_and(&mut self) -> Result<Expr, DdlError> {
        let mut expr = self.parse_not()?;
        while self.peek().is_some_and(|t| t.is_kw("AND")) {
            self.next();
            let rhs = self.parse_not()?;
            expr = Expr::And(Box::new(expr), Box::new(rhs));
        }
        Ok(expr)
    }

    fn parse_not(&mut self) -> Result<Expr, DdlError> {
        if self.peek().is_some_and(|t| t.is_kw("NOT")) {
            self.next();
            return Ok(Expr::Not(Box::new(self.parse_not()?)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr, DdlError> {
        if matches!(self.peek(), Some(Token::LParen)) {
            self.next();
            let inner = self.parse_or()?;
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "unclosed '(' in SHOW SESSIONS WHERE",
                ));
            }
            return Ok(inner);
        }
        let col_name = match self.next() {
            Some(Token::Word { text, .. }) => text,
            _ => {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    format!("expected column name in SHOW SESSIONS WHERE; {SYNTAX}"),
                ));
            }
        };
        let col = Column::parse(&col_name)?;
        if self.peek().is_some_and(|t| t.is_kw("IS")) {
            self.next();
            let negated = if self.peek().is_some_and(|t| t.is_kw("NOT")) {
                self.next();
                true
            } else {
                false
            };
            if !self.next().is_some_and(|t| t.is_kw("NULL")) {
                return Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "expected NULL after IS in SHOW SESSIONS WHERE",
                ));
            }
            return Ok(Expr::IsNull { col, negated });
        }
        let op = self.parse_cmp_op()?;
        let literal = self.parse_literal()?;
        let cmp = build_typed_cmp(col, op, literal)?;
        Ok(Expr::Cmp { col, cmp })
    }

    fn parse_cmp_op(&mut self) -> Result<CmpOp, DdlError> {
        let Some(tok) = self.next() else {
            return Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                "expected comparison operator in SHOW SESSIONS WHERE",
            ));
        };
        match tok {
            Token::Op("=") => Ok(CmpOp::Eq),
            Token::Op("!=" | "<>") => Ok(CmpOp::Ne),
            Token::Op(">") => Ok(CmpOp::Gt),
            Token::Op(">=") => Ok(CmpOp::Ge),
            Token::Op("<") => Ok(CmpOp::Lt),
            Token::Op("<=") => Ok(CmpOp::Le),
            _ if tok.is_kw("LIKE") => Ok(CmpOp::Like),
            _ if tok.is_kw("ILIKE") => Ok(CmpOp::ILike),
            _ if tok.is_kw("NOT") => match self.next() {
                Some(t) if t.is_kw("LIKE") => Ok(CmpOp::NotLike),
                Some(t) if t.is_kw("ILIKE") => Ok(CmpOp::NotILike),
                _ => Err(ddl_err(
                    sqlstate::SYNTAX_ERROR,
                    "expected LIKE or ILIKE after NOT in SHOW SESSIONS WHERE",
                )),
            },
            _ => Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                "expected comparison operator in SHOW SESSIONS WHERE",
            )),
        }
    }

    fn parse_literal(&mut self) -> Result<Literal, DdlError> {
        match self.next() {
            Some(Token::SingleQuoted(s)) => Ok(Literal::Text(s)),
            Some(Token::Word {
                text,
                quoted: false,
            }) => {
                let n = text.parse::<i128>().map_err(|_| {
                    ddl_err(
                        sqlstate::SYNTAX_ERROR,
                        format!(
                            "invalid literal '{text}' in SHOW SESSIONS WHERE: strings must use single quotes"
                        ),
                    )
                })?;
                Ok(Literal::Int(n))
            }
            _ => Err(ddl_err(
                sqlstate::SYNTAX_ERROR,
                "expected comparison value in SHOW SESSIONS WHERE",
            )),
        }
    }
}

fn build_typed_cmp(col: Column, op: CmpOp, literal: Literal) -> Result<TypedCmp, DdlError> {
    match col {
        Column::UserId
        | Column::ConnectedAt
        | Column::LastActive
        | Column::IdleSeconds
        | Column::BytesIn
        | Column::BytesOut
        | Column::TokenExpiresInSecs => {
            if op.is_like() {
                return Err(ddl_err(
                    sqlstate::DATATYPE_MISMATCH,
                    "LIKE/ILIKE requires a text column in SHOW SESSIONS WHERE",
                ));
            }
            let n = match literal {
                Literal::Int(n) => n,
                Literal::Text(s) => s.trim().parse::<i128>().map_err(|_| {
                    ddl_err(
                        sqlstate::INVALID_TEXT_REPRESENTATION,
                        format!("invalid input syntax for integer: '{s}'"),
                    )
                })?,
            };
            Ok(TypedCmp::Int(op, n))
        }
        Column::SessionId
        | Column::DbUser
        | Column::AuthMethod
        | Column::ClientIp
        | Column::Protocol
        | Column::CurrentStatement => match literal {
            Literal::Text(s) => Ok(TypedCmp::Text(op, s)),
            Literal::Int(_) => Err(ddl_err(
                sqlstate::DATATYPE_MISMATCH,
                "text column comparison requires a quoted string literal",
            )),
        },
        Column::CurrentDatabase | Column::TenantId => match literal {
            Literal::Int(n) => {
                if op.is_like() {
                    return Err(ddl_err(
                        sqlstate::DATATYPE_MISMATCH,
                        "LIKE/ILIKE requires a string literal",
                    ));
                }
                Ok(TypedCmp::IdOrNameInt(op, n))
            }
            Literal::Text(s) => Ok(TypedCmp::IdOrNameText(op, s)),
        },
    }
}

pub(crate) fn parse_query(sql: &str) -> Result<SessionQuerySpec, DdlError> {
    let tokens = tokenize(sql)?;
    let mut parser = Parser { tokens, pos: 0 };
    parser.parse_query()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bare_and_combined_clauses() {
        assert_eq!(
            parse_query("SHOW SESSIONS;").expect("bare"),
            SessionQuerySpec::default()
        );
        let parsed = parse_query(
            "SHOW SESSIONS IN DATABASE prod FOR USER 'alice' WHERE user_id = 42 LIMIT 3;",
        )
        .expect("combined");
        assert_eq!(
            parsed.database,
            Some(RefToken {
                text: "prod".into(),
                quoted: false
            })
        );
        assert_eq!(
            parsed.user,
            Some(RefToken {
                text: "alice".into(),
                quoted: true
            })
        );
        assert_eq!(parsed.limit, Some(3));
        assert!(parsed.predicate.is_some());
    }

    #[test]
    fn rejects_invalid_syntax_unknown_column_and_bad_limit() {
        let trailing = parse_query("SHOW SESSIONS BOGUS").expect_err("trailing");
        assert_eq!(trailing.sqlstate, sqlstate::SYNTAX_ERROR);

        let unknown_col = parse_query("SHOW SESSIONS WHERE no_such_col = 1").expect_err("col");
        assert_eq!(unknown_col.sqlstate, sqlstate::UNDEFINED_COLUMN);

        let bad_int = parse_query("SHOW SESSIONS WHERE user_id = 'abc'").expect_err("int");
        assert_eq!(bad_int.sqlstate, sqlstate::INVALID_TEXT_REPRESENTATION);

        let mismatch = parse_query("SHOW SESSIONS WHERE db_user = 42").expect_err("mismatch");
        assert_eq!(mismatch.sqlstate, sqlstate::DATATYPE_MISMATCH);

        let neg_limit = parse_query("SHOW SESSIONS LIMIT -1").expect_err("neg limit");
        assert_eq!(neg_limit.sqlstate, sqlstate::INVALID_LIMIT_VALUE);
    }
}
