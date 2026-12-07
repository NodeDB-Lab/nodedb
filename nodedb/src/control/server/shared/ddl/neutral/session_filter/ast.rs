// SPDX-License-Identifier: BUSL-1.1

//! AST types and column definitions for `SHOW SESSIONS` filtering.

use nodedb_types::error::sqlstate;

use super::super::super::result::DdlError;

pub(super) const SYNTAX: &str = "syntax: SHOW SESSIONS [IN|FOR DATABASE <db>] [IN|FOR TENANT <tenant>] [FOR [AUTH] USER <user>] [WHERE <expr>] [LIMIT <n>]";

pub(super) fn ddl_err(code: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(code, message)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RefToken {
    pub(super) text: String,
    pub(super) quoted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Column {
    SessionId,
    UserId,
    DbUser,
    AuthMethod,
    ConnectedAt,
    LastActive,
    IdleSeconds,
    ClientIp,
    Protocol,
    CurrentDatabase,
    TenantId,
    BytesIn,
    BytesOut,
    CurrentStatement,
    TokenExpiresInSecs,
}

impl Column {
    pub(super) fn parse(raw: &str) -> Result<Self, DdlError> {
        match raw.to_ascii_lowercase().as_str() {
            "session_id" => Ok(Self::SessionId),
            "user_id" => Ok(Self::UserId),
            "db_user" | "user" | "username" => Ok(Self::DbUser),
            "auth_method" => Ok(Self::AuthMethod),
            "connected_at" | "started_at" => Ok(Self::ConnectedAt),
            "last_active" => Ok(Self::LastActive),
            "idle_seconds" => Ok(Self::IdleSeconds),
            "client_ip" | "addr" => Ok(Self::ClientIp),
            "protocol" => Ok(Self::Protocol),
            "current_database" | "database" => Ok(Self::CurrentDatabase),
            "tenant_id" | "tenant" => Ok(Self::TenantId),
            "bytes_in" => Ok(Self::BytesIn),
            "bytes_out" => Ok(Self::BytesOut),
            "current_statement" | "current_statement_digest" => Ok(Self::CurrentStatement),
            "token_expires_in_secs" | "token_expires_in_seconds" => Ok(Self::TokenExpiresInSecs),
            _ => Err(ddl_err(
                sqlstate::UNDEFINED_COLUMN,
                format!("column '{raw}' does not exist in SHOW SESSIONS"),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CmpOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
    Like,
    NotLike,
    ILike,
    NotILike,
}

impl CmpOp {
    pub(super) fn cmp_ord<T: Ord>(self, lhs: &T, rhs: &T) -> bool {
        match self {
            Self::Eq => lhs == rhs,
            Self::Ne => lhs != rhs,
            Self::Gt => lhs > rhs,
            Self::Ge => lhs >= rhs,
            Self::Lt => lhs < rhs,
            Self::Le => lhs <= rhs,
            Self::Like | Self::NotLike | Self::ILike | Self::NotILike => false,
        }
    }

    pub(super) fn cmp_str(self, lhs: &str, rhs: &str) -> bool {
        match self {
            Self::Like => sql_like(lhs, rhs, false),
            Self::NotLike => !sql_like(lhs, rhs, false),
            Self::ILike => sql_like(lhs, rhs, true),
            Self::NotILike => !sql_like(lhs, rhs, true),
            _ => self.cmp_ord(&lhs, &rhs),
        }
    }

    pub(super) fn is_like(self) -> bool {
        matches!(
            self,
            Self::Like | Self::NotLike | Self::ILike | Self::NotILike
        )
    }
}

pub(super) enum Literal {
    Text(String),
    Int(i128),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum TypedCmp {
    Int(CmpOp, i128),
    Text(CmpOp, String),
    IdOrNameInt(CmpOp, i128),
    IdOrNameText(CmpOp, String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    IsNull { col: Column, negated: bool },
    Cmp { col: Column, cmp: TypedCmp },
}

impl Expr {
    pub(super) fn uses_column(&self, target: Column) -> bool {
        match self {
            Self::And(a, b) | Self::Or(a, b) => a.uses_column(target) || b.uses_column(target),
            Self::Not(inner) => inner.uses_column(target),
            Self::IsNull { col, .. } | Self::Cmp { col, .. } => *col == target,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SessionQuerySpec {
    pub(super) database: Option<RefToken>,
    pub(super) tenant: Option<RefToken>,
    pub(super) user: Option<RefToken>,
    pub(super) predicate: Option<Expr>,
    pub(super) limit: Option<usize>,
}

pub(super) fn sql_like(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    let t: Vec<char> = if case_insensitive {
        text.chars().flat_map(char::to_lowercase).collect()
    } else {
        text.chars().collect()
    };
    let p: Vec<char> = if case_insensitive {
        pattern.chars().flat_map(char::to_lowercase).collect()
    } else {
        pattern.chars().collect()
    };
    let (mut ti, mut pi) = (0usize, 0usize);
    let (mut star_pi, mut star_ti) = (None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            ti += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}
