// SPDX-License-Identifier: Apache-2.0

//! System/metadata scalar functions (version, ...).

use std::collections::HashMap;
use std::sync::Arc;

use super::shared::{req_int_arg, req_text_arg};
use crate::expr::EvalError;
use nodedb_types::Value;

/// Per-session runtime metadata used when evaluating SQL session functions.
///
/// Defaults match historical fallback values (`"nodedb"`, `"default"`,
/// `"UTF8"`) for stateless expression tests that construct no live session.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionEvalContext {
    /// Effective active role / username (`current_user`, `current_role`, `user`).
    pub current_user: String,
    /// Connection-authenticated username (`session_user`).
    pub session_user: String,
    /// Bound database name (`current_catalog`, `current_database()`).
    pub current_database: String,
    /// Session client character encoding (`pg_client_encoding()`).
    pub client_encoding: String,
    /// Backend PID advertised in pgwire `BackendKeyData` (`pg_backend_pid()`).
    pub backend_pid: i32,
    /// Optional verified JWT claims map for `jwt_claim(path)`.
    pub jwt_claims: Option<Arc<HashMap<String, serde_json::Value>>>,
}

impl Default for SessionEvalContext {
    fn default() -> Self {
        Self {
            current_user: "nodedb".to_owned(),
            session_user: "nodedb".to_owned(),
            current_database: "default".to_owned(),
            client_encoding: "UTF8".to_owned(),
            backend_pid: 0,
            jwt_claims: None,
        }
    }
}

impl SessionEvalContext {
    /// Set `current_user` (`current_user`, `current_role`, `user`).
    #[must_use]
    pub fn with_current_user(mut self, user: impl Into<String>) -> Self {
        self.current_user = user.into();
        self
    }

    /// Set `session_user`.
    #[must_use]
    pub fn with_session_user(mut self, user: impl Into<String>) -> Self {
        self.session_user = user.into();
        self
    }

    /// Set `current_database` (`current_catalog`, `current_database()`).
    #[must_use]
    pub fn with_current_database(mut self, database: impl Into<String>) -> Self {
        self.current_database = database.into();
        self
    }

    /// Set `client_encoding` (`pg_client_encoding()`).
    #[must_use]
    pub fn with_client_encoding(mut self, encoding: impl Into<String>) -> Self {
        self.client_encoding = encoding.into();
        self
    }

    /// Set `backend_pid` (`pg_backend_pid()`).
    #[must_use]
    pub fn with_backend_pid(mut self, pid: i32) -> Self {
        self.backend_pid = pid;
        self
    }

    /// Set verified JWT claims snapshot for `jwt_claim(path)`.
    #[must_use]
    pub fn with_jwt_claims(
        mut self,
        claims: Option<Arc<HashMap<String, serde_json::Value>>>,
    ) -> Self {
        self.jwt_claims = claims;
        self
    }

    /// Resolve a dot-separated JWT claim path against `self.jwt_claims`.
    /// Exact top-level keys take precedence over nested dot traversal.
    pub fn resolve_jwt_claim(&self, path: &str) -> Value {
        let Some(claims) = &self.jwt_claims else {
            return Value::Null;
        };
        if path.is_empty() {
            return Value::Null;
        }
        if let Some(exact) = claims.get(path) {
            return Value::from(exact.clone());
        }
        let mut parts = path.split('.');
        let Some(first) = parts.next() else {
            return Value::Null;
        };
        let mut current = match claims.get(first) {
            Some(v) => v,
            None => return Value::Null,
        };
        for seg in parts {
            match current.get(seg) {
                Some(v) => current = v,
                None => return Value::Null,
            }
        }
        Value::from(current.clone())
    }
}

/// Evaluate a system scalar function using an explicit session context.
///
/// Returns `None` if `name` is not handled by this module.
pub(crate) fn try_eval_with_session(
    name: &str,
    args: &[Value],
    session: &SessionEvalContext,
) -> Option<Result<Value, EvalError>> {
    match name {
        "version" => Some(Ok(Value::String(nodedb_types::pg_compat::version_string()))),
        "current_user" | "current_role" | "user" => {
            Some(Ok(Value::String(session.current_user.clone())))
        }
        "session_user" => Some(Ok(Value::String(session.session_user.clone()))),
        "current_catalog" | "current_database" => {
            Some(Ok(Value::String(session.current_database.clone())))
        }
        "current_schema" => Some(Ok(Value::String("public".into()))),
        "pg_client_encoding" => Some(Ok(Value::String(session.client_encoding.clone()))),
        "pg_backend_pid" => Some(Ok(Value::Integer(i64::from(session.backend_pid)))),
        "jwt_claim" => Some(jwt_claim(args, session)),
        "pg_encoding_to_char" => Some(pg_encoding_to_char(args)),
        "format_type" => Some(format_type(args)),
        "pg_get_expr" => Some(pg_get_expr(args)),
        // NodeDB does not persist per-column comments yet.
        "col_description" => Some(col_description(args)),
        _ => None,
    }
}

/// Evaluate a system scalar function with default session metadata.
#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    try_eval_with_session(name, args, &SessionEvalContext::default())
}

/// Map a PostgreSQL `pg_enc` integer encoding ID to its canonical name.
///
/// Matches PostgreSQL's `pg_encoding_to_char(integer)`: returns `""` for
/// unknown IDs and `NULL` when given `NULL`.
fn pg_encoding_to_char(args: &[Value]) -> Result<Value, EvalError> {
    let Some(id) = req_int_arg(args, 0, "pg_encoding_to_char")? else {
        return Ok(Value::Null);
    };
    let name = match id {
        0 => "SQL_ASCII",
        1 => "EUC_JP",
        2 => "EUC_CN",
        3 => "EUC_KR",
        4 => "EUC_TW",
        5 => "EUC_JIS_2004",
        6 => "UTF8",
        7 => "MULE_INTERNAL",
        8 => "LATIN1",
        9 => "LATIN2",
        10 => "LATIN3",
        11 => "LATIN4",
        12 => "LATIN5",
        13 => "LATIN6",
        14 => "LATIN7",
        15 => "LATIN8",
        16 => "LATIN9",
        17 => "LATIN10",
        18 => "WIN1256",
        19 => "WIN1258",
        20 => "WIN866",
        21 => "WIN874",
        22 => "KOI8R",
        23 => "WIN1251",
        24 => "WIN1252",
        25 => "ISO_8859_5",
        26 => "ISO_8859_6",
        27 => "ISO_8859_7",
        28 => "ISO_8859_8",
        29 => "WIN1250",
        30 => "WIN1253",
        31 => "WIN1254",
        32 => "WIN1255",
        33 => "WIN1257",
        34 => "KOI8U",
        35 => "SJIS",
        36 => "BIG5",
        37 => "GBK",
        38 => "UHC",
        39 => "GB18030",
        40 => "JOHAB",
        41 => "SHIFT_JIS_2004",
        _ => "",
    };
    Ok(Value::String(name.into()))
}

fn format_type(args: &[Value]) -> Result<Value, EvalError> {
    let Some(oid) = req_int_arg(args, 0, "format_type")? else {
        return Ok(Value::Null);
    };
    if args.len() >= 2 && !matches!(args[1], Value::Null) {
        req_int_arg(args, 1, "format_type")?;
    }
    let name = match oid {
        16 => "boolean",
        17 => "bytea",
        20 => "bigint",
        21 => "smallint",
        23 => "integer",
        25 => "text",
        26 => "oid",
        114 => "json",
        700 => "real",
        701 => "double precision",
        1042 => "character",
        1043 => "character varying",
        1082 => "date",
        1083 => "time without time zone",
        1114 => "timestamp without time zone",
        1184 => "timestamp with time zone",
        1186 => "interval",
        1700 => "numeric",
        2950 => "uuid",
        3802 => "jsonb",
        _ => return Ok(Value::String("text".into())),
    };
    Ok(Value::String(name.into()))
}

fn pg_get_expr(args: &[Value]) -> Result<Value, EvalError> {
    let Some(expr) = req_text_arg(args, 0, "pg_get_expr")? else {
        return Ok(Value::Null);
    };
    if args.len() >= 2 && req_int_arg(args, 1, "pg_get_expr")?.is_none() {
        return Ok(Value::Null);
    }
    if let Some(pretty) = args.get(2)
        && !matches!(pretty, Value::Null | Value::Bool(_))
    {
        return Err(EvalError::ArgumentType {
            function: "pg_get_expr",
            position: 3,
            expected: "a boolean",
            got: pretty.type_name(),
        });
    }
    Ok(Value::String(expr))
}

fn jwt_claim(args: &[Value], session: &SessionEvalContext) -> Result<Value, EvalError> {
    if args.len() != 1 {
        return Ok(Value::Null);
    }
    let Some(path) = req_text_arg(args, 0, "jwt_claim")? else {
        return Ok(Value::Null);
    };
    Ok(session.resolve_jwt_claim(&path))
}

fn col_description(args: &[Value]) -> Result<Value, EvalError> {
    req_int_arg(args, 0, "col_description")?;
    req_int_arg(args, 1, "col_description")?;
    Ok(Value::Null)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_catalog_metadata_functions() {
        assert_eq!(
            try_eval("format_type", &[Value::Integer(23), Value::Integer(-1)]),
            Some(Ok(Value::String("integer".into())))
        );
        assert_eq!(
            try_eval(
                "pg_get_expr",
                &[Value::String("'untitled'".into()), Value::Integer(42)]
            ),
            Some(Ok(Value::String("'untitled'".into())))
        );
        assert_eq!(
            try_eval("col_description", &[Value::Integer(42), Value::Integer(1)]),
            Some(Ok(Value::Null))
        );
        for name in ["current_user", "session_user", "current_role", "user"] {
            assert_eq!(
                try_eval(name, &[]),
                Some(Ok(Value::String("nodedb".into())))
            );
        }
        assert_eq!(
            try_eval("current_catalog", &[]),
            Some(Ok(Value::String("default".into())))
        );
        assert_eq!(
            try_eval("current_schema", &[]),
            Some(Ok(Value::String("public".into())))
        );
        assert_eq!(
            try_eval("current_database", &[]),
            Some(Ok(Value::String("default".into())))
        );
        assert_eq!(
            try_eval("pg_client_encoding", &[]),
            Some(Ok(Value::String("UTF8".into())))
        );
    }

    #[test]
    fn session_functions_reflect_session_context() {
        let session = SessionEvalContext::default()
            .with_current_user("u2")
            .with_session_user("login_user")
            .with_current_database("d2")
            .with_client_encoding("LATIN1");

        for name in ["current_user", "current_role", "user"] {
            assert_eq!(
                try_eval_with_session(name, &[], &session),
                Some(Ok(Value::String("u2".into())))
            );
        }
        assert_eq!(
            try_eval_with_session("session_user", &[], &session),
            Some(Ok(Value::String("login_user".into())))
        );
        for name in ["current_catalog", "current_database"] {
            assert_eq!(
                try_eval_with_session(name, &[], &session),
                Some(Ok(Value::String("d2".into())))
            );
        }
        assert_eq!(
            try_eval_with_session("pg_client_encoding", &[], &session),
            Some(Ok(Value::String("LATIN1".into())))
        );
    }

    #[test]
    fn pg_encoding_to_char_maps_ids() {
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Integer(0)]),
            Some(Ok(Value::String("SQL_ASCII".into())))
        );
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Integer(6)]),
            Some(Ok(Value::String("UTF8".into())))
        );
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Integer(8)]),
            Some(Ok(Value::String("LATIN1".into())))
        );
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Integer(41)]),
            Some(Ok(Value::String("SHIFT_JIS_2004".into())))
        );
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Integer(-1)]),
            Some(Ok(Value::String(String::new())))
        );
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Integer(999)]),
            Some(Ok(Value::String(String::new())))
        );
        assert_eq!(
            try_eval("pg_encoding_to_char", &[Value::Null]),
            Some(Ok(Value::Null))
        );
        assert!(matches!(
            try_eval("pg_encoding_to_char", &[Value::String("utf8".into())]),
            Some(Err(EvalError::ArgumentType {
                function: "pg_encoding_to_char",
                position: 1,
                ..
            }))
        ));
    }

    #[test]
    fn jwt_claim_resolves_flat_nested_and_missing_paths() {
        let mut claims = HashMap::new();
        claims.insert("org_id".into(), serde_json::json!("org_42"));
        claims.insert(
            "custom".into(),
            serde_json::json!({ "region": "ap-southeast-1", "tier": 3 }),
        );
        claims.insert("a.b".into(), serde_json::json!("exact"));
        claims.insert("a".into(), serde_json::json!({ "b": "nested" }));

        let session = SessionEvalContext::default().with_jwt_claims(Some(Arc::new(claims)));

        assert_eq!(
            try_eval_with_session("jwt_claim", &[Value::String("org_id".into())], &session),
            Some(Ok(Value::String("org_42".into())))
        );
        assert_eq!(
            try_eval_with_session(
                "jwt_claim",
                &[Value::String("custom.region".into())],
                &session
            ),
            Some(Ok(Value::String("ap-southeast-1".into())))
        );
        assert_eq!(
            try_eval_with_session(
                "jwt_claim",
                &[Value::String("custom.tier".into())],
                &session
            ),
            Some(Ok(Value::Integer(3)))
        );
        // Exact dotted key takes precedence over nested traversal.
        assert_eq!(
            try_eval_with_session("jwt_claim", &[Value::String("a.b".into())], &session),
            Some(Ok(Value::String("exact".into())))
        );
        assert_eq!(
            try_eval_with_session("jwt_claim", &[Value::String("missing".into())], &session),
            Some(Ok(Value::Null))
        );
        assert_eq!(
            try_eval_with_session("jwt_claim", &[Value::String("".into())], &session),
            Some(Ok(Value::Null))
        );
        assert_eq!(
            try_eval_with_session("jwt_claim", &[Value::Null], &session),
            Some(Ok(Value::Null))
        );
        assert_eq!(
            try_eval_with_session("jwt_claim", &[], &session),
            Some(Ok(Value::Null))
        );
        // Without JWT claims, always NULL.
        assert_eq!(
            try_eval("jwt_claim", &[Value::String("org_id".into())]),
            Some(Ok(Value::Null))
        );
    }
}
