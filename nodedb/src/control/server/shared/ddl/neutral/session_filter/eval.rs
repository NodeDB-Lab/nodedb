// SPDX-License-Identifier: BUSL-1.1

//! Catalog resolution and predicate evaluation for `SHOW SESSIONS`.

use std::collections::{HashMap, HashSet};

use nodedb_types::error::sqlstate;

use crate::control::security::catalog::SystemCatalog;
use crate::control::security::sessions::SessionInfo;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::DdlError;
use super::ast::{CmpOp, Column, Expr, RefToken, SessionQuerySpec, TypedCmp, ddl_err, sql_like};

pub(super) enum UserTarget {
    IdOrName(u64, String),
    Name(String),
}

pub(crate) struct ResolvedFilter {
    database: Option<DatabaseId>,
    tenant_id: Option<u64>,
    user: Option<UserTarget>,
    predicate: Option<Expr>,
    limit: Option<usize>,
}

pub(crate) fn resolve_filter(
    state: &SharedState,
    spec: SessionQuerySpec,
) -> Result<ResolvedFilter, DdlError> {
    let catalog = state.credentials.catalog();
    let database = match spec.database {
        Some(r) => Some(resolve_database_ref(catalog, &r)?),
        None => None,
    };
    let tenant_id = match spec.tenant {
        Some(r) => Some(resolve_tenant_ref(catalog, &r)?),
        None => None,
    };
    let user = spec.user.map(|r| {
        if !r.quoted
            && let Ok(uid) = r.text.parse::<u64>()
        {
            return UserTarget::IdOrName(uid, r.text);
        }
        UserTarget::Name(r.text)
    });
    Ok(ResolvedFilter {
        database,
        tenant_id,
        user,
        predicate: spec.predicate,
        limit: spec.limit,
    })
}

fn resolve_database_ref(catalog: &SystemCatalog, r: &RefToken) -> Result<DatabaseId, DdlError> {
    if let Some(id) = catalog
        .get_database_id_by_name(&r.text)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?
    {
        return Ok(id);
    }
    if !r.quoted
        && let Ok(raw_id) = r.text.parse::<u64>()
    {
        let db_id = DatabaseId::new(raw_id);
        if catalog
            .get_database(db_id)
            .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?
            .is_some()
        {
            return Ok(db_id);
        }
    }
    Err(ddl_err(
        sqlstate::INVALID_CATALOG_NAME,
        format!("database '{}' does not exist", r.text),
    ))
}

fn resolve_tenant_ref(catalog: &SystemCatalog, r: &RefToken) -> Result<u64, DdlError> {
    if let Some(stored) = catalog
        .find_tenant_by_name(&r.text)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
    {
        return Ok(stored.tenant_id);
    }
    if !r.quoted
        && let Ok(id) = r.text.parse::<u64>()
    {
        return Ok(id);
    }
    Err(ddl_err(
        sqlstate::UNDEFINED_OBJECT,
        format!("tenant '{}' not found", r.text),
    ))
}

pub(crate) fn apply_filter(
    state: &SharedState,
    filter: &ResolvedFilter,
    mut sessions: Vec<SessionInfo>,
) -> Result<Vec<SessionInfo>, DdlError> {
    let lookup = EvalLookup::build(state, filter.predicate.as_ref(), &sessions)?;
    sessions.retain(|s| matches_filter(s, filter, &lookup));
    if let Some(limit) = filter.limit {
        sessions.sort_by(|a, b| {
            a.connected_at
                .cmp(&b.connected_at)
                .then_with(|| a.session_id.cmp(&b.session_id))
        });
        sessions.truncate(limit);
    }
    Ok(sessions)
}

struct EvalLookup {
    db_names: HashMap<u64, String>,
    tenant_names: HashMap<u64, String>,
}

impl EvalLookup {
    fn build(
        state: &SharedState,
        predicate: Option<&Expr>,
        sessions: &[SessionInfo],
    ) -> Result<Self, DdlError> {
        let Some(expr) = predicate else {
            return Ok(Self {
                db_names: HashMap::new(),
                tenant_names: HashMap::new(),
            });
        };
        let catalog = state.credentials.catalog();
        let mut db_names = HashMap::new();
        if expr.uses_column(Column::CurrentDatabase) {
            let unique: HashSet<u64> = sessions
                .iter()
                .map(|s| s.current_database.as_u64())
                .collect();
            for raw in unique {
                let id = DatabaseId::new(raw);
                if let Some(desc) = catalog
                    .get_database(id)
                    .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?
                {
                    db_names.insert(raw, desc.name);
                } else if id == DatabaseId::DEFAULT {
                    db_names.insert(raw, "default".to_string());
                }
            }
        }
        let mut tenant_names = HashMap::new();
        if expr.uses_column(Column::TenantId) {
            for t in catalog
                .load_all_tenants()
                .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
            {
                tenant_names.insert(t.tenant_id, t.name);
            }
        }
        Ok(Self {
            db_names,
            tenant_names,
        })
    }
}

fn matches_filter(s: &SessionInfo, f: &ResolvedFilter, lookup: &EvalLookup) -> bool {
    if let Some(db) = f.database
        && s.current_database != db
    {
        return false;
    }
    if let Some(tid) = f.tenant_id
        && s.tenant_id != tid
    {
        return false;
    }
    if let Some(ref user) = f.user {
        let ok = match user {
            UserTarget::IdOrName(uid, name) => s.user_id == *uid || s.db_user == *name,
            UserTarget::Name(name) => s.db_user == *name,
        };
        if !ok {
            return false;
        }
    }
    f.predicate
        .as_ref()
        .is_none_or(|expr| eval_expr(expr, s, lookup))
}

fn eval_expr(expr: &Expr, s: &SessionInfo, lookup: &EvalLookup) -> bool {
    match expr {
        Expr::And(a, b) => eval_expr(a, s, lookup) && eval_expr(b, s, lookup),
        Expr::Or(a, b) => eval_expr(a, s, lookup) || eval_expr(b, s, lookup),
        Expr::Not(inner) => !eval_expr(inner, s, lookup),
        Expr::IsNull { col, negated } => {
            let is_null = match col {
                Column::CurrentStatement => s.current_statement_digest.is_none(),
                Column::TokenExpiresInSecs => s.token_expires_in_seconds.is_none(),
                _ => false,
            };
            if *negated { !is_null } else { is_null }
        }
        Expr::Cmp { col, cmp } => eval_cmp(*col, cmp, s, lookup),
    }
}

fn eval_cmp(col: Column, cmp: &TypedCmp, s: &SessionInfo, lookup: &EvalLookup) -> bool {
    match (col, cmp) {
        (Column::UserId, TypedCmp::Int(op, rhs)) => op.cmp_ord(&(s.user_id as i128), rhs),
        (Column::ConnectedAt, TypedCmp::Int(op, rhs)) => op.cmp_ord(&(s.connected_at as i128), rhs),
        (Column::LastActive, TypedCmp::Int(op, rhs)) => op.cmp_ord(&(s.last_active as i128), rhs),
        (Column::IdleSeconds, TypedCmp::Int(op, rhs)) => op.cmp_ord(&(s.idle_seconds as i128), rhs),
        (Column::BytesIn, TypedCmp::Int(op, rhs)) => op.cmp_ord(&(s.bytes_in as i128), rhs),
        (Column::BytesOut, TypedCmp::Int(op, rhs)) => op.cmp_ord(&(s.bytes_out as i128), rhs),
        (Column::TokenExpiresInSecs, TypedCmp::Int(op, rhs)) => s
            .token_expires_in_seconds
            .is_some_and(|v| op.cmp_ord(&(v as i128), rhs)),
        (Column::SessionId, TypedCmp::Text(op, rhs)) => op.cmp_str(&s.session_id, rhs),
        (Column::DbUser, TypedCmp::Text(op, rhs)) => op.cmp_str(&s.db_user, rhs),
        (Column::AuthMethod, TypedCmp::Text(op, rhs)) => op.cmp_str(&s.auth_method, rhs),
        (Column::ClientIp, TypedCmp::Text(op, rhs)) => op.cmp_str(&s.client_ip, rhs),
        (Column::Protocol, TypedCmp::Text(op, rhs)) => op.cmp_str(&s.protocol, rhs),
        (Column::CurrentStatement, TypedCmp::Text(op, rhs)) => s
            .current_statement_digest
            .as_deref()
            .is_some_and(|stmt| op.cmp_str(stmt, rhs)),
        (Column::CurrentDatabase, TypedCmp::IdOrNameInt(op, rhs)) => {
            op.cmp_ord(&(s.current_database.as_u64() as i128), rhs)
        }
        (Column::TenantId, TypedCmp::IdOrNameInt(op, rhs)) => {
            op.cmp_ord(&(s.tenant_id as i128), rhs)
        }
        (Column::CurrentDatabase, TypedCmp::IdOrNameText(op, rhs)) => eval_id_or_name_text(
            s.current_database.as_u64(),
            lookup
                .db_names
                .get(&s.current_database.as_u64())
                .map(String::as_str),
            *op,
            rhs,
        ),
        (Column::TenantId, TypedCmp::IdOrNameText(op, rhs)) => eval_id_or_name_text(
            s.tenant_id,
            lookup.tenant_names.get(&s.tenant_id).map(String::as_str),
            *op,
            rhs,
        ),
        _ => false,
    }
}

fn eval_id_or_name_text(id: u64, name: Option<&str>, op: CmpOp, rhs: &str) -> bool {
    let id_str = id.to_string();
    match op {
        CmpOp::Eq => id_str == rhs || name.is_some_and(|n| n == rhs),
        CmpOp::Ne => id_str != rhs && name.is_none_or(|n| n != rhs),
        CmpOp::Like => {
            sql_like(&id_str, rhs, false) || name.is_some_and(|n| sql_like(n, rhs, false))
        }
        CmpOp::NotLike => {
            !sql_like(&id_str, rhs, false) && name.is_none_or(|n| !sql_like(n, rhs, false))
        }
        CmpOp::ILike => {
            sql_like(&id_str, rhs, true) || name.is_some_and(|n| sql_like(n, rhs, true))
        }
        CmpOp::NotILike => {
            !sql_like(&id_str, rhs, true) && name.is_none_or(|n| !sql_like(n, rhs, true))
        }
        CmpOp::Gt | CmpOp::Ge | CmpOp::Lt | CmpOp::Le => {
            if let Ok(rhs_num) = rhs.trim().parse::<i128>() {
                op.cmp_ord(&(id as i128), &rhs_num)
            } else {
                op.cmp_ord(&name.unwrap_or(&id_str), &rhs)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::parse::parse_query;
    use super::*;

    fn session(id: &str, uid: u64, user: &str, db: u64, tenant: u64) -> SessionInfo {
        SessionInfo {
            session_id: id.to_string(),
            user_id: uid,
            db_user: user.to_string(),
            auth_method: "password".to_string(),
            connected_at: 100 + uid,
            last_active: 200,
            client_ip: "127.0.0.1:5000".to_string(),
            protocol: "pgwire".to_string(),
            tenant_id: tenant,
            credential_version: 1,
            current_database: DatabaseId::new(db),
            idle_seconds: 5,
            bytes_in: 120,
            bytes_out: 240,
            current_statement_digest: None,
            token_expires_in_seconds: None,
        }
    }

    #[test]
    fn evaluates_boolean_precedence_aliases_nulls_and_like() {
        let mut s1 = session("s1", 1, "alice", 1, 10);
        s1.current_statement_digest = Some("SELECT 1".into());
        let mut s2 = session("s2", 2, "bob", 2, 20);
        s2.protocol = "native".into();
        let s3 = session("s3", 3, "alice", 2, 20);

        let mut lookup = EvalLookup {
            db_names: HashMap::new(),
            tenant_names: HashMap::new(),
        };
        lookup.db_names.insert(1, "default".into());
        lookup.db_names.insert(2, "analytics".into());
        lookup.tenant_names.insert(10, "acme".into());
        lookup.tenant_names.insert(20, "beta".into());

        let spec = parse_query(
            "SHOW SESSIONS WHERE (user = 'alice' AND database = 'analytics') OR (protocol = 'native' AND current_statement IS NULL)",
        )
        .expect("where");
        let expr = spec.predicate.as_ref().expect("pred");
        assert!(!eval_expr(expr, &s1, &lookup));
        assert!(eval_expr(expr, &s2, &lookup));
        assert!(eval_expr(expr, &s3, &lookup));

        let like_spec = parse_query("SHOW SESSIONS WHERE db_user LIKE 'al%e' AND tenant = 'acme'")
            .expect("like");
        let like_expr = like_spec.predicate.as_ref().expect("like pred");
        assert!(eval_expr(like_expr, &s1, &lookup));
        assert!(!eval_expr(like_expr, &s3, &lookup));
    }
}
