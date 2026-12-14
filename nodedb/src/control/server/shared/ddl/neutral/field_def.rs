// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DEFINE FIELD / DEFINE EVENT handlers.
//!
//! - `DEFINE FIELD <name> ON <collection> [TYPE <type>] [DEFAULT <expr>]
//!   [VALUE <expr>] [ASSERT <expr>] [READONLY]` — stores a field definition in
//!   the catalog. Applied during writes (DEFAULT, ASSERT, TYPE validation) and
//!   reads (VALUE computed fields).
//! - `DEFINE EVENT <name> ON <collection> WHEN <condition> THEN <action>` —
//!   stores an event definition in the catalog.
//! - `REMOVE EVENT <name> ON <collection>` — removes an event definition from
//!   the catalog.
//!
//! Handlers build [`DdlResult`] directly and carry no pgwire wire types.

use nodedb_types::DatabaseId;

use crate::control::security::audit::{
    ArcAuditEmitter, AuditEmitContext, AuditEmitter, AuditEvent,
};
use crate::control::security::catalog::types::FieldDefinition;
use crate::control::security::identity::{AuthenticatedIdentity, Permission, Role};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::sql_parse::{extract_clause, parse_ident_token};
use crate::control::state::SharedState;

use super::super::result::{DdlError, DdlResult};

/// Keywords that delimit DEFINE FIELD clauses.
const FIELD_KEYWORDS: &[&str] = &["TYPE", "DEFAULT", "VALUE", "ASSERT", "READONLY"];

/// Build a [`DdlError`] from a SQLSTATE + message.
fn err(sqlstate: &str, message: &str) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Parse and store a DEFINE FIELD statement.
pub async fn define_field(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    // Parse: DEFINE FIELD <name> ON <collection> ...
    let parts: Vec<&str> = sql.split_whitespace().collect();
    if parts.len() < 5 || !parts[3].eq_ignore_ascii_case("ON") {
        return Err(err(
            "42601",
            "syntax: DEFINE FIELD <name> ON <collection> [TYPE <type>] [DEFAULT <expr>] [VALUE <expr>] [ASSERT <expr>] [READONLY]",
        ));
    }

    let field_name = parse_ident_token(parts[2])?;
    let collection = parse_ident_token(parts[4])?;
    let tenant_id = identity.tenant_id;

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &collection,
        Permission::Alter,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| err("42501", &format!("permission denied: {}", error.resource())))?;

    // Parse optional clauses from the remaining SQL.
    let remainder = after_token(sql, parts[4]);
    // ASCII case folding keeps every byte offset of `remainder`.
    let upper_rem = remainder.to_ascii_uppercase();

    let field_type = extract_clause(&upper_rem, remainder, "TYPE", FIELD_KEYWORDS);
    let default_expr = extract_clause(&upper_rem, remainder, "DEFAULT", FIELD_KEYWORDS);
    let value_expr = extract_clause(&upper_rem, remainder, "VALUE", FIELD_KEYWORDS);
    let assert_expr = extract_clause(&upper_rem, remainder, "ASSERT", FIELD_KEYWORDS);
    let readonly = upper_rem.contains("READONLY");

    let def = FieldDefinition {
        name: field_name.clone(),
        field_type: field_type.unwrap_or_default(),
        default_expr: default_expr.unwrap_or_default(),
        value_expr: value_expr.unwrap_or_default(),
        assert_expr: assert_expr.unwrap_or_default(),
        readonly,
        sequence_name: None,
        is_generated: false,
        generated_deps: Vec::new(),
    };

    // Store in catalog.
    {
        let catalog = state.credentials.catalog();
        match catalog.get_collection(database_id, tenant_id.as_u64(), &collection) {
            Ok(Some(mut coll)) => {
                // Remove existing definition for this field if any.
                coll.field_defs.retain(|f| f.name != field_name);

                // `fields` is the canonical schema-structure source read by
                // `catalog/schema.rs`, `maintenance/analyze.rs`,
                // `collection/describe.rs`, `collection/insert.rs`,
                // `create/register.rs`, and `ilp_listener.rs`. `field_defs`
                // carries field behavior (defaults, asserts, generated). Both
                // must stay in sync.
                let resolved_type = if def.field_type.is_empty() {
                    nodedb_types::columnar::UNTYPED_DECLARED_TYPE.to_string()
                } else {
                    def.field_type.clone()
                };
                coll.field_defs.push(def);

                if let Some(entry) = coll.fields.iter_mut().find(|(n, _)| n == &field_name) {
                    entry.1 = resolved_type;
                } else {
                    coll.fields.push((field_name.clone(), resolved_type));
                }

                // Replicated path, not a bare local write: the descriptor is
                // replicated catalog state, and an in-place local mutation
                // both diverges peers and breaks the version/bytes invariant
                // the metadata applier enforces on replay after a restart.
                if let Err(e) =
                    crate::control::catalog_entry::persist_collection_replicated(state, &coll).await
                {
                    return Err(DdlError::from_error_in_context("save collection", &e));
                }
            }
            _ => {
                return Err(err(
                    "42P01",
                    &format!("collection '{collection}' does not exist"),
                ));
            }
        }
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("defined field '{field_name}' on '{collection}'"),
    );

    Ok(vec![DdlResult::Status {
        command: "DEFINE FIELD".to_string(),
        rows_affected: None,
    }])
}

/// Parse and store a DEFINE EVENT statement.
///
/// Syntax: DEFINE EVENT <name> ON <collection> WHEN <condition> THEN <action>
pub async fn define_event(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    use crate::control::security::catalog::types::EventDefinition;

    let (event_name, collection, when_condition, then_action) = parse_define_event_sql(sql)?;
    let tenant_id = identity.tenant_id;

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &collection,
        Permission::Alter,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| err("42501", &format!("permission denied: {}", error.resource())))?;

    match super::event_targets::extract_then_targets(&then_action, &collection) {
        Some(targets) => {
            for target in targets {
                if target == collection {
                    continue;
                }
                authorize_collection(
                    identity,
                    database_id,
                    &target,
                    Permission::Alter,
                    &state.permissions,
                    &state.roles,
                    &audit,
                )
                .map_err(|error| {
                    err("42501", &format!("permission denied: {}", error.resource()))
                })?;
            }
        }
        None => {
            if !identity.is_superuser && !identity.has_role(&Role::TenantAdmin) {
                let msg = "only superuser or tenant_admin can define events whose THEN targets cannot be statically resolved";
                audit.emit(
                    AuditEvent::PermissionDenied,
                    &identity.username,
                    msg,
                    AuditEmitContext::new(
                        Some(tenant_id),
                        &identity.user_id.to_string(),
                        &identity.username,
                    ),
                );
                return Err(err("42501", &format!("permission denied: {msg}")));
            }
        }
    }

    let def = EventDefinition {
        name: event_name.clone(),
        collection: collection.clone(),
        when_condition,
        then_action,
    };

    {
        let catalog = state.credentials.catalog();
        match catalog.get_collection(database_id, tenant_id.as_u64(), &collection) {
            Ok(Some(mut coll)) => {
                coll.event_defs.retain(|e| e.name != event_name);
                coll.event_defs.push(def);
                // Replicated path, not a bare local write: the descriptor is
                // replicated catalog state, and an in-place local mutation
                // both diverges peers and breaks the version/bytes invariant
                // the metadata applier enforces on replay after a restart.
                if let Err(e) =
                    crate::control::catalog_entry::persist_collection_replicated(state, &coll).await
                {
                    return Err(DdlError::from_error_in_context("save collection", &e));
                }
            }
            _ => {
                return Err(err(
                    "42P01",
                    &format!("collection '{collection}' does not exist"),
                ));
            }
        }
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("defined event '{event_name}' on '{collection}'"),
    );

    Ok(vec![DdlResult::Status {
        command: "DEFINE EVENT".to_string(),
        rows_affected: None,
    }])
}

/// Parse and apply a REMOVE EVENT statement.
///
/// Syntax: REMOVE EVENT <name> ON <collection>
///
/// The collection descriptor is replicated without the definition, the same
/// way DEFINE EVENT replicates it with one. Inside a transaction the change
/// is held for COMMIT, as DEFINE EVENT's is. An undefined name is an error
/// with SQLSTATE 42704.
pub async fn remove_event(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let parts: Vec<&str> = sql
        .trim()
        .trim_end_matches(';')
        .split_whitespace()
        .collect();
    if parts.len() != 5 || !parts[3].eq_ignore_ascii_case("ON") {
        return Err(err("42601", "syntax: REMOVE EVENT <name> ON <collection>"));
    }
    let event_name = parse_ident_token(parts[2])?;
    let collection = parse_ident_token(parts[4])?;
    let tenant_id = identity.tenant_id;

    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &collection,
        Permission::Alter,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| err("42501", &format!("permission denied: {}", error.resource())))?;

    let catalog = state.credentials.catalog();
    let mut coll = match catalog.get_collection(database_id, tenant_id.as_u64(), &collection) {
        Ok(Some(coll)) => coll,
        Ok(None) => {
            return Err(err(
                "42P01",
                &format!("collection '{collection}' does not exist"),
            ));
        }
        Err(e) => return Err(DdlError::from_error_in_context("read collection", &e)),
    };
    let before = coll.event_defs.len();
    coll.event_defs.retain(|e| e.name != event_name);
    if coll.event_defs.len() == before {
        return Err(err(
            "42704",
            &format!("event '{event_name}' on '{collection}' does not exist"),
        ));
    }
    crate::control::catalog_entry::persist_collection_replicated(state, &coll)
        .await
        .map_err(|e| DdlError::from_error_in_context("save collection", &e))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("removed event '{event_name}' from '{collection}'"),
    );

    Ok(vec![DdlResult::Status {
        command: "REMOVE EVENT".to_string(),
        rows_affected: None,
    }])
}

/// Parse `DEFINE EVENT <name> ON <collection> WHEN <condition> THEN <action>`
/// preserving case inside `<condition>` and `<action>` without splitting
/// `CASE WHEN ... THEN` inside the action body.
/// The text of `sql` after `token`, a slice of `sql` from its own split.
fn after_token<'a>(sql: &'a str, token: &str) -> &'a str {
    let end = token.as_ptr() as usize - sql.as_ptr() as usize + token.len();
    sql.get(end..).unwrap_or_default().trim_start()
}

fn parse_define_event_sql(sql: &str) -> Result<(String, String, String, String), DdlError> {
    use nodedb_sql::parser::preprocess::lex::{SqlSegment, segments};

    let syntax_err = || {
        err(
            "42601",
            "syntax: DEFINE EVENT <name> ON <collection> WHEN <condition> THEN <action>",
        )
    };

    let mut header: Vec<(&str, usize)> = Vec::with_capacity(6);
    let mut offset = 0usize;
    'header: for seg in segments(sql) {
        let seg_str = match seg {
            SqlSegment::Text(s)
            | SqlSegment::SingleQuotedString(s)
            | SqlSegment::QuotedIdent(s)
            | SqlSegment::LineComment(s)
            | SqlSegment::BlockComment(s) => s,
        };
        let seg_start = offset;
        offset += seg_str.len();
        match seg {
            SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => {}
            SqlSegment::SingleQuotedString(_) => {
                if header.len() < 6 {
                    return Err(syntax_err());
                }
            }
            SqlSegment::QuotedIdent(ident) => {
                header.push((ident, offset));
                if header.len() == 6 {
                    break 'header;
                }
            }
            SqlSegment::Text(text) => {
                let bytes = text.as_bytes();
                let mut i = 0usize;
                while i < bytes.len() {
                    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i >= bytes.len() {
                        break;
                    }
                    let start = i;
                    while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    header.push((&text[start..i], seg_start + i));
                    if header.len() == 6 {
                        break 'header;
                    }
                }
            }
        }
    }

    if header.len() < 6
        || !header[0].0.eq_ignore_ascii_case("DEFINE")
        || !header[1].0.eq_ignore_ascii_case("EVENT")
        || !header[3].0.eq_ignore_ascii_case("ON")
        || !header[5].0.eq_ignore_ascii_case("WHEN")
    {
        return Err(syntax_err());
    }

    let event_name = parse_ident_token(header[2].0)?;
    let collection = parse_ident_token(header[4].0)?;
    let after_when = &sql[header[5].1..];

    let mut then_span: Option<(usize, usize)> = None;
    let mut depth = 0usize;
    let mut rel_offset = 0usize;
    'then_scan: for seg in segments(after_when) {
        let seg_str = match seg {
            SqlSegment::Text(s)
            | SqlSegment::SingleQuotedString(s)
            | SqlSegment::QuotedIdent(s)
            | SqlSegment::LineComment(s)
            | SqlSegment::BlockComment(s) => s,
        };
        let seg_start = rel_offset;
        rel_offset += seg_str.len();
        if let SqlSegment::Text(text) = seg {
            let bytes = text.as_bytes();
            let mut i = 0usize;
            while i < bytes.len() {
                let b = bytes[i];
                if b == b'(' {
                    depth += 1;
                    i += 1;
                    continue;
                }
                if b == b')' {
                    depth = depth.saturating_sub(1);
                    i += 1;
                    continue;
                }
                if b.is_ascii_alphanumeric() || b == b'_' {
                    let start = i;
                    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_')
                    {
                        i += 1;
                    }
                    if depth == 0 && text[start..i].eq_ignore_ascii_case("THEN") {
                        then_span = Some((seg_start + start, seg_start + i));
                        break 'then_scan;
                    }
                    continue;
                }
                i += 1;
            }
        }
    }

    let Some((when_end, then_start)) = then_span else {
        return Err(err(
            "42601",
            "DEFINE EVENT requires both WHEN and THEN clauses",
        ));
    };

    let when_condition = after_when[..when_end].trim().to_string();
    let then_action = after_when[then_start..].trim().to_string();
    if when_condition.is_empty() || then_action.is_empty() {
        return Err(err(
            "42601",
            "DEFINE EVENT requires both WHEN and THEN clauses",
        ));
    }

    Ok((event_name, collection, when_condition, then_action))
}

#[cfg(test)]
mod tests {
    use super::parse_define_event_sql;

    #[test]
    fn parse_define_event_handles_extra_whitespace_and_case_when() {
        let sql = "  DEFINE   EVENT  \"MyEv\"  ON  \"SrcColl\"  WHEN  INSERT OR UPDATE  THEN  INSERT INTO dst (id, tag) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'new' ELSE 'old' END)  ";
        let (event, coll, when, then) = parse_define_event_sql(sql).expect("valid DEFINE EVENT");
        assert_eq!(event, "MyEv");
        assert_eq!(coll, "SrcColl");
        assert_eq!(when, "INSERT OR UPDATE");
        assert_eq!(
            then,
            "INSERT INTO dst (id, tag) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'new' ELSE 'old' END)"
        );
    }

    #[test]
    fn parse_define_event_rejects_missing_clauses() {
        assert!(parse_define_event_sql("DEFINE EVENT bad ON").is_err());
        assert!(parse_define_event_sql("DEFINE EVENT e ON c WHEN INSERT").is_err());
        assert!(parse_define_event_sql("DEFINE EVENT e ON c WHEN THEN SELECT 1").is_err());
        assert!(parse_define_event_sql("DEFINE EVENT e ON c WHEN INSERT THEN   ").is_err());
    }

    #[test]
    fn the_clause_text_starts_after_the_fifth_token() {
        let sql = "DEFINE   FIELD  é ON  café   TYPE int";
        let parts: Vec<&str> = sql.split_whitespace().collect();
        assert_eq!(super::after_token(sql, parts[4]), "TYPE int");
    }
}
