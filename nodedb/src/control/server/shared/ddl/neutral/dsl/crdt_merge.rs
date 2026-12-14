// SPDX-License-Identifier: BUSL-1.1

//! `CRDT MERGE INTO` DSL handler.

use crate::control::crdt_admission::{CrdtMergeAdmissionRequest, dispatch_crdt_merge_admitted};
use crate::control::crdt_post_image_policy::ExternalCrdtPostImagePolicy;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::server::shared::request_collection::request_collection;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

const MERGE_SYNTAX: &str =
    "syntax: CRDT MERGE INTO <collection> FROM '<source_id>' TO '<target_id>'";

/// `CRDT MERGE INTO <collection> FROM '<source_id>' TO '<target_id>'`
pub async fn crdt_merge(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (raw_collection, source_id, target_id) = parse_crdt_merge(sql)?;
    let ident = parse_ident_token(&raw_collection)?;
    let collection =
        request_collection(database_id, &ident).map_err(|e| DdlError::from_error(&e))?;
    if source_id.is_empty() {
        return Err(ddl_err("22023", "source document ID must not be empty"));
    }
    if target_id.is_empty() {
        return Err(ddl_err("22023", "target document ID must not be empty"));
    }

    let tenant_id = identity.tenant_id;
    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    let qualified_collection =
        crate::control::planner::sql_plan_convert::convert::db_qualified(database_id, &collection);
    let crs_set = crate::control::crs_context::crs_set_for(state);
    let policy = ExternalCrdtPostImagePolicy::from_identity(
        tenant_id,
        database_id,
        &qualified_collection,
        identity,
        "sql".into(),
        crate::control::crdt_post_image_policy::PolicyServices {
            rls: &state.rls,
            audit: &audit,
            crs_set: &crs_set,
        },
    )
    .with_type_guards_from(state, database_id);

    super::super::audit_intent::record_action_intent(
        state,
        identity,
        Some(tenant_id),
        &format!("CRDT merge: {source_id} → {target_id} in '{collection}'"),
    )?;

    dispatch_crdt_merge_admitted(
        state,
        CrdtMergeAdmissionRequest {
            tenant_id,
            database_id,
            identity,
            bare_collection: &collection,
            qualified_collection: &qualified_collection,
            source_id: &source_id,
            target_id: &target_id,
            deadline: StatementDeadline::of_statement(state),
            event_source: crate::event::EventSource::User,
            policy: &policy,
        },
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("CRDT merge: {source_id} → {target_id} in '{collection}'"),
    );

    Ok(vec![DdlResult::Status {
        command: "CRDT MERGE".to_string(),
        rows_affected: None,
    }])
}

fn parse_crdt_merge(sql: &str) -> Result<(String, String, String), DdlError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let mut cursor = MergeScanner::new(trimmed);

    cursor.expect_keyword("CRDT")?;
    cursor.expect_keyword("MERGE")?;
    cursor.expect_keyword("INTO")?;
    let collection = cursor.next_raw_ident()?;
    cursor.expect_keyword("FROM")?;
    let source_id = cursor.next_id_literal()?;
    cursor.expect_keyword("TO")?;
    let target_id = cursor.next_id_literal()?;
    cursor.expect_eof()?;

    Ok((collection, source_id, target_id))
}

struct MergeScanner<'a> {
    rest: &'a str,
}

impl<'a> MergeScanner<'a> {
    fn new(input: &'a str) -> Self {
        Self { rest: input }
    }

    fn skip_ws(&mut self) {
        self.rest = self.rest.trim_start();
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<(), DdlError> {
        self.skip_ws();
        let token = self
            .take_bare_token()
            .ok_or_else(|| ddl_err("42601", MERGE_SYNTAX))?;
        if !token.eq_ignore_ascii_case(kw) {
            return Err(ddl_err("42601", format!("expected {kw} keyword")));
        }
        Ok(())
    }

    fn take_bare_token(&mut self) -> Option<&'a str> {
        let end = self
            .rest
            .find(char::is_whitespace)
            .unwrap_or(self.rest.len());
        if end == 0 {
            return None;
        }
        let tok = &self.rest[..end];
        self.rest = &self.rest[end..];
        Some(tok)
    }

    fn next_raw_ident(&mut self) -> Result<String, DdlError> {
        self.skip_ws();
        if self.rest.starts_with('"') {
            return self.take_quoted_raw();
        }
        self.take_bare_token()
            .map(str::to_owned)
            .ok_or_else(|| ddl_err("42601", MERGE_SYNTAX))
    }

    fn take_quoted_raw(&mut self) -> Result<String, DdlError> {
        let bytes = self.rest.as_bytes();
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                let raw = self.rest[..i + 1].to_owned();
                self.rest = &self.rest[i + 1..];
                return Ok(raw);
            }
            let ch = self.rest[i..]
                .chars()
                .next()
                .ok_or_else(|| ddl_err("42601", MERGE_SYNTAX))?;
            i += ch.len_utf8();
        }
        Err(ddl_err(
            "42601",
            "unterminated quoted identifier in CRDT MERGE",
        ))
    }

    fn next_id_literal(&mut self) -> Result<String, DdlError> {
        self.skip_ws();
        if self.rest.starts_with('\'') {
            return self.take_quoted(b'\'', '\'');
        }
        if self.rest.starts_with('"') {
            return self.take_quoted(b'"', '"');
        }
        self.take_bare_token()
            .map(str::to_owned)
            .ok_or_else(|| ddl_err("42601", MERGE_SYNTAX))
    }

    fn take_quoted(&mut self, quote_byte: u8, quote_char: char) -> Result<String, DdlError> {
        let bytes = self.rest.as_bytes();
        let mut i = 1;
        let mut out = String::new();
        while i < bytes.len() {
            if bytes[i] == quote_byte {
                if bytes.get(i + 1) == Some(&quote_byte) {
                    out.push(quote_char);
                    i += 2;
                    continue;
                }
                self.rest = &self.rest[i + 1..];
                return Ok(out);
            }
            let ch = self.rest[i..]
                .chars()
                .next()
                .ok_or_else(|| ddl_err("42601", MERGE_SYNTAX))?;
            out.push(ch);
            i += ch.len_utf8();
        }
        Err(ddl_err(
            "42601",
            "unterminated quoted literal in CRDT MERGE",
        ))
    }

    fn expect_eof(&mut self) -> Result<(), DdlError> {
        self.skip_ws();
        if !self.rest.is_empty() {
            return Err(ddl_err("42601", MERGE_SYNTAX));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::parse_crdt_merge;

    #[test]
    fn parses_quoted_ids_with_spaces_and_escaped_quotes() {
        let (coll, src, dst) =
            parse_crdt_merge("CRDT MERGE INTO notes FROM 'a ''1''' TO 'b 2';").unwrap();
        assert_eq!(coll, "notes");
        assert_eq!(src, "a '1'");
        assert_eq!(dst, "b 2");
    }

    #[test]
    fn rejects_unterminated_or_trailing_tokens() {
        assert!(parse_crdt_merge("CRDT MERGE INTO notes FROM 'a TO 'b'").is_err());
        assert!(parse_crdt_merge("CRDT MERGE INTO notes FROM 'a' TO 'b' EXTRA").is_err());
    }
}
