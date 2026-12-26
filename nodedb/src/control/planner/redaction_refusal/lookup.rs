// SPDX-License-Identifier: BUSL-1.1

//! Identity-scoped rule lookups shared by the aggregate and graph refusals.

use crate::control::security::redaction::RedactionStore;
use crate::types::TenantId;

/// The error every redaction refusal raises: `42501`, with `detail` naming
/// the redacted column or collection and the clause that reads it. A
/// computed entry's internal row key in `detail` shows as its alias.
pub(super) fn redaction_refusal(tenant_id: u64, detail: String) -> crate::Error {
    crate::Error::RejectedAuthz {
        tenant_id: TenantId::new(tenant_id),
        resource: crate::control::planner::computed_row_key::decode_text(&detail),
    }
}

/// Every column name `field` can stand for: each prefix of the path, each of
/// them without its array index, the same after a table qualifier, and the
/// last segment.
pub(super) fn column_candidates(field: &str) -> Vec<&str> {
    let field = field.strip_prefix("$.").unwrap_or(field);
    let mut out = Vec::new();
    push_prefixes(field, &mut out);
    if let Some((_, rest)) = field.split_once('.') {
        push_prefixes(rest, &mut out);
    }
    if let Some((_, column)) = field.rsplit_once('.') {
        out.push(column);
    }
    out
}

fn push_prefixes<'a>(path: &'a str, out: &mut Vec<&'a str>) {
    let ends = path.match_indices('.').map(|(at, _)| at);
    for end in ends.chain([path.len()]) {
        let prefix = &path[..end];
        if prefix.is_empty() {
            continue;
        }
        out.push(prefix);
        if let Some((base, _)) = prefix.split_once('[')
            && !base.is_empty()
        {
            out.push(base);
        }
    }
}

/// The inputs every refusal check keys on: the policy registry plus the
/// requester's tenant and roles.
///
/// Roles are the only identity input a redaction policy is keyed on, exactly
/// as on the masking path (`RedactionStore::apply_flat_row`) — so a plan is
/// refused for precisely the identities whose result rows would have been
/// rewritten, and no others.
pub(super) struct RefusalCtx<'a> {
    pub(super) store: &'a RedactionStore,
    pub(super) tenant_id: u64,
    pub(super) roles: &'a [String],
    /// The database bare op-carried collection names (a parsed
    /// `MatchQuery.collection`) are qualified against before a rule lookup —
    /// unqualified, the lookup silently misses outside the default database.
    pub(super) database_id: nodedb_types::DatabaseId,
}

impl RefusalCtx<'_> {
    /// [`redaction_refusal`] for this requester's tenant.
    pub(super) fn refusal(&self, detail: String) -> crate::Error {
        redaction_refusal(self.tenant_id, detail)
    }

    /// True when one of the requester's roles has a redaction rule covering
    /// `collection`.`field`, its leading path segment, any dot-prefix (for
    /// nested paths such as `profile.ssn` under a rule on `profile`), or its
    /// unqualified column suffix when `field` carries a table qualifier
    /// (`alias.col` or `alias.profile.ssn`).
    pub(super) fn field_is_redacted(&self, collection: &str, field: &str) -> bool {
        column_candidates(field).into_iter().any(|column| {
            self.store
                .has_rule_for_field(self.tenant_id, collection, self.roles, column)
        })
    }

    /// The collection of `sources` whose redacted column `field` names, if
    /// any.
    ///
    /// A field qualified with a source's qualifier (`o.ssn`) is checked
    /// against the sources that carry that qualifier. Any other field,
    /// unqualified or with a qualifier no source carries (a derived table's
    /// alias, a nested field path), is checked against every source, so an
    /// ambiguous name cannot slip past. [`Self::field_is_redacted`] matches
    /// the field as written and by its column part.
    pub(super) fn redacted_source<'s>(
        &self,
        sources: &'s [(String, String)],
        field: &str,
    ) -> Option<&'s str> {
        let qualifier = field.split_once('.').map(|(qualifier, _)| qualifier);
        let names_a_source = qualifier.is_some_and(|qualifier| {
            sources
                .iter()
                .any(|(source_qualifier, _)| source_qualifier == qualifier)
        });
        sources
            .iter()
            .filter(|(source_qualifier, _)| {
                !names_a_source || qualifier == Some(source_qualifier.as_str())
            })
            .find(|(_, collection)| {
                !collection.is_empty() && self.field_is_redacted(collection, field)
            })
            .map(|(_, collection)| collection.as_str())
    }

    /// True when one of the requester's roles has any redaction rule on
    /// `collection`.
    pub(super) fn collection_is_redacted(&self, collection: &str) -> bool {
        self.store
            .has_any_rule_for_collection(self.tenant_id, collection, self.roles)
    }

    /// True when one of the requester's roles has any redaction rule at all in
    /// this tenant.
    ///
    /// Used only where the plan does not name the collection it reads, so the
    /// narrow per-collection question cannot be asked — see
    /// `graph::refuse_unscoped_match`.
    pub(super) fn identity_has_any_rule(&self) -> bool {
        self.store
            .has_any_rule_for_roles(self.tenant_id, self.roles)
    }
}
