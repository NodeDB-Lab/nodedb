// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral OIDC provider DDL — CREATE / ALTER / DROP / SHOW.
//!
//! The superuser gate + its denial audit, empty-field validation, duplicate
//! name / issuer pre-checks, `StoredClaimMappingRule` build, catalog proposes,
//! local single-node fallbacks, and `audit_record` run here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].
//!
//! OIDC providers are system-scoped (superuser-only) and backed by the
//! `_system.oidc_providers` catalog table.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use serde_json::{Map, Value as JsonValue};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::resolve_oidc_provider;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredOidcProvider;
use crate::control::security::catalog::oidc_providers::StoredClaimMappingRule;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;
use nodedb_sql::ddl_ast::statement::OidcClaimMappingClause;

use super::super::result::{DdlError, DdlResult};
use super::create_propose::{Created, propose_if_free};

/// Build a single-tag status result.
fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Superuser gate: on denial it emits `AuditEvent::PermissionDenied`
/// (database-less scope, a `None` `db_id`) and returns SQLSTATE 42501.
fn require_superuser(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    action: &str,
) -> Result<(), DdlError> {
    if identity.is_superuser {
        Ok(())
    } else {
        state.audit_record_with_db(
            AuditEvent::PermissionDenied,
            Some(identity.tenant_id),
            None,
            &identity.username,
            action,
        );
        Err(DdlError::new(
            "42501",
            format!("permission denied: {action} requires superuser"),
        ))
    }
}

/// Whether two providers will make the issuer route ambiguous.
fn has_ambiguous_issuer_route(existing_audience: Option<&str>, audience: Option<&str>) -> bool {
    let existing_audience = existing_audience.filter(|value| !value.is_empty());
    let audience = audience.filter(|value| !value.is_empty());
    match (existing_audience, audience) {
        (Some(existing), Some(candidate)) => existing == candidate,
        _ => true,
    }
}

/// Refuse a claim mapping that names a database that does not exist
/// (SQLSTATE 3D000): a login mapped to it opens no session. A database
/// dropped after this check refuses the login instead.
fn validate_claim_mapping_databases(
    state: &SharedState,
    claim_mappings: &[OidcClaimMappingClause],
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();
    let named = claim_mappings.iter().flat_map(|mapping| {
        mapping
            .default_database
            .iter()
            .chain(mapping.add_databases.iter())
            .copied()
    });
    for db_id in named {
        let exists = catalog
            .get_database(crate::types::DatabaseId::new(db_id))
            .map_err(|e| DdlError::from_error_in_context("database catalog read", &e))?
            .is_some();
        if !exists {
            return Err(DdlError::new(
                "3D000",
                format!("OIDC claim mapping names database {db_id}, which does not exist"),
            ));
        }
    }
    Ok(())
}

/// Refuse a claim mapping that grants superuser, or a role that is neither
/// built in nor defined in the provider's tenant: a login mapped to it will
/// hold nothing. A role dropped after this check refuses the login instead.
fn validate_claim_mapping_roles(
    state: &SharedState,
    claim_mappings: &[OidcClaimMappingClause],
    tenant_id: u64,
) -> Result<(), DdlError> {
    if claim_mappings
        .iter()
        .flat_map(|mapping| mapping.add_roles.iter())
        .any(|role| role == "superuser")
    {
        return Err(DdlError::new(
            "22023",
            "OIDC claim mappings cannot grant the database-owned superuser role",
        ));
    }
    let roles: Vec<crate::control::security::identity::Role> = claim_mappings
        .iter()
        .flat_map(|mapping| mapping.add_roles.iter())
        .map(String::as_str)
        .map(crate::control::security::role_assignment::parse_role_name)
        .collect();
    super::role_checks::check_user_roles(state, &roles, crate::types::TenantId::new(tenant_id))?;
    Ok(())
}

/// Borrowed fields for a `CREATE OIDC PROVIDER` operation.
pub struct CreateOidcProviderParams<'a> {
    pub name: &'a str,
    pub issuer: &'a str,
    pub jwks_uri: &'a str,
    pub tenant_id: u64,
    pub audience: Option<&'a str>,
    pub claim_mappings: &'a [OidcClaimMappingClause],
}

/// The refusal for a provider that a provider of the same name, a provider
/// on the same issuer route, or a static JWT provider already holds, or
/// `None` when the provider is free to create.
///
/// A route is `(issuer, audience)`. An absent or empty audience makes an
/// issuer route ambiguous, while distinct non-empty audiences can share it.
fn oidc_conflict(
    state: &SharedState,
    name: &str,
    issuer: &str,
    audience: Option<&str>,
) -> Result<Option<DdlError>, DdlError> {
    let catalog = state.credentials.catalog();
    match catalog.get_oidc_provider(name) {
        Ok(Some(_)) => {
            return Ok(Some(DdlError::new(
                "42710",
                format!("OIDC provider '{name}' already exists"),
            )));
        }
        Ok(None) => {}
        Err(e) => return Err(DdlError::from_error_in_context("catalog read", &e)),
    }

    match catalog.list_oidc_providers() {
        Ok(providers) => {
            if providers.iter().any(|p| {
                p.issuer == issuer && has_ambiguous_issuer_route(p.audience.as_deref(), audience)
            }) {
                return Ok(Some(DdlError::new(
                    "42710",
                    format!(
                        "OIDC provider issuer/audience route for issuer '{issuer}' is ambiguous or already exists"
                    ),
                )));
            }
        }
        Err(e) => return Err(DdlError::from_error_in_context("catalog list", &e)),
    }

    if let Some(jwks) = state.jwks_registry.as_ref()
        && jwks.static_providers().iter().any(|p| {
            p.issuer == issuer
                && has_ambiguous_issuer_route(
                    (!p.audience.is_empty()).then_some(p.audience.as_str()),
                    audience,
                )
        })
    {
        return Ok(Some(DdlError::new(
            "42710",
            format!(
                "OIDC provider issuer/audience route for issuer '{issuer}' conflicts with a configured static JWT provider"
            ),
        )));
    }
    Ok(None)
}

/// Handle `CREATE OIDC PROVIDER <name> ISSUER '<iss>' JWKS_URI '<uri>' ...`.
pub async fn create_oidc_provider(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    params: CreateOidcProviderParams<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateOidcProviderParams {
        name,
        issuer,
        jwks_uri,
        tenant_id,
        audience,
        claim_mappings,
    } = params;
    require_superuser(state, identity, "create OIDC providers")?;

    if issuer.is_empty() {
        return Err(DdlError::new("22023", "ISSUER must not be empty"));
    }
    if jwks_uri.is_empty() {
        return Err(DdlError::new("22023", "JWKS_URI must not be empty"));
    }
    // Every key fetch goes through the `[egress]` policy, so a URI it refuses
    // could never verify a token.
    state
        .remote_sources
        .egress()
        .check_url(jwks_uri)
        .map_err(|e| DdlError::new("42501", format!("JWKS_URI fails the [egress] policy: {e}")))?;

    let catalog = state.credentials.catalog();

    let tenant_exists = catalog
        .load_all_tenants()
        .map_err(|e| DdlError::from_error_in_context("tenant lookup", &e))?
        .iter()
        .any(|tenant| tenant.tenant_id == tenant_id);
    if !tenant_exists {
        return Err(DdlError::new(
            "42704",
            format!("tenant '{tenant_id}' does not exist"),
        ));
    }
    validate_claim_mapping_roles(state, claim_mappings, tenant_id)?;
    validate_claim_mapping_databases(state, claim_mappings)?;

    if let Some(conflict) = oidc_conflict(state, name, issuer, audience)? {
        return Err(conflict);
    }

    let stored_mappings: Vec<StoredClaimMappingRule> = claim_mappings
        .iter()
        .map(|cm| StoredClaimMappingRule {
            claim_name: cm.claim_name.clone(),
            claim_value: cm.claim_value.clone(),
            default_database: cm.default_database,
            add_databases: cm.add_databases.clone(),
            add_roles: cm.add_roles.clone(),
        })
        .collect();

    let provider = StoredOidcProvider {
        provider_name: name.to_string(),
        issuer: issuer.to_string(),
        jwks_uri: jwks_uri.to_string(),
        audience: audience.map(str::to_string),
        tenant_id,
        claim_mapping: stored_mappings,
        revocation_url: None,
        revocation_poll_secs: 0,
        revocation_fail_closed: false,
        created_at_lsn: 0,
    };

    // The conflict checks run again under the DDL preparation lock, so two
    // concurrent creates cannot both commit a provider of one name or one
    // issuer route.
    let entry = CatalogEntry::PutOidcProvider(Box::new(provider));
    let guard = CreateGuard::new("OIDC provider", name, {
        let (name, issuer, audience) = (
            name.to_string(),
            issuer.to_string(),
            audience.map(str::to_string),
        );
        move |state| Ok(oidc_conflict(state, &name, &issuer, audience.as_deref())?.is_some())
    });
    let created = propose_if_free(state, entry, guard).await?;
    if created == Created::Taken {
        return Err(
            oidc_conflict(state, name, issuer, audience)?.unwrap_or_else(|| {
                DdlError::new("42710", format!("OIDC provider '{name}' already exists"))
            }),
        );
    }

    state.audit_record(
        AuditEvent::OidcProviderChanged,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE OIDC PROVIDER {name} issuer={issuer}"),
    );

    Ok(status("CREATE OIDC PROVIDER"))
}

/// Handle `ALTER OIDC PROVIDER <name> SET CLAIM MAPPING WHEN ...`.
///
/// Replaces the entire claim-mapping list for the named provider.
pub async fn alter_oidc_provider_claim_mapping(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    claim_mappings: &[OidcClaimMappingClause],
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "alter OIDC providers")?;

    let catalog = state.credentials.catalog();

    let committed = catalog
        .get_oidc_provider(name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?;
    let provider = resolve_oidc_provider(name, committed)
        .ok_or_else(|| DdlError::new("42704", format!("OIDC provider '{name}' does not exist")))?;
    validate_claim_mapping_roles(state, claim_mappings, provider.tenant_id)?;
    validate_claim_mapping_databases(state, claim_mappings)?;

    let stored_mappings: Vec<StoredClaimMappingRule> = claim_mappings
        .iter()
        .map(|cm| StoredClaimMappingRule {
            claim_name: cm.claim_name.clone(),
            claim_value: cm.claim_value.clone(),
            default_database: cm.default_database,
            add_databases: cm.add_databases.clone(),
            add_roles: cm.add_roles.clone(),
        })
        .collect();

    // The roles were checked against the tenant of the provider read above,
    // so a provider of another tenant under the same name is refused.
    let tenant_id = provider.tenant_id;
    propose_rewrite(
        state,
        |catalog| {
            let row = resolve_oidc_provider(name, catalog.get_oidc_provider(name)?);
            Ok(row.filter(|row| row.tenant_id == tenant_id))
        },
        DdlError::new("42704", format!("OIDC provider '{name}' does not exist")),
        |row| {
            row.claim_mapping = stored_mappings;
            Ok(Vec::new())
        },
        |row| CatalogEntry::PutOidcProvider(Box::new(row)),
    )
    .await?;

    state.audit_record(
        AuditEvent::OidcProviderChanged,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "ALTER OIDC PROVIDER {name} SET CLAIM MAPPING ({} rules)",
            provider.claim_mapping.len()
        ),
    );

    Ok(status("ALTER OIDC PROVIDER"))
}

/// Handle `DROP OIDC PROVIDER [IF EXISTS] <name>`.
pub async fn drop_oidc_provider(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    if_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "drop OIDC providers")?;

    let catalog = state.credentials.catalog();

    if catalog
        .get_oidc_provider(name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
        .is_none()
    {
        if if_exists {
            return Ok(status("DROP OIDC PROVIDER"));
        }
        return Err(DdlError::new(
            "42704",
            format!("OIDC provider '{name}' does not exist"),
        ));
    }

    let entry = CatalogEntry::DeleteOidcProvider {
        name: name.to_string(),
    };
    propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    state.audit_record(
        AuditEvent::OidcProviderChanged,
        Some(identity.tenant_id),
        &identity.username,
        &format!("DROP OIDC PROVIDER {name}"),
    );

    Ok(status("DROP OIDC PROVIDER"))
}

/// Columns of `show_oidc_providers`.
pub(crate) const SHOW_OIDC_PROVIDERS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("issuer", DdlColType::Text),
    ColumnSpec::new("jwks_uri", DdlColType::Text),
    ColumnSpec::new("tenant_id", DdlColType::Text),
    ColumnSpec::new("audience", DdlColType::Text),
    ColumnSpec::new("claim_mapping_rules", DdlColType::Text),
];

/// Handle `SHOW OIDC PROVIDERS`.
pub fn show_oidc_providers(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "show OIDC providers")?;

    let catalog = state.credentials.catalog();

    let providers = catalog
        .list_oidc_providers()
        .map_err(|e| DdlError::from_error_in_context("catalog list", &e))?;

    let columns = ColumnSpec::names(SHOW_OIDC_PROVIDERS_COLUMNS);

    let mut rows = Vec::with_capacity(providers.len());
    for p in &providers {
        let mut row = Map::new();
        row.insert(
            "name".to_string(),
            JsonValue::String(p.provider_name.clone()),
        );
        row.insert("issuer".to_string(), JsonValue::String(p.issuer.clone()));
        row.insert(
            "jwks_uri".to_string(),
            JsonValue::String(p.jwks_uri.clone()),
        );
        row.insert(
            "tenant_id".to_string(),
            JsonValue::String(p.tenant_id.to_string()),
        );
        let aud = p.audience.as_deref().unwrap_or("");
        row.insert("audience".to_string(), JsonValue::String(aud.to_string()));
        let rule_count = p.claim_mapping.len().to_string();
        row.insert(
            "claim_mapping_rules".to_string(),
            JsonValue::String(rule_count),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}
