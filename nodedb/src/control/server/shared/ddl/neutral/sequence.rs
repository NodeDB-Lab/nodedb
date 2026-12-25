// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral sequence DDL — CREATE / ALTER / DROP / SHOW / DESCRIBE.
//!
//! The StoredSequence build, validation, sequence-registry ops, catalog
//! proposes, `schema_version.bump()`, and tenant scoping run here. The result
//! is the protocol-neutral [`DdlResult`] / [`DdlError`].

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::visible_in_block;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::sequence_types::SequenceState;
use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::catalog::sequence_types::StoredSequence;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::result::{DdlError, DdlResult};
use super::create_propose::{Created, propose_if_free};

/// A `CREATE SEQUENCE` request. Fields mirror the typed
/// `CollectionStmt::CreateSequence` AST variant.
pub struct CreateSequenceRequest<'a> {
    pub name: &'a str,
    pub if_not_exists: bool,
    pub start: Option<i64>,
    pub increment: Option<i64>,
    pub min_value: Option<i64>,
    pub max_value: Option<i64>,
    pub cycle: bool,
    pub cache: Option<i64>,
    pub format_template_raw: Option<&'a str>,
    pub reset_period_raw: Option<&'a str>,
    pub gap_free: bool,
}

/// Build a single-tag status result.
fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Handle `CREATE [IF NOT EXISTS] SEQUENCE <name> [options…]`.
///
/// The `IF NOT EXISTS` existence short-circuit runs first: an already-existing
/// sequence returns the tag before any option parsing, without an error. The `IF NOT
/// EXISTS` + non-existing case never reaches here — the neutral router returns
/// `None` for it so dispatch falls through to the planner, matching today.
pub async fn create_sequence(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    req: &CreateSequenceRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_tenant_wide(
        state,
        identity,
        database_id,
        "create sequences",
    )?;
    let tenant_id = identity.tenant_id.as_u64();
    let db = database_id.as_u64();

    // IF NOT EXISTS: swallow duplicate-creation.
    // Placed before any building so an existing sequence returns the tag
    // without option parsing.
    if req.if_not_exists && state.sequence_registry.exists(db, tenant_id, req.name) {
        return Ok(status("CREATE SEQUENCE"));
    }

    // A value holds a gap whenever its transaction rolls back or its node stops
    // with a reserved range, so no option here can keep the promise.
    if req.gap_free {
        return Err(DdlError::new(
            "0A000",
            format!(
                "sequence \"{}\": GAP_FREE is not supported, because a rollback or a node stop \
                 leaves a gap; create the sequence without GAP_FREE",
                req.name
            ),
        ));
    }

    let mut def = StoredSequence::new(
        db,
        tenant_id,
        req.name.to_string(),
        identity.username.clone(),
    );

    if let Some(s) = req.start {
        def.start_value = s;
    }
    if let Some(inc) = req.increment {
        def.increment = inc;
    }
    if let Some(min) = req.min_value {
        def.min_value = min;
    }
    if let Some(max) = req.max_value {
        def.max_value = max;
    }
    def.cycle = req.cycle;
    if let Some(c) = req.cache {
        def.cache_size = c;
    }
    if let Some(fmt) = req.format_template_raw {
        let tokens = crate::control::sequence::format::parse_format_template(fmt)
            .map_err(|e| DdlError::new("42601", format!("invalid FORMAT: {e}")))?;
        def.format_template = Some(tokens);
    }
    if let Some(reset) = req.reset_period_raw {
        def.reset_scope = crate::control::sequence::format::ResetScope::parse(reset)
            .map_err(|e| DdlError::new("42601", e.to_string()))?;
    }
    def.gap_free = req.gap_free;

    // Apply defaults for descending sequences.
    if def.increment < 0 && def.min_value == 1 && def.max_value == i64::MAX {
        def.max_value = -1;
        def.min_value = i64::MIN;
        if def.start_value == 1 {
            def.start_value = -1;
        }
    }

    def.created_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    def.validate()
        .map_err(|e| DdlError::new("42P17", e.to_string()))?;

    let already_exists =
        |name: &str| DdlError::new("42P07", format!("sequence \"{name}\" already exists"));
    if state.sequence_registry.exists(db, tenant_id, &def.name) {
        return Err(already_exists(&def.name));
    }

    let name = def.name.clone();
    let entry = crate::control::catalog_entry::CatalogEntry::PutSequence(Box::new(def));
    let guard = CreateGuard::new("sequence", name.clone(), {
        let name = name.clone();
        move |state| Ok(state.sequence_registry.exists(db, tenant_id, &name))
    });
    let created = propose_if_free(state, entry, guard).await?;
    if created == Created::Taken {
        return if req.if_not_exists {
            Ok(status("CREATE SEQUENCE"))
        } else {
            Err(already_exists(&name))
        };
    }

    state.schema_version.bump();

    Ok(status("CREATE SEQUENCE"))
}

/// Handle `ALTER SEQUENCE <name> RESTART [WITH <value>] | FORMAT '<template>'`.
pub async fn alter_sequence(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    action: &str,
    with_value: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_tenant_wide(
        state,
        identity,
        database_id,
        "alter sequences",
    )?;
    let tenant_id = identity.tenant_id.as_u64();
    let db = database_id.as_u64();

    if !state.sequence_registry.exists(db, tenant_id, name) {
        return Err(DdlError::new(
            "42P01",
            format!("sequence \"{name}\" does not exist"),
        ));
    }

    match action.to_uppercase().as_str() {
        "RESTART" => alter_restart(state, db, tenant_id, name, with_value).await,
        "FORMAT" => alter_format(state, db, tenant_id, name, with_value).await,
        _ => Err(DdlError::new(
            "42601",
            "ALTER SEQUENCE supports: RESTART [WITH value], FORMAT 'template'",
        )),
    }
}

/// `ALTER SEQUENCE <name> RESTART [WITH <value>]`
async fn alter_restart(
    state: &SharedState,
    database_id: u64,
    tenant_id: u64,
    name: &str,
    with_value: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    let requested = with_value.and_then(|s| s.parse::<i64>().ok());

    // RESTART touches the sequence *state* (current counter), not the
    // definition. Propose a `PutSequenceState` entry so every node's in-memory
    // registry converges on the new counter value.
    propose_rewrite(
        state,
        |catalog| {
            let def = visible_sequence(catalog, database_id, tenant_id, name)?;
            Ok(def.map(|def| SequenceState {
                database_id,
                tenant_id,
                name: name.to_string(),
                current_value: requested.unwrap_or(def.start_value),
                is_called: false,
                epoch: def.epoch,
                period_key: String::new(),
                reservation: None,
            }))
        },
        DdlError::new("42P01", format!("sequence \"{name}\" does not exist")),
        |_| Ok(Vec::new()),
        |state| CatalogEntry::PutSequenceState(Box::new(state)),
    )
    .await?;

    Ok(status("ALTER SEQUENCE"))
}

/// The sequence definition `name`, as the open transaction sees it.
fn visible_sequence(
    catalog: &SystemCatalog,
    database_id: u64,
    tenant_id: u64,
    name: &str,
) -> crate::Result<Option<StoredSequence>> {
    let committed = catalog.get_sequence(database_id, tenant_id, name)?;
    Ok(visible_in_block(committed, |entry| match entry {
        CatalogEntry::PutSequence(def)
            if def.database_id == database_id && def.tenant_id == tenant_id && def.name == name =>
        {
            Some(Some((**def).clone()))
        }
        CatalogEntry::DeleteSequence {
            database_id: database,
            tenant_id: tenant,
            name: dropped,
            ..
        } if *database == database_id && *tenant == tenant_id && dropped == name => Some(None),
        _ => None,
    }))
}

/// `ALTER SEQUENCE <name> FORMAT '<template>'`
async fn alter_format(
    state: &SharedState,
    database_id: u64,
    tenant_id: u64,
    name: &str,
    with_value: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    let Some(raw) = with_value else {
        return Ok(status("ALTER SEQUENCE"));
    };
    let raw = raw.trim_matches('\'').trim_matches('"');
    let tokens = crate::control::sequence::format::parse_format_template(raw)
        .map_err(|e| DdlError::new("42601", format!("invalid FORMAT: {e}")))?;

    // FORMAT alters the stored *definition*, not the counter — ship the whole
    // updated `StoredSequence` through `PutSequence` and let every node's
    // applier replace it in redb + registry.
    propose_rewrite(
        state,
        |catalog| visible_sequence(catalog, database_id, tenant_id, name),
        DdlError::new("42P01", format!("sequence \"{name}\" does not exist")),
        |def| {
            def.format_template = Some(tokens);
            Ok(Vec::new())
        },
        |def| CatalogEntry::PutSequence(Box::new(def)),
    )
    .await?;
    Ok(status("ALTER SEQUENCE"))
}

/// Handle `DROP [IF EXISTS] SEQUENCE <name>`.
///
/// Takes the typed `(name, if_exists)` from the `DropSequence` AST variant.
/// A non-existing sequence with `if_exists` returns the tag; without it,
/// errors 42P01.
pub async fn drop_sequence(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    if_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_tenant_wide(
        state,
        identity,
        database_id,
        "drop sequences",
    )?;
    let tenant_id = identity.tenant_id.as_u64();
    let db = database_id.as_u64();

    if !state.sequence_registry.exists(db, tenant_id, name) {
        if if_exists {
            return Ok(status("DROP SEQUENCE"));
        }
        return Err(DdlError::new(
            "42P01",
            format!("sequence \"{name}\" does not exist"),
        ));
    }

    // Propose the delete through the metadata raft group. Every node's applier
    // removes the record from local redb and from its in-memory registry.
    let entry = crate::control::catalog_entry::CatalogEntry::DeleteSequence {
        database_id: db,
        tenant_id,
        name: name.to_string(),
        // Frozen by the proposer's stamp.
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    };
    crate::control::metadata_proposer::propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    state.schema_version.bump();

    Ok(status("DROP SEQUENCE"))
}

/// Columns of `show_sequences`.
pub(crate) const SHOW_SEQUENCES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("current_value", DdlColType::Text),
    ColumnSpec::new("called", DdlColType::Text),
];

/// Handle `SHOW SEQUENCES`.
///
/// Lists only the sequences of the session's current database. A sequence name
/// is unique per database, so two databases can each hold their own.
pub fn show_sequences(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let sequences = state
        .sequence_registry
        .list(database_id.as_u64(), tenant_id);

    let columns = ColumnSpec::names(SHOW_SEQUENCES_COLUMNS);

    let mut rows = Vec::with_capacity(sequences.len());
    for (name, current_value, is_called) in &sequences {
        let mut row = Map::new();
        row.insert("name".to_string(), JsonValue::String(name.clone()));
        row.insert(
            "current_value".to_string(),
            JsonValue::String(current_value.to_string()),
        );
        row.insert(
            "called".to_string(),
            JsonValue::String(is_called.to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Columns of `describe_sequence`.
pub(crate) const DESCRIBE_SEQUENCE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("property", DdlColType::Text),
    ColumnSpec::new("value", DdlColType::Text),
];

/// Handle `DESCRIBE SEQUENCE <name>`, resolved in the current database.
pub fn describe_sequence(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    // `DESCRIBE SEQUENCE` carries the raw token, unlike the other sequence
    // statements whose names the DDL parser already decoded.
    let name = parse_ident_token(name)?;

    let def = state
        .sequence_registry
        .get_def(database_id.as_u64(), tenant_id, &name)
        .ok_or(DdlError::new(
            "42P01",
            format!("sequence \"{name}\" does not exist"),
        ))?;

    let format_str = def
        .format_template
        .as_ref()
        .map(|_| "(defined)")
        .unwrap_or("(none)");

    let reset_str = match def.reset_scope {
        crate::control::sequence::ResetScope::Never => "NEVER",
        crate::control::sequence::ResetScope::Yearly => "YEARLY",
        crate::control::sequence::ResetScope::Monthly => "MONTHLY",
        crate::control::sequence::ResetScope::Quarterly => "QUARTERLY",
        crate::control::sequence::ResetScope::Daily => "DAILY",
    };

    let props = [
        ("name", def.name.clone()),
        ("start_value", def.start_value.to_string()),
        ("increment", def.increment.to_string()),
        ("min_value", def.min_value.to_string()),
        ("max_value", def.max_value.to_string()),
        ("cycle", def.cycle.to_string()),
        ("cache_size", def.cache_size.to_string()),
        ("format", format_str.to_string()),
        ("reset_scope", reset_str.to_string()),
        ("gap_free", def.gap_free.to_string()),
    ];

    let columns = ColumnSpec::names(DESCRIBE_SEQUENCE_COLUMNS);

    let mut rows = Vec::with_capacity(props.len());
    for (k, v) in &props {
        let mut row = Map::new();
        row.insert("property".to_string(), JsonValue::String(k.to_string()));
        row.insert("value".to_string(), JsonValue::String(v.clone()));
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}
