// SPDX-License-Identifier: BUSL-1.1

//! The identity of one stored catalog row, and the incarnation it holds.

use nodedb_types::Hlc;

use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

/// `(descriptor_version, modification_hlc)` of one stored row. The clock is
/// the fence key: a recreate restarts the version at 1, so an older
/// incarnation can hold a higher version. Families without a descriptor
/// version carry `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Incarnation {
    pub descriptor_version: u64,
    pub hlc: Hlc,
}

impl Incarnation {
    /// Carried by a delete proposed against an absent row.
    pub const UNSTAMPED: Self = Self {
        descriptor_version: 0,
        hlc: Hlc::ZERO,
    };

    /// Of a row whose stored type holds no version and no clock. It says the
    /// row exists and nothing about which one it is. See
    /// [`RowKey::carries_clock`].
    pub const CLOCKLESS: Self = Self::UNSTAMPED;

    pub(super) fn versioned(descriptor_version: u64, hlc: Hlc) -> Self {
        Self {
            descriptor_version,
            hlc,
        }
    }

    pub(super) fn unversioned(hlc: Hlc) -> Self {
        Self {
            descriptor_version: 0,
            hlc,
        }
    }
}

/// Identity of one stored row: `(database_id, tenant_id, name)`, plus the
/// field name for vector index parameters and the stream name for consumer
/// groups. The two policy kinds are keyed by the collection name that already
/// holds the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowKey<'a> {
    Collection(u64, u64, &'a str),
    Sequence(u64, u64, &'a str),
    Trigger(u64, u64, &'a str),
    Function(u64, u64, &'a str),
    Procedure(u64, u64, &'a str),
    MaterializedView(u64, u64, &'a str),
    ContinuousAggregate(u64, u64, &'a str),
    SynonymGroup(u64, u64, &'a str),
    Topic(u64, u64, &'a str),
    VectorIndexParams(u64, u64, &'a str, &'a str),
    ChangeStream(u64, u64, &'a str),
    /// `(database_id, tenant_id, stream_name, group_name)`.
    ConsumerGroup(u64, u64, &'a str, &'a str),
    Array(u64, u64, &'a str),
    /// `(tenant_id, qualified_collection, policy_name)`.
    RlsPolicy(u64, &'a str, &'a str),
    /// `(tenant_id, qualified_collection, for_role)`.
    RedactionPolicy(u64, &'a str, &'a str),
    Schedule(u64, u64, &'a str),
    AlertRule(u64, u64, &'a str),
}

impl<'a> RowKey<'a> {
    /// The descriptor name reported in a fence anomaly.
    pub fn name(&self) -> &'a str {
        match *self {
            Self::Collection(_, _, name)
            | Self::Sequence(_, _, name)
            | Self::Trigger(_, _, name)
            | Self::Function(_, _, name)
            | Self::Procedure(_, _, name)
            | Self::MaterializedView(_, _, name)
            | Self::ContinuousAggregate(_, _, name)
            | Self::SynonymGroup(_, _, name)
            | Self::Topic(_, _, name)
            | Self::ChangeStream(_, _, name)
            | Self::ConsumerGroup(_, _, _, name)
            | Self::Array(_, _, name)
            | Self::RlsPolicy(_, _, name)
            | Self::RedactionPolicy(_, _, name)
            | Self::Schedule(_, _, name)
            | Self::AlertRule(_, _, name) => name,
            Self::VectorIndexParams(_, _, collection, _) => collection,
        }
    }

    /// Whether the row holds a clock that tells one incarnation from the next.
    /// A caller that must know the row is unchanged compares the whole stored
    /// definition when this is `false`.
    pub fn carries_clock(&self) -> bool {
        match self {
            Self::Collection(..)
            | Self::Sequence(..)
            | Self::Trigger(..)
            | Self::Function(..)
            | Self::Procedure(..)
            | Self::MaterializedView(..)
            | Self::ContinuousAggregate(..)
            | Self::SynonymGroup(..)
            | Self::Topic(..)
            | Self::VectorIndexParams(..)
            | Self::ChangeStream(..)
            | Self::ConsumerGroup(..)
            | Self::Array(..) => true,
            Self::RlsPolicy(..)
            | Self::RedactionPolicy(..)
            | Self::Schedule(..)
            | Self::AlertRule(..) => false,
        }
    }

    /// Read the committed row this key names.
    pub fn read(&self, catalog: &SystemCatalog) -> crate::Result<Option<Incarnation>> {
        Ok(match *self {
            Self::Collection(db, tenant, name) => catalog
                .get_committed_collection(DatabaseId::new(db), tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::Sequence(db, tenant, name) => catalog
                .get_sequence(db, tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::Trigger(db, tenant, name) => catalog
                .get_committed_trigger_in_database(DatabaseId::new(db), tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::Function(db, tenant, name) => catalog
                .get_committed_function_in_database(DatabaseId::new(db), tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::Procedure(db, tenant, name) => catalog
                .get_committed_procedure_in_database(DatabaseId::new(db), tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::MaterializedView(db, tenant, name) => catalog
                .get_committed_materialized_view(db, tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::ContinuousAggregate(db, tenant, name) => catalog
                .get_continuous_aggregate(db, tenant, name)?
                .map(|row| Incarnation::versioned(row.descriptor_version, row.modification_hlc)),
            Self::SynonymGroup(db, tenant, name) => catalog
                .get_synonym_group(db, tenant, name)?
                .map(|row| Incarnation::unversioned(row.modification_hlc)),
            Self::Topic(db, tenant, name) => catalog
                .get_committed_ep_topic(DatabaseId::new(db), tenant, name)?
                .map(|row| Incarnation::unversioned(row.modification_hlc)),
            Self::VectorIndexParams(db, tenant, collection, field) => catalog
                .get_committed_vector_index_params(db, tenant, collection, field)?
                .map(|row| Incarnation::unversioned(row.modification_hlc)),
            Self::ChangeStream(db, tenant, name) => catalog
                .get_change_stream(DatabaseId::new(db), tenant, name)?
                .map(|row| Incarnation::unversioned(row.modification_hlc)),
            Self::ConsumerGroup(db, tenant, stream, group) => catalog
                .get_consumer_group(DatabaseId::new(db), tenant, stream, group)?
                .map(|row| Incarnation::unversioned(row.modification_hlc)),
            Self::Array(db, tenant, name) => catalog
                .get_array_in_database(
                    nodedb_types::TenantId::new(tenant),
                    DatabaseId::new(db),
                    name,
                )?
                .map(|row| Incarnation::unversioned(row.modification_hlc)),
            Self::RlsPolicy(tenant, collection, name) => catalog
                .get_rls_policy(tenant, collection, name)?
                .map(|_| Incarnation::CLOCKLESS),
            Self::RedactionPolicy(tenant, collection, role) => catalog
                .get_redaction_policy(tenant, collection, role)?
                .map(|_| Incarnation::CLOCKLESS),
            Self::Schedule(db, tenant, name) => catalog
                .get_schedule_in_database(DatabaseId::new(db), tenant, name)?
                .map(|_| Incarnation::CLOCKLESS),
            Self::AlertRule(db, tenant, name) => catalog
                .get_alert_rule(db, tenant, name)?
                .map(|_| Incarnation::CLOCKLESS),
        })
    }
}
