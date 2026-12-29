// SPDX-License-Identifier: BUSL-1.1

//! Stateless PUT admission: the checks a write must pass before it is written.
//!
//! Separate from the write itself because these are the only steps in the put
//! that are allowed to REFUSE a row, and none of them may leave a trace when
//! they do. They read the collection's declared rules and the pre-image, decide
//! yes or no, and touch nothing — which is what makes it safe to run them
//! inside a transaction the caller owns and will commit. Keeping them out of
//! the write path means a new rule is added here, where "no side effects" is
//! the file's stated contract, rather than somewhere a later reader has to
//! prove it.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::enforcement::append_only;
use crate::data::executor::enforcement::period_lock::{PeriodCheck, PeriodDocEncoding};
use crate::data::executor::enforcement::update_transitions::{
    UpdateTransitionRules, check_update_transitions,
};
use crate::data::executor::strict_format;
use crate::types::{DatabaseId, TenantId};

use super::types::map_enforcement_error;

/// The write being admitted, and the pre-image it is judged against.
pub(in crate::data::executor) struct PutEnforcement<'a> {
    pub(in crate::data::executor) config_key: &'a (DatabaseId, TenantId, String),
    pub(in crate::data::executor) database_id: u64,
    pub(in crate::data::executor) tid: u64,
    pub(in crate::data::executor) collection: &'a str,
    /// The incoming body in MessagePack form for both storage modes (a strict
    /// collection encodes its Binary Tuple separately).
    pub(in crate::data::executor) value: &'a [u8],
    /// The row's client-visible identity when supplied by the caller. Used to
    /// materialize `identity_column` during `CHECK` evaluation when a schemaless
    /// body omits it.
    pub(in crate::data::executor) document_identity: Option<&'a nodedb_types::RowIdentity>,
    /// The row as currently stored, when one exists.
    pub(in crate::data::executor) old_value: &'a Option<Vec<u8>>,
    pub(in crate::data::executor) user_roles: &'a [String],
    /// How the period-lock check judges this write.
    pub(in crate::data::executor) period: PeriodCheck<'a>,
}

impl CoreLoop {
    /// Run stateless PUT enforcement, unified across the autocommit
    /// (`apply_point_put`) and transactional (`tx_point_put`) paths.
    /// These checks have no persistent side effect, so a violation here
    /// simply aborts before the write — safe even though the caller
    /// owns a single redb write transaction.
    ///
    /// A no-op for an unregistered collection, and skipped entirely by
    /// CRDT-sync materialization (which passes `enforce == false`): those
    /// deltas already passed admission on their origin replica at Raft commit
    /// time.
    pub(in crate::data::executor) fn check_stateless_put_enforcement(
        &self,
        enforce: bool,
        p: PutEnforcement<'_>,
    ) -> crate::Result<()> {
        let PutEnforcement {
            config_key,
            database_id,
            tid,
            collection,
            value,
            document_identity,
            old_value,
            user_roles,
            period,
        } = p;
        if !enforce {
            return Ok(());
        }
        // A pinned record's validate judges by the pinned rules.
        let Some(config) = self.judged_doc_config(config_key) else {
            return Ok(());
        };

        append_only::check_point_put(collection, &config.enforcement, old_value)
            .map_err(map_enforcement_error)?;
        self.check_canonical_document_constraints(config_key, value, document_identity)
            .map_err(map_enforcement_error)?;
        if let Some(ref pl) = config.enforcement.period_lock {
            self.check_period_lock_as(
                database_id,
                tid,
                collection,
                value,
                PeriodDocEncoding::IncomingMsgpack,
                pl,
                period,
            )
            .map_err(map_enforcement_error)?;
        }
        // Both images must be readable whenever a transition rule is
        // configured: skipping a configured check because an image would
        // not decode admits exactly the write the collection's own rules
        // forbid, and says nothing about having done so. The prior image
        // goes through the storage-mode-aware decoder because a strict
        // collection stores it as a Binary Tuple, which the schemaless
        // decoder cannot read at all.
        let rules = UpdateTransitionRules::of(&config.enforcement);
        if let Some(old_bytes) = old_value.as_ref()
            && !rules.is_empty()
        {
            let old_doc = self.decode_stored_value(config, old_bytes)?;
            let mut new_doc = doc_format::decode_document_value(value)?;
            coerce_transition_post_image(config, &mut new_doc)?;
            check_update_transitions(
                collection,
                rules,
                &old_doc,
                &new_doc,
                user_roles,
                &self.crs_context(),
            )
            .map_err(map_enforcement_error)?;
        }
        Ok(())
    }
}

/// Coerce an incoming transition post-image into the collection's declared
/// column types so plain-MessagePack redo puts and JSON puts compare with the
/// same typed `Value` variants as the stored pre-image.
fn coerce_transition_post_image(
    config: &crate::engine::document::store::CollectionConfig,
    doc: &mut nodedb_types::Value,
) -> crate::Result<()> {
    let nodedb_types::Value::Object(fields) = doc else {
        return Ok(());
    };
    if let nodedb_physical::physical_plan::StorageMode::Strict { schema } = &config.storage_mode {
        for column in &schema.columns {
            if nodedb_types::columnar::schema::is_reserved_bitemporal_column(&column.name) {
                continue;
            }
            if let Some(value) = fields.get_mut(&column.name)
                && !matches!(value, nodedb_types::Value::Null)
            {
                *value = strict_format::coerce_value(value, column)?;
            }
        }
    }
    strict_format::coerce_declared_row(fields, &config.declared_columns)?;
    Ok(())
}
