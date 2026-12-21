// SPDX-License-Identifier: BUSL-1.1

//! The `RETURNING` images of a hash-chained document plan, decided once the
//! whole slice staged.
//!
//! The install links every row it puts into a `HASH_CHAIN` collection after
//! the chain head it finds, in the order the slice's redo carries the puts:
//! ascending row identity, every plan of the slice together
//! (`resolve::document`). A later plan of the slice can stage a row that
//! sorts before an earlier plan's, so a link is known only once every plan
//! staged.
//!
//! The head the install finds is the head the stage reads. Every Calvin
//! writer of a chained collection locks it whole `Exclusive`
//! (`planner::calvin::submit::chain_heads`), and a gated insert takes the
//! collection `Intent`. So no other write to the chain lands between this
//! slice's grant and its install, and every write admitted before the grant
//! reached this core before the stage.

use std::collections::{BTreeMap, HashMap};

use nodedb_physical::physical_plan::ReturningSpec;
use nodedb_types::{RowIdentity, Surrogate};

use super::images::{ReturningImageRow, RowLocation};
use super::reply::{CalvinReply, CalvinStaging};
use super::staged_images::plan_images;
use super::target::{CollKey, RowEngine};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::hash_chain;
use crate::data::executor::enforcement::typeguard::GuardScope;
use crate::data::executor::handlers::point::apply_put::stored_body::StoredBodyInput;
use crate::data::executor::handlers::transaction::overlay::{Staged, TxnOverlay};
use crate::data::executor::handlers::transaction::resolve::redo_put_value;
use crate::types::TxnId;
use crate::types::hash_chain::ChainHead;

/// A `RETURNING` plan over a hash-chained collection whose images wait for
/// the whole slice.
#[derive(Debug)]
pub(super) struct ChainedPlan {
    /// The plan's index in the stage's local slice.
    pub index: u32,
    pub coll_key: CollKey,
    pub spec: ReturningSpec,
    pub rls_filters: Vec<u8>,
    /// Each row the plan wrote, in write order.
    pub rows: Vec<(RowIdentity, Surrogate)>,
}

impl CoreLoop {
    /// Decide the images of every chained plan of `staging`, and the reply
    /// of the one that answers the slice.
    pub(super) fn settle_chained_plans(
        &self,
        txn_id: TxnId,
        tid: u64,
        staging: &mut CalvinStaging,
    ) -> Result<(), ErrorCode> {
        let chained = std::mem::take(&mut staging.chained);
        if chained.is_empty() {
            return Ok(());
        }
        let overlay = self
            .txn_overlays
            .get(&txn_id)
            .ok_or_else(|| ErrorCode::Internal {
                detail: "calvin RETURNING: the transaction overlay is missing after staging".into(),
            })?;
        let mut linked: HashMap<CollKey, BTreeMap<RowIdentity, Vec<u8>>> = HashMap::new();
        for plan in chained {
            if !linked.contains_key(&plan.coll_key) {
                let rows = self.chain_linked_rows(overlay, &plan.coll_key)?;
                linked.insert(plan.coll_key.clone(), rows);
            }
            let stored = linked
                .get(&plan.coll_key)
                .ok_or_else(|| ErrorCode::Internal {
                    detail: "calvin RETURNING: the chain links were not derived".into(),
                })?;
            let rows = plan
                .rows
                .iter()
                .map(|(identity, surrogate)| {
                    let bytes = stored.get(identity).ok_or_else(|| ErrorCode::Internal {
                        detail: format!(
                            "calvin RETURNING: row '{}' of '{}' has no staged chain link",
                            identity.as_str(),
                            plan.coll_key.2
                        ),
                    })?;
                    Ok(ReturningImageRow {
                        identity: identity.clone(),
                        surrogate: *surrogate,
                        bytes: bytes.clone(),
                        vector: None,
                    })
                })
                .collect::<Result<Vec<_>, ErrorCode>>()?;
            let at = RowLocation {
                engine: RowEngine::Document,
                database_id: plan.coll_key.0.as_u64(),
                tid,
                collection: &plan.coll_key.2,
                vector_field: None,
            };
            let docs = self.calvin_image_docs(&at, &rows)?;
            if staging.chained_reply == Some(plan.index) {
                staging.reply = CalvinReply::Rows(self.calvin_render_docs(
                    RowEngine::Document,
                    &plan.spec,
                    &plan.rls_filters,
                    &docs.docs,
                )?);
            }
            staging.images.push(plan_images(
                plan.index,
                &plan.coll_key.2,
                &plan.rls_filters,
                docs,
                &self.crs_context(),
            )?);
        }
        staging.chained_reply = None;
        Ok(())
    }

    /// The stored bytes the install writes for every row the slice staged
    /// into the chained collection `coll_key`, keyed by row identity. Each
    /// row links after the one before it in the redo's order, the first
    /// after this core's chain head.
    fn chain_linked_rows(
        &self,
        overlay: &TxnOverlay,
        coll_key: &CollKey,
    ) -> Result<BTreeMap<RowIdentity, Vec<u8>>, ErrorCode> {
        // The linked body and its decode read the install config the body
        // derives under. A pinned slice's is its proposer's.
        let config = self
            .install_doc_config(coll_key)
            .map_err(ErrorCode::from)?
            .ok_or_else(|| ErrorCode::Internal {
                detail: format!(
                    "calvin RETURNING: chained collection '{}' has no config",
                    coll_key.2
                ),
            })?;
        let strict_schema =
            self.resolve_strict_schema(coll_key.0.as_u64(), coll_key.1.as_u64(), &coll_key.2);
        let mut puts: BTreeMap<RowIdentity, (u32, Vec<u8>)> = BTreeMap::new();
        for item in overlay.iter_staged_bindings_for_collection(coll_key) {
            let (doc_id, surrogate, staged) = item.map_err(ErrorCode::from)?;
            // A chained collection removes no row, so no tombstone links.
            let Staged::Put(body) = staged.into_owned() else {
                continue;
            };
            puts.insert(doc_id, (surrogate, body));
        }
        let mut head = self
            .chain
            .heads
            .get(coll_key)
            .cloned()
            .unwrap_or_else(ChainHead::genesis);
        let mut linked = BTreeMap::new();
        for (doc_id, (surrogate, body)) in puts {
            let value =
                redo_put_value(&body, strict_schema.as_ref(), &doc_id).map_err(ErrorCode::from)?;
            // A committed redo install stamps every document row with the
            // stamp its record carries. A read never shows the stamp, so the
            // stage's ordinal stands in for it. The image is a RETURNING row
            // only, and its decode drops the reserved tuple slots, so the
            // valid interval stays all time here.
            let stored = self
                .build_linked_body(
                    StoredBodyInput {
                        config_key: coll_key,
                        surrogate: Surrogate::new(surrogate),
                        value: &value,
                        bitemporal: true,
                        sys_from: self.bitemporal_ordinal(),
                        valid_from_ms: i64::MIN,
                        valid_until_ms: i64::MAX,
                        guards: GuardScope::InjectOnly,
                    },
                    &head,
                )
                .map_err(ErrorCode::from)?
                .stored;
            let view = self
                .decode_stored_document(config, &stored)
                .map_err(ErrorCode::from)?;
            head = hash_chain::stored_link(&view).ok_or_else(|| ErrorCode::Internal {
                detail: format!(
                    "calvin RETURNING: the linked row '{}' of '{}' carries no link",
                    doc_id.as_str(),
                    coll_key.2
                ),
            })?;
            linked.insert(doc_id.clone(), stored);
        }
        Ok(linked)
    }
}

#[cfg(test)]
#[path = "chained_tests.rs"]
mod tests;
