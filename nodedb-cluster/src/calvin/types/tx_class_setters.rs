// SPDX-License-Identifier: BUSL-1.1

//! Field setters of [`TxClass`], and the order check of its `body_plans`.

use nodedb_types::WireBytes;

use crate::error::CalvinError;

use super::incarnation::CalvinIncarnation;
use super::lock_wire::TxnIdWire;
use super::returning_contract::ReturningContract;
use super::transaction::TxClass;

impl TxClass {
    /// Set the lock-table owner id propagated to `SequencedTxn.lock_owner`.
    pub fn set_lock_owner(&mut self, owner: Option<TxnIdWire>) {
        self.lock_owner = owner;
    }

    /// Set the snapshot ordinal every read of the transaction observed.
    pub fn set_snapshot_ordinal(&mut self, snapshot_ordinal: Option<i64>) {
        self.snapshot_ordinal = snapshot_ordinal;
    }

    /// Set the WAL event-source code the transaction's writes carry.
    pub fn set_event_source(&mut self, code: u8) {
        self.event_source = code;
    }

    /// Set the roles of the identity whose writes the transaction commits.
    pub fn set_user_roles(&mut self, user_roles: Vec<String>) {
        self.user_roles = user_roles;
    }

    /// Mark the transaction as the COMMIT flush of a block: the coordinator
    /// answers with the install counts alone.
    pub fn set_answer_counts_only(&mut self) {
        self.answer_counts_only = true;
    }

    /// Set the response contract of the transaction's `RETURNING` write.
    pub fn set_returning(&mut self, returning: Option<ReturningContract>) {
        self.returning = returning;
    }

    /// Mark the transaction as the re-issue of RESTORE `restore_id`.
    pub fn set_restore_id(&mut self, restore_id: u64) {
        self.restore_id = restore_id;
    }

    /// Set the indexes into `plans` of the plans a trigger body buffered.
    /// Sorts and deduplicates them, so readers find an index by binary search.
    pub fn set_body_plans(&mut self, mut body_plans: Vec<u32>) {
        body_plans.sort_unstable();
        body_plans.dedup();
        self.body_plans = body_plans;
    }

    /// Set the encoded messages the transaction's trigger bodies published.
    pub fn set_publishes(&mut self, publishes: Vec<u8>) {
        self.publishes = publishes;
    }

    /// Set the encoded config pins the submitter read for the transaction.
    pub fn set_config_pins(&mut self, config_pins: WireBytes) {
        self.config_pins = config_pins;
    }

    /// Set the encoded dedup key of the cross-shard request the transaction
    /// applies, and the vShard the request addresses.
    pub fn set_applied_key(&mut self, applied_key: Vec<u8>, vshard: u32) {
        self.applied_key = applied_key;
        self.applied_key_vshard = vshard;
    }

    /// Set the collections the plans name, with their planned incarnations.
    pub fn set_incarnations(&mut self, incarnations: Vec<CalvinIncarnation>) {
        self.incarnations = incarnations;
    }

    /// Refuse `body_plans` that are out of order or repeat an index.
    pub(super) fn check_body_plans(&self) -> Result<(), CalvinError> {
        match self
            .body_plans
            .windows(2)
            .position(|pair| pair[0] >= pair[1])
        {
            Some(at) => Err(CalvinError::BodyPlansUnsorted { index: at + 1 }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::TenantId;

    use super::*;
    use crate::calvin::types::{EngineKeySet, ReadWriteSet, SortedVec, VersionedReadSet};

    fn class() -> TxClass {
        TxClass::new_single_vshard(
            ReadWriteSet::new(vec![]),
            ReadWriteSet::new(vec![EngineKeySet::Document {
                collection: "c".to_owned(),
                surrogates: SortedVec::new(vec![1]),
            }]),
            Vec::new(),
            TenantId::new(1),
            None,
            VersionedReadSet::default(),
        )
        .expect("valid class")
    }

    #[test]
    fn set_body_plans_sorts_and_deduplicates() {
        let mut tx = class();
        tx.set_body_plans(vec![4, 1, 4, 0]);
        assert_eq!(tx.body_plans, vec![0, 1, 4]);
        assert!(tx.restore_derived().is_ok());
    }

    /// The config pins survive the codec as one msgpack `bin` value.
    #[test]
    fn config_pins_survive_the_class_round_trip() {
        let mut tx = class();
        assert!(tx.config_pins.is_empty(), "a new class is unpinned");
        tx.set_config_pins(WireBytes::from(vec![0x82, 0xc4, 0x01, 0xff]));
        let bytes = zerompk::to_msgpack_vec(&tx).expect("encode class");
        let mut decoded: TxClass = zerompk::from_msgpack(&bytes).expect("decode class");
        decoded.restore_derived().expect("restore derived");
        assert_eq!(decoded.config_pins.as_slice(), &[0x82, 0xc4, 0x01, 0xff]);
        assert_eq!(decoded, tx);
    }

    #[test]
    fn answer_counts_only_survives_the_class_round_trip() {
        let mut tx = class();
        assert!(!tx.answer_counts_only);
        tx.set_answer_counts_only();
        let bytes = zerompk::to_msgpack_vec(&tx).expect("encode TxClass");
        let mut decoded: TxClass = zerompk::from_msgpack(&bytes).expect("decode TxClass");
        decoded.restore_derived().expect("restore derived");
        assert!(decoded.answer_counts_only);
        assert_eq!(decoded, tx);
    }

    #[test]
    fn a_decoded_class_with_disordered_body_plans_is_refused() {
        let mut tx = class();
        tx.body_plans = vec![2, 1];
        assert_eq!(
            tx.restore_derived(),
            Err(CalvinError::BodyPlansUnsorted { index: 1 })
        );
        tx.body_plans = vec![1, 3, 3];
        assert_eq!(
            tx.restore_derived(),
            Err(CalvinError::BodyPlansUnsorted { index: 2 })
        );
    }
}
