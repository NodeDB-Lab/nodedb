// SPDX-License-Identifier: BUSL-1.1

//! `From` impls that build a [`super::Error`] from `nodedb-physical` error
//! types (wire decoding, physical-plan conversion) and from the
//! `nodedb-types` collection-key and LSN-time errors. Kept apart from the enum
//! definition in `types.rs` so a new physical-layer error source has one
//! obvious home instead of growing the enum file further.

use super::Error;

impl From<nodedb_physical::physical_plan::wire::WireError> for Error {
    fn from(e: nodedb_physical::physical_plan::wire::WireError) -> Self {
        Error::Internal {
            detail: e.to_string(),
        }
    }
}

impl From<nodedb_physical::ConvertError> for Error {
    fn from(e: nodedb_physical::ConvertError) -> Self {
        use nodedb_physical::ConvertError;
        match e {
            ConvertError::PlanError(detail) => Error::PlanError { detail },
            ConvertError::BadRequest(detail) => Error::BadRequest { detail },
            ConvertError::LimitExceeded {
                limit_name,
                value,
                max,
            } => Error::LimitExceeded {
                limit_name,
                value,
                max,
            },
            ConvertError::Serialization(detail) => Error::Serialization {
                format: "msgpack".into(),
                detail,
            },
            ConvertError::Other(detail) => Error::Internal { detail },
        }
    }
}

/// A CRDT delta record that cannot be written. Every apply reaching the WAL
/// writer carries its row's bound surrogate, so an unbound or partial target
/// is an internal invariant break.
impl From<crate::wal::CrdtDeltaWalError> for Error {
    fn from(e: crate::wal::CrdtDeltaWalError) -> Self {
        match e {
            crate::wal::CrdtDeltaWalError::Encode { source } => Error::Serialization {
                format: "msgpack".into(),
                detail: format!("wal crdt delta: {source}"),
            },
            other => Error::Internal {
                detail: other.to_string(),
            },
        }
    }
}

/// A KV write that reached the engine without a bound surrogate. Every write
/// path binds its rows first, so this is an internal invariant break.
impl From<crate::engine::kv::UnboundKvWrite> for Error {
    fn from(e: crate::engine::kv::UnboundKvWrite) -> Self {
        Error::Internal {
            detail: e.to_string(),
        }
    }
}

/// A KV row over the row image limit, refused with SQLSTATE 54000.
impl From<crate::engine::kv::KvRowTooLarge> for Error {
    fn from(e: crate::engine::kv::KvRowTooLarge) -> Self {
        Error::DataPlane(e.into())
    }
}

/// A table-key identity conflict in the KV engine (`table_key` collision).
impl From<crate::engine::kv::KvIdentityConflict> for Error {
    fn from(e: crate::engine::kv::KvIdentityConflict) -> Self {
        Error::Internal {
            detail: e.to_string(),
        }
    }
}

impl From<crate::engine::kv::KvMemoryQuotaExceeded> for Error {
    fn from(_e: crate::engine::kv::KvMemoryQuotaExceeded) -> Self {
        Error::Backpressure {
            engine: nodedb_mem::EngineId::Kv,
        }
    }
}

impl From<crate::engine::kv::KvWriteRefusal> for Error {
    fn from(e: crate::engine::kv::KvWriteRefusal) -> Self {
        match e {
            crate::engine::kv::KvWriteRefusal::Unbound(e) => e.into(),
            crate::engine::kv::KvWriteRefusal::RowTooLarge(e) => e.into(),
            crate::engine::kv::KvWriteRefusal::IdentityConflict(e) => e.into(),
            crate::engine::kv::KvWriteRefusal::MemoryQuotaExceeded(e) => e.into(),
        }
    }
}

/// A KV restore whose ended versions overlap the versions the key holds. The
/// restore is refused as a whole, and nothing of it is written.
impl From<crate::engine::kv::KvHistoryOverlap> for Error {
    fn from(e: crate::engine::kv::KvHistoryOverlap) -> Self {
        Error::RejectedPrevalidation {
            constraint: "kv_history_overlap".into(),
            reason: e.to_string(),
        }
    }
}

impl From<crate::engine::kv::KvRestoreHistoryError> for Error {
    fn from(e: crate::engine::kv::KvRestoreHistoryError) -> Self {
        match e {
            crate::engine::kv::KvRestoreHistoryError::Overlap(e) => e.into(),
            crate::engine::kv::KvRestoreHistoryError::IdentityConflict(e) => e.into(),
        }
    }
}

/// A collection name that does not have its database's form.
///
/// A stored or plan-carried name comes from `QualifiedCollection::new`, so
/// `NotQualified` is an internal invariant break. `ForeignDatabase` and
/// `InvalidName` come from a caller-supplied name. They render as
/// SQLSTATE `42601`, the code CREATE COLLECTION gives an invalid name.
impl From<nodedb_types::CollectionKeyError> for Error {
    fn from(e: nodedb_types::CollectionKeyError) -> Self {
        use nodedb_types::CollectionKeyError;
        match e {
            CollectionKeyError::NotQualified { .. } => Error::Internal {
                detail: e.to_string(),
            },
            CollectionKeyError::ForeignDatabase { .. } | CollectionKeyError::InvalidName { .. } => {
                Error::BadRequest {
                    detail: e.to_string(),
                }
            }
        }
    }
}

/// An `AS OF SYSTEM TIME` target no retained WAL time anchor can resolve.
/// Rendered as SQLSTATE `22000` (data_exception): the value is out of range.
impl From<nodedb_types::LsnTimeError> for Error {
    fn from(e: nodedb_types::LsnTimeError) -> Self {
        Error::DataException {
            detail: format!("AS OF SYSTEM TIME: {e}"),
        }
    }
}

/// An array-engine error. A value outside its attr type's range or an
/// integer overflow renders as SQLSTATE `22003`. A cell of another type than
/// its attr declares renders as `42804`. Every other error is engine
/// storage, so it renders as a storage error of the `array` engine.
impl From<crate::engine::array::engine::ArrayEngineError> for Error {
    fn from(e: crate::engine::array::engine::ArrayEngineError) -> Self {
        use crate::engine::array::engine::ArrayEngineError;
        use nodedb_array::ArrayError;
        match &e {
            ArrayEngineError::Array(ArrayError::NumericOverflow { .. }) => {
                Error::NumericValueOutOfRange {
                    detail: e.to_string(),
                }
            }
            ArrayEngineError::Array(ArrayError::Narrow { source, .. })
                if source.is_out_of_range() =>
            {
                Error::NumericValueOutOfRange {
                    detail: e.to_string(),
                }
            }
            ArrayEngineError::Array(
                ArrayError::Narrow { .. } | ArrayError::CellTypeMismatch { .. },
            ) => Error::DatatypeMismatch {
                detail: e.to_string(),
            },
            _ => Error::Storage {
                engine: "array".to_string(),
                detail: e.to_string(),
            },
        }
    }
}

impl From<crate::data::executor::handlers::spill::SpillError> for Error {
    fn from(e: crate::data::executor::handlers::spill::SpillError) -> Self {
        use crate::data::executor::handlers::spill::SpillError;
        match e {
            SpillError::QuotaExceeded { .. } => Error::ExecutionLimitExceeded {
                detail: e.to_string(),
            },
            other => Error::Storage {
                engine: "spill".into(),
                detail: other.to_string(),
            },
        }
    }
}

impl From<crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeError> for Error {
    fn from(
        e: crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeError,
    ) -> Self {
        use crate::data::executor::handlers::transaction::overlay::ArrayOverlayMergeError;
        match e {
            ArrayOverlayMergeError::Overlay(e) => e,
            ArrayOverlayMergeError::Array(e) => Error::Internal {
                detail: format!("array overlay merge: {e}"),
            },
        }
    }
}

/// A journal window that cannot leave or return to its core. The core
/// fail-stopped at the refusal, so the task answers an internal error.
impl From<crate::data::executor::core_loop::journal_context::JournalSuspendError> for Error {
    fn from(e: crate::data::executor::core_loop::journal_context::JournalSuspendError) -> Self {
        Error::Internal {
            detail: format!("journal window: {e}"),
        }
    }
}
