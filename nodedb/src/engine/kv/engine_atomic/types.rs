// SPDX-License-Identifier: BUSL-1.1

//! Shared types, error enum, and admission gate for atomic KV operations
//! (`INCR`, `INCR_FLOAT`, `CAS`, `GETSET`).

use nodedb_physical::kv_atomic::AtomicComputeError;
use nodedb_physical::physical_plan::{KvCounterShape, KvTtlMode};

use super::super::engine_write::UnboundKvWrite;
use super::super::write_refusal::{KvMemoryQuotaExceeded, KvRowTooLarge};

/// Result of a compare-and-swap operation.
pub struct CasResult {
    /// The bytes the swap stored. `None` when the compare failed and nothing
    /// was written.
    pub written: Option<Vec<u8>>,
    /// The value that was present at the time of the CAS.
    /// `None` if the key did not exist.
    pub current_value: Option<Vec<u8>>,
}

impl CasResult {
    /// Whether the swap succeeded (current == expected).
    pub fn success(&self) -> bool {
        self.written.is_some()
    }
}

/// Result of a get-and-set operation.
pub struct GetSetResult {
    /// The value that was present before the write. `None` if the key did
    /// not exist.
    pub old: Option<Vec<u8>>,
    /// The bytes the write stored.
    pub written: Vec<u8>,
}

/// The value a counter atomic computed, and the bytes it stored.
///
/// `written` is the whole stored body: the re-encoded row for a typed row,
/// the decimal text for a raw body. A write event carries these bytes.
#[derive(Debug, Clone, PartialEq)]
pub struct Incremented<T> {
    /// The new counter value.
    pub value: T,
    /// The bytes the increment stored.
    pub written: Vec<u8>,
}

/// One `INCR` step: the delta, the TTL request, and the row an absent key
/// becomes.
#[derive(Clone, Copy)]
pub struct IncrStep<'a> {
    /// The signed increment.
    pub delta: i64,
    /// TTL in milliseconds, applied as `ttl_mode` names.
    pub ttl_ms: u64,
    /// When `ttl_ms` arms the key's expiry. The engine decides it against
    /// the stored entry at `AtomicKeyCtx::now_ms`.
    pub ttl_mode: KvTtlMode,
    /// The row an absent key becomes.
    pub shape: &'a KvCounterShape,
}

/// Errors specific to atomic KV operations.
#[derive(Debug)]
pub enum AtomicError {
    /// A typed row has no column of the type the atomic reads.
    TypeMismatch { detail: String },
    /// A counter atomic read a stored value it cannot parse as a number, or
    /// computed a result out of range.
    Counter(crate::bridge::envelope::CounterFault),
    /// The computed new value failed to re-encode as MessagePack.
    Encode { detail: String },
    /// The computed value breaks a declared column rule of the collection,
    /// such as a `SMALLINT` range or a `DECIMAL(p,s)` precision, so nothing
    /// was written. Boxed to keep the error small on the success path.
    Declared(Box<crate::Error>),
    /// The row-level-security write policy refused the computed post-image,
    /// so nothing was written. Boxed to keep the error small on the success
    /// path.
    Rejected(Box<crate::Error>),
    /// The write binds its row to `Surrogate::ZERO`, so nothing was written.
    Unbound(UnboundKvWrite),
    /// The key and the computed value are over the row limit, so nothing was
    /// written.
    RowTooLarge(KvRowTooLarge),
    /// The table key already names another tenant's, database's, or
    /// collection's table, so nothing was written.
    Identity(super::super::engine::KvIdentityConflict),
    /// The memory governor denied the new table's pre-allocation reservation,
    /// so nothing was written.
    MemoryQuotaExceeded(KvMemoryQuotaExceeded),
}

impl From<KvMemoryQuotaExceeded> for AtomicError {
    fn from(error: KvMemoryQuotaExceeded) -> Self {
        Self::MemoryQuotaExceeded(error)
    }
}

impl From<super::super::engine::KvIdentityConflict> for AtomicError {
    fn from(error: super::super::engine::KvIdentityConflict) -> Self {
        Self::Identity(error)
    }
}

impl From<UnboundKvWrite> for AtomicError {
    fn from(error: UnboundKvWrite) -> Self {
        Self::Unbound(error)
    }
}

impl From<KvRowTooLarge> for AtomicError {
    fn from(error: KvRowTooLarge) -> Self {
        Self::RowTooLarge(error)
    }
}

impl From<AtomicComputeError> for AtomicError {
    fn from(error: AtomicComputeError) -> Self {
        match error {
            AtomicComputeError::TypeMismatch { detail } => Self::TypeMismatch { detail },
            AtomicComputeError::Counter(fault) => Self::Counter(fault),
            AtomicComputeError::Encode { detail } => Self::Encode { detail },
        }
    }
}

/// A gate consulted with the computed post-image before an atomic commits.
///
/// Every atomic computes the value it stores from the stored one: INCR runs
/// arithmetic, and CAS and GETSET swap one column of a typed row. The image
/// the collection's declared column rule fits, and the image a row-level
/// security write policy decides, do not exist until that computation has
/// run. It runs here, inside the engine, in the same pass that persists the
/// result. Passing the gate in keeps the computation in one place.
///
/// The gate answers `Ok(None)` to store the computed image as it is,
/// `Ok(Some(image))` to store the image the declared rule fitted, and `Err`
/// to store nothing.
pub type AtomicImageGate<'a> = &'a dyn Fn(&[u8]) -> Result<Option<Vec<u8>>, AtomicError>;

/// A gate that stores every computed image as it is.
///
/// For a collection with no declared column and no write policy, and for
/// tests.
pub fn admit_any(_image: &[u8]) -> Result<Option<Vec<u8>>, AtomicError> {
    Ok(None)
}

/// The image `gate` decides to store for the computed `image`.
pub(super) fn gated(gate: AtomicImageGate<'_>, image: Vec<u8>) -> Result<Vec<u8>, AtomicError> {
    Ok(gate(&image)?.unwrap_or(image))
}

/// Shared key-identity context for a single-key atomic KV operation
/// (INCR / INCR_FLOAT / CAS / GETSET).
#[derive(Clone, Copy)]
pub struct AtomicKeyCtx<'a> {
    /// Owning database.
    pub database_id: u64,
    /// Owning tenant.
    pub tenant_id: u64,
    /// Collection name.
    pub collection: &'a str,
    /// Key bytes.
    pub key: &'a [u8],
    /// Current time in milliseconds, used for TTL/expiry evaluation.
    pub now_ms: u64,
    /// Global cross-engine surrogate assigned to this write. Never
    /// `Surrogate::ZERO`: every atomic refuses an unbound write.
    pub surrogate: nodedb_types::Surrogate,
}
