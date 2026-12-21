// SPDX-License-Identifier: Apache-2.0

//! Shared test fixtures for this crate's inline `#[cfg(test)]` modules.

use std::cell::RefCell;
use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, Surrogate, TenantId};

use crate::backend::FtsBackend;
use crate::backend::memory::{MemoryBackend, MemoryError};
use crate::posting::Posting;
use crate::scope::IndexScope;

/// Per-engine limit. The ceiling multiplies it back up, because the governor
/// rejects a config whose engine limits outgrow the global ceiling.
const PER_ENGINE: usize = usize::MAX / EngineId::COUNT;

/// A governor whose ceiling covers every engine's uniform per-engine limit.
pub(crate) fn test_governor() -> Arc<MemoryGovernor> {
    Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: PER_ENGINE * EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(PER_ENGINE),
        })
        .expect("test governor"),
    )
}

/// A scope backed by [`test_governor`].
pub(crate) fn test_memory() -> ScopedMemory {
    ScopedMemory::new(
        test_governor(),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Fts,
    )
}

#[derive(Clone, Debug)]
pub(crate) enum FailOp {
    WriteDocLength,
    WriteMeta(String),
    IncrementStats,
}

/// Test backend wrapper that injects a single failure for a target operation.
pub(crate) struct FailingBackend {
    inner: MemoryBackend,
    fail_once: RefCell<Option<FailOp>>,
}

impl FailingBackend {
    pub(crate) fn new(fail_once: FailOp) -> Self {
        Self {
            inner: MemoryBackend::new(),
            fail_once: RefCell::new(Some(fail_once)),
        }
    }

    pub(crate) fn arm(&self, fail_once: FailOp) {
        *self.fail_once.borrow_mut() = Some(fail_once);
    }

    fn take_if(&self, pred: impl FnOnce(&FailOp) -> bool) -> Result<(), String> {
        let mut slot = self.fail_once.borrow_mut();
        if slot.as_ref().is_some_and(pred) {
            *slot = None;
            return Err("injected failure".to_string());
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) enum TestBackendError {
    Memory(MemoryError),
    Injected(String),
}

impl std::fmt::Display for TestBackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Memory(e) => write!(f, "{e}"),
            Self::Injected(s) => write!(f, "{s}"),
        }
    }
}

impl FtsBackend for FailingBackend {
    type Error = TestBackendError;

    fn read_postings(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        term: &str,
    ) -> Result<Vec<Posting>, Self::Error> {
        self.inner
            .read_postings(db, tid, index, term)
            .map_err(TestBackendError::Memory)
    }

    fn write_postings(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        term: &str,
        postings: &[Posting],
    ) -> Result<(), Self::Error> {
        self.inner
            .write_postings(db, tid, index, term, postings)
            .map_err(TestBackendError::Memory)
    }

    fn remove_postings(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        term: &str,
    ) -> Result<(), Self::Error> {
        self.inner
            .remove_postings(db, tid, index, term)
            .map_err(TestBackendError::Memory)
    }

    fn read_doc_length(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_id: Surrogate,
    ) -> Result<Option<u32>, Self::Error> {
        self.inner
            .read_doc_length(db, tid, index, doc_id)
            .map_err(TestBackendError::Memory)
    }

    fn write_doc_length(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_id: Surrogate,
        length: u32,
    ) -> Result<(), Self::Error> {
        self.take_if(|op| matches!(op, FailOp::WriteDocLength))
            .map_err(TestBackendError::Injected)?;
        self.inner
            .write_doc_length(db, tid, index, doc_id, length)
            .map_err(TestBackendError::Memory)
    }

    fn remove_doc_length(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_id: Surrogate,
    ) -> Result<(), Self::Error> {
        self.inner
            .remove_doc_length(db, tid, index, doc_id)
            .map_err(TestBackendError::Memory)
    }

    fn collection_terms(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
    ) -> Result<Vec<String>, Self::Error> {
        self.inner
            .collection_terms(db, tid, index)
            .map_err(TestBackendError::Memory)
    }

    fn collection_stats(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
    ) -> Result<(u32, u64), Self::Error> {
        self.inner
            .collection_stats(db, tid, index)
            .map_err(TestBackendError::Memory)
    }

    fn increment_stats(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_len: u32,
    ) -> Result<(), Self::Error> {
        self.take_if(|op| matches!(op, FailOp::IncrementStats))
            .map_err(TestBackendError::Injected)?;
        self.inner
            .increment_stats(db, tid, index, doc_len)
            .map_err(TestBackendError::Memory)
    }

    fn decrement_stats(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_len: u32,
    ) -> Result<(), Self::Error> {
        self.inner
            .decrement_stats(db, tid, index, doc_len)
            .map_err(TestBackendError::Memory)
    }

    fn read_meta(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        subkey: &str,
    ) -> Result<Option<Vec<u8>>, Self::Error> {
        self.inner
            .read_meta(db, tid, index, subkey)
            .map_err(TestBackendError::Memory)
    }

    fn write_meta(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        subkey: &str,
        value: &[u8],
    ) -> Result<(), Self::Error> {
        self.take_if(|op| matches!(op, FailOp::WriteMeta(target) if target == subkey))
            .map_err(TestBackendError::Injected)?;
        self.inner
            .write_meta(db, tid, index, subkey, value)
            .map_err(TestBackendError::Memory)
    }

    fn write_segment(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        segment_id: &str,
        data: &[u8],
    ) -> Result<(), Self::Error> {
        self.inner
            .write_segment(db, tid, index, segment_id, data)
            .map_err(TestBackendError::Memory)
    }

    fn read_segment(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        segment_id: &str,
    ) -> Result<Option<Vec<u8>>, Self::Error> {
        self.inner
            .read_segment(db, tid, index, segment_id)
            .map_err(TestBackendError::Memory)
    }

    fn list_segments(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
    ) -> Result<Vec<String>, Self::Error> {
        self.inner
            .list_segments(db, tid, index)
            .map_err(TestBackendError::Memory)
    }

    fn remove_segment(
        &self,
        db: u64,
        tid: u64,
        index: IndexScope<'_>,
        segment_id: &str,
    ) -> Result<(), Self::Error> {
        self.inner
            .remove_segment(db, tid, index, segment_id)
            .map_err(TestBackendError::Memory)
    }

    fn purge_collection(&self, db: u64, tid: u64, collection: &str) -> Result<usize, Self::Error> {
        self.inner
            .purge_collection(db, tid, collection)
            .map_err(TestBackendError::Memory)
    }

    fn purge_tenant(&self, db: u64, tid: u64) -> Result<usize, Self::Error> {
        self.inner
            .purge_tenant(db, tid)
            .map_err(TestBackendError::Memory)
    }
}
