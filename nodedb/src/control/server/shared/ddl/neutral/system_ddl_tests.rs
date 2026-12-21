//! Integration-style coverage lives in
//! `tests/collection_gc_retention.rs` — the ALTER SYSTEM path is
//! exercised end-to-end there (propose → sweeper picks up new
//! window on the next tick). The in-file suite would need a full
//! `SharedState` fixture which is heavier than necessary for the
//! parsing logic.
