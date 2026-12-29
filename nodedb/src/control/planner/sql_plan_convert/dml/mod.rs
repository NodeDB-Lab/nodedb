// SPDX-License-Identifier: BUSL-1.1

mod balanced_gate;
mod crdt_gate;
mod generated_cols;
mod insert;
mod key_assignment;
mod kv_insert;
mod merge;
mod surrogate_keys;
mod update_delete;
mod upsert;
mod valid_time;
mod vector_primary;
mod write_checks;

pub(super) use balanced_gate::document_collection_write_gates;
pub(super) use crdt_gate::document_collection_is_crdt;
pub(in crate::control::planner) use generated_cols::generated_eval_order;
pub(super) use generated_cols::{generated_specs_for, materialize_generated_row_with_pk};
pub(super) use insert::{
    ConvertInsertArgs, convert_insert, declared_key_columns_of, declared_primary_key_name,
};
pub(crate) use insert::{
    DEFAULT_IDENTITY_COLUMN, build_columnar_schema, composite_identity, composite_identity_of,
    declared_key_columns,
};
pub(super) use kv_insert::convert_kv_insert;
pub(super) use merge::{ConvertMergeArgs, convert_merge};
pub(super) use surrogate_keys::{ArrayBatchRows, KeyBatch, plan_key_batches};
pub(super) use update_delete::{
    UpdateFromParams, UpdateParams, convert_delete, convert_update, convert_update_from,
};
pub(super) use upsert::{ConvertUpsertArgs, convert_upsert};
pub(super) use vector_primary::{
    VectorPrimaryCfg, VectorPrimaryInsertArgs, VectorPrimaryUpdateArgs,
    convert_vector_primary_delete, convert_vector_primary_insert, convert_vector_primary_truncate,
    convert_vector_primary_update,
};
pub(super) use write_checks::check_not_null_rows;
