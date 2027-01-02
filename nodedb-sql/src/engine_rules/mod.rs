// SPDX-License-Identifier: Apache-2.0

pub mod array;
mod bulk_load;
pub mod columnar;
pub mod continuous_aggregate;
pub mod document_schemaless;
pub mod document_strict;
mod index_lookup;
mod index_multi_key;
mod index_range;
pub mod kv;
mod params;
mod resolve;
mod rules;
pub mod spatial;
pub mod streaming_mv;
pub mod timeseries;
mod timeseries_native;

pub use bulk_load::{BulkLoadParams, BulkLoadPlan};
pub(crate) use index_lookup::{find_indexed_equality, try_document_index_lookup};
pub(crate) use index_multi_key::{extract_from_expr, extract_multi_key_equality};
pub(crate) use index_range::try_document_index_range;
pub use params::{
    AggregateParams, DeleteParams, InsertParams, InsertSelectParams, MergeParams, PointGetParams,
    ScanParams, TimeBucketKey, TruncateParams, UpdateFromParams, UpdateParams, UpsertParams,
};
pub use resolve::resolve_engine_rules;
pub use rules::EngineRules;
