// SPDX-License-Identifier: Apache-2.0

//! The join match rule: two rows match when every key pair orders `Equal`
//! under `Value::sql_order`. Origin and Lite both match through here.

pub mod buckets;
pub mod keys;
pub mod kinds;
pub mod not_in;

pub use buckets::{JoinBuckets, MatchScratch, ProbeScratch};
pub use keys::{
    JoinKey, KeyScratch, MAX_BUCKETS_PER_VALUE, for_each_row_key, hash_join_key,
    hash_join_key_from, join_bucket_keys, join_key_order, join_route_key, join_row_keys,
    join_values_match,
};
pub use kinds::ColumnKinds;
pub use not_in::{MAX_NOT_IN_COLUMNS, NotInIndex};
