// SPDX-License-Identifier: Apache-2.0

//! Engine-name → `CollectionType` mapping for `CREATE COLLECTION` / `CREATE TABLE` DDL.

pub mod build;
pub mod designated;
pub mod generated;
pub mod kv;
pub mod strict;
pub mod type_str;

pub use build::build_collection_type;
pub use generated::{GeneratedClause, collect_function_calls, parse_generated_clause};
pub use type_str::{find_top_level_keyword, has_top_level_keyword, parse_column_type_str_full};
