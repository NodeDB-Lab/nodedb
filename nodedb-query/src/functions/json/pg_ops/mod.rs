// SPDX-License-Identifier: Apache-2.0

//! Implementation of the 10 PostgreSQL JSON operators, lowered to function calls.
//!
//! `->` / `->>` / `#>` / `#>>` / `@>` / `<@` / `?` / `?&` / `?|` / `||`

mod access;
mod concat;
mod contains;

pub(super) use access::{
    coerce_json_string, pg_json_get, pg_json_get_text, pg_json_path_get, pg_json_path_get_text,
    value_to_text,
};
pub(super) use concat::pg_json_concat;
pub(super) use contains::{
    pg_json_contained_by, pg_json_contains, pg_json_has_all_keys, pg_json_has_any_key,
    pg_json_has_key,
};
