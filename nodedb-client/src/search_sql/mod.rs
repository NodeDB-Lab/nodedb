// SPDX-License-Identifier: Apache-2.0

#[cfg(any(feature = "remote", test))]
pub(crate) mod key_filter;
pub(crate) mod text_search;

pub(crate) use text_search::text_hit_source;
#[cfg(any(feature = "remote", test))]
pub(crate) use text_search::{TextSearchRequest, text_search_sql};
