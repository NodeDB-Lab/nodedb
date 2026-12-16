// SPDX-License-Identifier: Apache-2.0

mod array;
pub mod core;
mod crdt_list;
mod dispatch;
mod dispatch_graph;
mod document;
mod graph;
mod identity;
mod kv;
mod session_statement;
mod sql_lifecycle;
mod text_search;
mod vector;

pub use core::NativeClient;

#[cfg(test)]
mod request_auth_tests;
