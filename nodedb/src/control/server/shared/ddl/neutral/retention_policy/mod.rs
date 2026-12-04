// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral retention policy DDL — CREATE / DROP / ALTER / SHOW.

pub mod alter;
mod constants;
pub mod create;
pub mod drop;
mod parse;
pub(crate) mod replicate;
pub mod show;

pub use alter::alter_retention_policy;
pub use create::create_retention_policy;
pub use drop::drop_retention_policy;
pub(crate) use show::SHOW_RETENTION_POLICY_COLUMNS;
pub use show::show_retention_policy;

use constants::RETENTION_POLICIES_CRDT_COLLECTION;
