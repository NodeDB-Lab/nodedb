// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral topic DDL — CREATE / DROP / SHOW + PUBLISH TO.

pub mod create;
pub mod drop;
pub mod publish;
mod replicate;
pub mod show;

pub use create::create_topic;
pub use drop::drop_topic;
pub use publish::handle_publish;
pub(crate) use show::SHOW_TOPICS_COLUMNS;
pub use show::show_topics;
