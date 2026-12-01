// SPDX-License-Identifier: BUSL-1.1

//! Partitioned source-row staging and Data-Plane grace-hash classify for
//! `MERGE` and `UPDATE ... FROM`.

mod classify_driver;
mod cursor;
mod direct_buffer;
mod fast_classify;
mod grace_classify;
mod grace_loop;
mod grace_target;
mod stage_direct;
mod store;
mod target_stream;

pub(in crate::data::executor) use cursor::ClassifyCursor;
pub(in crate::data::executor) use grace_classify::ClassifyWriteInput;
pub(in crate::data::executor) use store::{SourcePageInput, StagedSource};
