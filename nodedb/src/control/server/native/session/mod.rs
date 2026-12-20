// SPDX-License-Identifier: BUSL-1.1

//! Native protocol session implementation.

mod auth;
mod change_stream;
mod change_stream_encode;
mod request;
mod request_auth;
mod run;
mod session_chunk;
mod session_stream;
mod state;

pub(crate) use self::state::NativeConnectionResources;
pub use self::state::NativeSession;
pub(super) use super::{codec, dispatch};
