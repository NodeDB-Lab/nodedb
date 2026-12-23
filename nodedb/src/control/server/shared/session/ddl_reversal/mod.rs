// SPDX-License-Identifier: BUSL-1.1

//! Before-image capture and create reversal for transactional DDL
//! compensation.
//!
//! When a buffered DDL transaction finalizes and a subsequent buffered DML
//! fails to dispatch, `ddl_compensate` restores any descriptor that existed
//! before the transaction using its `before_image` captured at reserve time,
//! and reverses any newly created descriptor via [`reverse_create`].

mod before_image;
mod key;
mod reverse;

pub(super) use before_image::{committed_before_image, holds_what_it_left};
pub(super) use key::{UnversionedKey, is_terminal_delete, unversioned_key};
pub(super) use reverse::reverse_create;

#[cfg(test)]
mod clockless_tests;
#[cfg(test)]
mod tests;
