// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE` / `ALTER` / `DROP USER` DDL handlers.

mod alter;
mod create;
mod drop;
mod iso8601;
mod owner_kind;
mod reassign_owned;
mod tenant_purge;

pub use alter::alter_user;
pub use create::create_user;
pub use drop::drop_user;
pub(super) use tenant_purge::plan_owned_purge_for_tenant_teardown;
