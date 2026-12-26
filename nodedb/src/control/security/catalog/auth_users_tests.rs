// SPDX-License-Identifier: BUSL-1.1

use super::super::types::{BLACKLIST, SCOPE_GRANTS, SCOPES};
use super::*;

/// A skipped account, ban or scope row is a rule that stops applying.
#[test]
fn a_security_row_that_does_not_decode_fails_the_load() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let txn = catalog.db.begin_write().unwrap();
    for table in [AUTH_USERS, BLACKLIST, SCOPES, SCOPE_GRANTS] {
        txn.open_table(table)
            .unwrap()
            .insert("bad", &[0xc1u8][..])
            .unwrap();
    }
    txn.commit().unwrap();

    assert!(catalog.load_all_auth_users().is_err());
    assert!(catalog.load_all_blacklist_entries().is_err());
    assert!(catalog.load_all_scopes().is_err());
    assert!(catalog.load_all_scope_grants().is_err());
}
