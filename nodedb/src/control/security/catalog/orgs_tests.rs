// SPDX-License-Identifier: BUSL-1.1

use super::*;

#[test]
fn a_member_row_that_does_not_decode_fails_the_load() {
    let catalog = SystemCatalog::open_in_memory().unwrap();
    let txn = catalog.db.begin_write().unwrap();
    txn.open_table(ORG_MEMBERS)
        .unwrap()
        .insert("acme:user_1", &[0xc1u8][..])
        .unwrap();
    txn.commit().unwrap();

    assert!(catalog.load_members_for_org("acme").is_err());
    assert!(catalog.load_orgs_for_user("user_1").is_err());
    assert!(catalog.load_members_for_org("globex").unwrap().is_empty());
}
