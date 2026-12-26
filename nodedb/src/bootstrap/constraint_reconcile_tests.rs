// SPDX-License-Identifier: BUSL-1.1

use super::*;

#[test]
fn a_new_term_forgets_what_an_earlier_term_delivered() {
    let key: DeliveredKey = (DatabaseId::DEFAULT, TenantId::new(1), "c".to_string());
    let mut delivered = ReconcileDelivered::default();
    delivered.enter_term(2);
    delivered.constraints.insert(key.clone(), 1);
    delivered.enter_term(2);
    assert_eq!(delivered.constraints.get(&key), Some(&1));
    // Leadership left and returned with no pass in between.
    delivered.enter_term(4);
    assert!(delivered.constraints.is_empty());
    assert!(delivered.doc_indexes.is_empty());
}
