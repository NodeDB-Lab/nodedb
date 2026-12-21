use super::*;

#[test]
fn grouping_ignores_the_descriptor_identity() {
    let first = DescriptorLeaseNotRenewed {
        step: "renew",
        descriptor: "a",
        version: 1,
        node_id: 1,
        error_class: "descriptor lease grant did not apply within 5s",
    };
    let second = DescriptorLeaseNotRenewed {
        descriptor: "b",
        version: 9,
        node_id: 3,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
}
