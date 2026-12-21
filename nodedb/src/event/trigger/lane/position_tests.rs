use super::*;

#[test]
fn an_action_identity_is_the_index_and_sequence() {
    let position = CdcOffset::data_event(0, 12, 1);
    assert_eq!(action_identity(position), (12, position.sequence));
}
