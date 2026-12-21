use super::*;

#[test]
fn only_data_groups_close_the_cut() {
    assert_eq!(
        data_groups(vec![METADATA_GROUP_ID, 4, SEQUENCER_GROUP_ID, 7]),
        vec![4, 7]
    );
}
