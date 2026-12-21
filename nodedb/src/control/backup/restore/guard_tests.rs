use super::*;
use crate::control::state::tenant_marks::MarkSite;

fn mark(restore_id: u64) -> GroupMark {
    GroupMark {
        hlc: 10,
        site: MarkSite::Restore,
        collection: None,
        restore_id,
    }
}

#[test]
fn only_the_same_restore_owns_a_mark() {
    assert!(is_own_restore_write(&mark(7), 7));
    assert!(
        !is_own_restore_write(&mark(8), 7),
        "another restore's write counts"
    );
    assert!(
        !is_own_restore_write(&mark(0), 0),
        "a user write always counts"
    );
}

#[test]
fn marks_keep_their_restore_id_on_the_wire() {
    let marks = vec![(3, mark(7)), (4, mark(0))];
    let bytes = encode_marks(&marks).expect("encode");
    assert_eq!(decode_marks(&bytes).expect("decode"), marks);
}
