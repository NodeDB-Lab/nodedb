use super::prefilter_admits;
use nodedb_types::{Surrogate, SurrogateBitmap};

#[test]
fn prefilter_skips_non_members_and_rows_without_a_surrogate() {
    // Direct unit on the production prefilter check (`prefilter_admits`),
    // not a re-implementation of it.
    let mut bitmap = SurrogateBitmap::new();
    bitmap.insert(Surrogate(2));

    let kept: Vec<_> = [Some(1), Some(2), Some(3), None]
        .into_iter()
        .filter(|surrogate| prefilter_admits(&bitmap, *surrogate))
        .collect();

    assert_eq!(kept, vec![Some(2)]);
}
