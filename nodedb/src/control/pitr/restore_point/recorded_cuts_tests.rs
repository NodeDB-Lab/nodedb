use super::*;

fn cut(group_id: u64, barrier_index: u64, hlc: u64) -> RecordedCut {
    RecordedCut {
        group_id,
        barrier_index,
        hlc,
    }
}

#[test]
fn an_install_replaces_only_its_group() {
    let cuts = RecordedCuts::new();
    let start = cuts.generation();
    cuts.record(&[cut(1, 10, 100), cut(2, 5, 50)]);
    assert_ne!(cuts.generation(), start);
    assert_eq!(cuts.watermark_below(1, 11), Some(100));
    assert_eq!(cuts.watermark_below(1, 10), None, "the barrier's own place");

    let before = cuts.generation();
    cuts.replace_group(1, &[cut(1, 30, 300), cut(2, 9, 90)]);
    assert_ne!(cuts.generation(), before);
    assert_eq!(cuts.all(), [cut(1, 30, 300), cut(2, 5, 50)]);
}
