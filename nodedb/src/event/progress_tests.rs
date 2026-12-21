use super::*;

#[test]
fn the_counter_keeps_the_highest_sequence() {
    let progress = CoreEmitProgress::new();
    assert_eq!(progress.emitted(), 0);
    progress.note_emitted(3);
    progress.note_emitted(2);
    assert_eq!(progress.emitted(), 3);
}
