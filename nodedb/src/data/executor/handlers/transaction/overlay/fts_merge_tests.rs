use super::*;

/// A read at a cut sees the versions there. A transaction snapshot's own
/// staged write of a row wins over the row's version at the cut.
#[test]
fn a_cut_view_merges_under_the_staged_writes() {
    let doc = |id: u32, word: &str| StagedDoc {
        doc_id: Surrogate::new(id),
        tokens: vec![word.to_string()],
    };
    let mut cut_hidden = SurrogateBitmap::new();
    cut_hidden.insert(Surrogate::new(3));
    let at_cut = crate::engine::sparse::inverted::TextCutView {
        hidden: cut_hidden.clone(),
        docs: vec![doc(1, "old"), doc(2, "kept")],
    };
    let view = merge_cut_view(None, at_cut).expect("a cut view");
    assert!(view.hides(Surrogate::new(3)), "indexed after the cut");
    assert_eq!(view.docs().len(), 2);

    let staged = StagedView::new(SurrogateBitmap::new(), false, vec![doc(1, "mine")]);
    let at_cut = crate::engine::sparse::inverted::TextCutView {
        hidden: cut_hidden,
        docs: vec![doc(1, "old"), doc(2, "kept")],
    };
    let merged = merge_cut_view(Some(staged), at_cut).expect("merged");
    let tokens: Vec<&str> = merged.docs().iter().map(|d| d.tokens[0].as_str()).collect();
    assert_eq!(tokens, vec!["mine", "kept"], "the staged write wins");
    assert!(merged.hides(Surrogate::new(3)));
}

#[test]
fn staged_phrase_hits_respect_adjacency_and_eligibility() {
    let view = StagedView::new(
        SurrogateBitmap::new(),
        false,
        vec![
            StagedDoc {
                doc_id: Surrogate::new(1),
                tokens: vec!["quick".into(), "brown".into(), "fox".into()],
            },
            StagedDoc {
                doc_id: Surrogate::new(2),
                tokens: vec!["brown".into(), "quick".into(), "fox".into()],
            },
        ],
    );
    let phrase = vec!["brown".to_string(), "fox".to_string()];
    let hits = staged_phrase_hits(&view, &phrase, None);
    assert_eq!(hits, vec![(Surrogate::new(1), 0.5, false)]);

    let mut eligible = SurrogateBitmap::new();
    eligible.insert(Surrogate::new(2));
    assert!(staged_phrase_hits(&view, &phrase, Some(&eligible)).is_empty());
}
