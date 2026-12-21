use super::*;

#[test]
fn ord_matches_rendered_text_order() {
    let mut keys = [
        RagKey::Node("b".into()),
        RagKey::Row(Surrogate::new(10)),
        RagKey::Row(Surrogate::new(9)),
        RagKey::Unbound(3),
        RagKey::Node("10a".into()),
    ];
    keys.sort();
    let rendered: Vec<String> = keys.iter().map(|k| k.rendered().into_owned()).collect();
    let mut expected = rendered.clone();
    expected.sort();
    assert_eq!(rendered, expected);
}

/// Mixed digit counts sort as text ("10" before "9"), and a node name
/// equal to a decimal sorts beside it, apart from it.
#[test]
fn ord_matches_rendered_text_order_across_digit_counts() {
    let mut keys = vec![
        RagKey::Row(Surrogate::new(9)),
        RagKey::Row(Surrogate::new(10)),
        RagKey::Row(Surrogate::new(u32::MAX)),
        RagKey::Row(Surrogate::new(0)),
        RagKey::Node("9".into()),
        RagKey::Node("10".into()),
        RagKey::Unbound(9),
        RagKey::Unbound(10),
        RagKey::Unbound(u32::MAX),
    ];
    keys.sort();
    let rendered: Vec<String> = keys.iter().map(|k| k.rendered().into_owned()).collect();
    let mut expected = rendered.clone();
    expected.sort();
    assert_eq!(rendered, expected);
    let nine = keys
        .iter()
        .position(|k| *k == RagKey::Node("9".into()))
        .expect("node 9");
    assert_eq!(keys[nine + 1], RagKey::Row(Surrogate::new(9)));
}

#[test]
fn decimal_node_never_equals_an_equal_surrogate() {
    assert_ne!(RagKey::Node("7".into()), RagKey::Row(Surrogate::new(7)));
    assert_ne!(
        RagKey::Node("7".into()).cmp(&RagKey::Row(Surrogate::new(7))),
        Ordering::Equal
    );
}

#[test]
fn unbound_renders_the_unbound_sentinel() {
    assert_eq!(RagKey::Unbound(4).rendered(), "__unbound_4");
}

#[test]
fn of_hit_prefers_the_graph_node_name() {
    let s = Surrogate::new(5);
    assert_eq!(RagKey::of_hit(Some("a"), s), RagKey::Node("a".into()));
    assert_eq!(RagKey::of_hit(None, s), RagKey::Row(s));
}
