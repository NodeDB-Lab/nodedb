use super::*;

#[test]
fn graph_leg_ranks_by_hop_then_surrogate() {
    let reached = [
        (Surrogate::new(9), 2),
        (Surrogate::new(4), 1),
        (Surrogate::new(2), 1),
    ];
    let ranked = graph_reached_to_ranked_keys(&reached);
    let keys: Vec<HybridFusionKey> = ranked.iter().map(|r| r.document_id).collect();
    assert_eq!(
        keys,
        vec![
            HybridFusionKey::for_surrogate(Surrogate::new(2)),
            HybridFusionKey::for_surrogate(Surrogate::new(4)),
            HybridFusionKey::for_surrogate(Surrogate::new(9)),
        ]
    );
    assert_eq!(ranked[0].rank, 0);
    assert_eq!(ranked[2].score, 2.0);
}
