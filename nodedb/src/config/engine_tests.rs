use super::*;

#[test]
fn default_fractions_valid() {
    let cfg = EngineConfig::default();
    cfg.validate().unwrap();
    assert!(cfg.total_fraction() <= 1.0);
}

#[test]
fn default_covers_every_engine_with_a_positive_fraction() {
    let cfg = EngineConfig::default();
    for &engine in EngineId::ALL {
        assert!(
            cfg.fraction_for(engine) > 0.0,
            "{engine} has a non-positive default budget fraction"
        );
    }
}

#[test]
fn over_budget_rejected() {
    let cfg = EngineConfig {
        vector_budget_fraction: 0.90,
        ..EngineConfig::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn negative_budget_rejected() {
    let cfg = EngineConfig {
        crdt_budget_fraction: -0.1,
        ..EngineConfig::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn zero_budget_rejected() {
    let cfg = EngineConfig {
        kv_budget_fraction: 0.0,
        ..EngineConfig::default()
    };
    assert!(
        cfg.validate().is_err(),
        "a zero budget would put the engine at Emergency pressure"
    );
}

#[test]
fn byte_budgets_cover_every_engine() {
    let cfg = EngineConfig::default();
    let budgets = cfg.to_byte_budgets(1024 * 1024 * 1024); // 1 GiB
    for &engine in EngineId::ALL {
        assert!(budgets.get(engine) > 0, "{engine} has a zero byte budget");
    }
    let one_gib = 1024.0 * 1024.0 * 1024.0;
    assert_eq!(
        budgets.get(EngineId::Vector),
        (one_gib * cfg.vector_budget_fraction) as usize
    );
    assert!(budgets.total() <= 1024 * 1024 * 1024);
}

#[test]
fn missing_toml_keys_fall_back_to_defaults() {
    // An empty `[engines]` table — every field comes from `Default`.
    let cfg: EngineConfig = toml::from_str("").unwrap();
    cfg.validate().unwrap();
    let defaults = EngineConfig::default();
    for &engine in EngineId::ALL {
        assert_eq!(cfg.fraction_for(engine), defaults.fraction_for(engine));
    }
}
