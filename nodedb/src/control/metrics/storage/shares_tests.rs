use super::*;

/// A share of `(group, database, tenant, bytes)` rows, every group at term 1.
fn share(rows: &[(u64, u64, u64, u64)]) -> StorageShare {
    let mut groups: BTreeMap<u64, GroupTotals> = BTreeMap::new();
    for (g, d, t, b) in rows {
        let group = groups.entry(*g).or_insert_with(|| GroupTotals {
            term: 1,
            totals: TenantTotals::new(),
        });
        group
            .totals
            .insert((DatabaseId::new(*d), TenantId::new(*t)), *b);
    }
    StorageShare {
        groups,
        led_vshards: vec![0, 1],
        sampled_at: Instant::now(),
    }
}

#[test]
fn totals_sum_per_database_and_per_tenant() {
    let s = share(&[(1, 0, 1, 6), (2, 0, 1, 4), (1, 0, 2, 5), (2, 7, 1, 3)]);
    assert_eq!(s.totals()[&(DatabaseId::new(0), TenantId::new(1))], 10);
    let databases = database_totals(&s.totals());
    assert_eq!(databases[&DatabaseId::new(0)], 15);
    assert_eq!(databases[&DatabaseId::new(7)], 3);
    let tenants = tenant_totals(&s.totals());
    assert_eq!(tenants[&TenantId::new(1)], 13);
    assert_eq!(tenants[&TenantId::new(2)], 5);
}

#[test]
fn publish_replaces_the_latest_share() {
    let shares = StorageShares::default();
    assert!(shares.latest().is_none());
    assert!(shares.publish(Arc::new(share(&[(1, 0, 1, 10)]))).is_none());
    let prior = shares
        .publish(Arc::new(share(&[(1, 0, 1, 20)])))
        .expect("prior share");
    assert_eq!(prior.totals().values().sum::<u64>(), 10);
    let latest = shares.latest().expect("latest share");
    assert_eq!(latest.totals().values().sum::<u64>(), 20);
}
