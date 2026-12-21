use super::*;

fn capped(max: u32) -> Limits {
    Limits {
        max_batch_size: Some(max),
        ..Limits::default()
    }
}

#[test]
fn no_cap_admits_any_count() {
    assert!(over_batch_limit(&Limits::default(), "max_batch_size(cells)", 1 << 40).is_none());
}

#[test]
fn a_count_at_the_cap_is_admitted() {
    assert!(over_batch_limit(&capped(10), "max_batch_size(cells)", 10).is_none());
}

#[test]
fn a_count_over_the_cap_names_the_limit_the_count_and_the_cap() {
    let error = over_batch_limit(&capped(10), "max_batch_size(cells)", 11).expect("over");
    assert!(matches!(
        error,
        crate::Error::LimitExceeded {
            limit_name: "max_batch_size(cells)",
            value: 11,
            max: 10,
        }
    ));
}
