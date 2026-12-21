use super::*;

#[test]
fn no_bound_keeps_the_stored_interval() {
    assert_eq!(
        delta_valid_time("c", false, None, None),
        Ok(ValidTimeChange::default())
    );
    assert_eq!(
        delta_valid_time("c", true, None, None),
        Ok(ValidTimeChange::default())
    );
}

#[test]
fn a_bitemporal_collection_takes_the_interval() {
    assert_eq!(
        delta_valid_time("c", true, Some(100), Some(200)),
        Ok(ValidTimeChange {
            from_ms: Some(100),
            until_ms: Some(200)
        })
    );
    assert_eq!(
        delta_valid_time("c", true, Some(100), None),
        Ok(ValidTimeChange {
            from_ms: Some(100),
            until_ms: Some(i64::MAX)
        })
    );
}

#[test]
fn an_invalid_interval_is_refused() {
    assert!(matches!(
        delta_valid_time("c", true, None, Some(200)),
        Err(ValidTimeWriteError::UntilWithoutFrom { .. })
    ));
    assert!(matches!(
        delta_valid_time("c", true, Some(200), Some(200)),
        Err(ValidTimeWriteError::EmptyInterval { .. })
    ));
    assert!(matches!(
        delta_valid_time("c", false, Some(100), Some(200)),
        Err(ValidTimeWriteError::NotBitemporal { .. })
    ));
}
