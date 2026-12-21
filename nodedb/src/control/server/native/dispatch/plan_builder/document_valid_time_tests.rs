use super::*;

fn bounds(from: Option<i64>, until: Option<i64>) -> TextFields {
    TextFields {
        valid_from_ms: from,
        valid_until_ms: until,
        ..Default::default()
    }
}

#[test]
fn the_interval_follows_the_insert_rule() {
    assert_eq!(
        requested_interval("c", &bounds(None, None)).ok(),
        Some(None)
    );
    assert!(matches!(
        requested_interval("c", &bounds(Some(100), Some(200))),
        Ok(Some(ValidInterval {
            from_ms: 100,
            until_ms: Some(200)
        }))
    ));
    assert!(matches!(
        requested_interval("c", &bounds(None, Some(200))),
        Err(crate::Error::BadRequest { .. })
    ));
    assert!(matches!(
        requested_interval("c", &bounds(Some(5), Some(5))),
        Err(crate::Error::DataException { .. })
    ));
}

#[test]
fn a_target_without_valid_time_refuses_any_bound() {
    refuse_put_bounds("c", KV_PUT, &bounds(None, None)).expect("no bound passes");
    for fields in [bounds(Some(1), None), bounds(None, Some(1))] {
        assert!(matches!(
            refuse_put_bounds("c", KV_PUT, &fields),
            Err(crate::Error::FeatureNotSupported { .. })
        ));
    }
}
