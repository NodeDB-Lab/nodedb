use super::*;

fn round_trip(spec: CalvinReplySpec) {
    let reply = CalvinReply::from(spec.clone());
    assert_eq!(CalvinReplySpec::from(&reply), spec);
}

#[test]
fn every_reply_shape_round_trips_through_its_spec() {
    round_trip(CalvinReplySpec::Count(vec![1, 2]));
    round_trip(CalvinReplySpec::Rows(vec![3]));
    round_trip(CalvinReplySpec::Frozen);
}
