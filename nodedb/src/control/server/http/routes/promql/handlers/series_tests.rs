use super::*;

fn params(query: &str) -> PromParams {
    PromParams::from_request(Some(query), &HeaderMap::new(), &[]).unwrap()
}

#[test]
fn match_is_required() {
    assert!(series_reads(&params("start=0&end=1"), 0, 1).is_err());
}

#[test]
fn every_match_becomes_a_read() {
    let reads = series_reads(&params("match[]=up&match[]=down&start=0&end=1"), 0, 1).unwrap();
    assert_eq!(reads.len(), 2);
    assert_eq!((reads[0].min_ts, reads[0].max_ts), (0, 1000));
}

#[test]
fn unparseable_match_is_an_error() {
    assert!(series_reads(&params("match[]=sum(up)"), 0, 1).is_err());
}
