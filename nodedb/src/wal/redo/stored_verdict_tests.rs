use super::*;

#[test]
fn a_verdict_round_trips_and_names_its_lsn() {
    for outcome in [
        BootVerdictOutcome::Passed,
        BootVerdictOutcome::Refused {
            final_refusal: true,
        },
    ] {
        let verdict = StoredVerdict { lsn: 12, outcome };
        let bytes = verdict.to_bytes().expect("encode");
        assert_eq!(
            StoredVerdict::from_bytes(12, &bytes).expect("decode"),
            verdict
        );
        assert!(StoredVerdict::from_bytes(13, &bytes).is_err());
    }
}
