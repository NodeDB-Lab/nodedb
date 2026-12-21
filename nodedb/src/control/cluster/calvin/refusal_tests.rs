use super::*;

#[test]
fn a_refusal_survives_the_round_trip() {
    let codes = [
        ErrorCode::RejectedConstraint {
            constraint: "primary_key_immutable".into(),
            detail: "UPDATE cannot change primary key 'id'".into(),
        },
        ErrorCode::RejectedConstraint {
            constraint: "not_null".into(),
            detail: "column 'v' is NOT NULL".into(),
        },
        ErrorCode::BalanceViolation {
            collection: "ledger".into(),
            detail: "debits exceed credits".into(),
        },
    ];
    for code in codes {
        let bytes = encode_refusal(&code).expect("encode");
        assert_eq!(
            decode_refusal(&bytes).expect("decode"),
            StageRefusal {
                code,
                sequences: None,
            }
        );
    }
}

fn sequences() -> RefusedSequences {
    RefusedSequences {
        database_id: DatabaseId::new(3),
        tenant_id: TenantId::new(7),
        effects: vec![
            FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 7,
            },
            FrozenSequenceEffect::Setval {
                name: "t".into(),
                value: 40,
            },
            FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 8,
            },
        ],
    }
}

#[test]
fn a_refusal_keeps_its_sequence_results_in_order() {
    let bytes = encode_refusal_with_sequences(&ErrorCode::DivisionByZero, Some(&sequences()))
        .expect("encode");
    assert_eq!(
        decode_refusal(&bytes).expect("decode"),
        StageRefusal {
            code: ErrorCode::DivisionByZero,
            sequences: Some(sequences()),
        }
    );
}

#[test]
fn sequence_results_survive_their_own_round_trip() {
    let bytes = encode_refused_sequences(&sequences()).expect("encode");
    assert_eq!(
        decode_refused_sequences(&bytes).expect("decode"),
        sequences()
    );
    assert!(matches!(
        decode_refused_sequences(&[0xde, 0xad]),
        Err(Error::Internal { .. })
    ));
}

#[test]
fn undecodable_bytes_are_an_internal_error() {
    assert!(matches!(
        decode_refusal(&[0xde, 0xad]),
        Err(Error::Internal { .. })
    ));
}
