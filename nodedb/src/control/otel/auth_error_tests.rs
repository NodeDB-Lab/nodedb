use super::*;

#[test]
fn the_client_text_stays_the_same() {
    assert_eq!(
        OtelAuthError::MissingHeader.to_string(),
        "missing Authorization: Bearer <token> header"
    );
    assert_eq!(
        OtelAuthError::InvalidToken.to_string(),
        "invalid bearer token"
    );
}

#[test]
fn a_transport_refusal_keeps_its_cause_in_the_central_error() {
    let refusal = OtelAuthError::Transport(Box::new(crate::Error::BadRequest {
        detail: "cleartext refused".into(),
    }));
    assert_eq!(
        refusal.to_string(),
        crate::Error::BadRequest {
            detail: "cleartext refused".into(),
        }
        .to_string()
    );
    assert!(matches!(
        crate::Error::from(refusal),
        crate::Error::BadRequest { .. }
    ));
}
