use super::*;

fn detail(error: crate::Error) -> String {
    match error {
        crate::Error::DataPlane(ErrorCode::ProgramLimitExceeded { detail }) => detail,
        other => panic!("expected a program limit refusal, got {other:?}"),
    }
}

#[test]
fn an_image_at_the_limit_passes() {
    let image = vec![0u8; MAX_ROW_IMAGE_BYTES];
    check_row_images("orders", "o1", &[image.as_slice()]).expect("an image at the limit");
}

#[test]
fn an_image_over_the_limit_names_the_row_and_the_next_action() {
    let image = vec![0u8; MAX_ROW_IMAGE_BYTES + 1];
    let detail =
        detail(check_row_images("orders", "o1", &[image.as_slice()]).expect_err("refused"));
    assert!(detail.contains("'o1'"), "{detail}");
    assert!(detail.contains("'orders'"), "{detail}");
    assert!(
        detail.contains(&(MAX_ROW_IMAGE_BYTES + 1).to_string()),
        "{detail}"
    );
    assert!(
        detail.contains(&MAX_ROW_IMAGE_BYTES.to_string()),
        "{detail}"
    );
    assert!(detail.contains("smaller rows or as a blob"), "{detail}");
}

#[test]
fn an_old_event_image_over_the_limit_refuses() {
    let event = DocumentPutEvent {
        new_value: vec![1],
        old_value: Some(vec![0u8; MAX_OLD_EVENT_IMAGE_BYTES + 1]),
        valid_interval: (i64::MIN, i64::MAX),
    };
    check_installed_row("orders", "o1", &[1], &[1], &event).expect_err("refused");
}

/// A prior image that columns added since its row was stored grow past
/// the row limit still updates.
#[test]
fn a_prior_image_grown_by_added_columns_updates() {
    let event = DocumentPutEvent {
        new_value: vec![1],
        old_value: Some(vec![0u8; MAX_ROW_IMAGE_BYTES + 1]),
        valid_interval: (i64::MIN, i64::MAX),
    };
    check_installed_row("orders", "o1", &[1], &[1], &event).expect("within the prior limit");
}

#[test]
fn an_edge_refusal_names_the_part_over_the_limit() {
    let over = "x".repeat(MAX_ROW_IMAGE_BYTES + 1);
    let properties = vec![0u8; MAX_ROW_IMAGE_BYTES + 1];
    for (part, refusal) in [
        ("src", check_edge("people", &over, "knows", "b", &[])),
        ("label", check_edge("people", "a", &over, "b", &[])),
        ("dst", check_edge("people", "a", "knows", &over, &[])),
        (
            "properties",
            check_edge("people", "a", "knows", "b", &properties),
        ),
    ] {
        let detail = detail(refusal.expect_err("refused"));
        assert!(
            detail.starts_with(&format!("the {part} of edge")),
            "{detail}"
        );
        assert!(
            detail.contains(&(MAX_ROW_IMAGE_BYTES + 1).to_string()),
            "{detail}"
        );
    }
    check_edge("people", "a", "knows", "b", &[0u8; 16]).expect("a small edge");
}

#[test]
fn a_long_row_id_is_cut_in_the_refusal() {
    let id = "k".repeat(MAX_ROW_IMAGE_BYTES + 1);
    let detail = detail(check_row_images("orders", &id, &[]).expect_err("refused"));
    assert!(detail.len() < 512, "{detail}");
    assert!(detail.contains("shorter key"), "{detail}");
}
