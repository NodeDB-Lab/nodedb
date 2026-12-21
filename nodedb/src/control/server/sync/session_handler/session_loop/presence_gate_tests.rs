use crate::types::DatabaseId;

use super::*;

#[test]
fn every_spelling_of_a_collection_names_one_shape_channel() {
    let db = DatabaseId::new(7);
    for sent in [
        "shape:orders",
        "shape:Orders",
        "shape:7/orders",
        "shape:7/ORDERS",
    ] {
        let ChannelName::Shape { collection } = classify_channel(db, sent) else {
            panic!("{sent} is a shape channel");
        };
        assert_eq!(shape_channel(&collection), "shape:orders", "{sent}");
    }
}

#[test]
fn a_foreign_or_malformed_shape_channel_is_invalid() {
    let db = DatabaseId::new(7);
    assert_eq!(classify_channel(db, "shape:8/orders"), ChannelName::Invalid);
    assert_eq!(classify_channel(db, "shape:a/b"), ChannelName::Invalid);
    assert_eq!(classify_channel(db, "shape:"), ChannelName::Invalid);
}

#[test]
fn a_label_channel_passes_as_sent() {
    assert_eq!(
        classify_channel(DatabaseId::DEFAULT, "doc:Orders/1"),
        ChannelName::Label
    );
}
