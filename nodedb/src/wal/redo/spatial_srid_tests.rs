// SPDX-License-Identifier: BUSL-1.1

use super::*;

#[test]
fn a_payload_round_trips_and_no_other_shape_decodes() {
    let redo = SpatialSridRedo {
        collection: "places".into(),
        field: "loc".into(),
        srid: 3857,
    };
    let bytes = redo.encode().expect("encode");
    assert_eq!(SpatialSridRedo::decode(&bytes), Some(redo));
    assert!(crate::wal::TimeseriesSeriesCatalogRedo::decode(&bytes).is_none());
    assert!(crate::wal::decode_batch_record(&bytes).is_err());
}
