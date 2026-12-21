use super::*;

#[test]
fn a_memory_refusal_names_the_size_the_limit_and_the_next_action() {
    let error = DriveError::Memory {
        needed: 300,
        refusal: nodedb_mem::MemError::BudgetExhausted {
            engine: nodedb_mem::EngineId::Array,
            requested: 300,
            available: 200,
            limit: 1000,
        },
    };
    let row = drive_refusal(error, &[], 64);
    assert_eq!(row.sqlstate, "53200");
    assert!(row.message.contains("300 more bytes"), "{}", row.message);
    assert!(row.message.contains("limit: 1000 bytes"), "{}", row.message);
    assert!(
        row.message.contains("load fewer sources"),
        "{}",
        row.message
    );
}

#[test]
fn each_class_maps_to_its_sqlstate() {
    let cases = [
        (RasterError::PixelScaleWithoutTiepoint, "22P04"),
        (RasterError::UnsupportedCompression { code: 7 }, "0A000"),
        (RasterError::GroundControlPoints, "0A000"),
        (
            RasterError::BlockTooLarge {
                needed_bytes: 1 << 30,
                limit_bytes: 1 << 26,
            },
            "54000",
        ),
        (RasterError::Io(std::io::Error::other("disk gone")), "58030"),
    ];
    for (error, code) in cases {
        let refusal = raster_refusal(&error, "/data/scene.tif", 1 << 26);
        assert_eq!(refusal.sqlstate, code, "{error}");
        assert_eq!(refusal.row, 0);
    }
}

#[test]
fn an_oversized_block_names_the_retile_command() {
    let error = RasterError::BlockTooLarge {
        needed_bytes: 8192,
        limit_bytes: 4096,
    };
    let refusal = raster_refusal(&error, "/data/scene.tif", 4096);
    assert!(
        refusal.message.contains("gdal_translate -co TILED=YES"),
        "{}",
        refusal.message
    );
}

#[test]
fn a_plan_refusal_keeps_its_row_and_class() {
    let row: RowError = RasterLoadError::NodataInNotNull {
        row: 9,
        attr: "red".into(),
        band: 1,
        pixel_row: 0,
        pixel_col: 8,
    }
    .into();
    assert_eq!((row.row, row.sqlstate), (9, "23502"));
}
