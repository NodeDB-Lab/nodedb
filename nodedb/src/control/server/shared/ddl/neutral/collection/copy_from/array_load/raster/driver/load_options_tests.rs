use super::*;
use nodedb_sql::ddl_ast::statement::CopyWindow;

#[test]
fn planning_options_carry_over() {
    let options = CopyRasterOptions {
        bands: Some(vec![CopyBand::Attr("red".into()), CopyBand::Skip]),
        nodata: Some(-9999.0),
        time_ms: Some(1_700_000_000_000),
        window: Some(CopyWindow {
            x0: 1,
            y0: 2,
            x1: 3,
            y1: 4,
        }),
        ..Default::default()
    };
    assert_eq!(
        load_options(&options),
        LoadOptions {
            bands: Some(vec![BandTarget::Attr("red".into()), BandTarget::Skip]),
            nodata: Some(-9999.0),
            time_ms: Some(1_700_000_000_000),
            window: Some(PixelWindow {
                col0: 1,
                row0: 2,
                col1: 3,
                row1: 4,
            }),
        }
    );
    assert_eq!(
        load_options(&CopyRasterOptions::default()),
        LoadOptions::default()
    );
}
