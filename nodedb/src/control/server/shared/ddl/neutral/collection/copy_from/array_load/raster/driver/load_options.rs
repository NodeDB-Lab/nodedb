// SPDX-License-Identifier: BUSL-1.1

//! The statement's GeoTIFF options in the form the load planner reads.

use nodedb_raster_load::{BandTarget, LoadOptions, PixelWindow};
use nodedb_sql::ddl_ast::statement::{CopyBand, CopyRasterOptions};

/// The planning options `options` carries. The transport options
/// (`CREDENTIAL`, `REQUESTER_PAYS`, `OVERVIEW`) and `ADOPT_METADATA` stay
/// with the server.
pub(crate) fn load_options(options: &CopyRasterOptions) -> LoadOptions {
    LoadOptions {
        bands: options.bands.as_ref().map(|bands| {
            bands
                .iter()
                .map(|band| match band {
                    CopyBand::Attr(name) => BandTarget::Attr(name.clone()),
                    CopyBand::Skip => BandTarget::Skip,
                })
                .collect()
        }),
        nodata: options.nodata,
        time_ms: options.time_ms,
        window: options.window.map(|w| PixelWindow {
            col0: w.x0,
            row0: w.y0,
            col1: w.x1,
            row1: w.y1,
        }),
    }
}

#[cfg(test)]
#[path = "load_options_tests.rs"]
mod tests;
