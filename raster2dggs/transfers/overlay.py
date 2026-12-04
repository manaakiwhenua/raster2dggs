"""
Raster overlay context for --transfer overlay_weighted, overlay_mode, mass_preserve.

_OverlayIndexer holds all shared state (raster path, indexer config) and exposes
process_window, called once per raster window in a Stage 1 worker process.

exactextract reads from the full raster path for every polygon batch, so a cell
whose polygon spans multiple raster windows always receives correct combined stats.
Window boundaries affect only which batch discovers each cell; Stage 2 dedup
(parent_groupby_nn) handles any duplicates.
"""

from __future__ import annotations

import dataclasses
import logging
import math
import os
import tempfile
import warnings
from collections.abc import Callable
from typing import Any

import antimeridian
import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyproj
import rasterio as rio
from exactextract import exact_extract
from exactextract.raster import RasterioRasterSource
from rasterio.warp import transform as warp_transform
from rasterio.warp import transform_bounds
from shapely.geometry import Polygon, shape

import raster2dggs.constants as const
from raster2dggs.frames import with_columns
from raster2dggs.histogram import HistogramSpec, build_histogram, histogram_struct_type
from raster2dggs.interfaces import IRasterIndexer
from raster2dggs.profiling import PROFILER

LOGGER = logging.getLogger(__name__)

_FRAC_STRUCT_TYPE = pa.struct(
    [
        pa.field("classes", pa.list_(pa.int64())),
        pa.field("fractions", pa.list_(pa.float64())),
    ]
)


def _frac_pairs(frac_arr, unique_arr, scale=1.0, decimals=None):
    """Return {"classes": [...], "fractions": [...]} sorted by class, or None if no valid pixels.

    scale: multiply each fraction by this value so fractions represent the fraction of the
    total cell area covered by each class, not just the fraction of valid pixels.
    """
    if frac_arr is None or unique_arr is None or len(frac_arr) == 0:
        return None
    if scale <= 0.0:
        return None
    pairs = sorted(zip(unique_arr.tolist(), frac_arr.tolist(), strict=True))
    fracs = [v * scale for _, v in pairs]
    if decimals is not None:
        fracs = [round(f, decimals) for f in fracs]
    return {"classes": [k for k, _ in pairs], "fractions": fracs}


def _pa_elem_type(numpy_dtype_str: str, decimals) -> pa.DataType:
    if decimals is not None and decimals <= 0:
        return pa.int64()
    if decimals is not None:
        return pa.float64()
    return pa.from_numpy_dtype(numpy_dtype_str)


def _build_collect_table(
    result_df: pd.DataFrame,
    band_cols: list,
    src_dtypes: tuple,
    selected_indices: tuple,
    out: str,
    decimals,
    hist_spec: HistogramSpec | None = None,
) -> pa.Table:
    """Build a PyArrow Table for --overlay --list or --overlay --histogram output."""
    arrays = {}
    for col in result_df.columns:
        if col not in band_cols:
            # Pass the Series, not .tolist(): a list of Python ints makes
            # PyArrow infer int64, which overflows for cell IDs that use the
            # full 64 bits (A5 at any resolution, S2 on faces 4 and 5).
            arrays[col] = pa.array(result_df[col])
    for idx, col in zip(selected_indices, band_cols, strict=True):
        if out == const.OutputSchema.LIST:
            elem_type = _pa_elem_type(src_dtypes[idx - 1], decimals)
            arrays[col] = pa.array(result_df[col].tolist(), type=pa.list_(elem_type))
        else:
            hist_type = histogram_struct_type(hist_spec, decimals, src_dtypes[idx - 1])
            arrays[col] = pa.array(result_df[col].tolist(), type=hist_type)
    return pa.table(arrays)


def _build_frac_table(result_df: pd.DataFrame, band_cols: list) -> pa.Table:
    """Build a PyArrow Table with struct<classes, fractions> columns for fraction_cover output."""
    arrays = {}
    for col in result_df.columns:
        if col in band_cols:
            arrays[col] = pa.array(result_df[col].tolist(), type=_FRAC_STRUCT_TYPE)
        else:
            # See _build_collect_table: .tolist() would overflow int64 for
            # full-width uint64 cell IDs.
            arrays[col] = pa.array(result_df[col])
    return pa.table(arrays)


def _fix_antimeridian(poly):
    """Return poly unchanged, or a split MultiPolygon if it crosses ±180°.

    Shapely polygons for DGGS cells that straddle the antimeridian mix +179° and
    -179° coordinates, making the polygon appear ~360° wide.  antimeridian.fix_shape
    splits it cleanly at ±180°; exactextract handles MultiPolygon as a single feature.
    """
    if poly.bounds[2] - poly.bounds[0] <= 180:
        return poly
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fixed = antimeridian.fix_shape(poly, fix_winding=True)
    return shape(fixed)


class _MaskedRasterSource(RasterioRasterSource):
    """exactextract raster source that honours the GDAL dataset mask.

    exactextract's own sources return numpy masked arrays for masked pixels,
    but exactextract 0.3 ignores the mask for some partially-masked windows
    (observed: a 7x7 uint8 window with 42 masked pixels read as fully valid,
    while fully-masked and other partially-masked windows were fine). NaN in
    a float array is handled reliably, so masked pixels -- declared nodata and
    alpha/mask bands alike, via rasterio's masked read -- become NaN here.
    """

    def nodata_value(self):
        # Nodata pixels are already NaN; declaring the value as well would
        # compare an integer against a float array.
        return None

    def read_window(self, x0, y0, nx, ny):
        arr = super().read_window(x0, y0, nx, ny)
        if not np.ma.isMaskedArray(arr):
            return arr
        # The narrowest float that holds every value of the source dtype
        # exactly: float32 has a 24-bit significand, so it is exact for 8- and
        # 16-bit integers (and float32 itself); wider integers need float64.
        dtype = (
            np.float32
            if arr.dtype.itemsize <= 2 or arr.dtype == np.float32
            else np.float64
        )
        return np.ma.filled(arr.astype(dtype), np.nan)


class _RawRasterSource(RasterioRasterSource):
    """exactextract raster source that ignores the GDAL dataset mask (--no-mask):
    pixel values are read as stored, and only the declared nodata value (via
    the inherited nodata_value) marks a pixel invalid."""

    def read_window(self, x0, y0, nx, ny):
        from rasterio.windows import Window

        arr = self.ds.read(self.band_idx, window=Window(x0, y0, nx, ny), masked=False)
        if self.scaled:
            if issubclass(arr.dtype.type, np.integer):
                arr = arr.astype(np.float64)
            arr = arr * self.scale + self.offset
        return arr


def _band_name(ds: rio.DatasetReader, i: int) -> str | None:
    # Named the way exactextract names bands read from a path (``band_{i}``,
    # or unnamed for a single-band raster) so column renaming is unchanged.
    return f"band_{i}" if ds.count > 1 else None


def masked_raster_sources(ds: rio.DatasetReader, indices) -> list:
    """Per-band exactextract sources for ``indices`` (1-based) that honour the
    dataset mask (masked pixels read as NaN)."""
    return [_MaskedRasterSource(ds, i, name=_band_name(ds, i)) for i in indices]


def raw_raster_sources(ds: rio.DatasetReader, indices) -> list:
    """Per-band exactextract sources for ``indices`` (1-based) that ignore the
    dataset mask (raw pixel values; declared nodata only)."""
    return [_RawRasterSource(ds, i, name=_band_name(ds, i)) for i in indices]


@dataclasses.dataclass(repr=False)
class _OverlayIndexer:
    """Shared context for --transfer overlay_weighted / overlay_mode / mass_preserve.

    Instantiate once per worker process; call ctx.process_window per window.
    """

    raster_input: str
    indexer: IRasterIndexer
    resolution: int
    parent_res: int
    selected_labels: tuple
    selected_indices: tuple
    nodata_policy: str
    emit_nodata_value: Any | None
    write_result: Callable
    op: const.Op
    out: const.OutputSchema = const.OutputSchema.VALUE
    min_valid_coverage: float = 0.0
    decimals: int | None = None
    hist_spec: HistogramSpec | None = None
    # Paths to temp rasters built elsewhere. Supplying them makes this context
    # attach to existing files rather than build its own, which is how worker
    # processes avoid each rebuilding a raster-sized weights or mask file. Files
    # arriving this way belong to whoever created them and are not cleaned up
    # here.
    shared_weights_path: str | None = None
    shared_coverage_mask_path: str | None = None
    # Whether GDAL dataset masks (alpha / mask bands) count as nodata. When the
    # source has one, raster_source replaces raster_input as what exactextract
    # reads: masked_raster_sources(...) with --mask, raw_raster_sources(...)
    # with --no-mask. None means "use raster_input".
    use_mask: bool = True
    raster_source: Any = None

    def __post_init__(self):
        # mass_preserve (sum) must not filter by coverage — partial sums are correct
        # values representing partial mass, not missing data. Filtering would break
        # the conservation property the transfer is designed to enforce.
        self._apply_coverage_threshold = (
            self.min_valid_coverage > 0.0 and self.op != const.Op.SUM
        )
        if self.min_valid_coverage > 0.0 and self.op == const.Op.SUM:
            LOGGER.warning(
                "--valid-coverage-threshold has no effect with --transfer mass_preserve "
                "(partial sums are correct values; filtering them would break mass conservation)"
            )

        self._geodesic_weights_path = None
        # Temp files created by this instance, and therefore deleted by it.
        self._own_temp_paths: list[str] = []
        with rio.open(self.raster_input, sharing=False) as src:
            self._src_crs = src.crs
            self._src_transform = src.transform
            self._src_band_count = src.count
            self._src_dtypes = src.dtypes

            wants_area_weighted_hist = (
                self.op == const.Op.VALUES
                and self.hist_spec is not None
                and self.hist_spec.weight == const.HistWeight.AREA
            )
            if (
                (self.op == const.Op.MEAN and src.crs.is_geographic)
                or self.op == const.Op.WSUM
                or wants_area_weighted_hist
            ):
                # Pixel-area weights raster for exactextract weighted_mean / weighted_sum,
                # or as the per-pixel area weight for --hist-weight area.
                # For geographic CRS: geodesic area varies by row (latitude); use pyproj.
                # For projected CRS (wsum only): pixel area is constant from the transform.
                if self.shared_weights_path is not None:
                    self._geodesic_weights_path = self.shared_weights_path
                else:
                    T = src.transform
                    if src.crs.is_geographic:
                        geod = pyproj.CRS(src.crs.to_wkt()).get_geod()
                        areas = np.empty((src.height, src.width), dtype=np.float64)
                        lon_left, lon_right = T.c, T.c + T.a
                        for r in range(src.height):
                            lat_top = T.f + r * T.e
                            lat_bot = T.f + (r + 1) * T.e
                            area, _ = geod.polygon_area_perimeter(
                                [lon_left, lon_right, lon_right, lon_left],
                                [lat_top, lat_top, lat_bot, lat_bot],
                            )
                            areas[r, :] = abs(area)
                    else:
                        areas = np.full(
                            (src.height, src.width),
                            abs(T.a * T.e),
                            dtype=np.float64,
                        )
                    wgt_profile = {
                        "driver": "GTiff",
                        "height": src.height,
                        "width": src.width,
                        "count": 1,
                        "dtype": "float64",
                        "crs": src.crs,
                        "transform": src.transform,
                        "nodata": None,
                    }
                    with tempfile.NamedTemporaryFile(
                        suffix=".tif", delete=False
                    ) as tmp:
                        self._geodesic_weights_path = tmp.name
                    self._own_temp_paths.append(self._geodesic_weights_path)
                    with rio.open(
                        self._geodesic_weights_path, "w", **wgt_profile
                    ) as dst:
                        dst.write(areas[np.newaxis])
                    LOGGER.debug(
                        "Pixel area weights computed for %s (%.0f–%.0f units²/pixel)",
                        src.crs.to_string(),
                        areas.min(),
                        areas.max(),
                    )

            if self._apply_coverage_threshold or self.op == const.Op.FRAC:
                # Densified boundary polygon of the raster footprint in WGS84.
                # Sampling n_edge points per edge (in pixel space) and reprojecting
                # them all correctly captures curved boundaries for projected CRS
                # rasters (e.g. UTM). Using box(*transform_bounds(...)) — 4 corners
                # only — overestimates the footprint near edge midpoints: for UTM the
                # bottom boundary bows south at the corners but the bbox extends to
                # that latitude everywhere, so cells just south of the bottom-centre
                # appear inside the bbox and receive raster_fracs ≈ 1.0 even when
                # they overlap almost no actual raster pixels.
                n_edge = 100
                h, w = src.height, src.width
                perim_row = np.concatenate(
                    [
                        np.full(n_edge, h),  # bottom: left → right
                        np.linspace(h, 0, n_edge),  # right:  bottom → top
                        np.zeros(n_edge),  # top:    right → left
                        np.linspace(0, h, n_edge),  # left:   top → bottom
                    ]
                )
                perim_col = np.concatenate(
                    [
                        np.linspace(0, w, n_edge),  # bottom
                        np.full(n_edge, w),  # right
                        np.linspace(w, 0, n_edge),  # top
                        np.zeros(n_edge),  # left
                    ]
                )
                xs, ys = rio.transform.xy(
                    src.transform, perim_row, perim_col, offset="ul"
                )
                lons, lats = warp_transform(src.crs, "EPSG:4326", list(xs), list(ys))
                self._raster_footprint_wgs84 = Polygon(zip(lons, lats, strict=True))

                # Build a per-band binary validity mask (1.0=valid, 0.0=nodata) written
                # to a real temp file so exactextract can compute mean(mask) = valid data
                # fraction within the raster-overlapping area.  Multiplied by the
                # raster-extent coverage fraction in process_window to give the true
                # valid fraction relative to the full cell area.
                # The mask has no nodata value so 0.0 values are treated as real data.
                # A real file (not /vsimem/) avoids spurious GDAL "ERROR 4: No such file
                # or directory" messages from PAM auxiliary-file lookups on vsimem paths.
                if self.shared_coverage_mask_path is not None:
                    self._coverage_mask_path = self.shared_coverage_mask_path
                else:
                    mask_profile = src.profile.copy()
                    mask_profile.update(dtype="float32", nodata=None)
                    with tempfile.NamedTemporaryFile(
                        suffix=".tif", delete=False
                    ) as tmp:
                        self._coverage_mask_path = tmp.name
                    self._own_temp_paths.append(self._coverage_mask_path)
                    if self.use_mask:
                        # A masked read honours declared nodata and any alpha /
                        # mask band. data.mask is scalar False when nothing is
                        # masked; broadcast to (bands, height, width).
                        data = src.read(masked=True)
                        validity = ~np.broadcast_to(data.mask, data.shape)
                    else:
                        # --no-mask: only the declared nodata value counts.
                        data = src.read()
                        validity = np.ones(data.shape, dtype=bool)
                        for b, nd in enumerate(src.nodatavals):
                            if nd is None:
                                continue
                            validity[b] = ~(
                                np.isnan(data[b]) if np.isnan(nd) else data[b] == nd
                            )
                    with rio.open(self._coverage_mask_path, "w", **mask_profile) as dst:
                        dst.write(validity.astype(np.float32))
            else:
                self._raster_footprint_wgs84 = None
                self._coverage_mask_path = None

        # exactextract column naming:
        #   unweighted: "{op}" (single-band) or "band_{i}_{op}" (multi-band)
        #   weighted:   "weighted_{op}" (single-band) or "band_{i}_weight_weighted_{op}" (multi-band)
        # Only MEAN/WSUM use the weighted-aggregate op names above -- a weights
        # raster built for --hist-weight area (op VALUES) uses plain "values"/
        # "coverage"/"weights" column names instead, handled separately below.
        if self._geodesic_weights_path is not None and self.op in (
            const.Op.MEAN,
            const.Op.WSUM,
        ):
            weighted_agg = (
                "weighted_sum" if self.op == const.Op.WSUM else "weighted_mean"
            )
            if self._src_band_count == 1:
                self._col_rename = {weighted_agg: self.selected_labels[0]}
            else:
                self._col_rename = {
                    f"band_{idx}_weight_{weighted_agg}": label
                    for idx, label in zip(
                        self.selected_indices, self.selected_labels, strict=True
                    )
                }
        elif self._src_band_count == 1:
            self._col_rename = {self.op: self.selected_labels[0]}
        else:
            self._col_rename = {
                f"band_{idx}_{self.op}": label
                for idx, label in zip(
                    self.selected_indices, self.selected_labels, strict=True
                )
            }

    def shared_temp_paths(self) -> dict:
        """The temp rasters this context built, as constructor keywords.

        Passing these to another context makes it reuse the files instead of
        rebuilding them, which for a raster-sized weights or mask file is the
        difference between building it once and once per worker.
        """
        return {
            "shared_weights_path": self._geodesic_weights_path,
            "shared_coverage_mask_path": self._coverage_mask_path,
        }

    def _cleanup_temp_files(self):
        # Only files this instance created: a context that attached to paths
        # built elsewhere must leave them alone, or the first such context to be
        # collected deletes rasters the others are still reading.
        for path_attr in ("_coverage_mask_path", "_geodesic_weights_path"):
            path = getattr(self, path_attr, None)
            if path is not None:
                if path in getattr(self, "_own_temp_paths", []):
                    try:
                        os.unlink(path)
                    except OSError:
                        pass  # already gone, or interpreter shutting down
                    self._own_temp_paths.remove(path)
                setattr(self, path_attr, None)

    def close(self):
        self._cleanup_temp_files()

    def __del__(self):
        try:
            self.close()
        except Exception:
            # Suppress destructor-time errors (e.g., interpreter shutdown), but keep
            # a debug trace for troubleshooting.
            LOGGER.debug(
                "Ignoring exception during _OverlayIndexer.__del__", exc_info=True
            )

    def process_window(self, window):
        """Compute overlay stats for all DGGS cells overlapping this raster window."""
        bounds = rio.windows.bounds(window, self._src_transform)
        min_lon, min_lat, max_lon, max_lat = transform_bounds(
            self._src_crs, "EPSG:4326", *bounds
        )

        # Cells overlapping the window bbox but not actual raster data return
        # NaN from exactextract and are dropped by the nodata policy, on both
        # enumeration paths below.
        if self.indexer.SUPPORTS_OVERLAP_ENUMERATION:
            # Exact: every cell whose polygon meets the window bbox, so no
            # padding is needed to capture cells straddling the window edge.
            with PROFILER.phase("stage1.cells_in_bbox"):
                cells = list(
                    self.indexer.cells_overlapping_bbox(
                        min_lon, min_lat, max_lon, max_lat, self.resolution
                    )
                )
        else:
            # Expand so that cells touching the window edge are captured.
            # cells_in_bbox is centre-based: a cell whose polygon overlaps this window
            # but whose centre is just outside would be missed without a buffer.
            # The buffer must be at least one cell circumradius in all directions.
            # For H3 hexagons, circumradius R ≈ 0.62 * sqrt(area_m2); sqrt(area_m2)
            # gives ~1.6 R — a comfortable margin.
            # Latitude degrees are ~constant (111 195 m/°); longitude degrees shrink
            # by cos(lat), so we correct the longitude pad to keep the buffer uniform
            # in metres.  Clamped to cos(lat) ≥ 0.1 (≈ 84° lat) to avoid blowup at poles.
            cx = (min_lon + max_lon) / 2
            cy = (min_lat + max_lat) / 2
            area_m2 = self.indexer.cell_area_m2(self.resolution, cy, cx)
            lat_pad = math.sqrt(area_m2) / const.WGS84_APPROX_DISTANCE_DEG_M
            lon_pad = lat_pad / max(math.cos(math.radians(cy)), 0.1)
            min_lon = max(-180.0, min_lon - lon_pad)
            max_lon = min(180.0, max_lon + lon_pad)
            min_lat = max(-90.0, min_lat - lat_pad)
            max_lat = min(90.0, max_lat + lat_pad)

            with PROFILER.phase("stage1.cells_in_bbox"):
                cells = list(
                    self.indexer.cells_in_bbox(
                        min_lon, min_lat, max_lon, max_lat, self.resolution
                    )
                )
        if not cells:
            return None

        with PROFILER.phase("stage1.cell_polygons"):
            polygons = [
                _fix_antimeridian(p) for p in self.indexer.cells_to_polygons(cells)
            ]
        # WGS84 GDF for VCT shapely area computation (raster_fracs).
        # exactextract carries a positional feature id rather than the cell ID:
        # its pybind layer cannot cast uint64 cell values.
        gdf_wgs84 = gpd.GeoDataFrame(
            {"_fid": np.arange(len(cells), dtype=np.int32)},
            geometry=polygons,
            crs="EPSG:4326",
        )

        def _restore_cell_id(df: pd.DataFrame) -> pd.DataFrame:
            cell_ids = self.indexer.cell_array([cells[i] for i in df["_fid"]])
            return with_columns(df.drop(columns=["_fid"]), {"_cell_id": cell_ids})

        # exactextract does not reliably reproject features to the raster CRS itself;
        # reproject explicitly so intersections are computed in the correct coordinate space.
        gdf = gdf_wgs84.to_crs(self._src_crs)

        is_frac = self.op == const.Op.FRAC
        is_collect = self.op == const.Op.VALUES
        is_geodesic = self._geodesic_weights_path is not None
        is_area_weighted_hist = (
            is_collect
            and self.hist_spec is not None
            and self.hist_spec.weight == const.HistWeight.AREA
        )
        weighted_agg = "weighted_sum" if self.op == const.Op.WSUM else "weighted_mean"
        if is_frac:
            main_ops = ["frac", "unique"]
        elif is_collect:
            # Collect ops (--overlay list/histogram) always use exactextract's plain
            # "values"/"coverage"/"weights" array ops -- never the weighted-aggregate
            # op names below, even when a weights raster exists for area weighting.
            main_ops = (
                ["values", "coverage", "weights"]
                if is_area_weighted_hist
                else ["values"]
            )
        elif is_geodesic:
            main_ops = [weighted_agg]
        else:
            main_ops = [str(self.op)]
        rast = (
            self.raster_source if self.raster_source is not None else self.raster_input
        )
        with PROFILER.phase("stage1.exactextract"):
            if is_geodesic:
                result_df = exact_extract(
                    rast,
                    gdf,
                    main_ops,
                    weights=self._geodesic_weights_path,
                    include_cols="_fid",
                    output="pandas",
                )
            else:
                result_df = exact_extract(
                    rast,
                    gdf,
                    main_ops,
                    include_cols="_fid",
                    output="pandas",
                )
            result_df = _restore_cell_id(result_df)

        valid_frac_by_band = {}
        if is_frac or self._apply_coverage_threshold:
            # mean(mask) = valid_frac within the raster-overlapping area, scaled by
            # raster_frac so area outside the raster also counts against coverage.
            # For frac semantics: scales per-class fractions so they represent fraction
            # of the total cell area, not fraction of valid pixels (which would always
            # sum to 1.0 regardless of how much of the cell is nodata or outside raster).
            # For threshold: used to null cells below min_valid_coverage.
            with PROFILER.phase("stage1.exactextract"):
                cov_df = _restore_cell_id(
                    exact_extract(
                        self._coverage_mask_path,
                        gdf,
                        ["mean"],
                        include_cols="_fid",
                        output="pandas",
                    )
                ).set_index("_cell_id")

            raster_fracs = pd.Series(
                [
                    (
                        min(
                            1.0,
                            poly.intersection(self._raster_footprint_wgs84).area
                            / poly.area,
                        )
                        if poly.area > 0
                        else 0.0
                    )
                    for poly in gdf_wgs84.geometry
                ],
                index=pd.Index(self.indexer.cell_array(cells), name="_cell_id"),
            )

            result_df = result_df.set_index("_cell_id")
            for idx in self.selected_indices:
                if self._src_band_count == 1:
                    vf = cov_df["mean"] * raster_fracs
                    if is_collect:
                        main_col = "values"
                    else:
                        main_col = weighted_agg if is_geodesic else self.op
                    unique_col = "unique"
                else:
                    vf = cov_df[f"band_{idx}_mean"] * raster_fracs
                    if is_collect:
                        main_col = f"band_{idx}_values"
                    else:
                        main_col = (
                            f"band_{idx}_weight_{weighted_agg}"
                            if is_geodesic
                            else f"band_{idx}_{self.op}"
                        )
                    unique_col = f"band_{idx}_unique"
                valid_frac_by_band[idx] = vf
                if self._apply_coverage_threshold:
                    result_df[main_col] = result_df[main_col].where(
                        vf >= self.min_valid_coverage, other=None
                    )
                    if is_frac:
                        result_df[unique_col] = result_df[unique_col].where(
                            vf >= self.min_valid_coverage, other=None
                        )
            result_df = with_columns(
                result_df.reset_index(drop=True),
                {"_cell_id": result_df.index.to_numpy()},
                first=True,
            )

        band_cols = list(self.selected_labels)
        # The struct, list and histogram columns built per band below, joined
        # on together once every band is done.
        built = {}

        if is_frac:
            # Merge parallel frac/unique arrays into sorted struct pairs, scaling
            # each fraction by valid_frac so fractions represent fraction of the
            # total cell area covered by each class.
            for idx, label in zip(
                self.selected_indices, self.selected_labels, strict=True
            ):
                fc = "frac" if self._src_band_count == 1 else f"band_{idx}_frac"
                uc = "unique" if self._src_band_count == 1 else f"band_{idx}_unique"
                vf_values = (
                    valid_frac_by_band[idx].reindex(result_df["_cell_id"]).values
                )
                built[label] = [
                    _frac_pairs(f, u, scale=s, decimals=self.decimals)
                    for f, u, s in zip(
                        result_df[fc], result_df[uc], vf_values, strict=True
                    )
                ]
            result_df = with_columns(result_df[["_cell_id"]], built)

            nd_mask = (
                result_df[band_cols]
                .apply(
                    lambda col: col.map(lambda x: x is None or len(x["classes"]) == 0)
                )
                .any(axis=1)
            )
        elif is_collect:
            cell_areas_by_id = None
            if (
                self.hist_spec is not None
                and self.hist_spec.normalize == const.HistNormalize.CELL_AREA
            ):
                lons, lats = self.indexer.cells_to_lonlat_arrays(result_df["_cell_id"])
                cell_areas_by_id = {
                    cid: self.indexer.cell_area_m2(self.resolution, lat, lon)
                    for cid, lat, lon in zip(
                        result_df["_cell_id"], lats, lons, strict=True
                    )
                }
            for idx, label in zip(
                self.selected_indices, self.selected_labels, strict=True
            ):
                vc = "values" if self._src_band_count == 1 else f"band_{idx}_values"
                raw = result_df[vc]
                if self.out == const.OutputSchema.LIST:
                    built[label] = [
                        (
                            (
                                sorted(round(v, self.decimals) for v in arr.tolist())
                                if self.decimals is not None
                                else sorted(arr.tolist())
                            )
                            if arr is not None and len(arr) > 0
                            else None
                        )
                        for arr in raw
                    ]
                else:
                    if is_area_weighted_hist:
                        cc = (
                            "coverage"
                            if self._src_band_count == 1
                            else f"band_{idx}_coverage"
                        )
                        wc = (
                            "weights"
                            if self._src_band_count == 1
                            else f"band_{idx}_weights"
                        )
                        weight_arrs = [
                            (
                                (c * w)
                                if (arr is not None and c is not None and w is not None)
                                else None
                            )
                            for arr, c, w in zip(
                                raw, result_df[cc], result_df[wc], strict=True
                            )
                        ]
                    else:
                        weight_arrs = [None] * len(raw)
                    built[label] = [
                        build_histogram(
                            arr,
                            weights=wgt,
                            spec=self.hist_spec,
                            decimals=self.decimals,
                            cell_area=(
                                cell_areas_by_id.get(cid)
                                if cell_areas_by_id is not None
                                else None
                            ),
                        )
                        for arr, wgt, cid in zip(
                            raw, weight_arrs, result_df["_cell_id"], strict=True
                        )
                    ]
            result_df = with_columns(result_df[["_cell_id"]], built)

            nd_mask = (
                result_df[band_cols]
                .apply(lambda col: col.map(lambda x: x is None or len(x) == 0))
                .any(axis=1)
            )
        else:
            keep = ["_cell_id"] + [
                c for c in self._col_rename if c in result_df.columns
            ]
            result_df = result_df[keep].rename(columns=self._col_rename)

            nd_mask = result_df[band_cols].isna().any(axis=1)

        if self.nodata_policy.lower() == "omit":
            result_df = result_df[~nd_mask].reset_index(drop=True)
        else:
            if is_frac or is_collect:
                # No scalar fill value makes sense for struct/list columns; emit None.
                for col in band_cols:
                    result_df.loc[nd_mask, col] = None
            else:
                fill = (
                    self.emit_nodata_value
                    if self.emit_nodata_value is not None
                    else np.nan
                )
                for col in band_cols:
                    result_df.loc[nd_mask, col] = np.nan if pd.isna(fill) else fill

        if result_df.empty:
            return None

        index_col = self.indexer.index_col(self.resolution)
        partition_col = self.indexer.partition_col(self.parent_res)
        result_cells = result_df["_cell_id"].tolist()
        with PROFILER.phase("stage1.parent_cells"):
            parents = self.indexer.cell_array(
                self.indexer.single_parent_cells(result_cells, self.parent_res)
            )
        result_df = with_columns(
            result_df.drop(columns=["_cell_id"]),
            {index_col: self.indexer.cell_array(result_cells), partition_col: parents},
        )

        if is_frac:
            table = _build_frac_table(result_df, band_cols)
        elif is_collect:
            table = _build_collect_table(
                result_df,
                band_cols,
                self._src_dtypes,
                self.selected_indices,
                self.out,
                self.decimals,
                hist_spec=self.hist_spec,
            )
        else:
            table = pa.Table.from_pandas(result_df, preserve_index=False)
        self.write_result(table, window)
        return None
