import atexit
import contextlib
import dataclasses
import errno
import gc
import io
import json
import logging
import multiprocessing
import os
import shutil
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import click
import click_log
import dask
import dask.dataframe as dd
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pyproj
import rasterio as rio
import shapely
from rasterio.enums import ColorInterp, MaskFlags
from rasterio.errors import RasterioIOError
from rasterio.warp import transform_bounds
from tqdm import tqdm
from tqdm.dask import TqdmCallback

import raster2dggs.constants as const
import raster2dggs.histogram as histogram
import raster2dggs.indexerfactory as idxfactory
from raster2dggs import __version__
from raster2dggs.frames import consolidated, with_columns
from raster2dggs.interfaces import IRasterIndexer
from raster2dggs.profiling import PROFILER
from raster2dggs.transfers.assign_centers import _AssignCentersIndexer
from raster2dggs.transfers.interpolation import _SampleIndexer
from raster2dggs.transfers.overlay import (
    _OverlayIndexer,
    masked_raster_sources,
    raw_raster_sources,
)

LOGGER = logging.getLogger(__name__)
click_log.basic_config(LOGGER)


class ParentResolutionException(Exception):
    pass


def compute_pixel_area_m2(raster_input) -> tuple[float, float, float]:
    """
    Open the raster and return (pixel_area_m2, center_lat, center_lon).
    pixel_area_m2 is the mean pixel area: bounding-box geodesic area divided by pixel count.
    Bounds are projected to WGS84 for the area calculation.
    """
    with rio.open(raster_input, mode="r", sharing=False) as src:
        left, bottom, right, top = transform_bounds(src.crs, "EPSG:4326", *src.bounds)
        width, height = src.width, src.height

    bbox = shapely.geometry.box(left, bottom, right, top)
    area_m2, _ = pyproj.Geod(ellps="WGS84").geometry_area_perimeter(bbox)
    pixel_area_m2 = abs(area_m2) / (width * height)
    center_lat = (bottom + top) / 2
    center_lon = (left + right) / 2
    return pixel_area_m2, center_lat, center_lon


def resolve_resolution_mode(
    mode: str,
    dggs: str,
    raster_input,
    min_res: int,
    max_res: int,
    grid: str | None = None,
) -> int:
    """
    Inspect the raster and return the integer resolution best matching the requested mode.

    Modes (all iterate from coarsest to finest resolution):
      smaller-than-pixel  — first resolution where cell area <= pixel area
      larger-than-pixel   — last resolution where cell area >= pixel area
      min-diff            — resolution where |cell area - pixel area| is minimised
    """
    import raster2dggs.indexerfactory as idxfactory

    indexer = idxfactory.indexer_instance(dggs, grid)
    max_res = min(max_res, indexer.max_resolution or max_res)
    pixel_area_m2, center_lat, center_lon = compute_pixel_area_m2(raster_input)
    LOGGER.info(
        "Resolution mode '%s': pixel area=%.2f m², raster centre=(%.4f°N, %.4f°E)",
        mode,
        pixel_area_m2,
        center_lat,
        center_lon,
    )

    best_res = min_res
    min_area_diff = None

    for res in range(min_res, max_res + 1):
        cell_area = indexer.cell_area_m2(res, center_lat, center_lon)
        LOGGER.debug("  res %d: cell area=%.2f m²", res, cell_area)

        if mode == const.ResolutionMode.SMALLER_THAN_PIXEL:
            if cell_area <= pixel_area_m2:
                LOGGER.info("Auto-selected resolution %d (%s)", res, mode)
                return res

        elif mode == const.ResolutionMode.LARGER_THAN_PIXEL:
            if cell_area < pixel_area_m2:
                LOGGER.info("Auto-selected resolution %d (%s)", best_res, mode)
                return best_res
            best_res = res

        elif mode == const.ResolutionMode.MIN_DIFF:
            diff = abs(cell_area - pixel_area_m2)
            if min_area_diff is None or diff < min_area_diff:
                min_area_diff = diff
                best_res = res
            elif diff > min_area_diff:
                LOGGER.info("Auto-selected resolution %d (%s)", best_res, mode)
                return best_res

    LOGGER.info("Auto-selected resolution %d (%s, end of range)", best_res, mode)
    return best_res


def check_resolutions(resolution: int, parent_res: int) -> None:
    if parent_res is not None and not int(parent_res) < int(resolution):
        raise ParentResolutionException(
            f"Parent resolution ({parent_res}) must be less than target resolution ({resolution})"
        )


def resolve_input_path(raster_input: str | Path) -> str | Path:
    if not Path(raster_input).exists():
        # GDAL virtual filesystem paths (/vsicurl/, /vsis3/, chained forms
        # like /vsizip//vsicurl/...) have no URI scheme but are remote/virtual.
        if not (
            str(raster_input).startswith("/vsi") or urlparse(str(raster_input)).scheme
        ):
            LOGGER.warning(
                f"Input raster {raster_input} does not exist, and is not recognised as a remote URI"
            )
            raise FileNotFoundError(
                errno.ENOENT, os.strerror(errno.ENOENT), raster_input
            )
        # Quacks like a path to remote data
        raster_input = str(raster_input)
    else:
        raster_input = Path(raster_input)

    return raster_input


# GDAL virtual filesystems that read over the network, matched anywhere in
# the path so chained forms (/vsizip//vsicurl/...) count too.
_REMOTE_VSI_PREFIXES = (
    "/vsicurl",
    "/vsis3",
    "/vsigs",
    "/vsiaz",
    "/vsiadls",
    "/vsioss",
    "/vsiswift",
    "/vsihdfs",
    "/vsiwebhdfs",
)
_REMOTE_URI_SCHEMES = frozenset(
    {"http", "https", "ftp", "s3", "gs", "az", "adls", "oss", "swift", "hdfs"}
)

# GDAL's HTTP retry, applied for a remote input unless the environment sets
# it. It covers HTTP error codes and dropped connections; a 200 with an empty
# body is not an HTTP error and is left to the window retry.
_GDAL_HTTP_RETRY_DEFAULTS = {"GDAL_HTTP_MAX_RETRY": "5", "GDAL_HTTP_RETRY_DELAY": "2"}


def _is_remote_path(path: str | Path) -> bool:
    """True for a path GDAL reads over the network."""
    s = str(path)
    if any(prefix in s for prefix in _REMOTE_VSI_PREFIXES):
        return True
    return urlparse(s).scheme.lower() in _REMOTE_URI_SCHEMES


def _remote_sources(raster_input: str | Path) -> list[str]:
    """The network-read files behind an input: the input itself, or the
    remote sources of a local container such as a VRT. Listing a dataset's
    files reads its header only, not the sources."""
    if _is_remote_path(raster_input):
        return [str(raster_input)]
    with rio.open(raster_input, mode="r", sharing=False) as src:
        return [f for f in (src.files or []) if _is_remote_path(f)]


def _gdal_http_retry_options(remote: bool) -> dict[str, str]:
    """GDAL configuration for this run: HTTP retries for a remote input, for
    each option the caller has not set in the environment."""
    if not remote:
        return {}
    return {k: v for k, v in _GDAL_HTTP_RETRY_DEFAULTS.items() if k not in os.environ}


def create_aggfuncs(
    names: tuple[str, ...],
    decimals: int | None = None,
) -> list[tuple[str, str | Callable]]:
    """Convert a tuple of aggfunc name strings to (name, callable_or_str) pairs."""

    def _mode(x: pd.Series) -> Any:
        binned = x.round(decimals) if decimals is not None else x
        m = pd.Series.mode(binned, dropna=False)
        return m.iloc[0] if not m.empty else np.nan

    def _majority(x: pd.Series) -> Any:
        """Most common value if it appears in >50% of all contributing pixels, else NaN."""
        valid = x.dropna()
        if valid.empty:
            return np.nan
        binned = valid.round(decimals) if decimals is not None else valid
        counts = binned.value_counts()
        if counts.iloc[0] / len(x) > 0.5:
            return counts.index[0]
        return np.nan

    result = []
    for name in names:
        if name == "mode":
            LOGGER.warning(
                "Mode aggregation: arbitrary behaviour: if there is more than one mode when aggregating, only the first value will be recorded."
            )
            result.append((name, _mode))
        elif name == "majority":
            result.append((name, _majority))
        elif name == "range":
            result.append((name, lambda x: x.max() - x.min()))
        else:
            result.append((name, name))  # pandas knows these strings
    return result


def resolve_to_internal(
    point: str | None,
    overlay: str | None,
    sample: str | None,
) -> dict:
    """Map CLI flags to the internal (transfer_key, op, out_key) triple."""
    if overlay is not None:
        return {
            const.OverlayMode.WEIGHTED: {
                "transfer": const.Transfer.OVERLAY_WEIGHTED,
                "op": const.Op.MEAN,
                "out": const.OutputSchema.VALUE,
            },
            const.OverlayMode.MODE: {
                "transfer": const.Transfer.OVERLAY_MODE,
                "op": const.Op.MAJORITY,
                "out": const.OutputSchema.VALUE,
            },
            const.OverlayMode.MASS_PRESERVE: {
                "transfer": const.Transfer.MASS_PRESERVE,
                "op": const.Op.SUM,
                "out": const.OutputSchema.VALUE,
            },
            const.OverlayMode.DENSITY_PRESERVE: {
                "transfer": const.Transfer.OVERLAY_WEIGHTED,
                "op": const.Op.WSUM,
                "out": const.OutputSchema.VALUE,
            },
            const.OverlayMode.FRACTIONS: {
                "transfer": const.Transfer.OVERLAY_WEIGHTED,
                "op": const.Op.FRAC,
                "out": const.OutputSchema.FRACTIONS,
            },
            const.OverlayMode.LIST: {
                "transfer": const.Transfer.OVERLAY_COLLECT,
                "op": const.Op.VALUES,
                "out": const.OutputSchema.LIST,
            },
            const.OverlayMode.HISTOGRAM: {
                "transfer": const.Transfer.OVERLAY_COLLECT,
                "op": const.Op.VALUES,
                "out": const.OutputSchema.HISTOGRAM,
            },
        }[overlay]
    if sample is not None:
        return {
            "transfer": const.Transfer.SAMPLE,
            "op": None,
            "out": const.OutputSchema.VALUE,
            "interp": sample,
        }
    # point (default)
    out = const.OutputSchema(point) if point is not None else const.OutputSchema.VALUE
    return {"transfer": const.Transfer.ASSIGN_CENTERS, "op": None, "out": out}


def _build_histogram_spec(kwargs: dict) -> histogram.HistogramSpec | None:
    """Build a HistogramSpec from raw --hist-* CLI values, or None when the
    resolved output isn't histogram (the --hist-* flags then have no effect)."""
    if kwargs.get("out") != const.OutputSchema.HISTOGRAM:
        return None
    hist_bins = kwargs.get("hist_bins")
    return histogram.HistogramSpec(
        edges=tuple(hist_bins) if hist_bins else None,
        width=kwargs.get("hist_width"),
        origin=kwargs.get("hist_origin") or 0.0,
        weight=kwargs.get("hist_weight") or const.HistWeight.COUNT,
        normalize=kwargs.get("hist_normalize") or const.HistNormalize.NONE,
    )


def validate_config(
    point: str | None,
    overlay: str | None,
    sample: str | None,
    hist_bins: Sequence[float] | None = None,
    hist_width: float | None = None,
    hist_weight: str | None = None,
    hist_normalize: str | None = None,
) -> None:
    if overlay is not None and sample is not None:
        raise click.UsageError("--overlay and --sample are mutually exclusive")
    if point is not None and overlay is not None:
        raise click.UsageError("--point and --overlay are mutually exclusive")
    if point is not None and sample is not None:
        raise click.UsageError("--point and --sample are mutually exclusive")
    if hist_bins is not None and hist_width is not None:
        raise click.UsageError("--hist-bins and --hist-width are mutually exclusive")
    if hist_weight == const.HistWeight.AREA and overlay != const.OverlayMode.HISTOGRAM:
        raise click.UsageError(
            "--hist-weight area requires --overlay histogram "
            "(area weighting is undefined for --point/--sample)"
        )
    if (
        hist_weight == const.HistWeight.COUNT
        and hist_normalize == const.HistNormalize.CELL_AREA
    ):
        raise click.UsageError(
            "--hist-weight count with --hist-normalize cell-area is not supported "
            "(a pixel count divided by area is a density, not a count or a fraction -- "
            "use --hist-weight area instead)"
        )


def assemble_kwargs(
    compression: str,
    jobs: int,
    aggfuncs: list[tuple[str, str | Callable]],
    decimals: int,
    overwrite: bool,
    compact: bool,
    geo: str,
    point: str | None = None,
    overlay: str | None = None,
    sample: str | None = None,
    valid_coverage_threshold: float = 0.0,
    hist_bins: tuple[float, ...] | None = None,
    hist_width: float | None = None,
    hist_origin: float = 0.0,
    hist_weight: str = "count",
    hist_normalize: str = "none",
    cell_id: str = "string",
    use_mask: bool = True,
    grid: str | None = None,
) -> dict:
    return {
        "compression": compression,
        "jobs": jobs,
        "aggfuncs": aggfuncs,
        "decimals": decimals,
        "overwrite": overwrite,
        "compact": compact,
        "geo": geo if geo != "none" else None,
        "point": point,
        "overlay": overlay,
        "sample": sample,
        "valid_coverage_threshold": valid_coverage_threshold,
        "hist_bins": hist_bins,
        "hist_width": hist_width,
        "hist_origin": hist_origin,
        "hist_weight": hist_weight,
        "hist_normalize": hist_normalize,
        "cell_id": cell_id,
        "use_mask": use_mask,
        "grid": grid,
    }


def _sort_by_cell(pdf: pd.DataFrame) -> pd.DataFrame:
    """Rows in cell ID order, so neighbouring cells are adjacent on disk."""
    return pdf.sort_index(kind="stable")


def _cell_column_encoding(schema: pa.Schema, index_col: str) -> dict:
    """pyarrow writer options that delta-encode the cell ID column.

    Sorted cell IDs step by small regular increments (or share long prefixes,
    as strings), which DELTA_BINARY_PACKED / DELTA_BYTE_ARRAY store in a few
    bits each; the default encoding stores them whole. Naming an encoding
    requires dictionary encoding to be listed per column, so every other leaf
    column is named, keeping the default for all of them.
    """
    buf = io.BytesIO()
    pq.write_table(schema.empty_table(), buf)
    leaves = pq.ParquetFile(buf).schema
    others = [
        leaves.column(i).path
        for i in range(len(leaves))
        if leaves.column(i).path != index_col
    ]
    integer = pa.types.is_integer(schema.field(index_col).type)
    return {
        "use_dictionary": others,
        "column_encoding": {
            index_col: "DELTA_BINARY_PACKED" if integer else "DELTA_BYTE_ARRAY"
        },
    }


def write_partition_as_geoparquet(
    pdf: pd.DataFrame,
    geom_func,
    base_dir: str | Path,
    partition_col_name: str,
    compression: str,
    schema: pa.Schema,
    render_cells=None,
    cell_dtype: str = "string",
) -> None:
    # Build shapely geometries for this partition. geom_func takes the working
    # cell form (a whole batch of it), so geometry comes first and any
    # conversion to the output form after.
    geoms = np.asarray(geom_func(pdf.index), dtype=object)
    if render_cells is not None:
        pdf = _render_cells(pdf, render_cells, partition_col_name, cell_dtype)
        order = np.argsort(pdf.index.to_numpy(), kind="stable")
        pdf, geoms = pdf.iloc[order], geoms[order]

    # Compute GeoParquet 1.1.0 extras
    valid = [g for g in geoms if (g is not None and not g.is_empty)]
    if len(valid):
        arr = np.asarray(shapely.bounds(geoms))  # Shapely 2.x vectorised
        m = ~np.isnan(arr).any(axis=1)
        bbox_vals = arr[m]
        bbox = [
            float(np.min(bbox_vals[:, 0])),
            float(np.min(bbox_vals[:, 1])),
            float(np.max(bbox_vals[:, 2])),
            float(np.max(bbox_vals[:, 3])),
        ]
        geometry_types = sorted({g.geom_type for g in valid})
    else:
        bbox = None
        geometry_types = []

    # Convert to WKB bytes (canonical encoding)
    pdf = with_columns(pdf, {"geometry": shapely.to_wkb(geoms, hex=False)})

    schema = schema.append(pa.field("geometry", pa.binary()))
    table = pa.Table.from_pandas(pdf, schema=schema, preserve_index=True)

    # GeoParquet 1.1.0 metadata
    crs_meta = pyproj.CRS.from_epsg(4326).to_json_dict()
    col_meta = {"encoding": "WKB", "crs": crs_meta}
    if geometry_types:
        col_meta["geometry_types"] = geometry_types
    if bbox is not None:
        col_meta["bbox"] = bbox

    geo_meta = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": col_meta},
    }
    existing_meta = table.schema.metadata or {}
    new_meta = {**existing_meta, b"geo": json.dumps(geo_meta).encode("utf-8")}
    table = table.replace_schema_metadata(new_meta)

    pq.write_to_dataset(
        table,
        root_path=str(base_dir),
        partition_cols=[partition_col_name],
        compression=compression,
        basename_template="part.{i}.parquet",
        existing_data_behavior="delete_matching",
        use_threads=True,
        **_cell_column_encoding(schema, pdf.index.name),
    )


# With rounding disabled, the written dtype follows what the operation
# returns. A value-preserving operation returns one of its inputs, so the
# source dtype holds it; a count is an int64; an integer-valued operation on an
# integer source needs a wider integer; anything else is derived arithmetic,
# float64 for an integer source. A float source keeps its own precision
# throughout. Rounding overrides all of this: to a positive number of places
# the result is float64, to zero or fewer it is an integer.
_VALUE_AGGS = frozenset({"min", "max", "mode", "majority"})
_COUNT_AGGS = frozenset({"count", "nunique"})
_INTEGER_AGGS = frozenset({"sum", "prod", "range"})


def _agg_kind(agg_name: str) -> str:
    if agg_name in _VALUE_AGGS:
        return "value"
    if agg_name in _COUNT_AGGS:
        return "count"
    if agg_name in _INTEGER_AGGS:
        return "integer"
    return "derived"


def _transfer_kind(transfer: str, interp: str, op: str | None) -> str:
    """The result kind of a sample or overlay transfer's scalar output."""
    if transfer == const.Transfer.SAMPLE:
        return "value" if interp == const.Interp.NN else "derived"
    return "value" if op == const.Op.MAJORITY else "derived"


def _unrounded_dtype(src_dtype, kind: str) -> np.dtype:
    src = np.dtype(src_dtype)
    if kind == "value":
        return src
    if kind == "count":
        return np.dtype("int64")
    if src.kind in "iub":
        return np.dtype("int64" if kind == "integer" else "float64")
    return src


def _scalar_dtype(src_dtype, decimals, kind: str):
    """The pandas dtype of a scalar output column."""
    if decimals is None:
        return _unrounded_dtype(src_dtype, kind)
    return "Int64" if decimals <= 0 else "float64"


def _element_type(src_dtype, decimals, kind: str = "value") -> pa.DataType:
    """The arrow type of a scalar output, or of an element of a list or struct."""
    if decimals is None:
        return pa.from_numpy_dtype(_unrounded_dtype(src_dtype, kind))
    return pa.int64() if decimals <= 0 else pa.float64()


def _build_output_meta(
    *,
    transfer: str,
    out: str,
    aggfuncs: list,
    decimals,
    source_dtypes: dict,
    band_cols: list,
    partition_col: str,
    index_col: str,
    compact: bool,
    interp: str,
    op: str | None = None,
    cell_dtype: str = "string",
) -> tuple[pd.DataFrame, str]:
    if (
        transfer == const.Transfer.SAMPLE
        or (
            transfer in const.OVERLAY_TRANSFER_KEYS
            and out
            not in (
                const.OutputSchema.FRACTIONS,
                const.OutputSchema.LIST,
                const.OutputSchema.HISTOGRAM,
            )
        )
        or (out == const.OutputSchema.VALUE and len(aggfuncs) == 1)
    ):
        kind = (
            _agg_kind(aggfuncs[0][0])
            if transfer == const.Transfer.ASSIGN_CENTERS
            else _transfer_kind(transfer, interp, op)
        )
        out_meta = pd.DataFrame(
            {
                partition_col: pd.Series([], dtype=cell_dtype),
                **{
                    c: pd.Series(
                        [], dtype=_scalar_dtype(source_dtypes[c], decimals, kind)
                    )
                    for c in band_cols
                },
            }
        )
        _compacting = "/compacting" if compact else ""
        if transfer == const.Transfer.SAMPLE:
            tqdm_label = f"Sampling ({interp}){_compacting}"
        elif transfer in const.OVERLAY_TRANSFER_KEYS:
            tqdm_label = f"Overlay{_compacting}"
        else:
            tqdm_label = f"Aggregating{_compacting}"
    else:
        # list, histogram, or multi-agg value — object-typed columns
        out_meta = pd.DataFrame(
            {
                partition_col: pd.Series([], dtype=cell_dtype),
                **{c: pd.Series([], dtype="object") for c in band_cols},
            }
        )
        tqdm_label = (
            "Collecting"
            if out != const.OutputSchema.VALUE
            else f"Aggregating{'/compacting' if compact else ''}"
        )
    out_meta.index = pd.Index([], name=index_col, dtype=cell_dtype)
    return out_meta, tqdm_label


def _build_write_schema(
    *,
    out: str,
    aggfuncs: list,
    band_cols: list,
    decimals,
    source_dtypes: dict,
    index_col: str,
    partition_col: str,
    out_meta: pd.DataFrame,
    hist_spec: histogram.HistogramSpec | None = None,
    cell_type: pa.DataType | None = None,
) -> pa.Schema:
    cell_type = cell_type if cell_type is not None else pa.string()
    common_fields = [
        pa.field(index_col, cell_type),
        pa.field(partition_col, cell_type),
    ]
    if out == const.OutputSchema.FRACTIONS:
        frac_struct = pa.struct(
            [
                pa.field("classes", pa.list_(pa.int64())),
                pa.field("fractions", pa.list_(pa.float64())),
            ]
        )
        return pa.schema(common_fields + [pa.field(c, frac_struct) for c in band_cols])
    if out == const.OutputSchema.LIST:
        return pa.schema(
            common_fields
            + [
                pa.field(c, pa.list_(_element_type(source_dtypes[c], decimals)))
                for c in band_cols
            ]
        )
    if out == const.OutputSchema.HISTOGRAM:
        fields = [
            pa.field(
                c,
                histogram.histogram_struct_type(hist_spec, decimals, source_dtypes[c]),
            )
            for c in band_cols
        ]
        return pa.schema(common_fields + fields)
    if len(aggfuncs) > 1:
        return pa.schema(
            common_fields
            + [
                pa.field(
                    c,
                    pa.struct(
                        [
                            pa.field(
                                agg_name,
                                _element_type(
                                    source_dtypes[c], decimals, _agg_kind(agg_name)
                                ),
                            )
                            for agg_name, _ in aggfuncs
                        ]
                    ),
                )
                for c in band_cols
            ]
        )
    # The meta carries the working cell form; the written form follows
    # cell_type. Coercing a copy of the meta and letting from_pandas derive the
    # fields keeps the schema identical to one built from cells of the written
    # form directly.
    schema_meta = out_meta
    written = "string" if cell_type == pa.string() else "uint64"
    if str(out_meta.index.dtype) != written:
        schema_meta = out_meta.copy()
        schema_meta.index = out_meta.index.astype(written)
        schema_meta[partition_col] = schema_meta[partition_col].astype(written)
    return pa.Schema.from_pandas(schema_meta, preserve_index=True)


def _transfer_metadata(kwargs: dict) -> dict[str, Any]:
    """How values reached the cells, as the CLI names it."""
    if kwargs.get("overlay") is not None:
        return {"strategy": "overlay", "method": str(kwargs["overlay"])}
    if kwargs.get("sample") is not None:
        return {"strategy": "sample", "method": str(kwargs["sample"])}
    method = str(kwargs.get("point") or const.OutputSchema.VALUE)
    transfer: dict[str, Any] = {"strategy": "point", "method": method}
    if method == const.OutputSchema.VALUE:
        # several pixels in one cell are combined by these, in column order
        aggfuncs = kwargs.get("aggfuncs") or [("mean", "mean")]
        transfer["aggregation"] = [name for name, _ in aggfuncs]
    return transfer


def _dataset_metadata(
    indexer: IRasterIndexer, resolution: int, parent_res: int, kwargs: dict
) -> dict[str, Any]:
    """
    What the output's cell IDs mean, written as the Parquet schema metadata
    key "dggrs" in every file: the grid (its DGGRS codespace URI where one
    is registered), the resolutions, how values were transferred, and the
    versions that produced them. An identifier is only meaningful with its
    grid, and nothing else in the dataset says which grid that is. The keys
    shared with vector2dggs have its names and meanings.
    """
    compact = bool(kwargs.get("compact", False))
    return {
        "dggs": indexer.dggs,
        "cell_column": indexer.index_col(resolution),
        "parent_column": indexer.partition_col(parent_res),
        "resolution": int(resolution),
        "parent_resolution": int(parent_res),
        "transfer": _transfer_metadata(kwargs),
        "compact": compact,
        "compaction": (
            {"expansion": indexer.COMPACTION_EXPANSION, "step": indexer.COMPACTION_STEP}
            if compact
            else None
        ),
        "cell_id": str(kwargs.get("cell_id", const.CellId.STRING)),
        **indexer.grid_metadata(),
        "libraries": indexer.library_versions(),
        "raster2dggs": __version__,
    }


def _with_dataset_metadata(schema: pa.Schema, metadata: dict[str, Any]) -> pa.Schema:
    """The "dggrs" schema key, and the grid on each cell column's field."""
    field_meta = {
        "dggrs": metadata["codespace"] or metadata["grid"] or metadata["dggs"],
        "dggs": metadata["dggs"],
    }
    resolutions = {
        metadata["cell_column"]: metadata["resolution"],
        metadata["parent_column"]: metadata["parent_resolution"],
    }
    fields = [
        (
            field.with_metadata(
                {
                    **(field.metadata or {}),
                    **{k.encode(): v.encode() for k, v in field_meta.items()},
                    b"resolution": str(resolutions[field.name]).encode(),
                }
            )
            if field.name in resolutions
            else field
        )
        for field in schema
    ]
    return pa.schema(
        fields,
        metadata={
            **(schema.metadata or {}),
            b"dggrs": json.dumps(metadata).encode("utf-8"),
        },
    )


def _write_output(
    ddf,
    *,
    output: Path,
    geo,
    compression: str,
    partition_col: str,
    overwrite: bool,
    write_schema: pa.Schema,
    indexer: IRasterIndexer,
    render_cells=None,
    cell_dtype: str = "string",
) -> None:
    if geo:
        delayed_parts = ddf.to_delayed()
        geo_serialisation_method = (
            indexer.cells_to_polygons if geo == "polygon" else indexer.cells_to_points
        )
        write_tasks = [
            dask.delayed(write_partition_as_geoparquet)(
                part,
                geo_serialisation_method,
                output,
                partition_col,
                compression,
                write_schema,
                render_cells,
                cell_dtype,
            )
            for part in delayed_parts
        ]
        with TqdmCallback(desc="Writing GeoParquet"):
            dask.compute(*write_tasks)
    else:
        # Dask's writer moves the index into a column of the frame it is
        # given, an insert, so the frame it gets has its blocks merged.
        ddf = ddf.map_partitions(consolidated, meta=ddf._meta)
        ddf.to_parquet(
            output,
            engine="pyarrow",
            partition_on=[partition_col],
            overwrite=overwrite,
            write_index=True,
            append=False,
            compression=compression,
            schema=write_schema,
            **_cell_column_encoding(write_schema, ddf.index.name),
        )


def _read_stage1_parent(
    directory: str, partition_col: str, cell_type: pa.DataType, parent
) -> pd.DataFrame:
    """Read every Stage 1 row belonging to one parent cell: the files in its
    own directory, and nothing else of the store.

    The partition column is not in the files, so it is added here, last, where
    a read of the whole store as a hive dataset would put it.
    """
    table = ds.dataset(directory, format="parquet").to_table()
    return table.append_column(
        pa.field(partition_col, cell_type),
        # A typed scalar: a bare Python int past 2^63 (S2 faces 4-5) overflows
        # the default int64 conversion.
        pa.repeat(pa.scalar(parent, type=cell_type), table.num_rows),
    ).to_pandas()


def _stage1_parent_directories(
    pq_input, partition_col: str, cell_type: pa.DataType
) -> list[tuple[Any, str]]:
    """Each parent cell a Stage 1 store holds, as a value of ``cell_type``,
    with the path of its directory; in order of parent.

    Read from the names of the hive directories, which the writer makes one
    per partition value: finding the same set from the rows costs a scan of
    the whole store.
    """
    prefix = f"{partition_col}="
    with os.scandir(pq_input) as entries:
        found = [
            (unquote(entry.name[len(prefix) :]), entry.path)
            for entry in entries
            if entry.name.startswith(prefix) and entry.is_dir()
        ]
    # Cast in Arrow: identifiers past 2^63 (S2 faces 4-5) need the unsigned
    # type, and string cell IDs made only of digits must stay strings.
    names = pa.array([name for name, _ in found], type=pa.string())
    parents = names.cast(cell_type).to_pylist()
    return sorted(zip(parents, (path for _, path in found), strict=True))


def _stage1_parents(pq_input, partition_col: str, cell_type: pa.DataType) -> list:
    """The parent cells a Stage 1 store holds, in order."""
    return [
        parent
        for parent, _ in _stage1_parent_directories(pq_input, partition_col, cell_type)
    ]


def _read_stage1_by_parent(
    pq_input, partition_col: str, cell_type: pa.DataType
) -> dd.DataFrame:
    """Read the Stage 1 store as one partition per parent cell.

    The aggregation that follows groups rows by cell, and a cell spanning two
    raster windows has its pixels in several Stage 1 files, so every row for a
    cell must reach the same partition. Parent directories are the coarsest
    grouping that guarantees it, and hold a bounded number of cells (see
    ``DGGS_Spec.default_parent_offset``).

    Each partition reads its parent's directory alone: opening the store as
    one dataset walks every directory and file in it, and doing that for each
    partition is quadratic in the number of parents.
    """
    found = _stage1_parent_directories(pq_input, partition_col, cell_type)
    LOGGER.debug("Stage 1 store spans %d parent cells", len(found))
    parents = [parent for parent, _ in found]
    directories = [directory for _, directory in found]
    meta = _read_stage1_parent(
        directories[0], partition_col, cell_type, parents[0]
    ).head(0)
    # --overlay list/histogram/fractions hold dicts and lists in their band
    # columns, which dask's string conversion would stringify. Dtypes are fixed
    # when the graph is built, so scoping it to construction is enough.
    with dask.config.set({"dataframe.convert-string": False}):
        return dd.from_map(
            _read_stage1_parent,
            directories,
            [partition_col] * len(found),
            [cell_type] * len(found),
            parents,
            meta=meta,
        )


def _render_cells(
    pdf: pd.DataFrame, render, partition_col: str, dtype: str
) -> pd.DataFrame:
    """A partition with its working-form cell index and parent column converted
    to the output form by ``render``, as ``dtype`` ("string" or "uint64")."""

    def as_output(cells):
        values = render(cells)
        # An explicit uint64 array: pandas infers int64 from Python ints, which
        # overflows for identifiers that use the top bit.
        return np.asarray(values, dtype=np.uint64) if dtype == "uint64" else values

    pdf = pdf.copy(deep=False)
    index = pd.Index(as_output(pdf.index), name=pdf.index.name, dtype=dtype)
    parents = as_output(pdf[partition_col])
    pdf.index = index
    pdf[partition_col] = pd.Series(parents, index=index, dtype=dtype)
    return pdf


def _render_cells_sorted(
    pdf: pd.DataFrame, render, partition_col: str, dtype: str
) -> pd.DataFrame:
    """_render_cells, with rows in order of the output form: a rendering need
    not preserve the working form's order."""
    return _sort_by_cell(_render_cells(pdf, render, partition_col, dtype))


def _set_arrow_threads(count: int) -> None:
    """Size both of pyarrow's thread pools.

    The pools are one pair per process, shared by every thread that calls
    into Arrow, and Arrow sizes them itself: the CPU pool from what it takes
    the machine to have, the IO pool to a fixed 8. Neither follows --jobs.
    """
    pa.set_cpu_count(count)
    pa.set_io_thread_count(count)


@contextlib.contextmanager
def _arrow_threads(count: int):
    """Run a block with pyarrow's thread pools at ``count`` threads each."""
    before = pa.cpu_count(), pa.io_thread_count()
    _set_arrow_threads(count)
    try:
        yield
    finally:
        pa.set_cpu_count(before[0])
        pa.set_io_thread_count(before[1])


def _stage2_scheduler(jobs: int) -> dict:
    """Dask configuration that bounds Stage 2 by --jobs, as Stage 1 is.

    Stage 2 runs on Dask's threaded scheduler, whose pool is otherwise sized
    to the machine's CPU count, and each thread holds one partition's working
    set (a parent cell's pixels across every band), so memory scales with the
    thread count. One job runs synchronously, as Stage 1 runs inline.
    """
    if jobs <= 1:
        return {"scheduler": "synchronous"}
    return {"scheduler": "threads", "num_workers": jobs}


def address_boundary_issues(
    indexer: IRasterIndexer,
    pq_input: tempfile.TemporaryDirectory,
    output: Path,
    resolution: int,
    parent_res: int,
    **kwargs,
) -> Path:
    """
    After "stage 1" processing, there is a DGGS cell and band value/s for
        each pixel in the input image. Partitions are hive-based, organised
        by parent cells at the given parent_res.

    Values are aggregated at the target resolution, to account for multiple
        pixels mapping to the same cell.

    This re-partitioning is necessary to address the issue of the same cell
        IDs being present in different windows of the original image
        windows.
    """
    if kwargs.get("overwrite", False) and Path(output).exists():
        shutil.rmtree(output)

    LOGGER.debug(f"Reading Stage 1 output ({pq_input})")
    index_col = indexer.index_col(resolution)
    partition_col = indexer.partition_col(parent_res)

    ddf = _read_stage1_by_parent(pq_input, partition_col, indexer.CELL_ARROW_TYPE)
    band_cols = [c for c in ddf.columns if not c.startswith(f"{indexer.dggs}_")]
    # Capture source dtypes before map_partitions changes them.
    # Stage 1 output for --overlay list/histogram already holds aggregated
    # python list/dict objects, so re-reading it here gives dtype "object" --
    # not the original raster pixel dtype. Prefer the dtypes captured directly
    # from the source raster (kwargs["source_pixel_dtypes"], set in
    # initial_index) when available; they agree with ddf[c].dtype for every
    # other output mode, where Stage 1 still holds unaggregated scalar values.
    source_pixel_dtypes = kwargs.get("source_pixel_dtypes") or {}
    source_dtypes = {c: source_pixel_dtypes.get(c, ddf[c].dtype) for c in band_cols}

    out = kwargs.get("out", const.OutputSchema.VALUE)
    transfer = kwargs.get("transfer", const.Transfer.ASSIGN_CENTERS)
    decimals = kwargs.get("decimals")
    aggfuncs = kwargs.get("aggfuncs", [("mean", "mean")])
    # The conversion from the working cell form to the requested output form,
    # or None where they are the same.
    cell_id = kwargs.get("cell_id", const.CellId.STRING)
    render_cells = indexer.cell_renderer(cell_id)
    output_cell_dtype = "string" if cell_id == const.CellId.STRING else "uint64"
    output_cell_type = pa.string() if output_cell_dtype == "string" else pa.uint64()

    out_meta, tqdm_label = _build_output_meta(
        transfer=transfer,
        out=out,
        aggfuncs=aggfuncs,
        decimals=decimals,
        source_dtypes=source_dtypes,
        band_cols=band_cols,
        partition_col=partition_col,
        index_col=index_col,
        compact=kwargs["compact"],
        interp=kwargs.get("interp", const.Interp.NN),
        op=kwargs.get("op"),
        cell_dtype=indexer.cell_pd_dtype,
    )

    jobs = max(1, int(kwargs.get("jobs", const.DEFAULTS["jobs"])))
    with (
        PROFILER.phase("stage2.total"),
        TqdmCallback(desc=tqdm_label),
        dask.config.set(_stage2_scheduler(jobs)),
        # Dask's threads all read and write through Arrow's two pools, so
        # these are the threads Arrow adds to Dask's, not a count per thread.
        _arrow_threads(jobs),
    ):
        if transfer == const.Transfer.SAMPLE or transfer in const.OVERLAY_TRANSFER_KEYS:
            mp_func = indexer.parent_groupby_nn
            mp_args = (resolution, parent_res, decimals)
        elif out == const.OutputSchema.LIST:
            mp_func = indexer.parent_groupby_list
            mp_args = (resolution, parent_res, decimals)
        elif out == const.OutputSchema.HISTOGRAM:
            mp_func = indexer.parent_groupby_histogram
            mp_args = (resolution, parent_res, decimals, kwargs.get("hist_spec"))
        else:
            mp_func = indexer.parent_groupby
            mp_args = (resolution, parent_res, aggfuncs, decimals)

        # The partition count caps what Stage 2 can parallelise.
        PROFILER.note("stage2_partitions", ddf.npartitions)

        ddf = ddf.map_partitions(mp_func, *mp_args, meta=out_meta)

        if kwargs["compact"]:
            ddf = ddf.map_partitions(
                indexer.compaction, resolution, parent_res, meta=out_meta
            )
        # Cell ID order within each partition: the delta-encoded ID column and
        # the compression of every other column both depend on neighbours
        # being adjacent, and compaction's output order is arbitrary.
        ddf = ddf.map_partitions(_sort_by_cell, meta=out_meta)

        if render_cells is not None and not kwargs["geo"]:
            # The GeoParquet path converts inside its writer instead, after
            # geometries have been built from the working form.
            rendered_meta = out_meta.copy()
            rendered_meta.index = out_meta.index.astype(output_cell_dtype)
            rendered_meta[partition_col] = rendered_meta[partition_col].astype(
                output_cell_dtype
            )
            ddf = ddf.map_partitions(
                _render_cells_sorted,
                render_cells,
                partition_col,
                output_cell_dtype,
                meta=rendered_meta,
            )

        hist_spec = kwargs.get("hist_spec")
        write_schema = _build_write_schema(
            out=out,
            aggfuncs=aggfuncs,
            band_cols=band_cols,
            decimals=decimals,
            source_dtypes=source_dtypes,
            index_col=index_col,
            partition_col=partition_col,
            out_meta=out_meta,
            hist_spec=hist_spec,
            cell_type=output_cell_type,
        )
        if out == const.OutputSchema.HISTOGRAM and hist_spec is not None:
            hist_meta = {
                "mode": "binned" if hist_spec.binned else "categorical",
                "edges": list(hist_spec.edges) if hist_spec.edges else None,
                "width": hist_spec.width,
                "origin": hist_spec.origin,
                "weight": str(hist_spec.weight),
                "normalize": str(hist_spec.normalize),
            }
            existing_meta = write_schema.metadata or {}
            write_schema = write_schema.with_metadata(
                {
                    **existing_meta,
                    b"raster2dggs:histogram": json.dumps(hist_meta).encode("utf-8"),
                }
            )

        write_schema = _with_dataset_metadata(
            write_schema, _dataset_metadata(indexer, resolution, parent_res, kwargs)
        )

        _write_output(
            ddf,
            output=output,
            geo=kwargs["geo"],
            compression=kwargs["compression"],
            partition_col=partition_col,
            overwrite=kwargs["overwrite"],
            write_schema=write_schema,
            indexer=indexer,
            render_cells=render_cells,
            cell_dtype=output_cell_dtype,
        )

    LOGGER.debug("Stage 2 (aggregation) complete")
    return output


# Stage 1 runs each window in a worker process. Everything below exists to make
# that possible: a worker receives configuration, not objects, and looks its
# callables up by name.

# "fork" is unsafe here -- this process has already imported GDAL, PROJ and BLAS,
# and forking a process holding their locks can deadlock the child. Pinned rather
# than left to the platform default, which differs between Python versions.
_START_METHOD = "spawn" if sys.platform == "win32" else "forkserver"

# Floor for the per-worker GDAL block cache. GDAL's own default is a percentage
# of total RAM, applied per process, so N workers would each claim a full share.
_MIN_GDAL_CACHE_MB = 64


def _total_ram_bytes() -> int | None:
    """Physical RAM in bytes, or None if it cannot be determined."""
    try:
        return os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    except (AttributeError, OSError, ValueError):
        pass
    if sys.platform == "win32":  # pragma: no cover - Windows only
        import ctypes

        class _MemoryStatusEx(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_uint32),
                ("dwMemoryLoad", ctypes.c_uint32),
                ("ullTotalPhys", ctypes.c_uint64),
                ("ullAvailPhys", ctypes.c_uint64),
                ("ullTotalPageFile", ctypes.c_uint64),
                ("ullAvailPageFile", ctypes.c_uint64),
                ("ullTotalVirtual", ctypes.c_uint64),
                ("ullAvailVirtual", ctypes.c_uint64),
                ("ullAvailExtendedVirtual", ctypes.c_uint64),
            ]

        status = _MemoryStatusEx()
        status.dwLength = ctypes.sizeof(status)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
            return status.ullTotalPhys
    return None


def _cgroup_memory_limit_bytes(
    cgroup_root: str = "/sys/fs/cgroup", proc_cgroup: str = "/proc/self/cgroup"
) -> int | None:
    """The tightest memory limit on this process's cgroup or any of its
    ancestors; None when no level sets one or there is no cgroup filesystem.

    A container or job scheduler puts its limit on an ancestor of the cgroup
    the process actually runs in, so every level up to the root is read. A v1
    hierarchy reports "no limit" as a huge number rather than a word, which the
    caller's min() with physical RAM makes harmless."""
    try:
        lines = Path(proc_cgroup).read_text().splitlines()
    except OSError:
        return None
    limits = []
    for line in lines:
        fields = line.split(":", 2)  # hierarchy id, controllers, cgroup path
        if len(fields) != 3:
            continue
        controllers, rel = fields[1], fields[2]
        if controllers == "":
            controller_dir, leaf = "", "memory.max"  # v2
        elif "memory" in controllers.split(","):
            controller_dir, leaf = "memory", "memory.limit_in_bytes"  # v1
        else:
            continue
        own = Path(cgroup_root, controller_dir, rel.lstrip("/"))
        top = Path(cgroup_root, controller_dir)
        for level in (own, *own.parents):
            try:
                value = (level / leaf).read_text().strip()
            except OSError:
                value = ""
            if value.isdigit():
                limits.append(int(value))
            if level == top:
                break
    return min(limits) if limits else None


def _gdal_cache_budget_mb() -> int:
    """Total block cache to share between workers: a user-set GDAL_CACHEMAX if
    present, otherwise GDAL's own single-process default of 5% of RAM, where
    RAM is the cgroup memory limit when that is below the machine's.

    Computed here rather than asked of GDAL so that the osgeo bindings are not
    a runtime dependency (raster I/O goes through rasterio's libgdal, which
    needs no Python bindings). Parsing follows GDAL's rules for GDAL_CACHEMAX:
    a percentage of RAM, or a number read as MB when small and bytes when
    >= 100000. An unparseable value falls back to the default, as each worker's
    libgdal will likewise ignore it."""
    ram = _total_ram_bytes()
    limit = _cgroup_memory_limit_bytes()
    if limit is not None:
        ram = limit if ram is None else min(ram, limit)
    value = os.environ.get("GDAL_CACHEMAX", "").strip()
    if value:
        try:
            if value.endswith("%"):
                if ram is not None:
                    pct = float(value[:-1])
                    return max(_MIN_GDAL_CACHE_MB, int(ram * pct / 100 / 2**20))
            else:
                n = int(value)
                return max(_MIN_GDAL_CACHE_MB, n if n < 100_000 else n // 2**20)
        except ValueError:
            pass
    if ram is not None:
        return max(_MIN_GDAL_CACHE_MB, int(ram * 0.05 / 2**20))
    return _MIN_GDAL_CACHE_MB


# Per-process Stage 1 state, populated once per worker. Worker callables must be
# importable by name, so they cannot close over this; a module global is the
# hand-off between the initialiser and the per-window function.
_WORKER: dict = {}

# A window read of a remote input that fails is re-run after a backoff of
# _WINDOW_READ_RETRY_DELAY_S doubling per attempt, up to this many attempts
# in all. A local read error is not transient, so local inputs get one.
_WINDOW_READ_ATTEMPTS = 4
_WINDOW_READ_RETRY_DELAY_S = 2.0


@dataclasses.dataclass(frozen=True)
class _ParquetWriter:
    """Write one window's result into the Stage 1 store.

    Stands in for a closure: a function defined inside ``initial_index`` has no
    importable name, so it cannot be sent to a worker process.
    """

    tmpdir: str
    partition_col: str
    compression: str

    def __call__(self, result, window) -> None:
        if result is None or (hasattr(result, "num_rows") and result.num_rows == 0):
            return
        with PROFILER.phase("stage1.parquet_write"):
            pq.write_to_dataset(
                result,
                root_path=self.tmpdir,
                partition_cols=[self.partition_col],
                basename_template=f"{window.col_off}.{window.row_off}." + "{i}.parquet",
                use_threads=False,  # one window per worker already
                # Overwrite files of the same name; ignore other existing files,
                # which allows an append workflow.
                existing_data_behavior="overwrite_or_ignore",
                compression=self.compression,
            )


# Pixels per Stage 1 window to aim for when a raster's own blocks are small:
# a 512 x 512 tile, the common COG tile size, so that strip-encoded and tiled
# inputs of the same extent cost about the same number of windows.
_WINDOW_TARGET_PIXELS = 512 * 512


def coalesce_windows(
    windows: Sequence[rio.windows.Window], target_pixels: int = _WINDOW_TARGET_PIXELS
) -> list[rio.windows.Window]:
    """Stack vertically adjacent same-width windows until each holds about
    ``target_pixels``.

    ``block_windows()`` is row-major, so for a strip-encoded raster (one
    full-width block a few rows tall) consecutive windows sit directly below
    one another and merge; for a tiled raster the next window is to the right
    and nothing changes. Every pixel stays in exactly one window.
    """
    merged: list[rio.windows.Window] = []
    for w in windows:
        if merged:
            last = merged[-1]
            stacked = (
                w.col_off == last.col_off
                and w.width == last.width
                and w.row_off == last.row_off + last.height
            )
            if stacked and (last.height + w.height) * w.width <= target_pixels:
                merged[-1] = rio.windows.Window(
                    last.col_off, last.row_off, last.width, last.height + w.height
                )
                continue
        merged.append(w)
    return merged


def _needs_mask_read(src: rio.DatasetReader, selected_indices) -> bool:
    """True if any selected band's validity comes from a mask band -- an alpha
    band or an internal/sidecar mask -- rather than only from a declared nodata
    value. Nodata alone is already handled by value, so reading the mask for it
    would be pure overhead."""
    flags = src.mask_flag_enums
    return any(
        MaskFlags.alpha in flags[i - 1] or MaskFlags.per_dataset in flags[i - 1]
        for i in selected_indices
    )


def _setup_stage1_worker(cfg: dict) -> None:
    """Build this process's transfer context from picklable configuration.

    Called once per worker, and directly in-process when running inline, so both
    paths construct the context identically.
    """
    if cfg["gdal_cachemax_mb"]:
        os.environ["GDAL_CACHEMAX"] = str(cfg["gdal_cachemax_mb"])

    # .get: cfg is internal, and callers building it by hand predate remote.
    remote = cfg.get("remote", False)
    env = rio.Env(**_gdal_http_retry_options(remote))
    env.__enter__()
    src = rio.open(cfg["raster_input"], mode="r", sharing=False)
    # .get: cfg is internal, and callers building it by hand predate use_mask.
    use_mask = cfg.get("use_mask", True)
    apply_mask = use_mask and _needs_mask_read(src, cfg["selected_indices"])
    # .get: cfg is internal, and callers building it by hand predate grid.
    indexer = idxfactory.indexer_instance(cfg["dggs"], cfg.get("grid"))
    write_result = _ParquetWriter(
        tmpdir=cfg["tmpdir"],
        partition_col=indexer.partition_col(cfg["parent_res"]),
        compression=cfg["compression"],
    )
    shared = dict(
        indexer=indexer,
        resolution=cfg["resolution"],
        parent_res=cfg["parent_res"],
        selected_labels=cfg["selected_labels"],
        selected_indices=cfg["selected_indices"],
        nodata_policy=cfg["nodata_policy"],
        emit_nodata_value=cfg["emit_nodata_value"],
        write_result=write_result,
    )

    if cfg["transfer"] in const.OVERLAY_TRANSFER_KEYS:
        # Only a source with an alpha/mask band needs anything other than the
        # raster path: masked NaN-float sources with --mask (exactextract's own
        # masked-array handling is unreliable), raw pixel values with --no-mask.
        raster_source = None
        if _needs_mask_read(src, cfg["selected_indices"]):
            make_sources = masked_raster_sources if use_mask else raw_raster_sources
            raster_source = make_sources(src, cfg["selected_indices"])
        ctx = _OverlayIndexer(
            raster_input=cfg["raster_input"],
            op=cfg["op"],
            out=cfg["out"],
            min_valid_coverage=cfg["min_valid_coverage"],
            decimals=cfg["decimals"],
            hist_spec=cfg["hist_spec"],
            use_mask=use_mask,
            raster_source=raster_source,
            **cfg["overlay_shared_paths"],
            **shared,
        )
        func = ctx.process_window
        transformer = None
    else:
        # One lock guards every read of ``src`` in this process: GDAL datasets
        # are not safe for concurrent access.
        read_lock = threading.Lock()
        if cfg["transfer"] == const.Transfer.SAMPLE:
            transformer = pyproj.Transformer.from_crs(
                "EPSG:4326", src.crs, always_xy=True
            )
            ctx = _SampleIndexer(
                src=src,
                inverse_transformer=transformer,
                nodata=src.nodata,
                apply_mask=apply_mask,
                read_lock=read_lock,
                **shared,
            )
            func = {
                const.Interp.BILINEAR: ctx.process_bilinear,
                const.Interp.BICUBIC: ctx.process_bicubic,
                const.Interp.LANCZOS: ctx.process_lanczos,
            }.get(cfg["interp"], ctx.process_nn)
        else:
            transformer = pyproj.Transformer.from_crs(
                src.crs, "EPSG:4326", always_xy=True
            )
            ctx = _AssignCentersIndexer(
                nodata=src.nodata,
                transformer=transformer,
                src=src,
                apply_mask=apply_mask,
                read_lock=read_lock,
                **shared,
            )
            func = ctx.process_window

    _WORKER.update(
        env=env,
        src=src,
        transformer=transformer,
        ctx=ctx,
        func=func,
        read_attempts=_WINDOW_READ_ATTEMPTS if remote else 1,
    )


def _init_stage1_worker(cfg: dict) -> None:
    """``ProcessPoolExecutor`` initialiser: one call per worker process."""
    PROFILER.reset(enabled=cfg["profile"])
    # A worker is one of --jobs processes and is meant to occupy one core.
    _set_arrow_threads(1)
    _setup_stage1_worker(cfg)
    # A pool worker is never told when the run ends, and tearing GDAL/PROJ
    # objects down at interpreter shutdown is what caused the silent crash
    # described in _close_stage1_worker. atexit runs early enough to avoid it.
    atexit.register(_close_stage1_worker)


def _run_stage1_window(window: tuple):
    """Index one window. Returns this worker's profile totals when profiling.

    A window is a function of its bounds and writes to a fixed file name, so
    re-running it after a failed read is safe. The retry lives here, not in
    GDAL: GDAL's HTTP retry covers error codes and dropped connections, and a
    range read answered with an empty body is neither.
    """
    w = rio.windows.Window(*window)
    attempts = _WORKER.get("read_attempts", 1)
    for attempt in range(1, attempts + 1):
        try:
            with PROFILER.phase("stage1.window_total"):
                _WORKER["func"](w)
            break
        except RasterioIOError as exc:
            if attempt == attempts:
                LOGGER.error(
                    "%r failed on attempt %d of %d: %s", w, attempt, attempts, exc
                )
                raise
            delay = _WINDOW_READ_RETRY_DELAY_S * 2 ** (attempt - 1)
            LOGGER.warning(
                "%r read failed on attempt %d of %d, retrying in %.0f s: %s",
                w,
                attempt,
                attempts,
                delay,
                exc,
            )
            # Its own phase, so --profile reports retries and the time they
            # cost rather than folding the wait into the window's own time.
            with PROFILER.phase("stage1.window_retry"):
                time.sleep(delay)
    if PROFILER.enabled:
        return os.getpid(), PROFILER.snapshot()
    return None


def _close_stage1_worker() -> None:
    """Release this process's GDAL/PROJ objects.

    The transformer and the dataset are held by ``ctx`` as dataclass fields.
    Dropping them explicitly, in this order and while the dataset is still
    open, tears the GDAL/PROJ objects down during normal execution rather than
    at interpreter shutdown, which causes a silent "Error in sys.excepthook"
    crash for non-WGS84 rasters.
    """
    if not _WORKER:
        return
    ctx = _WORKER.pop("ctx", None)
    _WORKER.pop("transformer", None)
    _WORKER.pop("func", None)
    if hasattr(ctx, "close"):
        ctx.close()
    del ctx
    gc.collect()
    src = _WORKER.pop("src", None)
    if src is not None:
        src.close()
    env = _WORKER.pop("env", None)
    if env is not None:
        env.__exit__(None, None, None)
    _WORKER.clear()


def initial_index(
    dggs: str,
    raster_input: Path | str,
    output: Path,
    resolution: int,
    parent_res: None | int,
    bands: Sequence[int | str] | None = None,
    nodata_policy: str = "omit",
    emit_nodata_value: int | float | None = None,
    **kwargs,
) -> Path:
    """
    Responsible for opening the raster_input and performing DGGS indexing per window.

    Pixel centre coordinates are projected from the source CRS to WGS84 using
    pyproj.Transformer, preserving original raster values without resampling.

    This function passes a path to a temporary directory (which contains
    the output of this "stage 1" processing) to a secondary function
    that addresses issues at the boundaries of raster windows.
    """
    validate_config(
        kwargs.get("point"),
        kwargs.get("overlay"),
        kwargs.get("sample"),
        kwargs.get("hist_bins"),
        kwargs.get("hist_width"),
        kwargs.get("hist_weight"),
        kwargs.get("hist_normalize"),
    )
    internal = resolve_to_internal(
        kwargs.get("point"),
        kwargs.get("overlay"),
        kwargs.get("sample"),
    )
    kwargs = {**kwargs, **internal}
    kwargs["hist_spec"] = _build_histogram_spec(kwargs)

    indexer = idxfactory.indexer_instance(dggs, kwargs.get("grid"))

    if (
        kwargs["transfer"] in {const.Transfer.SAMPLE, *const.OVERLAY_TRANSFER_KEYS}
        and not indexer.SUPPORTS_CELL_ENUMERATION
    ):
        raise click.UsageError(
            f"--transfer {kwargs['transfer']!r} requires spatial cell enumeration, "
            f"which is not supported by the {dggs!r} DGGS."
        )

    if (
        kwargs.get("cell_id", const.CellId.STRING) == const.CellId.UINT64
        and not indexer.has_uint64
    ):
        raise click.UsageError(
            f"--cell-id uint64: the {dggs!r} DGGS has no integer cell form "
            f"(its cell IDs are strings such as geohashes or Maidenhead "
            f"locators), or integer support has not been implemented for it yet."
        )

    short = (int(resolution) - int(parent_res)) % indexer.COMPACTION_STEP
    if kwargs.get("compact") and short:
        LOGGER.warning(
            "%s compacts %d levels at a time: with -r %d -pr %d the coarsest "
            "compacted cell is level %d, not %d",
            dggs,
            indexer.COMPACTION_STEP,
            int(resolution),
            int(parent_res),
            int(parent_res) + short,
            int(parent_res),
        )

    LOGGER.info(
        "Indexing %s at %s resolution %d, parent resolution %d",
        raster_input,
        str(dggs),
        int(resolution),
        int(parent_res),
    )

    with tempfile.TemporaryDirectory() as tmpdir:
        LOGGER.debug(f"Create temporary directory {tmpdir}")

        remote_sources = _remote_sources(raster_input)
        if remote_sources:
            LOGGER.info(
                "Remote input (%s): a failed window read is retried up to %d times",
                remote_sources[0],
                _WINDOW_READ_ATTEMPTS - 1,
            )
        with rio.Env(**_gdal_http_retry_options(bool(remote_sources))):
            with rio.open(raster_input, mode="r", sharing=False) as src:
                LOGGER.debug("Source CRS: %s", src.crs)
                band_names = tuple(src.descriptions) if src.descriptions else tuple()
                count = src.count  # Bands
                labels_by_index = {
                    i: (
                        band_names[i - 1]
                        if i - 1 < len(band_names) and band_names[i - 1]
                        else f"band_{i}"
                    )
                    for i in range(1, count + 1)
                }
                use_mask = bool(kwargs.get("use_mask", True))
                if not bands:  # Covers None or empty tuple
                    selected_indices = list(range(1, count + 1))
                    if use_mask:
                        # An alpha band expresses validity, not data: with masks
                        # honoured it is consumed as the dataset mask rather than
                        # emitted. Selecting it explicitly with -b still emits it.
                        alpha = [
                            i
                            for i in selected_indices
                            if src.colorinterp[i - 1] == ColorInterp.alpha
                        ]
                        if alpha and len(alpha) < len(selected_indices):
                            LOGGER.info(
                                "Alpha band(s) %s used as the dataset mask and not "
                                "emitted; select explicitly with -b to emit as data "
                                "(or pass --no-mask)",
                                alpha,
                            )
                            selected_indices = [
                                i for i in selected_indices if i not in alpha
                            ]
                else:
                    if all(isinstance(b, int) or str(b).isdigit() for b in bands):
                        selected_indices = list(map(int, bands))
                    else:
                        name_to_index = {v: k for k, v in labels_by_index.items()}
                        try:
                            selected_indices = [name_to_index[str(b)] for b in bands]
                        except KeyError as e:
                            raise ValueError(
                                f"Requested band name not found: {e.args[0]}"
                            ) from e
                    # Validate
                    for i in selected_indices:
                        if i < 1 or i > count:
                            raise ValueError(
                                f"Band index out of range: {i} (1..{count})"
                            )
                    # De-duplicate, preserving order
                    seen = set()
                    selected_indices = [
                        i for i in selected_indices if not (i in seen or seen.add(i))
                    ]

                windows = coalesce_windows(
                    [window for _, window in src.block_windows()]
                )
                LOGGER.debug(
                    "%d windows",
                    len(windows),
                )

                # Context for --profile: timings are only interpretable
                # against the shape of the work they measure.
                PROFILER.note("windows", len(windows))
                PROFILER.note("bands", len(selected_indices))
                PROFILER.note("raster_size", f"{src.width}x{src.height}")
                PROFILER.note(
                    "block_shape", f"{src.block_shapes[0][1]}x{src.block_shapes[0][0]}"
                )
                PROFILER.note("internally_tiled", bool(src.profile.get("tiled", False)))
                PROFILER.note("jobs", kwargs["jobs"])

                selected_labels = tuple([labels_by_index[i] for i in selected_indices])
                kwargs["source_pixel_dtypes"] = {
                    label: np.dtype(src.dtypes[idx - 1])
                    for idx, label in zip(
                        selected_indices, selected_labels, strict=True
                    )
                }
                processes = max(1, int(kwargs["jobs"]))
                cfg = {
                    "raster_input": str(raster_input),
                    "dggs": dggs,
                    "grid": kwargs.get("grid"),
                    "resolution": resolution,
                    "parent_res": parent_res,
                    "selected_indices": tuple(selected_indices),
                    "selected_labels": selected_labels,
                    "nodata_policy": nodata_policy,
                    "emit_nodata_value": emit_nodata_value,
                    "use_mask": use_mask,
                    "transfer": kwargs["transfer"],
                    "interp": kwargs.get("interp", const.Interp.NN),
                    "op": kwargs.get("op"),
                    "out": kwargs.get("out"),
                    "min_valid_coverage": kwargs.get("valid_coverage_threshold", 0.0),
                    "decimals": kwargs.get("decimals"),
                    "hist_spec": kwargs.get("hist_spec"),
                    "compression": kwargs["compression"],
                    "tmpdir": tmpdir,
                    "profile": PROFILER.enabled,
                    # GDAL sizes its block cache as a share of total RAM per
                    # process, so N workers would each claim a full share.
                    "gdal_cachemax_mb": max(
                        _MIN_GDAL_CACHE_MB, _gdal_cache_budget_mb() // processes
                    ),
                    "overlay_shared_paths": {},
                    "remote": bool(remote_sources),
                }

                # --overlay may need raster-sized weights and validity rasters.
                # Build them once here and let every worker attach to them; each
                # worker building its own would mean N full-raster reads, writes
                # and (for a geographic CRS) N passes of a per-row Python loop.
                shared_overlay = None
                if kwargs["transfer"] in const.OVERLAY_TRANSFER_KEYS:
                    shared_overlay = _OverlayIndexer(
                        raster_input=cfg["raster_input"],
                        indexer=indexer,
                        resolution=resolution,
                        parent_res=parent_res,
                        selected_labels=selected_labels,
                        selected_indices=cfg["selected_indices"],
                        nodata_policy=nodata_policy,
                        emit_nodata_value=emit_nodata_value,
                        write_result=None,
                        op=kwargs["op"],
                        out=kwargs["out"],
                        min_valid_coverage=cfg["min_valid_coverage"],
                        decimals=cfg["decimals"],
                        hist_spec=cfg["hist_spec"],
                        use_mask=use_mask,
                    )
                    cfg["overlay_shared_paths"] = shared_overlay.shared_temp_paths()

                window_args = [
                    (w.col_off, w.row_off, w.width, w.height) for w in windows
                ]
                try:
                    with (
                        PROFILER.phase("stage1.wall"),
                        tqdm(total=len(windows), desc="Raster windows") as pbar,
                    ):
                        if processes > 1:
                            # One snapshot per worker: a worker's totals only
                            # grow, so the last one it sends is its total.
                            latest: dict[int, dict] = {}
                            with ProcessPoolExecutor(
                                max_workers=processes,
                                initializer=_init_stage1_worker,
                                initargs=(cfg,),
                                mp_context=multiprocessing.get_context(_START_METHOD),
                            ) as executor:
                                for result in executor.map(
                                    _run_stage1_window,
                                    window_args,
                                    chunksize=max(
                                        1, len(window_args) // (processes * 4)
                                    ),
                                ):
                                    if result is not None:
                                        latest[result[0]] = result[1]
                                    pbar.update(1)
                            for snapshot in latest.values():
                                PROFILER.merge(snapshot)
                        else:
                            # Inline: a pool of one would pay for machinery it
                            # cannot use.
                            _setup_stage1_worker(cfg)
                            try:
                                with _arrow_threads(1):
                                    for window_arg in window_args:
                                        _run_stage1_window(window_arg)
                                        pbar.update(1)
                            finally:
                                _close_stage1_worker()
                finally:
                    if shared_overlay is not None:
                        shared_overlay.close()
                    del shared_overlay
                    gc.collect()
            LOGGER.debug("Stage 1 (primary indexing) complete")
            return address_boundary_issues(
                indexer,
                tmpdir,
                output,
                resolution,
                parent_res,
                **kwargs,
            )
