"""
A raster with more than 100 bands must not fragment the frame a window is
built in.

pandas keeps a block per column added to a frame one at a time, and warns
(PerformanceWarning: DataFrame is highly fragmented) on each insert once there
are more than 100. Stage 1 built its frame from one array per band and then
inserted the cell and parent columns, so a 128-band input raised the warning
twice per window: 1.7 MB of it in the log of a 2,067-window job
(raster2dggs#149).
"""

import warnings

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
import rasterio
from click.testing import CliRunner
from rasterio.crs import CRS
from rasterio.transform import from_bounds

from raster2dggs.cli import cli
from raster2dggs.cli_factory import SPECS
from raster2dggs.indexerfactory import INDEXER_LOOKUP, indexer_instance

# Past pandas' threshold of 100 blocks.
_BANDS = 130
_SIZE = 8
_BOUNDS = (174.0, -41.1, 174.1, -41.0)
_SPEC_BY_NAME = {s.name: s for s in SPECS}
_RES_BY_DGGS = {"maidenhead": 3}
_DEFAULT_RES = 7


def _one_dggs_per_indexer_module():
    seen, names = set(), []
    for name, (module_path, _class_name, _extra) in INDEXER_LOOKUP.items():
        if module_path not in seen:
            seen.add(module_path)
            names.append(name)
    return names


def _safe_res(name):
    spec = _SPEC_BY_NAME[name]
    return max(spec.min_res, min(_RES_BY_DGGS.get(name, _DEFAULT_RES), spec.max_res))


@pytest.fixture(scope="module")
def wide_raster(tmp_path_factory):
    path = tmp_path_factory.mktemp("wide") / "wide.tif"
    # A few distinct whole values, so that the categorical outputs (list,
    # histogram, fractions, mode) have something to count.
    data = (np.arange(_BANDS * _SIZE * _SIZE) % 5).astype(np.float32)
    data = data.reshape(_BANDS, _SIZE, _SIZE)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=_SIZE,
        width=_SIZE,
        count=_BANDS,
        dtype="float32",
        crs=CRS.from_epsg(4326),
        transform=from_bounds(*_BOUNDS, _SIZE, _SIZE),
    ) as dst:
        dst.write(data)
    return str(path)


def _run(dggs, raster, out, *extra):
    """Index in this process, so that a warning raised in Stage 1 reaches the
    test, with pandas' fragmentation warning made an error."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", pd.errors.PerformanceWarning)
        result = CliRunner().invoke(
            cli,
            [dggs, raster, str(out), "-r", str(_safe_res(dggs)), "--jobs", "1", *extra],
            catch_exceptions=False,
        )
    assert result.exit_code == 0, result.output
    return pq.read_table(out)


def test_the_fixture_is_wide_enough_to_warn():
    """Guards the guard: a frame of this many columns does warn on an insert,
    so the tests below would fail on a pandas that still inserts."""
    frame = pd.DataFrame(
        {i: np.zeros(4, dtype=np.float32) for i in range(_BANDS)}, copy=False
    )
    with pytest.warns(pd.errors.PerformanceWarning):
        frame["cell"] = np.zeros(4, dtype=np.uint64)


@pytest.mark.parametrize("dggs", _one_dggs_per_indexer_module())
def test_point_transfer(dggs, wide_raster, tmp_path):
    try:
        indexer_instance(dggs)
    except ImportError:
        pytest.skip(f"{dggs} extra not installed")
    table = _run(dggs, wide_raster, tmp_path / "out")
    bands = [name for name in table.column_names if name.startswith("band_")]
    assert len(bands) == _BANDS
    assert table.num_rows > 0


@pytest.mark.parametrize(
    "options",
    [
        # Stage 2's aggregation paths
        ("-a", "mean,max"),
        ("--point", "list"),
        ("--point", "histogram"),
        ("--decimals", "2"),
        ("--compact",),
        ("--cell-id", "uint64"),
        ("--geo", "polygon"),
        ("--nodata", "emit"),
        # the other transfer strategies
        ("--sample", "nn"),
        ("--sample", "bilinear"),
        ("--sample", "bilinear", "--nodata", "emit"),
        ("--overlay", "weighted"),
        ("--overlay", "weighted", "--nodata", "emit"),
        ("--overlay", "mode"),
        ("--overlay", "mass-preserve"),
        ("--overlay", "fractions"),
        ("--overlay", "list"),
        ("--overlay", "histogram"),
    ],
    ids=" ".join,
)
def test_every_path_a_window_or_partition_takes(options, wide_raster, tmp_path):
    table = _run("h3", wide_raster, tmp_path / "out", *options)
    bands = [name for name in table.column_names if name.startswith("band_")]
    assert len(bands) == _BANDS
    assert table.num_rows > 0
