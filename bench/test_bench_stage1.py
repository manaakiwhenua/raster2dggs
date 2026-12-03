"""
Stage 1 benchmarks: the per-window path, which is where ``--point`` spends
almost all of its time.

Run with ``pytest bench/`` -- see bench/README.md. These are not collected by
a plain ``pytest`` run, because ``testpaths`` is ``tests``.
"""

from __future__ import annotations

import numpy as np
import pytest
from conftest import DGGS_NAMES, parent_res_for, resolution_for

from raster2dggs.indexerfactory import indexer_instance

_ROWS = 4096  # a 64x64 window's worth of valid pixels


@pytest.mark.parametrize("dggs", DGGS_NAMES)
def test_index_points_leaves_input_alone(make_points, dggs):
    """The benchmark below reuses one pair of arrays across rounds, which is
    only sound because ``_index_points`` does not modify what it is given.
    Asserted rather than assumed: a backend that did would make every round
    after the first measure a different workload."""
    indexer = indexer_instance(dggs)
    resolution = resolution_for(dggs)
    x, y = make_points(rows=64)
    before = x.copy(), y.copy()
    indexer._index_points(x, y, resolution, parent_res_for(dggs, resolution))
    assert np.array_equal(x, before[0]) and np.array_equal(y, before[1])


@pytest.mark.benchmark(group="dggs cell assignment")
@pytest.mark.parametrize("dggs", DGGS_NAMES)
def test_index_points(benchmark, make_points, dggs):
    """Cost of turning lon/lat into cells and parent cells, per backend.

    This is the phase reported as ``stage1.dggs_index`` by ``--profile``, and
    the one a batched or native implementation would target. Divide by
    ``_ROWS`` for a per-pixel cost comparable across backends.
    """
    indexer = indexer_instance(dggs)
    resolution = resolution_for(dggs)
    parent_res = parent_res_for(dggs, resolution)
    x, y = make_points(rows=_ROWS)

    cells, parents = benchmark(indexer._index_points, x, y, resolution, parent_res)

    assert len(cells) == len(parents) == _ROWS


@pytest.mark.benchmark(group="stage 1 window, by band count")
@pytest.mark.parametrize("bands", [1, 3, 10])
def test_index_func_bands(benchmark, make_block, transformer, bands):
    """The whole per-window path against band count.

    Cost should scale close to linearly in bands. It scaled worse than that
    while the block was routed through a long-form dataframe and pivoted back
    to wide, since long form carries one row per band per pixel.
    """
    indexer = indexer_instance("h3")
    block = make_block(bands=bands, height=256, width=256)

    table = benchmark(
        indexer.index_func,
        block,
        resolution_for("h3"),
        parent_res_for("h3", resolution_for("h3")),
        nodata=np.nan,
        transformer=transformer,
    )

    assert table.num_rows > 0


@pytest.mark.benchmark(group="stage 1 window, by nodata fraction")
@pytest.mark.parametrize("nodata_fraction", [0.0, 0.5, 0.95])
def test_index_func_nodata(benchmark, make_block, transformer, nodata_fraction):
    """Nodata pixels are dropped before reprojection and indexing, so a sparse
    window should cost proportionately less than a dense one. A flat line here
    means that filter has stopped working."""
    indexer = indexer_instance("h3")
    block = make_block(bands=3, height=256, width=256, nodata_fraction=nodata_fraction)

    benchmark(
        indexer.index_func,
        block,
        resolution_for("h3"),
        parent_res_for("h3", resolution_for("h3")),
        nodata=np.nan,
        transformer=transformer,
    )


@pytest.mark.benchmark(group="stage 1 window, reprojection")
@pytest.mark.parametrize("reproject", [True, False], ids=["nztm-to-wgs84", "no-op"])
def test_index_func_reproject(benchmark, make_block, transformer, reproject):
    """The share of a window attributable to reprojecting pixel centres.

    The gap between these two is what an already-WGS84 source could avoid by
    skipping the transform, which the pipeline currently applies regardless.
    The no-op case gets a WGS84 block, since its pixel centres are used as
    lon/lat directly.
    """
    indexer = indexer_instance("h3")
    block = make_block(bands=3, height=256, width=256, wgs84=not reproject)

    benchmark(
        indexer.index_func,
        block,
        resolution_for("h3"),
        parent_res_for("h3", resolution_for("h3")),
        nodata=np.nan,
        transformer=transformer if reproject else None,
    )
