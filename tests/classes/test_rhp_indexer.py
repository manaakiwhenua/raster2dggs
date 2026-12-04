"""
Unit tests for the rHEALPix indexer: the "" no-cell sentinel from
cells_from_points must be filtered like any other missing cell, and
suid-truncation parents must agree with rhp_wrappers.rhp_to_parent.
"""

import numpy as np
import pandas as pd
import pytest

try:
    import rhealpixdggs.rhp_wrappers as rhpw

    import raster2dggs.indexers.rhprasterindexer as rhpmod
except ImportError:
    pytest.skip("rhp extra not installed", allow_module_level=True)


@pytest.fixture
def indexer():
    return rhpmod.RHPRasterIndexer("rhp")


def test_index_points_maps_empty_sentinel_to_na(indexer, monkeypatch):
    # cells_from_points returns "" for a point that no cell contains.
    monkeypatch.setattr(
        rhpmod.WGS84_003_OGC,
        "cells_from_points",
        lambda u, v, res, plane: np.array(["", "Q333333"], dtype=object),
    )
    idx, parent = indexer._index_points(
        np.array([0.0, 170.5]), np.array([0.0, -40.5]), resolution=6, parent_res=2
    )
    assert pd.isna(idx.iloc[0]) and pd.isna(parent.iloc[0])
    assert idx.iloc[1] == "Q333333" and parent.iloc[1] == "Q33"


def test_index_points_agrees_with_scalar_wrapper(indexer):
    rng = np.random.default_rng(7)
    lons = rng.uniform(165, 180, 50)
    lats = rng.uniform(-47, -34, 50)
    cells, parents = indexer._index_points(lons, lats, resolution=8, parent_res=3)
    expected = [
        rhpw.geo_to_rhp(la, lo, 8, plane=False, dggs=indexer.grid)
        for la, lo in zip(lats, lons, strict=True)
    ]
    assert list(cells) == expected
    assert list(parents) == [c[:4] for c in expected]


def test_valid_set_filters_na_and_empty(indexer):
    assert indexer.valid_set({"Q333", "", None, float("nan"), "N1"}) == {"Q333", "N1"}


@pytest.mark.parametrize("cell", ["N", "Q3", "Q333", "S001450634"])
def test_parent_cells_matches_rhp_to_parent(indexer, cell):
    for res in range(len(cell)):
        assert indexer.parent_cells({cell}, res) == [rhpw.rhp_to_parent(cell, res)]


@pytest.mark.parametrize("cell", ["Q3", "Q333", "S001450634"])
def test_parent_cells_past_own_resolution_is_the_cell(indexer, cell):
    # rhealpixdggs warns on this input; the indexer's string truncation does not.
    for res in (len(cell), len(cell) + 1):
        with pytest.warns(UserWarning, match="parent resolution"):
            expected = rhpw.rhp_to_parent(cell, res)
        assert indexer.parent_cells({cell}, res) == [expected]


def test_base_cell_is_its_own_parent(indexer):
    assert indexer.parent_cells({"N"}, 0) == ["N"]
    # Requesting a resolution at or below the cell's own returns it unchanged.
    assert indexer.parent_cells({"Q33"}, 5) == ["Q33"]


def test_batch_geometry_matches_scalar(indexer):
    cells = ["N1", "Q333", "S00145", "R87"]
    batch_polys = indexer.cells_to_polygons(cells)
    batch_pts = indexer.cells_to_points(cells)
    for c, poly, pt in zip(cells, batch_polys, batch_pts, strict=True):
        assert poly.equals_exact(indexer.cell_to_polygon(c), 1e-12)
        assert pt.equals_exact(indexer.cell_to_point(c), 1e-9)


def test_overlapping_bbox_is_superset_of_centre_bbox(indexer):
    bbox = (174.0, -41.1, 174.1, -41.0)
    centre = indexer.cells_in_bbox(*bbox, 7)
    overlapping = indexer.cells_overlapping_bbox(*bbox, 7)
    assert centre and centre <= overlapping
    assert all(type(c) is str for c in centre | overlapping)


def test_overlapping_bbox_catches_edge_straddling_cell(indexer):
    # A thin box clipping one edge of a cell: the cell's centre lies outside
    # the box, so centre-based enumeration misses it and overlap keeps it.
    cell = "Q333"
    minx, miny, maxx, maxy = indexer.cell_to_polygon(cell).bounds
    sliver = (minx + (maxx - minx) * 0.98, miny, maxx + (maxx - minx) * 0.02, maxy)
    res = len(cell) - 1
    assert cell in indexer.cells_overlapping_bbox(*sliver, res)
    assert cell not in indexer.cells_in_bbox(*sliver, res)
