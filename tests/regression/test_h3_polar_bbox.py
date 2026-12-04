"""Check H3 bbox coverage against independently enumerated cell centres."""

import pytest

try:
    from h3.api import basic_int as h3

    from raster2dggs.indexers.h3rasterindexer import H3RasterIndexer
except ImportError:
    pytest.skip("h3 extra not installed", allow_module_level=True)


BBOXES = [
    (-90, 30, 90, 90),
    (-90, -90, 90, -30),
    (-166, 55, -13, 90),  # Partial last strip.
    (100, 35, 180, 88),  # Ends at the antimeridian.
    (139, -90, -119, -61),  # Crosses the antimeridian.
    (-180, -90, 180, -30),  # A full longitude range is not a zero-width polygon.
    (-1, -1, 1, 1),  # Keep the narrow path.
]


@pytest.fixture(scope="module")
def indexer():
    return H3RasterIndexer("h3")


@pytest.fixture(scope="module", params=[2, 3])
def globe(request):
    resolution = request.param
    centers = {
        cell: h3.cell_to_latlng(cell)
        for parent in h3.get_res0_cells()
        for cell in h3.cell_to_children(parent, resolution)
    }
    return resolution, centers


@pytest.mark.parametrize("bbox", BBOXES)
def test_center_and_overlap_coverage(indexer, globe, bbox):
    resolution, centers = globe
    west, south, east, north = bbox
    width = east - west
    if width < 0:
        width += 360
    expected = {
        cell
        for cell, (lat, lon) in centers.items()
        if south <= lat <= north and (lon - west) % 360 <= width
    }

    assert expected
    assert indexer.cells_in_bbox(*bbox, resolution) == expected
    assert indexer.cells_overlapping_bbox(*bbox, resolution).issuperset(expected)


def test_preserves_center_on_internal_meridian(indexer):
    cell = h3.latlng_to_cell(80, -26, 3)
    lat, lon = h3.cell_to_latlng(cell)
    bbox = (lon - 45, lat - 8, lon + 34, min(90, lat + 8))

    assert cell in indexer.cells_in_bbox(*bbox, 3)
