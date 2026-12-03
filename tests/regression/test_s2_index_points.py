"""
S2 ``_index_points`` must reproduce s2sphere's cell ids exactly.

The per-point path in s2sphere builds a CellId object per pixel and walks the
objects again for the partition parents, which dominated Stage 1 for --point.
The replacement computes ids in numpy, so it is checked here against the
object-per-point reference on the inputs that stress the face/UV/Hilbert
steps: face boundaries, the poles, the antimeridian, and faces 4 and 5 whose
ids exceed int64.
"""

import numpy as np
import pytest

try:
    import s2sphere

    from raster2dggs.indexerfactory import indexer_instance
except ImportError:
    pytest.skip("s2 extra not installed", allow_module_level=True)


def _reference(lons, lats, resolution, parent_res):
    cells, parents = [], []
    for lon, lat in zip(lons.tolist(), lats.tolist(), strict=True):
        c = s2sphere.CellId.from_lat_lng(s2sphere.LatLng.from_degrees(lat, lon))
        cells.append(c.parent(resolution).id())
        parents.append(c.parent(parent_res).id())
    return np.array(cells, dtype=np.uint64), np.array(parents, dtype=np.uint64)


def _awkward_points():
    """Points on and around every place the projection changes branch."""
    # Face boundaries sit on the planes x=±y, y=±z, x=±z: lon in {±45, ±135},
    # and the lat where |z| = |x| or |y| on the lon=0/90 meridians.
    lons = np.array([-180.0, -135.0, -90.0, -45.0, 0.0, 45.0, 90.0, 135.0, 180.0])
    lats = np.array([-90.0, -45.0, -35.26438968, 0.0, 35.26438968, 45.0, 90.0])
    grid_lon, grid_lat = np.meshgrid(lons, lats)
    eps = np.array([-1e-9, 0.0, 1e-9])
    lon = (grid_lon.ravel()[:, None] + eps[None, :]).ravel()
    lat = (grid_lat.ravel()[:, None] + eps[None, :]).ravel()
    keep = (np.abs(lat) <= 90.0) & (np.abs(lon) <= 180.0)
    return lon[keep], lat[keep]


def _random_points(n=20000, seed=0):
    rng = np.random.default_rng(seed)
    lon = rng.uniform(-180.0, 180.0, n)
    lat = np.degrees(np.arcsin(rng.uniform(-1.0, 1.0, n)))  # uniform on the sphere
    return lon, lat


@pytest.fixture(scope="module")
def indexer():
    return indexer_instance("s2")


@pytest.mark.parametrize("resolution,parent_res", [(12, 7), (30, 0), (1, 0), (20, 19)])
@pytest.mark.parametrize(
    "points", [_awkward_points, _random_points], ids=["awkward", "random"]
)
def test_index_points_matches_s2sphere(indexer, points, resolution, parent_res):
    lon, lat = points()
    cells, parents = indexer._index_points(lon, lat, resolution, parent_res)
    ref_cells, ref_parents = _reference(lon, lat, resolution, parent_res)

    assert cells.dtype == np.uint64 and parents.dtype == np.uint64
    bad = np.flatnonzero(cells != ref_cells)
    assert bad.size == 0, (
        f"{bad.size} cells differ, first at lon/lat {lon[bad[0]]}, {lat[bad[0]]}"
    )
    bad = np.flatnonzero(parents != ref_parents)
    assert bad.size == 0, (
        f"{bad.size} parents differ, first at lon/lat {lon[bad[0]]}, {lat[bad[0]]}"
    )


def test_index_points_keeps_faces_4_and_5_above_int64(indexer):
    """Faces 4 and 5 (x<0 and z<0 hemispheres' thirds) carry the top bit."""
    lon = np.array([-100.0, 170.0, -160.0, 0.0])
    lat = np.array([0.0, -10.0, -80.0, -89.0])
    cells, parents = indexer._index_points(lon, lat, 12, 7)
    faces = (cells >> np.uint64(61)).astype(int)
    assert set(faces.tolist()) >= {4, 5}
    assert (cells[faces >= 4] > np.uint64(2**63)).all()
    assert np.array_equal(cells, _reference(lon, lat, 12, 7)[0])
    assert np.array_equal(parents, _reference(lon, lat, 12, 7)[1])


def test_index_points_empty(indexer):
    cells, parents = indexer._index_points(np.array([]), np.array([]), 12, 7)
    assert cells.dtype == np.uint64 and parents.dtype == np.uint64
    assert len(cells) == len(parents) == 0
