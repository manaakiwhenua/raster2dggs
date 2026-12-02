"""
raster2dggs.bindings.dggal calls DGGAL's C functions through the wrapper's cffi handles,
which are not a documented surface. Every helper is checked here against the
wrapper's own answer for the same question, zone IDs exactly and coordinates
to 1e-9 degrees, so a change to the bindings fails loudly and not as wrong
cells.
"""

import numpy as np
import pandas as pd
import pytest

try:
    import dggal

    import raster2dggs.bindings.dggal as direct
    from raster2dggs.indexerfactory import indexer_instance
except ImportError:
    pytest.skip("dggal extra not installed", allow_module_level=True)


def _dggal_commands():
    """Every command backed by the DGGAL indexer module, with its finest level."""
    from raster2dggs.cli_factory import SPECS
    from raster2dggs.indexerfactory import INDEXER_LOOKUP

    return [
        (s.name, s.max_res)
        for s in SPECS
        if INDEXER_LOOKUP[s.name][0].endswith("dggalrasterindexer")
    ]


# Every DGGAL command, so a grid added to the CLI is checked without being
# listed here.
_GRIDS = [name for name, _ in _dggal_commands()]
# One grid of each family the indexer treats differently (rhombic 9R and 4R,
# both hexagonal apertures, HEALPix, the latitude/longitude grid), for the
# slower tests of the indexer under contention.
_FAMILIES = ["isea9r", "ivea4r", "isea7h", "isea3h", "healpix", "gnosis"]
_BOX = (170.0, -44.0, 174.0, -40.0)
_LEVEL = 6


@pytest.fixture(scope="module", params=_GRIDS)
def grid(request):
    return indexer_instance(request.param).dggrs


@pytest.fixture(scope="module")
def points():
    # the whole globe; none of them on a zone boundary, where the two paths
    # may differ (see test_a_point_on_a_zone_boundary)
    rng = np.random.default_rng(3)
    return rng.uniform(-180, 180, 400), rng.uniform(-90, 90, 400)


@pytest.fixture(scope="module")
def zones(grid, points):
    lons, lats = points
    levels = np.arange(len(lons)) % 9
    return np.array(
        [
            int(grid.getZoneFromWGS84Centroid(int(lv), dggal.GeoPoint(lat, lon)))
            for lv, lon, lat in zip(levels, lons, lats, strict=True)
        ],
        dtype=np.uint64,
    )


def test_points_to_zones(grid, points):
    lons, lats = points
    want = [
        int(grid.getZoneFromWGS84Centroid(_LEVEL, dggal.GeoPoint(lat, lon)))
        for lon, lat in zip(lons, lats, strict=True)
    ]
    got = direct.points_to_zones(grid, _LEVEL, lons, lats)
    assert got.dtype == np.uint64
    assert got.tolist() == want


def test_a_point_on_a_zone_boundary(grid):
    """The wrapper turns degrees into radians a unit or two in the last place
    out (-45 reads back as -44.99999999999999), which decides the zone of a
    point exactly on a boundary. The helper converts exactly, so there the
    two can name different zones; either way the zone must touch the point."""
    import shapely

    lons = np.array([0.0, 180.0, -180.0, 10.0, 45.0, -90.0])
    lats = np.array([0.0, 45.0, -45.0, 90.0, -90.0, 22.5])
    for zone, lon, lat in zip(
        direct.points_to_zones(grid, _LEVEL, lons, lats).tolist(),
        lons,
        lats,
        strict=True,
    ):
        assert zone != direct.NULL_ZONE
        assert direct.zone_level(grid, zone) == _LEVEL
        outline = shapely.Polygon(direct.refined_outline(grid, zone))
        # A planar check in longitude/latitude, so not across the
        # antimeridian's wrap nor at a pole, where every longitude is one place.
        if abs(lon) < 180 and abs(lat) < 90:
            assert outline.distance(shapely.Point(lon, lat)) < 1e-6


def test_zone_level(grid, zones):
    for zone in zones.tolist():
        assert direct.zone_level(grid, zone) == grid.getZoneLevel(zone)


def test_centroids(grid, zones):
    want = np.array(
        [
            (float(p.lon), float(p.lat))
            for p in (grid.getZoneWGS84Centroid(z) for z in zones.tolist())
        ]
    )
    got = direct.centroids(grid, zones)
    assert got.shape == (len(zones), 2)
    np.testing.assert_allclose(got, want, rtol=0, atol=1e-9)


def test_centroids_of_nothing(grid):
    assert direct.centroids(grid, np.empty(0, dtype=np.uint64)).shape == (0, 2)


@pytest.mark.parametrize("refinement", [0, 3])
def test_refined_outline(grid, zones, refinement):
    for zone in zones[:60].tolist():
        want = np.array(
            [
                (float(p.lon), float(p.lat))
                for p in grid.getZoneRefinedWGS84Vertices(zone, refinement)
            ]
        )
        got = direct.refined_outline(grid, zone, refinement)
        assert got.shape == want.shape
        np.testing.assert_allclose(got, want, rtol=0, atol=1e-9)


def test_list_zones(grid):
    extent = dggal.GeoExtent(
        ll=dggal.GeoPoint(_BOX[1], _BOX[0]), ur=dggal.GeoPoint(_BOX[3], _BOX[2])
    )
    want = [int(z) for z in grid.listZones(_LEVEL, extent)]
    got = direct.list_zones(grid, _LEVEL, _BOX)
    assert got.dtype == np.uint64
    assert got.tolist() == want and len(want) > 5


def test_list_zones_of_an_empty_extent(grid):
    # a degenerate extent may give no Array at all; that is no zones, not a crash
    got = direct.list_zones(grid, 2, (10.0, 10.0, 10.0, 10.0))
    assert got.dtype == np.uint64


def test_sub_zones(grid, zones):
    for zone in zones[:60].tolist():
        if direct.zone_level(grid, zone) > 7:
            continue
        for depth in (1, 2):
            want = [int(z) for z in grid.getSubZones(zone, depth)]
            assert direct.sub_zones(grid, zone, depth).tolist() == want
            assert direct.count_sub_zones(grid, zone, depth) == grid.countSubZones(
                zone, depth
            )


def test_first_parents(grid, zones):
    want = []
    for zone in zones.tolist():
        parents = [int(p) for p in grid.getZoneParents(zone)]
        want.append(parents[0] if parents else direct.NULL_ZONE)
    assert direct.first_parents(grid, zones).tolist() == want
    # level 0 zones, which have no parent, were among them
    assert direct.NULL_ZONE in want


def test_primary_parents(grid, zones):
    want = [int(grid.getZonePrimaryParent(z)) for z in zones.tolist()]
    assert direct.primary_parents(grid, zones).tolist() == want


def test_text_ids(grid, zones):
    want = [grid.getZoneTextID(z) for z in zones.tolist()]
    assert direct.text_ids(grid, zones) == want


def test_zone_area(grid, zones):
    for zone in zones[:60].tolist():
        assert direct.zone_area(grid, zone) == pytest.approx(
            float(grid.getZoneArea(zone)), rel=1e-12
        )


def test_results_outlive_the_library_arrays_they_were_copied_from(grid):
    """A released Array's memory is reused; what was taken from it must be a
    copy. Take two, and the first must still read as it did."""
    first = direct.list_zones(grid, _LEVEL, _BOX)
    snapshot = first.copy()
    outline = direct.refined_outline(grid, int(first[0]))
    outline_snapshot = outline.copy()
    # Results of the same sizes, which is what the freed memory is handed to.
    for other in (
        (0.0, 0.0, 4.0, 4.0),
        (10.0, 40.0, 14.0, 44.0),
        (-80.0, 0.0, -76.0, 4.0),
    ):
        direct.list_zones(grid, _LEVEL, other)
    for zone in first[-40:].tolist():
        direct.refined_outline(grid, zone)
    np.testing.assert_array_equal(first, snapshot)
    np.testing.assert_array_equal(outline, outline_snapshot)


class TestIndexerOnTheHelpers:
    """The indexer methods that moved onto the helpers, against the wrapper."""

    @pytest.fixture(params=_GRIDS)
    def indexer(self, request):
        return indexer_instance(request.param)

    def test_index_window_takes_x_as_longitude_and_y_as_latitude(self, indexer):
        grid = indexer.dggrs
        lons = np.array([172.5, 174.75, -70.25, 10.0])
        lats = np.array([-43.5, -41.25, 45.5, 80.0])
        wide = pd.DataFrame({"x": lons, "y": lats, "band_1": [1.0, 2.0, 3.0, 4.0]})
        out = indexer._index_window(wide, 8, 4)
        want = [
            int(grid.getZoneFromWGS84Centroid(8, dggal.GeoPoint(lat, lon)))
            for lon, lat in zip(lons, lats, strict=True)
        ]
        cells = out[indexer.index_col(8)]
        assert cells.dtype == np.uint64 and cells.tolist() == want
        parents = out[indexer.partition_col(4)]
        assert parents.dtype == np.uint64
        for cell, parent in zip(cells.tolist(), parents.tolist(), strict=True):
            assert grid.getZoneLevel(parent) == 4
            assert indexer._get_ancestor(cell, 4) == parent
        assert "x" not in out.columns and "y" not in out.columns

    def test_ancestors_match_walking_up_one_zone_at_a_time(self, indexer):
        grid = indexer.dggrs
        zones = direct.list_zones(grid, 7, _BOX)[:200]
        got = indexer._ancestors(zones, 3)
        want = [indexer._get_ancestor(int(z), 3) for z in zones.tolist()]
        assert got.dtype == np.uint64 and got.tolist() == want
        assert {grid.getZoneLevel(int(a)) for a in got.tolist()} == {4}

    def test_cells_in_bbox_keeps_the_zones_centred_inside(self, indexer):
        grid = indexer.dggrs
        extent = dggal.GeoExtent(
            ll=dggal.GeoPoint(_BOX[1], _BOX[0]), ur=dggal.GeoPoint(_BOX[3], _BOX[2])
        )
        want = set()
        for zone in grid.listZones(_LEVEL, extent):
            c = grid.getZoneWGS84Centroid(zone)
            if (
                _BOX[1] <= float(c.lat) <= _BOX[3]
                and _BOX[0] <= float(c.lon) <= _BOX[2]
            ):
                want.add(int(zone))
        assert indexer.cells_in_bbox(*_BOX, _LEVEL) == want

    def test_batch_geometry_equals_per_cell_geometry(self, indexer):
        zones = sorted(indexer.cells_in_bbox(*_BOX, _LEVEL))[:40]
        polygons = indexer.cells_to_polygons(zones)
        points = indexer.cells_to_points(zones)
        assert len(polygons) == len(points) == len(zones)
        for zone, polygon, point in zip(zones, polygons, points, strict=True):
            assert polygon.equals_exact(indexer.cell_to_polygon(zone), 1e-12)
            assert point.equals_exact(indexer.cell_to_point(zone), 1e-12)
            assert polygon.is_valid and polygon.contains(point)

    def test_no_cells_is_no_geometry(self, indexer):
        assert len(indexer.cells_to_polygons([])) == 0
        assert len(indexer.cells_to_points([])) == 0

    def test_cells_arrive_in_any_container(self, indexer):
        zones = sorted(indexer.cells_in_bbox(*_BOX, _LEVEL + 1))[:10]
        as_text = indexer.cells_to_string(zones)
        assert len(as_text) == len(zones) >= 3
        assert indexer.cells_to_string(np.array(zones, dtype=np.uint64)) == as_text
        assert indexer.cells_to_string(pd.Index(np.array(zones, dtype=np.uint64))) == (
            as_text
        )
        assert sorted(indexer.cells_to_string(set(zones))) == sorted(as_text)


@pytest.mark.parametrize(
    ("dggs", "max_level"), _dggal_commands(), ids=[d for d, _ in _dggal_commands()]
)
def test_text_ids_at_the_finest_level_fit_the_buffer(dggs, max_level):
    """A text ID is read out of a fixed buffer. The longest IDs are at a grid's
    finest level, in every root zone and at the far end of each."""
    grid = indexer_instance(dggs).dggrs
    rng = np.random.default_rng(17)
    lons, lats = rng.uniform(-180, 180, 300), rng.uniform(-90, 90, 300)
    zones = direct.points_to_zones(grid, max_level, lons, lats)
    assert {direct.zone_level(grid, int(z)) for z in zones.tolist()} == {max_level}
    got = direct.text_ids(grid, zones)
    assert got == [grid.getZoneTextID(z) for z in zones.tolist()]
    # nowhere near the buffer, so a longer scheme would have to be very long
    assert max(map(len, got)) < direct._TEXT_ID_BYTES // 4


class TestWorkerProcesses:
    """Stage 1 runs windows in worker processes, each importing the bindings
    and setting the library up for itself. The cells must not depend on how
    many there are."""

    @pytest.mark.parametrize(
        ("dggs", "resolution", "transfer"),
        [
            ("isea9r", 8, ("--point", "value")),
            ("isea7h", 7, ("--sample", "nn")),
            ("gnosis", 9, ("--overlay", "weighted")),
        ],
        ids=["isea9r-point", "isea7h-sample", "gnosis-overlay"],
    )
    def test_several_workers_give_what_one_gives(
        self, tmp_path, dggs, resolution, transfer
    ):
        import pyarrow.parquet as pq
        from classes.helpers import make_gradient_raster
        from click.testing import CliRunner

        from raster2dggs.cli import cli

        raster = tmp_path / "gradient.tif"
        # several windows, so the pool has more than one thing to do
        make_gradient_raster(str(raster), (170.0, -44.0, 174.0, -40.0), 1100)

        def run(jobs):
            out = tmp_path / f"out{jobs}"
            result = CliRunner().invoke(
                cli,
                [dggs, str(raster), str(out), "-r", str(resolution), *transfer]
                + ["-j", str(jobs), "--cell-id", "uint64", "-g", "polygon"],
                catch_exceptions=False,
            )
            assert result.exit_code == 0, result.output
            return pq.read_table(out).to_pandas().sort_index()

        inline, pooled = run(1), run(3)
        assert len(inline) > 300
        pd.testing.assert_frame_equal(inline, pooled)


class TestThreads:
    """Stage 2 calls one indexer from a pool of threads, a partition each, and
    a C call through cffi runs with the GIL released: several threads really
    are inside DGGAL at once. The answers must be the ones a single thread
    gets."""

    _THREADS = 8
    _ROUNDS = 4

    @pytest.mark.parametrize("dggs", _FAMILIES)
    def test_concurrent_calls_give_the_serial_answers(self, dggs):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        import shapely

        reference = indexer_instance(dggs)
        # the level at which the box holds enough zones to share out: the
        # grids refine at different rates
        level = next(
            lv
            for lv in range(6, 16)
            if len(reference.cells_in_bbox(*_BOX, lv)) >= 60 * self._THREADS
        )
        zones = np.array(sorted(reference.cells_in_bbox(*_BOX, level)), dtype=np.uint64)
        chunks = np.array_split(zones[: 400 * self._THREADS], self._THREADS)
        assert all(len(c) >= 60 for c in chunks)
        boxes = [
            (170.0 + 0.5 * i, -44.0, 170.5 + 0.5 * i, -43.0)
            for i in range(self._THREADS)
        ]
        rng = np.random.default_rng(23)
        points = [
            pd.DataFrame(
                {
                    "x": rng.uniform(165, 179, 300),
                    "y": rng.uniform(-47, -34, 300),
                    "band_1": np.arange(300.0),
                }
            )
            for _ in range(self._THREADS)
        ]

        def work(indexer, i):
            """What one Stage 1 window and one Stage 2 partition ask of it."""
            chunk = chunks[i]
            window = indexer._index_window(points[i].copy(), level + 1, level - 3)
            df = pd.DataFrame(
                {
                    "band_1": np.full(len(chunk), 7.0, dtype=np.float32),
                    indexer.partition_col(level - 4): indexer._ancestors(chunk, 4),
                },
                index=pd.Index(chunk, name=indexer.index_col(level)),
            )
            return (
                indexer.cells_to_string(chunk),
                shapely.to_wkb(indexer.cells_to_polygons(chunk)).tolist(),
                shapely.to_wkb(indexer.cells_to_points(chunk)).tolist(),
                indexer._ancestors(chunk, 3).tolist(),
                sorted(indexer.cells_in_bbox(*boxes[i], level - 1)),
                window[indexer.index_col(level + 1)].tolist(),
                window[indexer.partition_col(level - 3)].tolist(),
                sorted(indexer.compaction(df, level, level - 4).index.tolist()),
            )

        serial = [work(reference, i) for i in range(self._THREADS)]

        # A fresh indexer, so its caches are filled under contention too.
        shared = indexer_instance(dggs)
        barrier = threading.Barrier(self._THREADS)

        def contended(i):
            barrier.wait(timeout=30)
            return [work(shared, i) for _ in range(self._ROUNDS)]

        with ThreadPoolExecutor(self._THREADS) as pool:
            results = list(pool.map(contended, range(self._THREADS)))
        for i, rounds in enumerate(results):
            for got in rounds:
                assert got == serial[i]

    def test_stage_2_on_several_threads_gives_what_one_gives(self, tmp_path):
        import pyarrow.parquet as pq
        from classes.helpers import make_gradient_raster
        from click.testing import CliRunner

        from raster2dggs.cli import cli

        raster = tmp_path / "gradient.tif"
        make_gradient_raster(str(raster), (170.0, -44.0, 174.0, -40.0), 300)

        def run(jobs):
            out = tmp_path / f"out{jobs}"
            result = CliRunner().invoke(
                cli,
                ["isea7h", str(raster), str(out), "-r", "8", "-pr", "5"]
                + ["--sample", "nn", "--compact", "-g", "polygon", "-j", str(jobs)],
                catch_exceptions=False,
            )
            assert result.exit_code == 0, result.output
            # one partition per thread to work on, and then some
            assert len([d for d in out.iterdir() if d.is_dir()]) >= 8
            return pq.read_table(out).to_pandas().sort_index()

        pd.testing.assert_frame_equal(run(1), run(4))


def _resident_bytes() -> int | None:
    """This process's resident memory, where the platform reports it."""
    import os

    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError):
        return None


class _KeepsEverything:
    """The library, with releasing an instance turned into doing nothing."""

    def __init__(self, lib):
        self._lib = lib

    def __getattr__(self, name):
        return getattr(self._lib, name)

    def Instance_delete(self, instance):
        pass


@pytest.mark.skipif(_resident_bytes() is None, reason="needs /proc/self/statm")
class TestMemory:
    """The library returns a new Array from listZones, getSubZones and the
    refined vertices, and whoever takes it must release it: the wrapper does
    not, which is half of why these helpers exist. Each test repeats one call
    enough times that an unreleased result would be tens of megabytes, and
    then shows the measure does see a leak when the release is taken away."""

    _LEAK = 20 * 2**20  # what not releasing must exceed
    _STEADY = 6 * 2**20  # what releasing must stay under

    def _growth(self, call, repeats):
        for _ in range(max(10, repeats // 20)):  # let the allocator settle
            call()
        before = _resident_bytes()
        for _ in range(repeats):
            call()
        return _resident_bytes() - before

    def _check(self, monkeypatch, call, repeats):
        assert self._growth(call, repeats) < self._STEADY
        monkeypatch.setattr(direct, "_lib", _KeepsEverything(direct._lib))
        assert self._growth(call, repeats) > self._LEAK

    def test_list_zones_releases_what_it_copied(self, monkeypatch):
        grid = indexer_instance("gnosis").dggrs
        box = (160.0, -50.0, 180.0, -30.0)
        assert len(direct.list_zones(grid, 12, box)) > 40_000  # 320 kB a call
        self._check(monkeypatch, lambda: direct.list_zones(grid, 12, box), 150)

    def test_sub_zones_releases_what_it_copied(self, monkeypatch):
        grid = indexer_instance("gnosis").dggrs
        zone = int(
            direct.points_to_zones(grid, 3, np.array([172.0]), np.array([-41.0]))[0]
        )
        assert len(direct.sub_zones(grid, zone, 8)) > 60_000  # 500 kB a call
        self._check(monkeypatch, lambda: direct.sub_zones(grid, zone, 8), 100)

    def test_refined_outline_releases_what_it_copied(self, monkeypatch):
        grid = indexer_instance("isea9r").dggrs
        zone = int(
            direct.points_to_zones(grid, 8, np.array([172.0]), np.array([-41.0]))[0]
        )
        assert len(direct.refined_outline(grid, zone)) > 100  # 2 kB a call
        self._check(monkeypatch, lambda: direct.refined_outline(grid, zone), 25_000)
