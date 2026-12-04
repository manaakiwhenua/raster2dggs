"""
The GNOSIS Global Grid: what sets it apart from the other nested DGGAL grids
(three children at a pole, and zones that are not equal in area), and that the
pipeline as a whole runs on it.
"""

import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import pytest
import shapely
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs.cli import cli

try:
    import dggal

    import raster2dggs.constants as const
    from raster2dggs.indexers.dggalrasterindexer import GNOSISGlobalGridRasterIndexer
except ImportError:
    pytest.skip("gnosis extra not installed", allow_module_level=True)

_BOUNDS = (174.0, -41.1, 174.1, -41.0)
# A quadrant: zones widen towards the pole, where one spans 90 degrees of
# longitude at this level, so a narrower box holds no polar zone's centre.
_ARCTIC = (0.0, 80.0, 90.0, 90.0)
_SIZE = 10
_RES = 12


@pytest.fixture(scope="module")
def indexer():
    return GNOSISGlobalGridRasterIndexer("gnosis")


def _zone(indexer, level, lat, lon) -> int:
    return int(indexer.dggrs.getZoneFromWGS84Centroid(level, dggal.GeoPoint(lat, lon)))


def _all_zones(indexer, level) -> list[int]:
    return [int(z) for z in indexer.dggrs.listZones(level, dggal.wholeWorld)]


class TestChildren:
    """A zone touching a pole has three children; every other zone has four."""

    @pytest.mark.parametrize("lat", [89.99, -89.99])
    def test_pole_zone_has_three_children(self, indexer, lat):
        zone = _zone(indexer, 5, lat, 10.0)
        assert len(indexer.dggrs.getZoneChildren(zone)) == 3
        assert indexer.cell_to_children_size(zone, 6) == 3

    def test_other_zones_have_four(self, indexer):
        zone = _zone(indexer, 5, -41.0, 174.0)
        assert indexer.cell_to_children_size(zone, 6) == 4
        assert indexer.cell_to_children_size(zone, 8) == 64

    def test_descendant_counts_are_not_a_power_of_the_ratio(self, indexer):
        # the pole zone's own pole-touching child has three children in turn
        zone = _zone(indexer, 5, 89.99, 10.0)
        assert indexer.cell_to_children_size(zone, 7) == 3 + 4 + 4
        assert indexer.cell_to_children_size(zone, 7) != 4**2

    @pytest.mark.parametrize("level", [0, 1, 3])
    def test_children_of_a_level_are_the_next_level(self, indexer, level):
        zones = _all_zones(indexer, level)
        assert sum(indexer.cell_to_children_size(z, level + 1) for z in zones) == len(
            _all_zones(indexer, level + 1)
        )

    @pytest.mark.parametrize(
        ("lat", "siblings"), [(89.99, 3), (-41.0, 4)], ids=["pole", "elsewhere"]
    )
    def test_compaction_merges_a_complete_set(self, indexer, lat, siblings):
        parent = _zone(indexer, 5, lat, 10.0)
        children = [int(c) for c in indexer.dggrs.getZoneChildren(parent)]
        assert len(children) == siblings
        df = pd.DataFrame(
            {
                "band_1": [7.0] * siblings,
                indexer.partition_col(5): np.array(
                    [parent] * siblings, dtype=np.uint64
                ),
            },
            index=pd.Index(
                np.array(children, dtype=np.uint64), name=indexer.index_col(6)
            ),
        )
        out = indexer.compaction(df, 6, 5)
        assert out.index.tolist() == [parent]
        # one short of the set does not merge
        partial = indexer.compaction(df.iloc[:-1], 6, 5)
        assert sorted(partial.index.tolist()) == sorted(children[:-1])


class TestArea:
    """Zones of one level differ in area, and their edges follow parallels."""

    @pytest.mark.parametrize("level", [0, 2, 4])
    def test_zone_areas_tile_the_ellipsoid(self, indexer, level):
        total = 0.0
        for zone in _all_zones(indexer, level):
            centroid = indexer.dggrs.getZoneWGS84Centroid(zone)
            total += indexer.cell_area_m2(
                level, float(centroid.lat), float(centroid.lon)
            )
        assert total == pytest.approx(const.WGS84_SURFACE_AREA_M2, rel=1e-6)

    def test_area_depends_on_latitude(self, indexer):
        equator = indexer.cell_area_m2(6, 0.0, 10.0)
        high = indexer.cell_area_m2(6, 80.0, 10.0)
        assert high > 1.3 * equator

    def test_area_is_the_zones_not_its_corner_polygons(self, indexer):
        # the corner polygon cuts across the parallels that bound a zone: at
        # the pole it is well short of the zone it stands for
        def corner_polygon_area(level, lat, lon):
            # the geodesic polygon through the corners DGGAL gives
            corners = [
                (float(p.lon), float(p.lat))
                for p in indexer.dggrs.getZoneRefinedWGS84Vertices(
                    _zone(indexer, level, lat, lon), 0
                )
            ]
            geod = pyproj.Geod(ellps="WGS84")
            return abs(geod.geometry_area_perimeter(shapely.Polygon(corners))[0])

        own = indexer.cell_area_m2(6, 89.9, 10.0)
        assert corner_polygon_area(6, 89.9, 10.0) < 0.8 * own
        # where zones are small and far from a pole the two agree
        own = indexer.cell_area_m2(12, -41.0, 174.0)
        assert corner_polygon_area(12, -41.0, 174.0) == pytest.approx(own, rel=1e-3)


class TestGeometry:
    @pytest.mark.parametrize("lat", [90.0, 89.99, -89.99, -90.0])
    def test_pole_zones_are_valid_polygons(self, indexer, lat):
        zone = _zone(indexer, 6, lat, 10.0)
        polygon = indexer.cell_to_polygon(zone)
        assert polygon.is_valid and polygon.area > 0
        assert abs(indexer.cell_to_point(zone).y) < 90

    def test_cells_in_bbox_reaches_the_pole(self, indexer):
        cells = indexer.cells_in_bbox(*_ARCTIC, 6)
        assert cells
        lons, lats = indexer.cells_to_lonlat_arrays(pd.Series(sorted(cells)))
        assert (lats >= 80).all() and lats.max() > 89
        assert ((lons >= 0) & (lons <= 90)).all()


class TestCli:
    @pytest.fixture
    def run(self, tmp_path):
        def _run(*extra, bounds=_BOUNDS, resolution=_RES):
            raster = tmp_path / "uniform.tif"
            make_raster(str(raster), bounds, _SIZE, pixel_value=42.0)
            out = tmp_path / "out"
            result = CliRunner().invoke(
                cli,
                ["gnosis", str(raster), str(out), "-r", str(resolution), "-j", "1"]
                + ["--overwrite", *extra],
                catch_exceptions=False,
            )
            assert result.exit_code == 0, result.output
            return pq.read_table(out), out

        return _run

    def test_cells_are_those_of_the_pixel_centres(self, run, indexer):
        table, _ = run()
        min_lon, min_lat, max_lon, max_lat = _BOUNDS
        step = (max_lon - min_lon) / _SIZE
        want = {
            indexer.dggrs.getZoneTextID(_zone(indexer, _RES, lat, lon))
            for lon in min_lon + step * (np.arange(_SIZE) + 0.5)
            for lat in min_lat + step * (np.arange(_SIZE) + 0.5)
        }
        assert set(table.column("gnosis_12").to_pylist()) == want
        assert set(table.column("band_1").to_pylist()) == {42.0}

    def test_default_parent_is_eight_levels_up(self, run):
        table, _ = run()
        assert "gnosis_04" in table.column_names

    def test_integer_cells(self, run, indexer):
        text, _ = run()
        ints, _ = run("--cell-id", "uint64")
        assert ints.schema.field("gnosis_12").type == pa.uint64()
        rendered = [
            indexer.dggrs.getZoneTextID(int(z))
            for z in ints.column("gnosis_12").to_pylist()
        ]
        assert sorted(rendered) == sorted(text.column("gnosis_12").to_pylist())

    @pytest.mark.parametrize(
        "transfer",
        [("--sample", "nn"), ("--overlay", "weighted")],
        ids=["sample", "overlay"],
    )
    def test_cell_enumerating_transfers(self, run, transfer):
        table, _ = run(*transfer)
        assert table.num_rows > 0
        assert table.column("band_1").to_pandas().round(3).eq(42.0).all()

    def test_polygons_enclose_their_cells_centres(self, run, indexer):
        table, _ = run("--geo", "polygon", "--sample", "nn")
        frame = table.to_pandas()
        polygons = shapely.from_wkb(frame["geometry"].to_numpy())
        for text, polygon in zip(frame.index, polygons, strict=True):
            zone = int(indexer.dggrs.getZoneFromTextID(text))
            assert polygon.contains(indexer.cell_to_point(zone))

    def test_a_raster_reaching_the_pole(self, run, indexer):
        table, _ = run(
            "--sample", "nn", "--geo", "polygon", bounds=_ARCTIC, resolution=6
        )
        frame = table.to_pandas()
        assert len(frame) == len(indexer.cells_in_bbox(*_ARCTIC, 6))
        polygons = shapely.from_wkb(frame["geometry"].to_numpy())
        assert shapely.is_valid(polygons).all()
        # the zones that touch the pole are among them
        assert (shapely.bounds(polygons)[:, 3] > 90 - 1e-6).any()

    def test_compaction_at_the_pole_expands_to_the_uncompacted_cells(
        self, run, indexer
    ):
        args = ("--sample", "nn")
        full, _ = run(*args, bounds=_ARCTIC, resolution=7)
        compacted, _ = run(*args, "--compact", bounds=_ARCTIC, resolution=7)
        cells = compacted.column("gnosis_07").to_pylist()
        zones = [int(indexer.dggrs.getZoneFromTextID(c)) for c in cells]
        levels = {indexer.dggrs.getZoneLevel(z) for z in zones}
        assert len(levels) > 1, "nothing was compacted"
        assert sum(indexer.cell_to_children_size(z, 7) for z in zones) == full.num_rows

    def test_metadata_names_the_registered_grid(self, run):
        _, out = run()
        schema = pq.read_schema(next(out.rglob("*.parquet")))
        meta = json.loads(schema.metadata[b"dggrs"])
        assert meta["codespace"] == (
            "https://www.opengis.net/def/dggrs/OGC/1.0/GNOSISGlobalGrid"
        )
        assert meta["grid"] == "GNOSISGlobalGrid"


class TestPolygonEdges:
    """A zone's north and south edges are parallels: curves in every projection
    but longitude/latitude. DGGAL gives corners only, so the indexer adds
    vertices along them, and snaps corners to the level's grid so neighbours
    agree on the coordinates they share."""

    def _ring(self, indexer, zone) -> np.ndarray:
        return np.array(indexer.cell_to_polygon(zone).exterior.coords)[:-1]

    def test_polar_zone_has_vertices_along_its_parallel_and_none_at_the_pole(
        self, indexer
    ):
        ring = self._ring(indexer, _zone(indexer, 6, 89.99, 10.0))
        at_pole = ring[ring[:, 1] == 90]
        south = ring[ring[:, 1] < 90]
        # the pole is one place: its two longitudes, and nothing between
        assert sorted(at_pole[:, 0].tolist()) == [0.0, 90.0]
        assert len(np.unique(south[:, 1])) == 1
        steps = np.diff(np.sort(south[:, 0]))
        assert len(south) == 65 and np.allclose(steps, 90 / 64)

    def test_no_segment_of_a_parallel_exceeds_the_limit(self, indexer):
        for level, lat in ((0, 30.0), (2, 30.0), (4, 85.0), (9, -89.999)):
            ring = self._ring(indexer, _zone(indexer, level, lat, 10.0))
            closed = np.vstack([ring, ring[:1]])
            along_parallel = closed[:-1, 1] == closed[1:, 1]
            not_pole = np.abs(closed[:-1, 1]) != 90
            spans = np.abs(np.diff(closed[:, 0]))[along_parallel & not_pole]
            assert spans.max() <= indexer.MAX_PARALLEL_SEGMENT_DEG

    def test_a_zone_narrower_than_the_limit_keeps_its_four_corners(self, indexer):
        assert len(self._ring(indexer, _zone(indexer, 12, -41.0, 174.0))) == 4

    def test_neighbours_share_the_vertices_of_their_common_edge(self, indexer):
        """Two zones meet under the middle of the polar zone's south edge. Each
        vertex they have on that edge must be one of the polar zone's own."""
        polar = {tuple(v) for v in self._ring(indexer, _zone(indexer, 6, 89.99, 10.0))}
        for lon in (10.0, 60.0):
            below = self._ring(indexer, _zone(indexer, 6, 88.0, lon))
            north_edge = below[below[:, 1] == below[:, 1].max()]
            assert len(north_edge) > 2
            assert all(tuple(v) in polar for v in north_edge)

    def test_corners_are_on_the_levels_grid_and_barely_moved(self, indexer):
        rng = np.random.default_rng(5)
        for _ in range(200):
            level = int(rng.integers(0, 29))
            zone = _zone(indexer, level, rng.uniform(-90, 90), rng.uniform(-180, 180))
            ring = self._ring(indexer, zone)
            raw = np.array(
                [
                    (float(p.lon), float(p.lat))
                    for p in indexer.dggrs.getZoneRefinedWGS84Vertices(zone, 0)
                ]
            )
            for corner in raw:
                assert np.abs(ring - corner).max(axis=1).min() < 1e-9
        ring = self._ring(indexer, _zone(indexer, 6, 89.99, 10.0))
        assert ring[:, 1].max() == 90.0 and 45.0 in ring[:, 0]

    @pytest.mark.parametrize(
        ("level", "lat"), [(6, 89.99), (6, 88.0), (4, 80.0), (2, 30.0), (0, -30.0)]
    )
    def test_polygon_area_is_the_zones(self, indexer, level, lat):
        """The library's zone area is independent of the polygon. The corner
        polygon is a third short of it at a pole."""
        zone = _zone(indexer, level, lat, 10.0)
        geod = pyproj.Geod(ellps="WGS84")
        got = abs(geod.geometry_area_perimeter(indexer.cell_to_polygon(zone))[0])
        assert got == pytest.approx(float(indexer.dggrs.getZoneArea(zone)), rel=3e-4)

    def test_reprojected_zones_tile_without_gaps_or_overlaps(self, indexer):
        import pyproj
        import shapely.ops

        to_polar = pyproj.Transformer.from_crs(4326, 3995, always_xy=True).transform
        extent = dggal.GeoExtent(
            ll=dggal.GeoPoint(70, -180), ur=dggal.GeoPoint(90, 180)
        )
        zones = [int(z) for z in indexer.dggrs.listZones(4, extent)]
        polygons = [
            shapely.ops.transform(to_polar, indexer.cell_to_polygon(z)) for z in zones
        ]
        union = shapely.unary_union(polygons)
        assert union.geom_type == "Polygon" and not union.interiors
        assert sum(p.area for p in polygons) == pytest.approx(union.area, rel=1e-9)


class TestOverlayInAProjectedCrs:
    """--overlay reprojects each zone's polygon into the raster's CRS, so in a
    polar projection a zone is only as right as the vertices along its
    parallels make it."""

    def test_mass_is_conserved_over_the_pole(self, tmp_path):
        import rasterio
        from rasterio.crs import CRS
        from rasterio.transform import from_bounds

        size, half_width = 60, 900_000.0  # metres either side of the pole
        raster = tmp_path / "polar.tif"
        with rasterio.open(
            raster,
            "w",
            driver="GTiff",
            height=size,
            width=size,
            count=1,
            dtype="float32",
            crs=CRS.from_epsg(3995),
            transform=from_bounds(
                -half_width, -half_width, half_width, half_width, size, size
            ),
        ) as dst:
            dst.write(np.ones((1, size, size), dtype="float32"))
        out = tmp_path / "out"
        result = CliRunner().invoke(
            cli,
            ["gnosis", str(raster), str(out), "-r", "5", "-j", "1", "-d", "none"]
            + ["--overlay", "mass-preserve"],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output
        total = pq.read_table(out).column("band_1").to_pandas().sum()
        # every pixel's unit of mass lands in some zone, once
        assert total == pytest.approx(size * size, rel=1e-3)
