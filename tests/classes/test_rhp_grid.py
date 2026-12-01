"""
rhp --grid: which rHEALPix grid the cells are named in, the uint64 output
form, and what a grid's refinement ratio changes downstream of it.
"""

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely
from classes.helpers import make_gradient_raster, make_raster
from click.testing import CliRunner

from raster2dggs.cli import cli

try:
    import rhealpixdggs.rhp_wrappers as rhpw
    from rhealpixdggs.dggs import WGS84_003, WGS84_003_OGC

    import raster2dggs.constants as const
    from raster2dggs.indexers.rhprasterindexer import RHPRasterIndexer, resolve_grid
except ImportError:
    pytest.skip("rhp extra not installed", allow_module_level=True)

_BOUNDS = (174.0, -41.1, 174.1, -41.0)
_SIZE = 10
_RES = 9


def _pixel_centres():
    min_lon, min_lat, max_lon, max_lat = _BOUNDS
    step = (max_lon - min_lon) / _SIZE
    lons = min_lon + step * (np.arange(_SIZE) + 0.5)
    lats = min_lat + step * (np.arange(_SIZE) + 0.5)
    return [(lon, lat) for lon in lons for lat in lats]


def _cells_of_pixel_centres(grid, resolution=_RES) -> set[str]:
    """Ground truth by the scalar wrapper, not the array call the indexer makes."""
    return {
        rhpw.geo_to_rhp(lat, lon, resolution, plane=False, dggs=grid)
        for lon, lat in _pixel_centres()
    }


@pytest.fixture(scope="module")
def raster(tmp_path_factory):
    path = tmp_path_factory.mktemp("rhpgrid") / "uniform.tif"
    make_raster(str(path), _BOUNDS, _SIZE, pixel_value=42.0)
    return str(path)


@pytest.fixture
def run(raster, tmp_path):
    def _run(*extra, resolution=_RES, expect_ok=True, source=None):
        out = tmp_path / "out"
        result = CliRunner().invoke(
            cli,
            [
                "rhp",
                source or raster,
                str(out),
                "-r",
                str(resolution),
                "--jobs",
                "1",
                "--overwrite",
                *extra,
            ],
            catch_exceptions=False,
        )
        if not expect_ok:
            return result
        assert result.exit_code == 0, result.output
        return pq.read_table(out)

    return _run


def test_default_grid_is_the_ogc_registered_one(run):
    table = run()
    assert set(table.column("rhp_09").to_pylist()) == _cells_of_pixel_centres(
        WGS84_003_OGC
    )


def test_grid_spec_selects_another_grid(run):
    cells = set(run("--grid", "003").column("rhp_09").to_pylist())
    assert cells == _cells_of_pixel_centres(WGS84_003)
    # the two grids name different cells
    assert cells != _cells_of_pixel_centres(WGS84_003_OGC)


def test_spec_with_the_registered_grids_parameters_is_that_grid(run):
    assert resolve_grid("003@50") is WGS84_003_OGC
    by_spec = run("--grid", "003@50").to_pandas()
    by_default = run().to_pandas()
    pd.testing.assert_frame_equal(by_spec, by_default)


def test_grid_by_uri(run):
    by_uri = run("--grid", const.RHP_DEFAULT_GRID).to_pandas()
    pd.testing.assert_frame_equal(by_uri, run().to_pandas())


@pytest.mark.parametrize("grid", ["993", "004", "003@east", "rHEALPix"])
def test_malformed_grid_is_rejected_at_parse_time(run, grid):
    result = run("--grid", grid, expect_ok=False)
    assert result.exit_code != 0
    assert "Invalid value for '--grid'" in result.output


def test_unregistered_uri_is_rejected_before_any_output(run, tmp_path):
    result = run("--grid", "https://example.org/def/dggrs/none", expect_ok=False)
    assert result.exit_code != 0
    assert "--grid" in result.output
    assert not (tmp_path / "out").exists()


def test_other_commands_take_no_grid(raster, tmp_path):
    result = CliRunner().invoke(
        cli, ["h3", raster, str(tmp_path / "out"), "-r", "9", "--grid", "003"]
    )
    assert result.exit_code != 0
    assert "No such option" in result.output


def test_dggal_rhealpix_command_is_retired(raster, tmp_path):
    result = CliRunner().invoke(
        cli, ["rhealpix", raster, str(tmp_path / "out"), "-r", "9"]
    )
    assert result.exit_code != 0
    assert "No such command" in result.output


class TestResolutionRange:
    def test_resolution_beyond_the_grids_finest_is_rejected(self, run, tmp_path):
        # 16 is inside the command's range (N_side 2 grids go to 24) but
        # beyond the default grid's 15
        result = run(resolution=16, expect_ok=False)
        assert result.exit_code != 0
        assert "-r/--resolution" in result.output
        assert not (tmp_path / "out").exists()

    def test_n_side_2_grid_accepts_what_n_side_3_cannot(self, run):
        table = run("--grid", "002", resolution=16)
        assert "rhp_16" in table.column_names

    def test_max_resolution_is_the_grids(self):
        assert RHPRasterIndexer("rhp").max_resolution == WGS84_003_OGC.max_resolution
        assert RHPRasterIndexer("rhp", "002").max_resolution == const.MAX_RHP

    def test_auto_resolution_stays_within_the_grid(self, tmp_path):
        from raster2dggs import common

        # pixels far finer than any cell, so the coarser-than-a-pixel search
        # runs to the grid's end
        path = tmp_path / "fine.tif"
        make_raster(str(path), (174.0, -41.0, 174.0 + 1e-9, -41.0 + 1e-9), 4)
        got = common.resolve_resolution_mode(
            const.ResolutionMode.LARGER_THAN_PIXEL,
            "rhp",
            str(path),
            const.MIN_RHP,
            const.MAX_RHP,
        )
        assert got == WGS84_003_OGC.max_resolution


class TestRefinementRatio:
    """An N_side 2 grid has 4 children per cell where N_side 3 has 9."""

    @pytest.fixture
    def quad(self):
        return RHPRasterIndexer("rhp", "002")

    def test_children_counts(self, quad):
        assert quad.cell_to_children_size("N", 1) == 4
        assert quad.cell_to_children_size("N", 3) == 64
        assert RHPRasterIndexer("rhp").cell_to_children_size("N", 3) == 729

    @pytest.mark.parametrize("resolution", [0, 1, 5, 12])
    def test_cell_area_matches_the_library(self, quad, resolution):
        expected = quad.grid.cell_area(resolution, plane=False)
        assert quad.cell_area_m2(resolution, 0, 0) == pytest.approx(expected, rel=1e-9)

    def test_default_partitioning_parent_holds_about_64k_cells(self, quad, run):
        assert quad.default_parent_offset == 8
        assert RHPRasterIndexer("rhp").default_parent_offset == 5
        assert "rhp_08" in run("--grid", "002", resolution=16).column_names
        assert "rhp_04" in run().column_names

    def test_compaction_merges_four_siblings(self, quad):
        siblings = ["N00", "N01", "N02", "N03"]
        df = pd.DataFrame(
            {"band_1": [7.0] * 4, "rhp_00": ["N"] * 4},
            index=pd.Index(siblings, name="rhp_02"),
        )
        # parent_res 1: N0 is as coarse as compaction may go
        out = quad.compaction(df, 2, 1)
        assert list(out.index) == ["N0"]

    def test_compact_run_expands_to_the_uncompacted_cells(self, run):
        full = set(run("--grid", "002", resolution=14).column("rhp_14").to_pylist())
        compacted = run("--grid", "002", "--compact", resolution=14)
        cells = compacted.column("rhp_14").to_pylist()
        assert any(len(c) - 1 < 14 for c in cells), "nothing was compacted"
        expanded = {
            full_cell for full_cell in full if any(map(full_cell.startswith, cells))
        }
        assert expanded == full
        # no cell is covered twice
        assert sum(4 ** (14 - (len(c) - 1)) for c in cells) == len(full)


class TestUint64:
    def test_integer_cells_and_parents(self, run):
        table = run("--cell-id", "uint64")
        assert table.schema.field("rhp_09").type == pa.uint64()
        parents = table.column("rhp_04")
        # the hive partition key reads back as a dictionary of the written values
        assert pa.types.is_integer(parents.type) or pa.types.is_dictionary(parents.type)

    def test_integers_are_the_grids_identifiers_of_the_string_cells(self, run):
        text = run().to_pandas()
        ints = run("--cell-id", "uint64").to_pandas()
        assert ints.index.dtype == np.uint64
        decoded = WGS84_003_OGC.indices_from_uint64(ints.index.to_numpy())
        assert sorted(decoded) == sorted(text.index)
        by_cell = pd.Series(ints["band_1"].to_numpy(), index=decoded)
        assert (
            by_cell.reindex(text.index).to_numpy() == text["band_1"].to_numpy()
        ).all()

    def test_ogc_identifier_layout(self, run):
        ints = run("--cell-id", "uint64").to_pandas().index.to_numpy()
        # level << 59 | row << 30 | column
        assert set((ints >> np.uint64(59)).tolist()) == {_RES}

    def test_rows_are_in_integer_order(self, run, tmp_path):
        run("--cell-id", "uint64")
        for part in sorted((tmp_path / "out").rglob("*.parquet")):
            cells = pq.read_table(part).column("rhp_09").to_numpy()
            assert (np.diff(cells.astype(object)) > 0).all()

    def test_parent_integers_are_the_parents(self, run, tmp_path):
        run("--cell-id", "uint64")
        for directory in (tmp_path / "out").iterdir():
            if not directory.is_dir():
                continue
            (parent,) = WGS84_003_OGC.indices_from_uint64(
                np.array([int(directory.name.split("=")[1])], dtype=np.uint64)
            )
            cells = pq.read_table(next(directory.glob("*.parquet"))).column("rhp_09")
            children = WGS84_003_OGC.indices_from_uint64(cells.to_numpy())
            assert len(parent) == 5 and all(c.startswith(parent) for c in children)

    def test_compacted_integers_keep_their_level(self, run):
        # sampled at cell centres, so every cell in the raster has a value and
        # whole sets of siblings exist to merge
        args = ("--compact", "--sample", "nn")
        cells = run(*args, "--cell-id", "uint64", resolution=10).to_pandas().index
        text = set(run(*args, resolution=10).to_pandas().index)
        assert set(WGS84_003_OGC.indices_from_uint64(cells.to_numpy())) == text
        assert len({len(c) for c in text}) > 1, "nothing was compacted"

    def test_geoparquet_geometry_stays_with_its_cell(self, tmp_path, run):
        # a gradient, so a geometry attached to the wrong row would show
        path = tmp_path / "gradient.tif"
        make_gradient_raster(str(path), _BOUNDS, _SIZE)
        table = run("--cell-id", "uint64", "--geo", "polygon", source=str(path))
        frame = table.to_pandas()
        cells = WGS84_003_OGC.indices_from_uint64(frame.index.to_numpy())
        polygons = shapely.from_wkb(frame["geometry"].to_numpy())
        for cell, polygon in zip(cells, polygons, strict=True):
            lon, lat = rhpw.rhp_to_geo(cell, plane=False, dggs=WGS84_003_OGC)
            assert polygon.contains(shapely.Point(lon, lat))
        assert (np.diff(frame.index.to_numpy().astype(object)) > 0).all()
        text = run("--geo", "polygon", source=str(path)).to_pandas()
        by_cell = pd.Series(frame["band_1"].to_numpy(), index=cells)
        assert (
            by_cell.reindex(text.index).to_numpy() == text["band_1"].to_numpy()
        ).all()
