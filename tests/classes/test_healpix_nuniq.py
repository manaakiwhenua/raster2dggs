"""
healpix --cell-id: DGGAL's hierarchical text identifier as the string form,
NUNIQ (4 * 4^level + nested index) as the uint64 form.
"""

import random

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs.cli import cli

try:
    import dggal

    from raster2dggs.indexers.dggalrasterindexer import (
        HEALPixRasterIndexer,
        hierarchical_to_nuniq,
    )
except ImportError:
    pytest.skip("healpix extra not installed", allow_module_level=True)

_BOUNDS = (174.0, -41.1, 174.1, -41.0)
_SIZE = 10
_RES = 12
_PARENT_RES = _RES - 5


def _random_zones(n=300, max_level=14, seed=7):
    grid = dggal.HEALPix()
    rng = random.Random(seed)
    points = [
        (rng.randint(0, max_level), rng.uniform(-89.9, 89.9), rng.uniform(-180, 180))
        for _ in range(n)
    ]
    zones = np.array(
        [
            int(grid.getZoneFromWGS84Centroid(level, dggal.GeoPoint(lat, lon)))
            for level, lat, lon in points
        ],
        dtype=np.uint64,
    )
    return grid, points, zones


def _level(uniq: np.ndarray) -> np.ndarray:
    # 4 * 4^level <= uniq < 16 * 4^level
    return np.array([(int(u).bit_length() - 3) // 2 for u in uniq.tolist()])


def test_nuniq_is_in_its_levels_range():
    grid, points, zones = _random_zones()
    uniq = hierarchical_to_nuniq(zones)
    levels = np.array([level for level, _, _ in points])
    np.testing.assert_array_equal(_level(uniq), levels)
    np.testing.assert_array_equal(
        levels, [grid.getZoneLevel(int(z)) for z in zones.tolist()]
    )


def test_nuniq_is_one_to_one():
    _, _, zones = _random_zones(n=2000, max_level=6)
    distinct = np.unique(zones)
    assert len(np.unique(hierarchical_to_nuniq(distinct))) == len(distinct)


def test_nuniq_nests_as_the_grid_does():
    """In the nested scheme a parent's NUNIQ is its child's, integer-divided by
    4. DGGAL's own parent is the reference, so this pins the bit interleaving
    to the grid's hierarchy without using the conversion on both sides."""
    grid, points, zones = _random_zones()
    checked = 0
    for (level, _, _), zone in zip(points, zones.tolist(), strict=True):
        if level == 0:
            continue
        (parent,) = (int(p) for p in grid.getZoneParents(zone))
        child_uniq, parent_uniq = hierarchical_to_nuniq(
            np.array([zone, parent], dtype=np.uint64)
        ).tolist()
        assert parent_uniq == child_uniq // 4
        checked += 1
    assert checked > 200


@pytest.mark.skipif(
    not hasattr(dggal, "HEALPix_NUNIQ"), reason="this dggal has no HEALPix_NUNIQ grid"
)
def test_nuniq_matches_the_librarys_own_nuniq_grid():
    """The conversion is bit arithmetic on DGGAL's layout; the library's NUNIQ
    grid, asked for the zone at the same point, is what it must equal."""
    _, points, zones = _random_zones()
    nuniq = dggal.HEALPix_NUNIQ()
    want = np.array(
        [
            int(nuniq.getZoneFromWGS84Centroid(level, dggal.GeoPoint(lat, lon)))
            for level, lat, lon in points
        ],
        dtype=np.uint64,
    )
    np.testing.assert_array_equal(hierarchical_to_nuniq(zones), want)


def test_both_output_forms_are_renderings():
    indexer = HEALPixRasterIndexer("healpix")
    assert indexer.has_uint64
    assert indexer.cell_renderer("string") == indexer.cells_to_string
    assert indexer.cell_renderer("uint64") == indexer.cells_to_uint64


class TestCli:
    @pytest.fixture
    def raster(self, tmp_path):
        path = tmp_path / "uniform.tif"
        make_raster(str(path), _BOUNDS, _SIZE, pixel_value=42.0)
        return str(path)

    @pytest.fixture
    def run(self, raster, tmp_path):
        def _run(*extra):
            out = tmp_path / "out"
            result = CliRunner().invoke(
                cli,
                [
                    "healpix",
                    raster,
                    str(out),
                    "-r",
                    str(_RES),
                    "--jobs",
                    "1",
                    "--overwrite",
                    *extra,
                ],
                catch_exceptions=False,
            )
            assert result.exit_code == 0, result.output
            return pq.read_table(out)

        return _run

    def test_string_form_is_the_hierarchical_text_identifier(self, run):
        grid = dggal.HEALPix()
        cells = run().column(f"healpix_{_RES}").to_pylist()
        assert cells
        for text in cells:
            zone = int(grid.getZoneFromTextID(text))
            assert grid.getZoneTextID(zone) == text
            assert grid.getZoneLevel(zone) == _RES

    def test_uint64_form_is_nuniq_of_the_same_zones(self, run):
        grid = dggal.HEALPix()
        text = run().to_pandas()
        ints = run("--cell-id", "uint64")
        assert ints.schema.field(f"healpix_{_RES}").type == pa.uint64()
        ints = ints.to_pandas()
        zones = np.array(
            [int(grid.getZoneFromTextID(t)) for t in text.index], dtype=np.uint64
        )
        want = hierarchical_to_nuniq(zones)
        assert sorted(ints.index.tolist()) == sorted(want.tolist())
        assert set(_level(ints.index.to_numpy()).tolist()) == {_RES}
        by_uniq = dict(zip(want.tolist(), text["band_1"].tolist(), strict=True))
        assert [by_uniq[u] for u in ints.index.tolist()] == ints["band_1"].tolist()

    def test_partition_keys_are_nuniq_parents_and_rows_are_in_order(
        self, run, tmp_path
    ):
        run("--cell-id", "uint64")
        directories = [d for d in (tmp_path / "out").iterdir() if d.is_dir()]
        assert directories
        for directory in directories:
            parent = int(directory.name.split("=")[1])
            cells = (
                pq.read_table(next(directory.glob("*.parquet")))
                .column(f"healpix_{_RES}")
                .to_numpy()
            )
            assert (np.diff(cells.astype(object)) > 0).all()
            assert {int(c) // 4 ** (_RES - _PARENT_RES) for c in cells} == {parent}

    def test_compacted_cells_keep_their_level(self, run):
        args = ("--compact", "--sample", "nn")
        text = run(*args).to_pandas().index
        ints = run(*args, "--cell-id", "uint64").to_pandas().index.to_numpy()
        grid = dggal.HEALPix()
        levels = sorted(grid.getZoneLevel(int(grid.getZoneFromTextID(t))) for t in text)
        assert len(set(levels)) > 1, "nothing was compacted"
        assert sorted(_level(ints).tolist()) == levels
