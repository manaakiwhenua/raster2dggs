"""
--compact on the hexagonal DGGAL grids (7H, 3H): by the tree of primary
parents. The properties that matter are that it loses nothing, that no
compacted cell overlaps another, and that compacting a dataset partition by
partition gives what compacting it whole does.
"""

import json
import logging

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs.cli import cli

try:
    import dggal

    from raster2dggs.indexerfactory import indexer_instance
except ImportError:
    pytest.skip("dggal extra not installed", allow_module_level=True)

_REGION = (160.0, -50.0, 180.0, -30.0)

# (dggs, resolution, parent resolution): an even gap for 3H, which compacts
# two levels at a time
_GRIDS = [
    ("isea7h", 6, 2),
    ("ivea7h", 6, 3),
    ("rtea7h_z7", 6, 2),
    ("isea3h", 10, 4),
    ("rtea3h", 9, 3),
]
_IDS = [g for g, _, _ in _GRIDS]


def _primary_parent(grid, zone: int) -> int:
    return int(grid.getZonePrimaryParent(zone))


def _primary_children(grid, zone: int) -> list[int]:
    """From the library alone, not the indexer's own helper."""
    return [
        int(sub)
        for sub in grid.getSubZones(zone, 1)
        if _primary_parent(grid, int(sub)) == zone
    ]


def _expand(grid, zone: int, resolution: int) -> list[int]:
    frontier = [zone]
    for _ in range(resolution - grid.getZoneLevel(zone)):
        frontier = [c for z in frontier for c in _primary_children(grid, z)]
    return frontier


def _ancestor(grid, zone: int, level: int) -> int:
    while grid.getZoneLevel(zone) > level:
        zone = _primary_parent(grid, zone)
    return zone


def _frame(indexer, zones, resolution, parent_res, values=None) -> pd.DataFrame:
    zones = sorted(zones)
    grid = indexer.dggrs
    return pd.DataFrame(
        {
            "band_1": np.asarray(
                values if values is not None else [7.0] * len(zones), dtype=np.float32
            ),
            indexer.partition_col(parent_res): np.array(
                [_ancestor(grid, z, parent_res) for z in zones], dtype=np.uint64
            ),
        },
        index=pd.Index(
            np.array(zones, dtype=np.uint64), name=indexer.index_col(resolution)
        ),
    )


@pytest.fixture(scope="module", params=_GRIDS, ids=_IDS)
def case(request):
    dggs, resolution, parent_res = request.param
    indexer = indexer_instance(dggs)
    zones = indexer.cells_in_bbox(*_REGION, resolution)
    assert len(zones) > 500
    return indexer, zones, resolution, parent_res


def test_compaction_reduces_and_loses_nothing(case):
    indexer, zones, resolution, parent_res = case
    out = indexer.compaction(
        _frame(indexer, zones, resolution, parent_res), resolution, parent_res
    )
    assert len(out) < len(zones) / 3
    expanded = [
        z for cell in out.index for z in _expand(indexer.dggrs, int(cell), resolution)
    ]
    # every input cell, and each exactly once: nothing lost, nothing covered twice
    assert len(expanded) == len(set(expanded))
    assert set(expanded) == zones


def test_no_cell_is_coarser_than_its_partition(case):
    indexer, zones, resolution, parent_res = case
    out = indexer.compaction(
        _frame(indexer, zones, resolution, parent_res), resolution, parent_res
    )
    grid = indexer.dggrs
    partition = out[indexer.partition_col(parent_res)]
    for cell, parent in zip(out.index, partition, strict=True):
        assert grid.getZoneLevel(int(cell)) >= parent_res
        assert _ancestor(grid, int(cell), parent_res) == int(parent)


def test_partition_by_partition_equals_whole(case):
    """A partition holds the primary descendants of its cell, and compaction
    follows the same tree, so splitting the data first changes nothing."""
    indexer, zones, resolution, parent_res = case
    df = _frame(indexer, zones, resolution, parent_res)
    whole = indexer.compaction(df, resolution, parent_res)
    partition_col = indexer.partition_col(parent_res)
    parts = [
        indexer.compaction(part, resolution, parent_res)
        for _, part in df.groupby(partition_col)
    ]
    assert len(parts) > 1
    assert set(pd.concat(parts).index) == set(whole.index)


def test_a_differing_value_blocks_only_its_own_ancestors(case):
    indexer, zones, resolution, parent_res = case
    df = _frame(indexer, zones, resolution, parent_res)
    uniform = indexer.compaction(df, resolution, parent_res)
    merged = [
        int(c) for c in uniform.index if indexer.dggrs.getZoneLevel(int(c)) < resolution
    ]
    odd_one = _expand(indexer.dggrs, merged[0], resolution)[0]
    df.loc[np.uint64(odd_one), "band_1"] = 99.0
    out = indexer.compaction(df, resolution, parent_res)
    # the odd cell survives at full resolution with its own value
    assert out.loc[np.uint64(odd_one), "band_1"] == 99.0
    assert merged[0] not in set(out.index.tolist())
    # every other row still carries the uniform value, and nothing is lost
    assert (out["band_1"].drop(np.uint64(odd_one)) == 7.0).all()
    expanded = {
        z for cell in out.index for z in _expand(indexer.dggrs, int(cell), resolution)
    }
    assert expanded == zones


def test_dtypes_survive(case):
    indexer, zones, resolution, parent_res = case
    df = _frame(indexer, zones, resolution, parent_res)
    out = indexer.compaction(df, resolution, parent_res)
    assert out.index.dtype == np.uint64 and out.index.name == df.index.name
    assert list(out.columns) == list(df.columns)
    assert (out.dtypes == df.dtypes).all()


def test_values_that_are_structs_are_compared(case):
    """Several aggregations give one dict per cell, possibly holding pd.NA."""
    indexer, zones, resolution, parent_res = case
    df = _frame(indexer, zones, resolution, parent_res)
    df["band_1"] = [{"min": 1.0, "max": pd.NA} for _ in range(len(df))]
    out = indexer.compaction(df, resolution, parent_res)
    assert len(out) < len(df) / 3


class TestStep:
    def test_7h_merges_one_level_at_a_time(self):
        indexer = indexer_instance("isea7h")
        zones = indexer.cells_in_bbox(*_REGION, 6)
        out = indexer.compaction(_frame(indexer, zones, 6, 2), 6, 2)
        levels = {indexer.dggrs.getZoneLevel(int(c)) for c in out.index}
        assert {5, 6} <= levels

    def test_3h_merges_two_levels_at_a_time(self):
        indexer = indexer_instance("isea3h")
        zones = indexer.cells_in_bbox(*_REGION, 10)
        out = indexer.compaction(_frame(indexer, zones, 10, 4), 10, 4)
        levels = {indexer.dggrs.getZoneLevel(int(c)) for c in out.index}
        assert levels <= {4, 6, 8, 10} and len(levels) >= 3

    def test_3h_with_an_odd_gap_stops_one_level_short(self):
        indexer = indexer_instance("isea3h")
        zones = indexer.cells_in_bbox(*_REGION, 10)
        out = indexer.compaction(_frame(indexer, zones, 10, 5), 10, 5)
        levels = {indexer.dggrs.getZoneLevel(int(c)) for c in out.index}
        assert min(levels) == 6 and levels <= {6, 8, 10}

    def test_a_3h_zones_primary_grandchildren_are_a_full_set(self):
        """Why the step is two: one level down a zone has seven primary
        children or just one, two levels down always seven or thirteen."""
        indexer = indexer_instance("isea3h")
        grid = indexer.dggrs
        children, grandchildren = set(), set()
        for zone in indexer.cells_in_bbox(*_REGION, 6):
            kids = _primary_children(grid, zone)
            children.add(len(kids))
            grandchildren.add(sum(len(_primary_children(grid, k)) for k in kids))
        assert children == {1, 7}
        assert grandchildren <= {7, 13}


class TestPentagon:
    """Twelve zones of each level are pentagons, with six primary children."""

    @pytest.fixture
    def pentagon(self):
        indexer = indexer_instance("isea7h")
        grid = indexer.dggrs
        zone = next(
            int(z)
            for z in grid.listZones(2, dggal.wholeWorld)
            if len(grid.getZoneWGS84Vertices(int(z))) == 5
        )
        return indexer, zone

    def test_has_six_primary_children(self, pentagon):
        indexer, zone = pentagon
        assert len(_primary_children(indexer.dggrs, zone)) == 6
        assert indexer.cell_to_children_size(zone, 3) == 6

    def test_its_children_merge(self, pentagon):
        indexer, zone = pentagon
        children = _primary_children(indexer.dggrs, zone)
        out = indexer.compaction(_frame(indexer, children, 3, 2), 3, 2)
        assert out.index.tolist() == [zone]
        partial = indexer.compaction(_frame(indexer, children[:-1], 3, 2), 3, 2)
        assert sorted(partial.index.tolist()) == sorted(children[:-1])

    def test_its_descendants_two_levels_down_merge(self, pentagon):
        indexer, zone = pentagon
        descendants = _expand(indexer.dggrs, zone, 4)
        assert len(descendants) == 5 * 7 + 6
        out = indexer.compaction(_frame(indexer, descendants, 4, 2), 4, 2)
        assert out.index.tolist() == [zone]


def test_children_count_is_the_primary_descendants(case):
    indexer, zones, resolution, parent_res = case
    grid = indexer.dggrs
    for zone in sorted({_ancestor(grid, z, parent_res + 2) for z in zones})[:5]:
        want = len(_expand(grid, zone, parent_res + 4))
        assert indexer.cell_to_children_size(zone, parent_res + 4) == want


class TestCli:
    @pytest.fixture
    def run(self, tmp_path):
        def _run(dggs, resolution, parent_res, *extra):
            raster = tmp_path / "uniform.tif"
            make_raster(str(raster), _REGION, 60, pixel_value=42.0)
            out = tmp_path / f"out{len(list(tmp_path.iterdir()))}"
            result = CliRunner().invoke(
                cli,
                [dggs, str(raster), str(out), "-r", str(resolution)]
                + ["-pr", str(parent_res), "-j", "1", "--sample", "nn"]
                + ["--cell-id", "uint64", *extra],
                catch_exceptions=False,
            )
            assert result.exit_code == 0, result.output
            return out

        return _run

    @pytest.mark.parametrize(
        ("dggs", "resolution", "parent_res", "step"),
        [
            ("isea7h", 6, 2, 1),
            ("isea7h_z7", 6, 2, 1),
            ("isea3h", 10, 4, 2),
            ("rtea3h", 10, 4, 2),
        ],
        ids=["isea7h", "isea7h_z7", "isea3h", "rtea3h"],
    )
    def test_compacted_run_expands_to_the_uncompacted_one(
        self, run, dggs, resolution, parent_res, step
    ):
        grid = indexer_instance(dggs).dggrs
        column = f"{dggs}_{resolution:02d}"
        full = set(pq.read_table(run(dggs, resolution, parent_res))[column].to_pylist())
        out = run(dggs, resolution, parent_res, "--compact")
        cells = pq.read_table(out)[column].to_pylist()
        assert len(cells) < len(full) / 3
        expanded = [z for c in cells for z in _expand(grid, int(c), resolution)]
        assert len(expanded) == len(set(expanded)) and set(expanded) == full
        meta = json.loads(
            pq.read_schema(next(out.rglob("*.parquet"))).metadata[b"dggrs"]
        )
        assert meta["compaction"] == {"expansion": "primary-children", "step": step}

    def test_3h_warns_when_the_gap_is_odd(self, run, caplog):
        with caplog.at_level(logging.WARNING, logger="raster2dggs.common"):
            run("isea3h", 10, 5, "--compact")
        assert "compacts 2 levels at a time" in caplog.text
        assert "level 6, not 5" in caplog.text

    def test_no_warning_for_an_even_gap_or_without_compact(self, run, caplog):
        with caplog.at_level(logging.WARNING, logger="raster2dggs.common"):
            run("isea3h", 10, 4, "--compact")
            run("isea3h", 10, 5)
            run("isea7h", 6, 3, "--compact")
        assert "levels at a time" not in caplog.text


class TestZ7:
    """The Z7 grids are the 7H grids' zones under another identifier: one
    digit per level, so a zone's text ID is its primary parent's plus a digit,
    and an integer that for most zones is past 2^63."""

    @pytest.fixture(scope="module", params=["isea7h_z7", "ivea7h_z7", "rtea7h_z7"])
    def z7(self, request):
        indexer = indexer_instance(request.param)
        return indexer, sorted(indexer.cells_in_bbox(*_REGION, 6))

    def test_names_the_zones_of_the_plain_7h_grid(self, z7):
        indexer, zones = z7
        plain = indexer_instance(indexer.dggs.removesuffix("_z7"))
        theirs = sorted(plain.cells_in_bbox(*_REGION, 6))
        assert len(zones) == len(theirs)

        def centres(ix, cells):
            lons, lats = ix.cells_to_lonlat_arrays(pd.Series(cells))
            return np.array(sorted(zip(lons.round(9), lats.round(9), strict=True)))

        np.testing.assert_allclose(centres(indexer, zones), centres(plain, theirs))

    def test_a_text_id_is_its_primary_parents_plus_a_digit(self, z7):
        indexer, zones = z7
        grid = indexer.dggrs
        text = indexer.cells_to_string(zones)
        parents = indexer.cells_to_string([_primary_parent(grid, z) for z in zones])
        assert {len(t) for t in text} == {8}  # two root characters, six levels
        assert all(t[:-1] == p for t, p in zip(text, parents, strict=True))

    def test_compacted_cells_are_prefixes_of_what_they_stand_for(self, z7):
        """Expansion by primary children, read off the identifier alone."""
        indexer, zones = z7
        out = indexer.compaction(_frame(indexer, zones, 6, 2), 6, 2)
        compacted = indexer.cells_to_string(out.index)
        assert len(compacted) < len(zones) / 3
        full = sorted(indexer.cells_to_string(zones))
        covered = [t for t in full if any(map(t.startswith, compacted))]
        assert covered == full
        # and by one compacted cell each: no prefix of another
        assert not any(a != b and b.startswith(a) for a in compacted for b in compacted)

    def test_integers_past_2_63_survive_the_pipeline(self, z7, tmp_path):
        indexer, _ = z7
        raster = tmp_path / "uniform.tif"
        make_raster(str(raster), _REGION, 60, pixel_value=42.0)

        def run(*extra):
            out = tmp_path / f"out{len(list(tmp_path.iterdir()))}"
            result = CliRunner().invoke(
                cli,
                [indexer.dggs, str(raster), str(out), "-r", "6", "-pr", "2", "-j", "1"]
                + ["--sample", "nn", "--compact", *extra],
                catch_exceptions=False,
            )
            assert result.exit_code == 0, result.output
            return pq.read_table(out).to_pandas()

        ints = run("--cell-id", "uint64", "-g", "polygon")
        column = f"{indexer.dggs}_06"
        assert ints.index.name == column and ints.index.dtype == np.uint64
        assert (ints.index.to_numpy() > np.uint64(2**63)).any()
        # the same cells as the text run, to the last bit of each integer
        text = run()
        assert sorted(indexer.cells_to_string(ints.index)) == sorted(text.index)
        # the partition key too, read back from the directory names
        assert ints[f"{indexer.dggs}_02"].astype("uint64").gt(2**63).any()
