"""
Stage 2 finds its parent cells from the Stage 1 store's directory names.

The store is hive-partitioned by parent, so the directory names are the set of
parents. Finding the same set by scanning the partition column of every row
needed about 1 GB per thousand parents on a 528M-row store (raster2dggs#145).
"""

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs import common
from raster2dggs.cli import cli
from raster2dggs.cli_factory import SPECS
from raster2dggs.indexerfactory import INDEXER_LOOKUP, indexer_instance

# Across 174 E and 41 S, which are parent boundaries for the graticule grids.
_BOUNDS = (173.8, -41.2, 174.2, -40.8)
_SIZE = 40
_SPEC_BY_NAME = {s.name: s for s in SPECS}
# A resolution and parent resolution at which this raster spans several parents.
_RES_BY_DGGS = {"maidenhead": (3, 2), "geohash": (6, 4)}
_DEFAULT_RES = (8, 7)


def _one_dggs_per_indexer_module():
    seen, names = set(), []
    for name, (module_path, _class_name, _extra) in INDEXER_LOOKUP.items():
        if module_path not in seen:
            seen.add(module_path)
            names.append(name)
    return names


def _parents_from_rows(store, partition_col, cell_type):
    """The set as the rows give it: the reference the listing must equal."""
    dataset = ds.dataset(
        str(store),
        format="parquet",
        partitioning=ds.partitioning(
            pa.schema([(partition_col, cell_type)]), flavor="hive"
        ),
    )
    column = dataset.to_table(columns=[partition_col])[partition_col]
    return sorted(pc.unique(column).to_pylist())


@pytest.mark.parametrize("dggs", _one_dggs_per_indexer_module())
def test_listing_equals_the_parents_in_the_rows(dggs, tmp_path, monkeypatch):
    """On the store a real run writes, for each backend's own identifiers."""
    try:
        indexer_instance(dggs)
    except ImportError:
        pytest.skip(f"{dggs} extra not installed")
    raster = tmp_path / "raster.tif"
    make_raster(str(raster), _BOUNDS, _SIZE, pixel_value=1.0)
    resolution, parent_res = _RES_BY_DGGS.get(dggs, _DEFAULT_RES)

    seen = []
    listing = common._stage1_parent_directories

    def checked(store, partition_col, cell_type):
        found = listing(store, partition_col, cell_type)
        got = [parent for parent, _ in found]
        seen.append((got, _parents_from_rows(store, partition_col, cell_type)))
        return found

    monkeypatch.setattr(common, "_stage1_parent_directories", checked)
    result = CliRunner().invoke(
        cli,
        [dggs, str(raster), str(tmp_path / "out"), "-r", str(resolution)]
        + ["-pr", str(parent_res), "--jobs", "1"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    ((got, want),) = seen
    assert len(want) > 1, "the fixture should span several parents"
    assert got == want
    assert [type(p) for p in got] == [type(p) for p in want]


def _empty_store(tmp_path, partition_col, values):
    """Parent directories holding a file that is not Parquet."""
    store = tmp_path / "stage1"
    for value in values:
        directory = store / f"{partition_col}={value}"
        directory.mkdir(parents=True)
        (directory / "0.0.0.parquet").write_bytes(b"not a parquet file")
    return store


def test_no_file_is_opened(tmp_path):
    """A file that cannot be read does not matter to a listing."""
    store = _empty_store(tmp_path, "h3_05", [3, 1, 2])
    assert common._stage1_parents(store, "h3_05", pa.uint64()) == [1, 2, 3]


def test_integers_past_the_signed_range(tmp_path):
    big = 2**63 + 12345
    store = _empty_store(tmp_path, "s2_04", [big, 42])
    got = common._stage1_parents(store, "s2_04", pa.uint64())
    assert got == [42, big]


def test_integer_parents_sort_as_numbers(tmp_path):
    store = _empty_store(tmp_path, "h3_05", [100, 9, 20])
    assert common._stage1_parents(store, "h3_05", pa.uint64()) == [9, 20, 100]


def test_digit_only_strings_stay_strings(tmp_path):
    """A string cell ID made of digits, leading zero included, is not a
    number: geohash and rHEALPix both have them."""
    store = _empty_store(tmp_path, "geohash_03", ["012", "9", "b0c"])
    got = common._stage1_parents(store, "geohash_03", pa.string())
    assert got == ["012", "9", "b0c"]


def test_only_this_columns_directories_count(tmp_path):
    store = _empty_store(tmp_path, "h3_05", [1, 2])
    (store / "h3_050=7").mkdir()
    (store / "other=3").mkdir()
    (store / "h3_05=9").write_bytes(b"a file, not a directory")
    (store / "_metadata").write_bytes(b"")
    assert common._stage1_parents(store, "h3_05", pa.uint64()) == [1, 2]


def test_names_are_decoded_as_the_writer_encodes_them(tmp_path):
    """The dataset writer percent-encodes a partition value in its directory
    name; the listing must give back the value, not the name."""
    value = "a b/c"
    pq.write_to_dataset(
        pa.table({"band_1": [1.0], "p": [value]}),
        root_path=str(tmp_path / "stage1"),
        partition_cols=["p"],
    )
    assert common._stage1_parents(tmp_path / "stage1", "p", pa.string()) == [value]
