"""
A Stage 2 partition reads its own parent's directory and nothing else.

Each partition used to open the whole Stage 1 store as a dataset and filter it
to one parent. Opening it walks every directory and file, so on a store of
49,653 parents a read of a few thousand rows took about a second, some 12
CPU-hours over the run (raster2dggs#147).
"""

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest

from raster2dggs import common

_FILES_PER_PARENT = 3
_ROWS = 5

# (partition column, cell type, parents): integers past 2^63, and strings that
# a reader inferring types would take for numbers.
_STORES = {
    "uint64": ("s2_04", pa.uint64(), [42, 2**63 + 7, 2**64 - 2]),
    "string": ("rhp_02", pa.string(), ["012", "34", "N5"]),
}


def _write_store(root, partition_col, cell_type, parents):
    cell_col = partition_col.split("_")[0] + "_09"
    n = 0
    for parent in parents:
        for file_no in range(_FILES_PER_PARENT):
            cells = [n + i for i in range(_ROWS)]
            if pa.types.is_string(cell_type):
                cells = [f"{parent}{c}" for c in cells]
            pq.write_to_dataset(
                pa.table(
                    {
                        "band_1": np.arange(_ROWS, dtype=np.float32) + n,
                        "band_2": np.arange(_ROWS, dtype=np.int16),
                        cell_col: pa.array(cells, type=cell_type),
                        partition_col: pa.array([parent] * _ROWS, type=cell_type),
                    }
                ),
                root_path=str(root),
                partition_cols=[partition_col],
                basename_template=f"{file_no}." + "{i}.parquet",
                existing_data_behavior="overwrite_or_ignore",
            )
            n += _ROWS
    return cell_col


@pytest.fixture(params=sorted(_STORES))
def store(request, tmp_path):
    partition_col, cell_type, parents = _STORES[request.param]
    root = tmp_path / "stage1"
    cell_col = _write_store(root, partition_col, cell_type, parents)
    return root, partition_col, cell_type, parents, cell_col


def _whole_store_read(root, partition_col, cell_type, parent):
    """One parent's rows by filtering the store opened as a hive dataset: the
    reference a directory read must equal."""
    dataset = ds.dataset(
        str(root),
        format="parquet",
        partitioning=ds.partitioning(
            pa.schema([(partition_col, cell_type)]), flavor="hive"
        ),
    )
    return dataset.to_table(
        filter=ds.field(partition_col) == pa.scalar(parent, type=cell_type)
    ).to_pandas()


def test_a_directory_read_equals_a_filtered_read_of_the_store(store):
    """Same rows, same columns in the same order, same dtypes."""
    root, partition_col, cell_type, parents, cell_col = store
    ddf = common._read_stage1_by_parent(root, partition_col, cell_type)
    assert ddf.npartitions == len(parents)
    for i, parent in enumerate(sorted(parents)):
        got = ddf.partitions[i].compute()
        want = _whole_store_read(root, partition_col, cell_type, parent)
        assert len(got) == _FILES_PER_PARENT * _ROWS
        assert list(got.columns) == list(want.columns)
        assert got.dtypes.to_dict() == want.dtypes.to_dict()
        assert set(got[partition_col]) == {parent}
        pd.testing.assert_frame_equal(
            got.sort_values(cell_col).reset_index(drop=True),
            want.sort_values(cell_col).reset_index(drop=True),
        )


def test_metadata_matches_what_a_partition_holds(store):
    root, partition_col, cell_type, _, _ = store
    ddf = common._read_stage1_by_parent(root, partition_col, cell_type)
    got = ddf.partitions[0].compute()
    assert list(ddf.columns) == list(got.columns)
    assert ddf.dtypes.to_dict() == got.dtypes.to_dict()


def test_no_read_opens_the_store_itself(store, monkeypatch):
    """Every dataset opened, while the graph is built and while it runs, is one
    parent's directory."""
    root, partition_col, cell_type, parents, _ = store
    opened = []
    open_dataset = ds.dataset

    def recording(source, *args, **kwargs):
        opened.append(str(source))
        return open_dataset(source, *args, **kwargs)

    monkeypatch.setattr(common.ds, "dataset", recording)
    common._read_stage1_by_parent(root, partition_col, cell_type).compute(
        scheduler="synchronous"
    )

    assert str(root) not in opened
    directories = {str(p) for p in root.iterdir()}
    assert set(opened) == directories
    assert len(directories) == len(parents)


def test_another_parents_files_are_not_touched(store):
    """A parent's read succeeds whatever is in the other directories."""
    root, partition_col, cell_type, parents, _ = store
    first, *others = sorted(parents)
    ddf = common._read_stage1_by_parent(root, partition_col, cell_type)
    for directory in root.iterdir():
        if directory.name != f"{partition_col}={first}":
            for file in directory.iterdir():
                file.write_bytes(b"not a parquet file")
    assert len(ddf.partitions[0].compute()) == _FILES_PER_PARENT * _ROWS
    assert others
