"""
--compact where every cell of a partition merges before the finest level.

Compaction works from the partition's parent resolution downwards, removing
the cells each level merges. When a level merged all that was left, the next
level asked the indexer for the parents of an empty set, and the DGGAL indexer
reads the resolution of that set's first cell: StopIteration, and the run
died. A uniform raster covering whole coarse cells is all it took.
"""

import pyarrow.parquet as pq
import pytest
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs.cli import cli

_WORLD = (-179.0, -85.0, 179.0, 85.0)


@pytest.mark.parametrize("dggs", ["isea4r", "healpix", "rhp"])
def test_a_partition_that_compacts_completely(tmp_path, dggs):
    try:
        from raster2dggs.indexerfactory import indexer_instance

        indexer_instance(dggs)
    except ImportError:
        pytest.skip(f"{dggs} extra not installed")
    raster = tmp_path / "uniform.tif"
    make_raster(str(raster), _WORLD, 100, pixel_value=42.0)
    out = tmp_path / "out"
    result = CliRunner().invoke(
        cli,
        [dggs, str(raster), str(out), "-r", "3", "-pr", "0", "-j", "1"]
        + ["--sample", "nn", "--compact"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    compacted = pq.read_table(out).num_rows
    full_out = tmp_path / "full"
    result = CliRunner().invoke(
        cli,
        [dggs, str(raster), str(full_out), "-r", "3", "-pr", "0", "-j", "1"]
        + ["--sample", "nn"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert 0 < compacted < pq.read_table(full_out).num_rows
