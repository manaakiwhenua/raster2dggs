"""
Output rows are sorted by cell ID within every file, and the cell ID column is
delta-encoded, for both ID forms, both write paths, and with compaction.
"""

import pyarrow.parquet as pq
import pytest
from classes.base import clear_folder
from classes.helpers import make_raster
from click.testing import CliRunner
from data.datapaths import TEST_OUTPUT_PATH

from raster2dggs.cli import cli

_BOUNDS = (174.0, -41.1, 174.1, -41.0)
_SIZE = 100  # ~9 pixels per H3 r9 cell, so complete sibling sets exist to compact
_RES = 9
_PARAMS = [
    (cell_id, geo, compact)
    for cell_id in ("string", "uint64")
    for geo in (None, "polygon")
    for compact in (False, True)
]
_IDS = [f"{c}-{g or 'none'}-{'co' if co else 'noco'}" for c, g, co in _PARAMS]


def _files(root):
    return sorted(root.rglob("*.parquet"))


def _column_encodings(path):
    meta = pq.ParquetFile(path).metadata.row_group(0)
    return {
        meta.column(i).path_in_schema: meta.column(i).encodings
        for i in range(meta.num_columns)
    }


@pytest.fixture(scope="module")
def raster(tmp_path_factory):
    path = tmp_path_factory.mktemp("order") / "uniform.tif"
    make_raster(str(path), _BOUNDS, _SIZE, pixel_value=42.0)
    return str(path)


class TestOutputOrder:
    def _invoke(self, raster, *extra):
        if TEST_OUTPUT_PATH.exists():
            clear_folder(TEST_OUTPUT_PATH)
        TEST_OUTPUT_PATH.mkdir(exist_ok=True)
        result = CliRunner().invoke(
            cli,
            [
                "h3",
                raster,
                str(TEST_OUTPUT_PATH),
                "-r",
                str(_RES),
                "-p",
                "1",
                "-o",
                *extra,
            ],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output
        return _files(TEST_OUTPUT_PATH)

    @pytest.mark.parametrize("cell_id,geo,compact", _PARAMS, ids=_IDS)
    def test_rows_sorted_and_cell_column_delta_encoded(
        self, raster, cell_id, geo, compact
    ):
        extra = ["--cell-id", cell_id]
        if geo:
            extra += ["-g", geo]
        if compact:
            extra += ["-co"]
        files = self._invoke(raster, *extra)
        assert files
        for f in files:
            cells = pq.read_table(f, columns=["h3_09"]).column("h3_09").to_pylist()
            assert cells == sorted(cells), f"{f} is not in cell ID order"
            encodings = _column_encodings(f)
            expected = (
                "DELTA_BINARY_PACKED" if cell_id == "uint64" else "DELTA_BYTE_ARRAY"
            )
            assert expected in encodings["h3_09"], encodings
            # the other columns keep the default dictionary encoding
            assert "RLE_DICTIONARY" in encodings["band_1"], encodings

    def test_compaction_still_reduces_rows(self, raster):
        full = sum(pq.ParquetFile(f).metadata.num_rows for f in self._invoke(raster))
        compacted = sum(
            pq.ParquetFile(f).metadata.num_rows for f in self._invoke(raster, "-co")
        )
        assert 0 < compacted < full


def _working_form(dggs: str, cells: list) -> list:
    """The pipeline's working IDs for written ones, so a test can tell whether
    the two forms order the same rows differently."""
    if dggs == "rhp":
        from rhealpixdggs.dggs import WGS84_003_OGC

        return WGS84_003_OGC.indices_from_uint64(cells)
    import dggal

    grid = dggal.ISEA4R()
    return [int(grid.getZoneFromTextID(c)) for c in cells]


_WORLD = (-179.0, -85.0, 179.0, 85.0)

# (dggs, resolution, parent resolution, cell ID form, raster bounds, the module
# its backend needs)
_RENDERED = [
    # DGGAL writes a zone's index within its root as unpadded hex, so text
    # order leaves integer order wherever that index changes length ("F"
    # sorts after "10"): at a coarse level over a wide extent, as here
    ("isea4r", 3, 0, "string", _WORLD, "dggal"),
    ("rhp", 9, 4, "uint64", _BOUNDS, "rhealpixdggs"),
]


class TestRenderedOutputOrder:
    """Backends whose written cell ID is a conversion of the working one, in a
    form that can order differently: DGGAL's text IDs against its integers,
    rHEALPix's integers against its index strings. Rows must be in the order of
    what is written, or the cell ID column is not sorted and does not
    delta-encode."""

    @pytest.mark.parametrize(
        "dggs,resolution,parent_res,cell_id,bounds,module",
        _RENDERED,
        ids=[f"{d}-{c}" for d, _, _, c, _, _ in _RENDERED],
    )
    @pytest.mark.parametrize("geo", [None, "polygon"], ids=["none", "polygon"])
    @pytest.mark.parametrize("compact", [False, True], ids=["noco", "co"])
    def test_rows_are_in_written_cell_id_order(
        self,
        tmp_path,
        dggs,
        resolution,
        parent_res,
        cell_id,
        bounds,
        module,
        geo,
        compact,
    ):
        pytest.importorskip(module)
        raster = tmp_path / "uniform.tif"
        make_raster(str(raster), bounds, _SIZE, pixel_value=42.0)
        out = tmp_path / "out"
        args = [dggs, str(raster), str(out), "-r", str(resolution)]
        args += ["-pr", str(parent_res), "-j", "1", "--cell-id", cell_id]
        args += ["--sample", "nn"]
        if geo:
            args += ["-g", geo]
        if compact:
            args += ["-co"]
        result = CliRunner().invoke(cli, args, catch_exceptions=False)
        assert result.exit_code == 0, result.output
        files = _files(out)
        assert files
        column = f"{dggs}_{resolution:02d}"
        orders_differ = False
        for f in files:
            cells = pq.read_table(f, columns=[column]).column(column).to_pylist()
            assert cells == sorted(cells), f"{f} is not in cell ID order"
            working = _working_form(dggs, cells)
            orders_differ |= working != sorted(working)
            expected = (
                "DELTA_BINARY_PACKED" if cell_id == "uint64" else "DELTA_BYTE_ARRAY"
            )
            assert expected in _column_encodings(f)[column]
        # otherwise sorting by the working form would have passed too
        assert orders_differ, "this case does not tell the two orders apart"
