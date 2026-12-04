"""
The "dggrs" Parquet schema metadata: what an output's cell IDs mean, written
into every file, with the keys vector2dggs writes under the same names.
"""

import json
from importlib.metadata import version

import pyarrow.parquet as pq
import pytest
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs import __version__
from raster2dggs.cli import cli
from raster2dggs.cli_factory import SPECS
from raster2dggs.indexerfactory import INDEXER_LOOKUP, indexer_instance

_BOUNDS = (174.0, -41.1, 174.1, -41.0)
_SIZE = 10

_SPEC_BY_NAME = {s.name: s for s in SPECS}
_RES_BY_DGGS = {"maidenhead": 3}
_DEFAULT_RES = 6

# The keys vector2dggs writes that are not about vector input. A reader of
# either tool's output relies on these names.
_SHARED_WITH_VECTOR2DGGS = {
    "dggs",
    "cell_column",
    "parent_column",
    "resolution",
    "parent_resolution",
    "compact",
    "compaction",
    "cell_id",
    "codespace",
    "grid",
    "libraries",
}

_OGC = "https://www.opengis.net/def/dggrs/OGC/1.0/"


def _one_dggs_per_indexer_module():
    """One representative per distinct indexer module, derived from
    INDEXER_LOOKUP rather than hand-listed."""
    seen, names = set(), []
    for name, (module_path, _class_name, _extra) in INDEXER_LOOKUP.items():
        if module_path not in seen:
            seen.add(module_path)
            names.append(name)
    return names


def _safe_res(name):
    spec = _SPEC_BY_NAME[name]
    return max(spec.min_res, min(_RES_BY_DGGS.get(name, _DEFAULT_RES), spec.max_res))


@pytest.fixture(scope="module")
def raster(tmp_path_factory):
    path = tmp_path_factory.mktemp("metadata") / "uniform.tif"
    make_raster(str(path), _BOUNDS, _SIZE, pixel_value=42.0)
    return str(path)


@pytest.fixture
def run(raster, tmp_path):
    def _run(dggs, resolution, *extra):
        """The schema of every file a run writes."""
        out = tmp_path / "out"
        result = CliRunner().invoke(
            cli,
            [dggs, raster, str(out), "-r", str(resolution), "--jobs", "1", *extra]
            + ["--overwrite"],
            catch_exceptions=False,
        )
        assert result.exit_code == 0, result.output
        files = sorted(out.rglob("*.parquet"))
        assert files
        return [pq.read_schema(f) for f in files]

    return _run


def _dggrs(schema) -> dict:
    return json.loads(schema.metadata[b"dggrs"])


@pytest.mark.parametrize("dggs", _one_dggs_per_indexer_module())
def test_every_backend_writes_the_shared_keys(run, dggs):
    try:
        indexer_instance(dggs)
    except ImportError:
        pytest.skip(f"{dggs} extra not installed")
    resolution = _safe_res(dggs)
    first, *_ = schemas = run(dggs, resolution)
    meta = _dggrs(first)
    assert _SHARED_WITH_VECTOR2DGGS <= set(meta)
    assert meta["dggs"] == dggs
    assert meta["resolution"] == resolution
    assert meta["cell_column"] in first.names
    assert meta["raster2dggs"] == __version__
    # each library the backend indexes with, at the version installed
    assert meta["libraries"]
    for name, recorded in meta["libraries"].items():
        assert recorded == version(name)
    # one description per dataset, not per file
    assert all(_dggrs(s) == meta for s in schemas)


def test_plain_and_geoparquet_paths_agree(run):
    plain, *_ = run("h3", 9)
    geo, *_ = run("h3", 9, "--geo", "polygon")
    assert _dggrs(plain) == _dggrs(geo)
    # the other schema metadata is still there beside it
    assert b"pandas" in plain.metadata
    assert {b"pandas", b"geo"} <= set(geo.metadata)


def test_histogram_metadata_survives_beside_it(run):
    schema, *_ = run("h3", 9, "--point", "histogram")
    assert {b"dggrs", b"raster2dggs:histogram"} <= set(schema.metadata)


def test_cell_column_field_names_its_grid_and_resolution(run):
    schema, *_ = run("h3", 9)
    field = schema.field("h3_09").metadata
    assert field == {b"dggrs": b"h3", b"dggs": b"h3", b"resolution": b"9"}
    schema, *_ = run("rhp", 9)
    field = schema.field("rhp_09").metadata
    assert field[b"dggrs"] == (_OGC + "rHEALPix").encode()


def test_resolutions_and_columns(run):
    meta = _dggrs(run("h3", 9, "-pr", "4")[0])
    assert (meta["cell_column"], meta["parent_column"]) == ("h3_09", "h3_04")
    assert (meta["resolution"], meta["parent_resolution"]) == (9, 4)


def test_cell_id_form_is_recorded(run):
    assert _dggrs(run("h3", 9)[0])["cell_id"] == "string"
    assert _dggrs(run("h3", 9, "--cell-id", "uint64")[0])["cell_id"] == "uint64"


class TestGrid:
    def test_single_grid_backend_has_no_codespace(self, run):
        meta = _dggrs(run("h3", 9)[0])
        assert meta["codespace"] is None and meta["grid"] is None

    def test_default_rhealpix_grid_is_the_registered_dggrs(self, run):
        meta = _dggrs(run("rhp", 9)[0])
        assert meta["codespace"] == _OGC + "rHEALPix"
        assert meta["definition"]["uri"] == _OGC + "rHEALPix"

    def test_custom_rhealpix_grid_is_described_in_full(self, run):
        default = _dggrs(run("rhp", 9)[0])
        custom = _dggrs(run("rhp", 9, "--grid", "003")[0])
        # an unregistered grid has no codespace, so its definition is what
        # says which grid the cells are named in
        assert custom["codespace"] is None
        assert custom["grid"] == "003"
        assert custom["definition"] != default["definition"]

    def test_a_spec_for_the_registered_grid_keeps_its_codespace(self, run):
        assert _dggrs(run("rhp", 9, "--grid", "003@50")[0])["codespace"] == (
            _OGC + "rHEALPix"
        )

    @pytest.mark.parametrize(
        ("dggs", "codespace"),
        [
            ("isea9r", _OGC + "ISEA9R"),
            ("ivea7h", _OGC + "IVEA7H"),
            ("isea3h", _OGC + "ISEA3H"),
            ("healpix", _OGC + "HEALPix"),
            # the 4R and RTEA grids are not in the OGC register
            ("isea4r", None),
            ("rtea9r", None),
        ],
    )
    def test_dggal_codespaces(self, run, dggs, codespace):
        pytest.importorskip("dggal")
        meta = _dggrs(run(dggs, 6)[0])
        assert meta["codespace"] == codespace
        assert meta["grid"].lower() == dggs

    def test_healpix_says_what_each_identifier_form_is(self, run):
        pytest.importorskip("dggal")
        meta = _dggrs(run("healpix", 6)[0])
        assert meta["identifiers"] == {
            "string": "DGGAL hierarchical",
            "uint64": "NUNIQ",
        }


class TestCompaction:
    def test_uncompacted_output_has_no_compaction_rule(self, run):
        meta = _dggrs(run("h3", 9)[0])
        assert meta["compact"] is False and meta["compaction"] is None

    def test_compacted_output_says_how_a_cell_expands(self, run):
        meta = _dggrs(run("h3", 9, "--compact")[0])
        assert meta["compact"] is True
        assert meta["compaction"] == {"expansion": "children", "step": 1}

    @pytest.mark.parametrize(
        ("dggs", "expansion", "step"),
        [
            ("isea9r", "children", 1),
            ("isea7h", "primary-children", 1),
            # two levels at a time: a 3H zone's primary children are one or
            # seven, its primary grandchildren always a full set
            ("isea3h", "primary-children", 2),
        ],
    )
    def test_dggal_expansion_rules(self, run, dggs, expansion, step):
        pytest.importorskip("dggal")
        meta = _dggrs(run(dggs, 6, "--compact")[0])
        assert meta["compaction"] == {"expansion": expansion, "step": step}


class TestTransfer:
    def test_point_is_the_default_and_names_its_aggregation(self, run):
        assert _dggrs(run("h3", 9)[0])["transfer"] == {
            "strategy": "point",
            "method": "value",
            "aggregation": ["mean"],
        }

    def test_several_aggregations_in_column_order(self, run):
        transfer = _dggrs(run("h3", 9, "-a", "min,max")[0])["transfer"]
        assert transfer["aggregation"] == ["min", "max"]

    def test_point_list_has_no_aggregation(self, run):
        assert _dggrs(run("h3", 9, "--point", "list")[0])["transfer"] == {
            "strategy": "point",
            "method": "list",
        }

    def test_overlay(self, run):
        transfer = _dggrs(run("h3", 9, "--overlay", "mass-preserve")[0])["transfer"]
        assert transfer == {"strategy": "overlay", "method": "mass-preserve"}

    def test_sample(self, run):
        transfer = _dggrs(run("h3", 9, "--sample", "bilinear")[0])["transfer"]
        assert transfer == {"strategy": "sample", "method": "bilinear"}
