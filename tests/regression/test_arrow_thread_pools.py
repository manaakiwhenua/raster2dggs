"""
--jobs bounds pyarrow's thread pools, and the default --jobs follows the CPUs
the process may use.

pyarrow keeps one CPU pool and one IO pool per process and sizes them itself:
the CPU pool from the machine as it sees it, the IO pool to 8. Every Parquet
read and write in Stage 2 runs on them, whatever --jobs says, and each Stage 1
worker process has a pair of its own. In an 8-core allocation on a 128-CPU
node the CPU pool was reported at 128 threads (raster2dggs#148).
"""

import multiprocessing
import os
import subprocess
import sys
from concurrent.futures import ProcessPoolExecutor

import pyarrow as pa
import pytest
from classes.helpers import make_raster
from click.testing import CliRunner

from raster2dggs import common, constants
from raster2dggs.cli import cli

_BOUNDS = (174.0, -41.2, 174.2, -41.0)


@pytest.fixture(scope="module")
def raster(tmp_path_factory):
    path = tmp_path_factory.mktemp("src") / "r.tif"
    make_raster(str(path), _BOUNDS, 48, pixel_value=7.0)
    return str(path)


@pytest.fixture
def pools():
    """Pool sizes no value of --jobs used here would choose, so a test sees
    whether the run set them and whether it put them back."""
    before = pa.cpu_count(), pa.io_thread_count()
    pa.set_cpu_count(5)
    pa.set_io_thread_count(6)
    yield (5, 6)
    pa.set_cpu_count(before[0])
    pa.set_io_thread_count(before[1])


@pytest.fixture
def observed(monkeypatch):
    """pyarrow's pool sizes while Stage 2 computes."""
    seen = {}
    original = common._write_output

    def write(*args, **kwargs):
        seen["stage2"] = pa.cpu_count(), pa.io_thread_count()
        return original(*args, **kwargs)

    monkeypatch.setattr(common, "_write_output", write)
    return seen


@pytest.fixture
def observed_inline(monkeypatch, observed):
    """As observed, and also while a Stage 1 window runs in this process.
    Only for --jobs 1: the pool sends this function to its workers by name."""
    original = common._run_stage1_window

    def window(*args, **kwargs):
        observed["stage1"] = pa.cpu_count(), pa.io_thread_count()
        return original(*args, **kwargs)

    monkeypatch.setattr(common, "_run_stage1_window", window)
    return observed


def _run(raster, out, jobs, *extra):
    result = CliRunner().invoke(
        cli,
        ["h3", raster, str(out), "-r", "9", "--jobs", str(jobs), "--overwrite"]
        + list(extra),
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize("jobs", [2, 3])
def test_stage2_pools_are_jobs(raster, tmp_path, pools, observed, jobs):
    _run(raster, tmp_path / "out", jobs)
    assert observed["stage2"] == (jobs, jobs)


def test_geoparquet_writer_is_bounded_too(raster, tmp_path, pools, observed):
    _run(raster, tmp_path / "out", 2, "--geo", "polygon")
    assert observed["stage2"] == (2, 2)


def test_one_job_is_one_thread_in_both_stages(raster, tmp_path, pools, observed_inline):
    _run(raster, tmp_path / "out", 1)
    assert observed_inline["stage1"] == (1, 1)
    assert observed_inline["stage2"] == (1, 1)


@pytest.mark.parametrize("jobs", [1, 2])
def test_pools_are_put_back_after_the_run(raster, tmp_path, pools, observed, jobs):
    _run(raster, tmp_path / "out", jobs)
    assert (pa.cpu_count(), pa.io_thread_count()) == pools


def test_pools_are_put_back_after_a_failure(pools):
    with pytest.raises(RuntimeError), common._arrow_threads(2):
        raise RuntimeError
    assert (pa.cpu_count(), pa.io_thread_count()) == pools


def test_a_stage1_worker_has_one_thread_per_pool(raster, tmp_path):
    """A worker is one of --jobs processes: its own pools must not multiply
    that. Asked of a real worker, since the pools are per process."""
    cfg = {
        "raster_input": raster,
        "dggs": "h3",
        "resolution": 9,
        "parent_res": 3,
        "selected_indices": (1,),
        "selected_labels": ("band_1",),
        "nodata_policy": "omit",
        "emit_nodata_value": None,
        "transfer": "point",
        "interp": "nn",
        "op": None,
        "out": None,
        "min_valid_coverage": 0.0,
        "decimals": None,
        "hist_spec": None,
        "compression": "snappy",
        "tmpdir": str(tmp_path),
        "profile": False,
        "gdal_cachemax_mb": 64,
        "overlay_shared_paths": {},
    }
    with ProcessPoolExecutor(
        max_workers=1,
        initializer=common._init_stage1_worker,
        initargs=(cfg,),
        mp_context=multiprocessing.get_context(common._START_METHOD),
    ) as pool:
        cpu = pool.submit(pa.cpu_count).result()
        io = pool.submit(pa.io_thread_count).result()
    assert (cpu, io) == (1, 1)


def test_available_cpus_is_the_affinity_mask(monkeypatch):
    monkeypatch.setattr(os, "sched_getaffinity", lambda pid: {0, 3, 5}, raising=False)
    monkeypatch.setattr(os, "cpu_count", lambda: 64)
    assert constants.available_cpus() == 3


def test_available_cpus_without_an_affinity_mask(monkeypatch):
    monkeypatch.delattr(os, "sched_getaffinity", raising=False)
    monkeypatch.setattr(os, "cpu_count", lambda: 6)
    assert constants.available_cpus() == 6


@pytest.mark.parametrize(
    "granted, machine, jobs",
    [
        (8, 128, 8),  # a grant is used in full
        (1, 128, 1),
        (127, 128, 127),
        (8, 8, 7),  # the whole machine leaves a core
        (2, 2, 1),
        (1, 1, 1),  # never zero
    ],
)
def test_default_jobs(monkeypatch, granted, machine, jobs):
    monkeypatch.setattr(constants, "available_cpus", lambda: granted)
    monkeypatch.setattr(os, "cpu_count", lambda: machine)
    assert constants.default_jobs() == jobs


_DEFAULT_JOBS = (
    "import os, sys; os.sched_setaffinity(0, set(map(int, sys.argv[1:])));"
    "import raster2dggs.constants as c; print(c.DEFAULTS['jobs'])"
)


@pytest.mark.skipif(
    not hasattr(os, "sched_setaffinity"), reason="no CPU affinity on this platform"
)
@pytest.mark.parametrize("granted", [1, 2, 3])
def test_default_jobs_follows_the_cpus_granted(granted):
    """In a process confined to fewer CPUs than the machine has, as under a
    job scheduler, where the machine's count would oversubscribe the grant."""
    cpus = sorted(os.sched_getaffinity(0))[:granted]
    if len(cpus) < granted or granted >= os.cpu_count():
        pytest.skip(f"needs a machine with more than {granted} CPUs")
    out = subprocess.run(
        [sys.executable, "-c", _DEFAULT_JOBS, *map(str, cpus)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert int(out.stdout) == granted
