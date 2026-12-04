"""
The Stage 1 workers' GDAL block cache is sized from the memory this process
may use, not from the machine.

It was 5% of physical RAM split over --jobs. On a 505 GB node, an 8-worker job
in a 48 GB cgroup got 3.2 GB of cache per worker and was OOM-killed at the end
of Stage 1 (raster2dggs#146). The cgroup limit is read the way the worker
count reads the CPU grant (#131): from what the process is actually given.
"""

import pytest

from raster2dggs import common

_GB = 2**30


def _tree(root, levels: dict, leaf: str):
    """Write a cgroup directory tree: {relative path: limit text}."""
    for rel, text in levels.items():
        d = root / rel.lstrip("/")
        d.mkdir(parents=True, exist_ok=True)
        if text is not None:
            (d / leaf).write_text(text + "\n")


@pytest.fixture
def fake(tmp_path):
    """A fake cgroup filesystem and /proc/self/cgroup, both under tmp_path."""
    root = tmp_path / "cgroup"
    proc = tmp_path / "proc_self_cgroup"

    def _build(proc_lines, v2=None, v1=None):
        if v2 is not None:
            _tree(root, v2, "memory.max")
        if v1 is not None:
            _tree(root / "memory", v1, "memory.limit_in_bytes")
        proc.write_text("\n".join(proc_lines) + "\n")
        return lambda: common._cgroup_memory_limit_bytes(str(root), str(proc))

    return _build


def test_v2_limit_on_an_ancestor_is_found(fake):
    """A Slurm job's limit sits on the job cgroup, above the step and task
    cgroups the process runs in, each of which says 'max'."""
    limit = fake(
        ["0::/slurm/job_7/step_0/task_0"],
        v2={
            "/": "max",
            "/slurm": "max",
            "/slurm/job_7": str(48 * _GB),
            "/slurm/job_7/step_0": "max",
            "/slurm/job_7/step_0/task_0": "max",
        },
    )
    assert limit() == 48 * _GB


def test_v2_tightest_level_wins(fake):
    limit = fake(
        ["0::/a/b"],
        v2={"/": "max", "/a": str(64 * _GB), "/a/b": str(16 * _GB)},
    )
    assert limit() == 16 * _GB


def test_v2_container_root_namespace(fake):
    """Inside a container the process sees itself at the root, and the limit
    is on that root."""
    limit = fake(["0::/"], v2={"/": str(8 * _GB)})
    assert limit() == 8 * _GB


def test_v2_no_limit_anywhere_is_none(fake):
    limit = fake(["0::/a/b"], v2={"/": "max", "/a": "max", "/a/b": "max"})
    assert limit() is None


def test_v1_memory_controller_path(fake):
    limit = fake(
        ["12:cpu,cpuacct:/elsewhere", "9:memory:/job/task"],
        v1={"/": "9223372036854771712", "/job": str(32 * _GB), "/job/task": None},
    )
    assert limit() == 32 * _GB


def test_missing_files_are_none(fake, tmp_path):
    limit = fake(["0::/a"], v2={})
    assert limit() is None
    assert (
        common._cgroup_memory_limit_bytes(str(tmp_path / "none"), "/nonexistent")
        is None
    )


def test_the_real_machine_does_not_raise():
    v = common._cgroup_memory_limit_bytes()
    assert v is None or v > 0


class TestBudget:
    """_gdal_cache_budget_mb takes min(physical RAM, cgroup limit) as the RAM
    both the 5% default and a percentage GDAL_CACHEMAX are taken from."""

    @pytest.fixture(autouse=True)
    def machine(self, monkeypatch):
        monkeypatch.setattr(common, "_total_ram_bytes", lambda: 505 * _GB)
        monkeypatch.delenv("GDAL_CACHEMAX", raising=False)

    def test_issue_146_scenario(self, monkeypatch):
        """505 GB node, 48 GB cgroup, 8 workers: ~307 MB each, not 3.2 GB."""
        monkeypatch.setattr(common, "_cgroup_memory_limit_bytes", lambda: 48 * _GB)
        total = common._gdal_cache_budget_mb()
        assert total == int(48 * _GB * 0.05 / 2**20)
        assert total // 8 < 400

    def test_no_cgroup_limit_uses_physical_ram(self, monkeypatch):
        monkeypatch.setattr(common, "_cgroup_memory_limit_bytes", lambda: None)
        assert common._gdal_cache_budget_mb() == int(505 * _GB * 0.05 / 2**20)

    def test_cgroup_limit_above_ram_is_ignored(self, monkeypatch):
        """v1 reports 'no limit' as a huge number."""
        monkeypatch.setattr(common, "_cgroup_memory_limit_bytes", lambda: 2**63)
        assert common._gdal_cache_budget_mb() == int(505 * _GB * 0.05 / 2**20)

    def test_percentage_cachemax_is_of_the_limit(self, monkeypatch):
        monkeypatch.setattr(common, "_cgroup_memory_limit_bytes", lambda: 48 * _GB)
        monkeypatch.setenv("GDAL_CACHEMAX", "10%")
        assert common._gdal_cache_budget_mb() == int(48 * _GB * 0.10 / 2**20)

    def test_absolute_cachemax_is_untouched(self, monkeypatch):
        monkeypatch.setattr(common, "_cgroup_memory_limit_bytes", lambda: 48 * _GB)
        monkeypatch.setenv("GDAL_CACHEMAX", "512")
        assert common._gdal_cache_budget_mb() == 512

    def test_no_ram_reading_at_all_uses_the_limit(self, monkeypatch):
        monkeypatch.setattr(common, "_total_ram_bytes", lambda: None)
        monkeypatch.setattr(common, "_cgroup_memory_limit_bytes", lambda: 48 * _GB)
        assert common._gdal_cache_budget_mb() == int(48 * _GB * 0.05 / 2**20)
