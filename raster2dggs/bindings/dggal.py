"""
DGGAL's C functions, called directly.

The dggal wrapper builds a Python object per zone, point and vertex, and never
releases the arrays the library hands back (listZones, getSubZones, refined
vertices). These call the same C functions through the wrapper's own cffi
handles (dggal.lib / dggal.ffi) into buffers viewed as numpy, and release
library-owned arrays once copied.

dggal.lib and dggal.ffi are not a documented surface, so dggal is pinned to
one minor version and tests/classes/test_dggal_bindings.py checks every helper
here against the wrapper's own answer: a change to the bindings fails there.

At the C level an eC_GeoPoint is two doubles, latitude then longitude, in
radians. Every helper takes and gives degrees, longitude first.
"""

import math
from typing import Any

import dggal
import numpy as np

# One-off library setup per process; pool workers import this module afresh.
dggal.pydggal_setup(dggal.Application(appGlobals=globals()))

_ffi, _lib = dggal.ffi, dggal.lib
_RAD, _DEG = math.pi / 180, 180 / math.pi
# A library Array's pointer and count, within its instance.
_ARRAY_OFFSET = _lib.class_Array.offset
_POINT_BYTES = _ffi.sizeof("eC_GeoPoint")
#: The most parents a zone has on any DGGAL grid (a 3H vertex child).
_MAX_PARENTS = 3
_TEXT_ID_BYTES = 256

NULL_ZONE: int = 2**64 - 1


def _array_members(instance: Any) -> Any:
    return _ffi.cast(
        "struct class_members_Array *", _ffi.cast("char *", instance) + _ARRAY_OFFSET
    )


def _take_zones(instance: Any) -> np.ndarray:
    """Copy a library-owned zone Array out as uint64, then release it."""
    if instance == _ffi.NULL:
        return np.empty(0, dtype=np.uint64)
    m = _array_members(instance)
    zones = np.frombuffer(_ffi.buffer(m.array, m.count * 8), dtype=np.uint64).copy()
    _lib.Instance_delete(instance)
    return zones


def _take_points(instance: Any) -> np.ndarray:
    """Copy a library-owned GeoPoint Array out as (lon, lat) degrees."""
    if instance == _ffi.NULL:
        return np.empty((0, 2))
    m = _array_members(instance)
    pts = np.frombuffer(
        _ffi.buffer(m.array, m.count * _POINT_BYTES), dtype=np.float64
    ).reshape(-1, 2)
    out = pts[:, ::-1] * _DEG
    _lib.Instance_delete(instance)
    return out


def list_zones(
    dggrs: Any, level: int, bounds: tuple[float, float, float, float]
) -> np.ndarray:
    """Zones of a level whose extent meets (min_lon, min_lat, max_lon, max_lat)."""
    minx, miny, maxx, maxy = bounds
    extent = _ffi.new(
        "eC_GeoExtent *",
        {
            "ll": {"lat": miny * _RAD, "lon": minx * _RAD},
            "ur": {"lat": maxy * _RAD, "lon": maxx * _RAD},
        },
    )
    return _take_zones(_lib.DGGRS_listZones(dggrs.impl, level, extent))


def sub_zones(dggrs: Any, zone: int, depth: int) -> np.ndarray:
    return _take_zones(_lib.DGGRS_getSubZones(dggrs.impl, zone, depth))


def count_sub_zones(dggrs: Any, zone: int, depth: int) -> int:
    return int(_lib.DGGRS_countSubZones(dggrs.impl, zone, depth))


def zone_level(dggrs: Any, zone: int) -> int:
    return int(_lib.DGGRS_getZoneLevel(dggrs.impl, zone))


def zone_area(dggrs: Any, zone: int) -> float:
    """Area in square metres."""
    return float(_lib.DGGRS_getZoneArea(dggrs.impl, zone))


def centroids(dggrs: Any, zones: np.ndarray) -> np.ndarray:
    """(n, 2) centroids as (lon, lat) degrees."""
    n = len(zones)
    buf = _ffi.new("eC_GeoPoint[]", max(n, 1))
    impl, fn = dggrs.impl, _lib.DGGRS_getZoneWGS84Centroid
    for i, z in enumerate(zones.tolist()):
        fn(impl, z, buf + i)
    pts = np.frombuffer(_ffi.buffer(buf, n * _POINT_BYTES), dtype=np.float64)
    return pts.reshape(-1, 2)[:, ::-1] * _DEG


def refined_outline(dggrs: Any, zone: int, edge_refinement: int = 0) -> np.ndarray:
    """A zone's boundary as (m, 2) (lon, lat) degrees; 0 is the default density."""
    return _take_points(
        _lib.DGGRS_getZoneRefinedWGS84Vertices(dggrs.impl, zone, edge_refinement)
    )


def points_to_zones(
    dggrs: Any, level: int, lons: np.ndarray, lats: np.ndarray
) -> np.ndarray:
    """The zone of a level holding each point."""
    pt = _ffi.new("eC_GeoPoint *")
    impl, fn = dggrs.impl, _lib.DGGRS_getZoneFromWGS84Centroid
    out = np.empty(len(lons), dtype=np.uint64)
    for i, (lon, lat) in enumerate(
        zip(np.asarray(lons).tolist(), np.asarray(lats).tolist(), strict=True)
    ):
        pt.lat = lat * _RAD
        pt.lon = lon * _RAD
        out[i] = fn(impl, level, pt)
    return out


def first_parents(dggrs: Any, zones: np.ndarray) -> np.ndarray:
    """Each zone's first listed parent: its only parent on a nested grid."""
    buf = _ffi.new("eC_DGGRSZone[]", _MAX_PARENTS)
    impl, fn = dggrs.impl, _lib.DGGRS_getZoneParents
    out = np.empty(len(zones), dtype=np.uint64)
    for i, z in enumerate(zones.tolist()):
        out[i] = buf[0] if fn(impl, z, buf) else NULL_ZONE
    return out


def primary_parents(dggrs: Any, zones: np.ndarray) -> np.ndarray:
    """Each zone's primary parent, on a hexagonal grid (the null zone on a
    nested one)."""
    impl, fn = dggrs.impl, _lib.DGGRS_getZonePrimaryParent
    return np.fromiter((fn(impl, z) for z in zones.tolist()), np.uint64, len(zones))


def text_ids(dggrs: Any, zones: np.ndarray) -> list[str]:
    buf = _ffi.new("char[]", _TEXT_ID_BYTES)
    impl, fn, string = dggrs.impl, _lib.DGGRS_getZoneTextID, _ffi.string
    out = []
    for z in zones.tolist():
        fn(impl, z, buf)
        out.append(string(buf).decode())
    return out
