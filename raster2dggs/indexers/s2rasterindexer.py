import math
from math import ceil

import numpy as np
import pandas as pd
import pyarrow as pa
import s2sphere
import shapely

import raster2dggs.constants as const
from raster2dggs.indexers.rasterindexer import RasterIndexer

_MAX_LEVEL = s2sphere.CellId.MAX_LEVEL
_MAX_SIZE = s2sphere.CellId.MAX_SIZE
_POS_BITS = s2sphere.CellId.POS_BITS
_LOOKUP_BITS = s2sphere.LOOKUP_BITS
_LOOKUP_POS = np.array(s2sphere.LOOKUP_POS, dtype=np.uint64)

# valid_face_xyz_to_uv by face: (numerator axis, sign) for u and v, over the
# face's own axis as denominator. Same branch order as s2sphere.
_U_AXIS = np.array([1, 0, 0, 2, 2, 1])
_U_SIGN = np.array([1.0, -1.0, -1.0, 1.0, 1.0, -1.0])
_V_AXIS = np.array([2, 2, 1, 1, 0, 0])
_V_SIGN = np.array([1.0, 1.0, -1.0, 1.0, -1.0, -1.0])


def _leaf_ids(lon: np.ndarray, lat: np.ndarray) -> np.ndarray:
    """Leaf (level 30) cell id of each lon/lat in degrees: s2sphere's
    CellId.from_lat_lng, step for step, over the whole array at once."""
    phi = np.radians(lat)
    theta = np.radians(lon)
    cosphi = np.cos(phi)
    xyz = np.stack([np.cos(theta) * cosphi, np.sin(theta) * cosphi, np.sin(phi)])

    # largest_abs_component breaks ties towards the later axis, unlike argmax.
    a = np.abs(xyz)
    face = np.where(
        a[0] > a[1], np.where(a[0] > a[2], 0, 2), np.where(a[1] > a[2], 1, 2)
    )
    rows = np.arange(len(lon))
    axis_val = xyz[face, rows]
    face = np.where(axis_val < 0, face + 3, face)
    u = _U_SIGN[face] * xyz[_U_AXIS[face], rows] / axis_val
    v = _V_SIGN[face] * xyz[_V_AXIS[face], rows] / axis_val

    i = _st_to_ij(_uv_to_st(u))
    j = _st_to_ij(_uv_to_st(v))
    return _from_face_ij(face.astype(np.uint64), i, j)


def _uv_to_st(u: np.ndarray) -> np.ndarray:
    # Quadratic projection. 1 - 3u for u < 0 equals 1 + 3|u| exactly in IEEE.
    half = 0.5 * np.sqrt(1 + 3 * np.abs(u))
    return np.where(u >= 0, half, 1 - half)


def _st_to_ij(s: np.ndarray) -> np.ndarray:
    return np.clip(np.floor(_MAX_SIZE * s), 0, _MAX_SIZE - 1).astype(np.uint64)


def _from_face_ij(face: np.ndarray, i: np.ndarray, j: np.ndarray) -> np.ndarray:
    """Hilbert-curve position from face-local (i, j), via the same 4-bit
    lookup table s2sphere uses, walked in parallel across the array."""
    n = face << np.uint64(_POS_BITS - 1)
    bits = face & np.uint64(s2sphere.SWAP_MASK)
    mask = np.uint64((1 << _LOOKUP_BITS) - 1)
    orient = np.uint64(s2sphere.SWAP_MASK | s2sphere.INVERT_MASK)
    for k in range(7, -1, -1):
        shift = np.uint64(k * _LOOKUP_BITS)
        bits = bits + (((i >> shift) & mask) << np.uint64(_LOOKUP_BITS + 2))
        bits = bits + (((j >> shift) & mask) << np.uint64(2))
        bits = _LOOKUP_POS[bits]
        n = n | ((bits >> np.uint64(2)) << np.uint64(k * 2 * _LOOKUP_BITS))
        bits = bits & orient
    return n * np.uint64(2) + np.uint64(1)


def _parent_ids(ids: np.ndarray, level: int) -> np.ndarray:
    """The ancestor at ``level`` of each uint64 cell id, as s2sphere's
    CellId.parent computes it, but over the whole array at once."""
    lsb = np.uint64(1 << (2 * (_MAX_LEVEL - level)))
    return (ids & ~(np.uint64(2) * lsb - np.uint64(1))) | lsb


class S2RasterIndexer(RasterIndexer):
    """
    Provides integration for Google's S2 DGGS.

    Cells are handled as uint64 CellId values throughout; tokens are produced
    only at the output boundary via cells_to_string. Note tokens are not plain
    hex of the id -- trailing zeros are stripped -- and ids on faces 4 and 5
    exceed int64, which is why the working type is unsigned.
    """

    LIBRARIES = ("s2sphere",)

    CELL_ARROW_TYPE: pa.DataType = pa.uint64()

    def cells_to_string(self, cells) -> list:
        return [s2sphere.CellId(int(c)).to_token() for c in cells]

    def _index_points(self, x, y, resolution: int, parent_res: int):
        leaves = _leaf_ids(
            np.asarray(x, dtype=np.float64), np.asarray(y, dtype=np.float64)
        )
        return _parent_ids(leaves, resolution), _parent_ids(leaves, parent_res)

    @staticmethod
    def cell_to_children_size(cell, desired_resolution: int) -> int:
        """
        Determine total number of children at some offset resolution

        Implementation of interface function.
        """
        # return sum(1 for _ in cell.children(desired_resolution)) # Expensive eumeration
        cell_level = cell.level()
        if cell_level == 0:
            # At level 0, there are 6 initial cells on the S2 sphere.
            # Each of these divides into 4^n children at any subsequent level n.
            return 6 * (4 ** (desired_resolution - 1))
        # For levels greater than 0, the cell divides into 4^(n-m) children
        return 4 ** (desired_resolution - cell_level)

    @staticmethod
    def valid_set(cells: set) -> set:
        """
        Implementation of interface function.
        """
        return set(
            filter(
                lambda c: (not pd.isna(c)) and s2sphere.CellId(int(c)).is_valid(),
                cells,
            )
        )

    @staticmethod
    def parent_cells(cells: set, resolution) -> map:
        """
        Implementation of interface function.
        """
        return map(
            lambda c: s2sphere.CellId(int(c)).parent(resolution).id(),
            cells,
        )

    def expected_count(self, parent, resolution: int):
        """
        Implementation of interface function.
        """
        return self.cell_to_children_size(s2sphere.CellId(int(parent)), resolution)

    SUPPORTS_CELL_ENUMERATION: bool = True

    def cells_in_bbox(
        self,
        min_lon: float,
        min_lat: float,
        max_lon: float,
        max_lat: float,
        resolution: int,
    ) -> set:
        """
        Return S2 cell IDs at the given level whose centres fall within the
        WGS84 bounding box: the bbox covering filtered by centre containment.
        """
        result = set()
        for cell_id in self._bbox_covering(
            min_lon, min_lat, max_lon, max_lat, resolution
        ):
            ll = s2sphere.LatLng.from_point(cell_id.to_point())
            lat = ll.lat().degrees
            lon = ll.lng().degrees
            if min_lat <= lat <= max_lat and min_lon <= lon <= max_lon:
                result.add(cell_id.id())
        return result

    SUPPORTS_OVERLAP_ENUMERATION: bool = True

    def cells_overlapping_bbox(
        self,
        min_lon: float,
        min_lat: float,
        max_lon: float,
        max_lat: float,
        resolution: int,
    ) -> set:
        """
        Return S2 cell IDs at the given level whose polygons intersect the
        WGS84 bounding box: the covering itself, a superset of cells_in_bbox.
        """
        return {
            cell_id.id()
            for cell_id in self._bbox_covering(
                min_lon, min_lat, max_lon, max_lat, resolution
            )
        }

    def _bbox_covering(
        self,
        min_lon: float,
        min_lat: float,
        max_lon: float,
        max_lat: float,
        resolution: int,
    ) -> list:
        """
        S2 covering of the WGS84 bbox at a fixed level: every cell whose
        polygon intersects the box.

        max_cells comes from the ratio of the bbox area to the S2 cell area at
        the target level (following the same approach as vector2dggs), with the
        bbox area estimated flat-earth — good enough for an upper bound.
        """
        lat_c = math.radians((min_lat + max_lat) / 2)
        bbox_area_m2 = (
            (max_lat - min_lat)
            * const.WGS84_APPROX_DISTANCE_DEG_M
            * (max_lon - min_lon)
            * const.WGS84_APPROX_DISTANCE_DEG_M
            * math.cos(lat_c)
        )
        cell_area_m2 = const.WGS84_SURFACE_AREA_M2 / (6 * 4**resolution)
        max_cells = ceil(max(64, bbox_area_m2 / cell_area_m2) * 1.1)

        r = s2sphere.RegionCoverer()
        r.min_level = resolution
        r.max_level = resolution
        r.max_cells = max_cells
        ll_rect = s2sphere.LatLngRect(
            s2sphere.LatLng.from_degrees(min_lat, min_lon),
            s2sphere.LatLng.from_degrees(max_lat, max_lon),
        )
        return r.get_covering(ll_rect)

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        cell_id = s2sphere.CellId.from_lat_lng(
            s2sphere.LatLng.from_degrees(lat, lon)
        ).parent(resolution)
        # approx_area() returns steradians; multiply by Earth's mean radius squared
        return s2sphere.Cell(cell_id).approx_area() * (const.EARTH_MEAN_RADIUS_M**2)

    @staticmethod
    def cells_to_lonlat_arrays(cells: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        pts = np.array(
            [
                (ll.lng().degrees, ll.lat().degrees)
                for ll in (
                    s2sphere.LatLng.from_point(s2sphere.CellId(int(c)).to_point())
                    for c in cells
                )
            ]
        )
        return pts[:, 0], pts[:, 1]  # lons, lats

    @staticmethod
    def cell_to_point(cell) -> shapely.geometry.Point:
        latLng = s2sphere.LatLng.from_point(s2sphere.CellId(int(cell)).to_point())
        return shapely.Point(latLng.lng().degrees, latLng.lat().degrees)

    @staticmethod
    def cell_to_polygon(cell) -> shapely.geometry.Polygon:
        cell_id = s2sphere.CellId(int(cell))
        cell = s2sphere.Cell(cell_id)
        vertices = []
        for i in range(4):
            vertex = cell.get_vertex(i)
            lat_lng = s2sphere.LatLng.from_point(vertex)
            vertices.append((lat_lng.lng().degrees, lat_lng.lat().degrees))
        return shapely.Polygon(vertices)
