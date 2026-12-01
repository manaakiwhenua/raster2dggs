import h3 as h3py
import h3.api.numpy_int as h3int
import numpy as np
import pandas as pd
import pyarrow as pa
import shapely

from raster2dggs.indexers.rasterindexer import RasterIndexer


class H3RasterIndexer(RasterIndexer):
    """
    Provides integration for Uber's H3 DGGS.

    Cells are handled as uint64 throughout; the hexadecimal form is produced
    only at the output boundary via cells_to_string.
    """

    LIBRARIES = ("h3",)

    CELL_ARROW_TYPE: pa.DataType = pa.uint64()

    def cells_to_string(self, cells) -> list:
        return [h3py.int_to_str(int(c)) for c in cells]

    def _index_window(self, wide, resolution: int, parent_res: int):
        # Many pixels fall in the same cell, so parents are resolved once per
        # distinct cell.
        cell_ints = np.array(
            [
                h3int.latlng_to_cell(lat, lon, resolution)
                for lat, lon in zip(wide["y"], wide["x"], strict=True)
            ],
            dtype=np.uint64,
        )
        uniq, inverse = np.unique(cell_ints, return_inverse=True)
        uniq_parent = np.fromiter(
            (h3int.cell_to_parent(int(u), parent_res) for u in uniq),
            dtype=np.uint64,
            count=len(uniq),
        )
        wide = wide.drop(columns=["x", "y"])
        wide[self.index_col(resolution)] = uniq[inverse]
        wide[self.partition_col(parent_res)] = uniq_parent[inverse]
        return wide.reset_index(drop=True)

    @staticmethod
    def cell_to_children_size(cell, desired_resolution: int) -> int:
        """
        Determine total number of children at some offset resolution

        Implementation of interface function.
        """
        current_resolution = h3int.get_resolution(int(cell))
        n = desired_resolution - current_resolution
        if h3int.is_pentagon(int(cell)):
            return 1 + 5 * (7**n - 1) // 6
        else:
            return 7**n

    @staticmethod
    def valid_set(cells: set) -> set:
        """
        Implementation of interface function.
        """
        return set(
            filter(lambda c: (not pd.isna(c)) and h3int.is_valid_cell(int(c)), cells)
        )

    @staticmethod
    def parent_cells(cells: set, resolution) -> map:
        """
        Implementation of interface function.
        """
        return map(lambda x: h3int.cell_to_parent(int(x), resolution), cells)

    def expected_count(self, parent, resolution: int):
        """
        Implementation of interface function.
        """
        return self.cell_to_children_size(parent, resolution)

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        cell = h3int.latlng_to_cell(lat, lon, resolution)
        return h3int.cell_area(cell, unit="m^2")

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
        Return H3 cells at the given resolution whose centres fall within
        the WGS84 bounding box. H3's geo_to_cells includes a cell if its
        centre is within the polygon.
        """
        poly = h3py.LatLngPoly(
            [
                (max_lat, min_lon),
                (max_lat, max_lon),
                (min_lat, max_lon),
                (min_lat, min_lon),
            ]
        )
        return {int(c) for c in h3int.geo_to_cells(poly, resolution)}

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
        Return H3 cells at the given resolution whose polygons intersect the
        WGS84 bounding box: a superset of cells_in_bbox.
        """
        poly = h3py.LatLngPoly(
            [
                (max_lat, min_lon),
                (max_lat, max_lon),
                (min_lat, max_lon),
                (min_lat, min_lon),
            ]
        )
        # h3 exposes overlap containment only through its experimental API;
        # a future h3 release may rename it.
        cells = h3int.h3shape_to_cells_experimental(poly, resolution, "overlap")
        return {int(c) for c in cells}

    @staticmethod
    def cells_to_lonlat_arrays(cells: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        arr = np.array([h3int.cell_to_latlng(int(c)) for c in cells])
        return arr[:, 1], arr[:, 0]  # lons, lats

    @staticmethod
    def cell_to_point(cell) -> shapely.geometry.Point:
        return shapely.Point(h3int.cell_to_latlng(int(cell))[::-1])

    @staticmethod
    def cell_to_polygon(cell) -> shapely.geometry.Polygon:
        return shapely.Polygon(
            tuple(coord[::-1] for coord in h3int.cell_to_boundary(int(cell)))
        )
