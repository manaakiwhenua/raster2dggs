import functools
import re
import threading

import numpy as np
import pandas as pd
import rhealpixdggs.rhp_wrappers as rhpw
import shapely
from rhealpixdggs.dggs import WGS84_003_OGC, RHEALPixDGGS
from rhealpixdggs.ellipsoids import WGS84_ELLIPSOID, Ellipsoid

import raster2dggs.constants as const
from raster2dggs.indexers.rasterindexer import RasterIndexer

# A grid object keeps an unlocked, lazily-populated cache of projection helpers
# (RHEALPixDGGS._projection_cache in rhealpixdggs/dggs.py), populated via a
# check-then-write pattern that isn't safe under concurrent access. raster2dggs
# calls into it from multiple threads (per-partition in Stage 2's dask
# map_partitions), so every entry point that touches the library is serialised
# through this lock. Methods that are pure index-string arithmetic (parents,
# children counts) never call the library and stay lock-free.
_RHP_LOCK = threading.RLock()

# Registered grids, so a spec with their parameters keeps their codespace.
_REGISTERED = (WGS84_003_OGC,)


def _locked(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        with _RHP_LOCK:
            return fn(*args, **kwargs)

    return wrapper


def _params(grid: RHEALPixDGGS) -> tuple[int, int, int, float]:
    return (
        grid.north_square,
        grid.south_square,
        grid.N_side,
        float(grid.ellipsoid.lon_0),
    )


def _canonical(grid: RHEALPixDGGS) -> RHEALPixDGGS:
    """The registered object for a grid with a registered grid's parameters."""
    for registered in _REGISTERED:
        if _params(registered) == _params(grid):
            return registered
    return grid


@functools.cache
@_locked
def resolve_grid(value: str | None) -> RHEALPixDGGS:
    """
    A registered DGGRS by URI, or a WGS84 grid from a parameter spec
    (const.RHP_GRID_SPEC). A spec with a registered grid's parameters is
    that grid. ValueError otherwise.

    One object per process and grid: a grid holds projection closures that do
    not pickle, so an indexer keeps the grid's name and resolves it here.
    """
    value = value or const.RHP_DEFAULT_GRID
    if value.startswith(("http://", "https://")):
        return _canonical(RHEALPixDGGS.from_uri(value))
    spec = re.match(const.RHP_GRID_SPEC, value)
    if spec is None:
        raise ValueError(
            f"Unknown rHEALPix grid '{value}': neither a registered DGGRS URI "
            "nor <north><south><N_side>[@<lon_0>] (N_side 2 or 3) such as 003 "
            "or 123@50"
        )
    north, south, n_side = (int(spec[k]) for k in ("north", "south", "n_side"))
    lon_0 = float(spec["lon_0"] or 0)
    return _canonical(
        RHEALPixDGGS(
            ellipsoid=Ellipsoid(a=WGS84_ELLIPSOID.a, f=WGS84_ELLIPSOID.f, lon_0=lon_0),
            N_side=n_side,
            north_square=north,
            south_square=south,
        )
    )


def _parent_cell(cell: str, resolution: int) -> str:
    """Ancestor of ``cell`` at ``resolution`` by index-string truncation: an
    rHP index is a base-cell letter plus one digit per level (len ==
    resolution + 1), so the ancestor is a prefix. A cell at or above the
    requested resolution is returned unchanged."""
    return cell[: resolution + 1]


class RHPRasterIndexer(RasterIndexer):
    """
    Provides integration for MWLR's rHEALPix DGGS.

    Cell IDs are index strings (e.g. "Q3330") throughout the pipeline; --cell-id
    uint64 renders them at the output boundary. rhealpixdggs's array entry
    points (cells_from_points, centroids, boundary_array) handle each window
    or cell batch in one library call.
    """

    GRID_DEFAULT = const.RHP_DEFAULT_GRID
    LIBRARIES = ("rhealpixdggs",)

    def __init__(self, dggs: str, grid: str | None = None):
        super().__init__(dggs)
        self.grid_name = grid or self.GRID_DEFAULT
        resolve_grid(self.grid_name)  # reject an unknown grid now, not in a worker

    def __dask_tokenize__(self):
        return (type(self).__name__, self.dggs, self.grid_name)

    @property
    def grid(self) -> RHEALPixDGGS:
        return resolve_grid(self.grid_name)

    @property
    def has_uint64(self) -> bool:
        return True

    @property
    def max_resolution(self) -> int:
        return int(self.grid.max_resolution)

    @property
    def default_parent_offset(self) -> int:
        # closest to 64K cells per partition: 9^5 = 59049, 4^8 = 65536
        return 5 if self.grid.N_side == 3 else 8

    @_locked
    def grid_metadata(self) -> dict:
        # the DGGRS definition in OGC API - DGGS's schema: what the codespace
        # URI resolves to, or a custom grid's full description
        return {
            "codespace": self.grid.codespace,
            "grid": self.grid_name,
            "definition": self.grid.to_dggrs_definition(),
        }

    @_locked
    def cells_to_uint64(self, cells) -> np.ndarray:
        # level << 59 | row << 30 | column: the OGC integer identifier on the
        # OGC grid, rhealpixdggs' packing for that grid on any other
        return np.asarray(self.grid.uint64_from_indices(list(cells)), dtype=np.uint64)

    @_locked
    def _index_window(self, wide, resolution: int, parent_res: int):
        cells = pd.Series(
            self.grid.cells_from_points(
                wide["x"].to_numpy(), wide["y"].to_numpy(), resolution, plane=False
            ),
            index=wide.index,
            dtype=object,
        )
        # cells_from_points marks a point no cell contains with ""; as None it
        # is visible to the shared pd.isna-based nodata filtering.
        cells = cells.replace("", None)
        wide = wide.drop(columns=["x", "y"])
        wide[self.index_col(resolution)] = cells
        # Parents are index-string prefixes; .str propagates None.
        wide[self.partition_col(parent_res)] = cells.str.slice(0, parent_res + 1)
        return wide

    def cell_to_children_size(self, cell, desired_resolution: int) -> int:
        """
        Determine total number of children at some offset resolution

        Implementation of interface function.
        """
        # len(index string) == res + 1, so base cells are resolution 0.
        offset = desired_resolution - (len(cell) - 1)
        return (self.grid.N_side**2) ** offset if offset >= 0 else 0

    @staticmethod
    def valid_set(cells: set) -> set[str]:
        """
        Implementation of interface function.
        """
        return set(filter(lambda c: not pd.isna(c) and c != "", cells))

    @staticmethod
    def parent_cells(cells: set, resolution) -> list:
        """
        Implementation of interface function.
        """
        # Pure index-string truncation; no library call, so no lock needed.
        return [_parent_cell(c, resolution) for c in cells]

    def expected_count(self, parent: str, resolution: int):
        """
        Implementation of interface function.
        """
        return self.cell_to_children_size(parent, resolution)

    SUPPORTS_CELL_ENUMERATION: bool = True
    SUPPORTS_OVERLAP_ENUMERATION: bool = True

    @_locked
    def cells_in_bbox(
        self,
        min_lon: float,
        min_lat: float,
        max_lon: float,
        max_lat: float,
        resolution: int,
    ) -> set:
        """
        Return rHEALPix cell IDs at the given resolution whose centres fall
        within the WGS84 bounding box.

        polyfill_array runs a hierarchical fill over index arrays, returning
        a sorted, deduplicated array of index strings. For an axis-aligned box
        the fill's coarse descent prunes nothing (every coarse cell meets the
        box), so seeding min_res one level below the target skips it; the
        covering of a box one level up is bounded by the output size.
        """
        polygon = shapely.geometry.box(min_lon, min_lat, max_lon, max_lat)
        cells = rhpw.polyfill_array(
            polygon,
            resolution,
            plane=False,
            dggs=self.grid,
            min_res=max(0, resolution - 1),
        )
        return set() if cells is None else set(cells.tolist())

    @_locked
    def cells_overlapping_bbox(
        self,
        min_lon: float,
        min_lat: float,
        max_lon: float,
        max_lat: float,
        resolution: int,
    ) -> set:
        """
        Return rHEALPix cell IDs at the given resolution whose polygons
        intersect the WGS84 bounding box: a superset of cells_in_bbox.
        """
        polygon = shapely.geometry.box(min_lon, min_lat, max_lon, max_lat)
        cells = rhpw.polyfill_array(
            polygon,
            resolution,
            plane=False,
            dggs=self.grid,
            containment="overlapping",
            min_res=max(0, resolution - 1),
        )
        return set() if cells is None else set(cells.tolist())

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        # Equal-area, 6 * (N_side^2)^res cells. Arithmetic rather than the
        # grid's cell_area so this stays lock-free.
        return const.WGS84_SURFACE_AREA_M2 / (6 * (self.grid.N_side**2) ** resolution)

    @_locked
    def cells_to_lonlat_arrays(self, cells: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        # A cell's representative point is its centroid, not its nucleus (the
        # two differ for the dart and skew cells). One call returns (n, 2) lon/lat.
        arr = self.grid.centroids(list(cells), plane=False)
        return arr[:, 0], arr[:, 1]

    @_locked
    def cell_to_point(self, cell: str) -> shapely.geometry.Point:
        # Scalar call: this interface is per-cell, and a one-cell centroids()
        # pays array overhead exceeding the scalar cost.
        return shapely.Point(rhpw.rhp_to_geo(cell, plane=False, dggs=self.grid))

    @_locked
    def cells_to_points(self, cells) -> np.ndarray:
        return shapely.points(self.grid.centroids(list(cells), plane=False))

    @_locked
    def cells_to_polygons(self, cells) -> np.ndarray:
        # (n, 4, 2) vertex array -> n Polygons in one vectorised call.
        return shapely.polygons(self.grid.boundary_array(list(cells), n=2, plane=False))

    @_locked
    def cell_to_polygon(self, cell: str) -> shapely.geometry.Polygon:
        # Scalar call: this interface is per-cell, and a one-cell
        # boundary_array pays array overhead several times the scalar cost.
        return shapely.Polygon(
            rhpw.rhp_to_geo_boundary(cell, plane=False, dggs=self.grid)
        )
