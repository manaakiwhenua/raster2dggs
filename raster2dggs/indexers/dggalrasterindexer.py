from abc import abstractmethod
from functools import cache, lru_cache

import dggal
import numpy as np
import pandas as pd
import pyarrow as pa
import pyproj
import shapely

# Importing the bindings sets the library up for this process.
import raster2dggs.bindings.dggal as direct
from raster2dggs.indexers.rasterindexer import RasterIndexer, _freeze

DGGAL_NULL_ZONE: int = direct.NULL_ZONE

# The OGC DGGRS register (OGC API - DGGS Annex B). The 4R, RTEA and Z7 grids
# are not registered.
_OGC_DGGRS = "https://www.opengis.net/def/dggrs/OGC/1.0/"


class DGGALRasterIndexer(RasterIndexer):
    """
    Provides integration for DGGRSs depending on the DGGAL API.

    Zones are handled as uint64 throughout; the structured text ID (e.g.
    ``K7-FAD45``) is produced only at the output boundary via cells_to_string,
    which needs the dggrs instance.

    The grid object comes from the dggal wrapper, but the per-pixel and
    per-zone work goes through bindings.dggal, which calls the C library into
    numpy buffers: the wrapper builds a Python object for every zone, point
    and vertex.
    """

    CELL_ARROW_TYPE: pa.DataType = pa.uint64()
    LIBRARIES = ("dggal",)
    #: The grid's URI in the OGC DGGRS register, for the grids that are in it.
    CODESPACE: str | None = None

    @staticmethod
    def _zones(cells) -> np.ndarray:
        """Cells as a uint64 array, whatever iterable they arrive in."""
        if isinstance(cells, np.ndarray) and cells.dtype == np.uint64:
            return cells
        return np.fromiter((int(c) for c in cells), dtype=np.uint64)

    def cells_to_string(self, cells) -> list:
        return direct.text_ids(self.dggrs, self._zones(cells))

    def grid_metadata(self) -> dict:
        return {"codespace": self.CODESPACE, "grid": type(self.dggrs).__name__}

    @property
    @abstractmethod
    def dggrs(self) -> dggal.DGGRS:
        raise NotImplementedError

    def _parents(self, zones: np.ndarray) -> np.ndarray:
        """Each zone's parent. A zone of a nested grid has exactly one."""
        return direct.first_parents(self.dggrs, zones)

    def _ancestors(self, zones: np.ndarray, levels_up: int) -> np.ndarray:
        """Each zone's ancestor levels_up levels above it. Many zones share a
        parent, so each level resolves only the distinct ones."""
        out = np.asarray(zones, dtype=np.uint64)
        for _ in range(levels_up):
            unique, inverse = np.unique(out, return_inverse=True)
            out = self._parents(unique)[inverse]
        return out

    @cache  # noqa: B019 -- keyed on self; fine since one instance lives per CLI invocation
    def _get_parent(self, zone: int) -> int:
        """One zone's parent, cached."""
        return int(self._parents(np.array([zone], dtype=np.uint64))[0])

    def _get_ancestor(self, zone: int, levels_up: int = 1) -> int:
        """Get ancestor by repeatedly calling cached parent lookup."""
        parent = zone
        for _ in range(levels_up):
            parent = self._get_parent(int(parent))
        return parent

    def _index_window(self, wide, resolution: int, parent_res: int):
        cells = direct.points_to_zones(
            self.dggrs, resolution, wide["x"].to_numpy(), wide["y"].to_numpy()
        )
        wide = wide.drop(columns=["x", "y"])
        wide[self.index_col(resolution)] = cells
        wide[self.partition_col(parent_res)] = self._ancestors(
            cells, resolution - parent_res
        )
        return wide

    def cell_to_children_size(self, cell, desired_resolution: int) -> int:
        """
        Determine total number of children at some offset resolution

        Implementation of interface function.
        """
        zone = int(cell)
        depth = desired_resolution - direct.zone_level(self.dggrs, zone)

        return self.dggrs.getRefinementRatio() ** depth

    @staticmethod
    def valid_set(cells: set) -> set[str]:
        """
        Implementation of interface function.
        """
        return set(filter(lambda c: (not pd.isna(c)), cells))

    def parent_cells(self, cells: set, resolution: int) -> list:
        """
        Implementation of interface function.
        """
        zones = self._zones(cells)
        relative_depth = direct.zone_level(self.dggrs, int(zones[0])) - resolution
        # In the order the cells came in, as Python ints for use as labels
        return self._ancestors(zones, relative_depth).tolist()

    def expected_count(self, parent: str, resolution: int):
        """
        Implementation of interface function.
        """
        return self.cell_to_children_size(parent, resolution)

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
        Return DGGAL cell text IDs at the given resolution whose centres fall
        within the WGS84 bounding box.

        Uses DGGAL's native ``listZones(level, GeoExtent)`` which returns all
        zones whose extents intersect the bounding box, then filters to those
        whose WGS84 centroid lies strictly inside the bbox — matching the
        semantics used by every other DGGS implementation.
        """
        zones = direct.list_zones(
            self.dggrs, resolution, (min_lon, min_lat, max_lon, max_lat)
        )
        centres = direct.centroids(self.dggrs, zones)
        lons, lats = centres[:, 0], centres[:, 1]
        inside = (
            (min_lat <= lats)
            & (lats <= max_lat)
            & (min_lon <= lons)
            & (lons <= max_lon)
        )
        return set(zones[inside].tolist())

    def _zone_at(self, resolution: int, lat: float, lon: float) -> int:
        return int(
            direct.points_to_zones(
                self.dggrs, resolution, np.array([lon]), np.array([lat])
            )[0]
        )

    def _outline(self, zone: int, edge_refinement: int = 0) -> np.ndarray:
        """A zone's boundary as (n, 2) (lon, lat) degrees, not closed."""
        return direct.refined_outline(self.dggrs, zone, edge_refinement)

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        polygon = shapely.Polygon(self._outline(self._zone_at(resolution, lat, lon)))
        area_m2, _ = pyproj.Geod(ellps="WGS84").geometry_area_perimeter(polygon)
        return abs(area_m2)

    def cells_to_lonlat_arrays(self, cells: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        centres = direct.centroids(self.dggrs, self._zones(cells))
        return centres[:, 0], centres[:, 1]

    def cell_to_point(self, cell) -> shapely.geometry.Point:
        return shapely.Point(direct.centroids(self.dggrs, self._zones([cell]))[0])

    def cells_to_points(self, cells) -> np.ndarray:
        return shapely.points(direct.centroids(self.dggrs, self._zones(cells)))

    def cell_to_polygon(
        self, cell, edgeRefinement: int = 0
    ) -> shapely.geometry.Polygon:
        return shapely.Polygon(self._outline(int(cell), edgeRefinement))

    def cells_to_polygons(self, cells) -> np.ndarray:
        # One ragged coordinate array for the whole batch, built into
        # polygons in a single call; rings are closed as they are made.
        outlines = [self._outline(z) for z in self._zones(cells).tolist()]
        if not outlines:
            return np.empty(0, dtype=object)
        rings = shapely.linearrings(
            np.concatenate(outlines),
            indices=np.repeat(np.arange(len(outlines)), [len(o) for o in outlines]),
        )
        return shapely.polygons(rings)


class DGGALHexRasterIndexer(DGGALRasterIndexer):
    """
    The hexagonal grids: ISEA/IVEA/RTEA 7H and 3H. A zone has several
    parents and its sub-zones overlap its neighbours', so the hierarchy used
    here is the tree of primary parents: a zone's primary children are the
    sub-zones whose primary parent it is (seven on 7H, six for a pentagon;
    one or seven on 3H).

    Partitioning already follows that tree (_get_parent). Compaction does
    too: an ancestor replaces its primary descendants once all are present
    with equal values. A partition holds exactly the primary descendants of
    its cell, so the result is the same whether a dataset is compacted whole
    or one partition at a time, and no compacted cell overlaps another.
    DGGAL's own rule, by sub-zones, has neither property: six of a 7H zone's
    thirteen sub-zones belong to neighbouring partitions.
    """

    COMPACTION_EXPANSION = "primary-children"
    #: Levels merged per compaction step. One on 7H. Two on 3H, where a
    #: third of zones have seven primary children and the rest a single one,
    #: but every zone's primary grandchildren are a full set.
    COMPACTION_STEP = 1

    def _parents(self, zones: np.ndarray) -> np.ndarray:
        """
        Each zone's primary parent: of its up to three parents, the one
        DGGAL designates (getZonePrimaryParent, which is not the parent on a
        nested grid). Using only that one makes a hexagonal grid a tree, as
        H3 is, for partitioning and for compaction.
        """
        return direct.primary_parents(self.dggrs, zones)

    @lru_cache(maxsize=1 << 17)  # noqa: B019 -- keyed on self, one per run
    def _primary_children(self, zone: int) -> tuple[int, ...]:
        subs = direct.sub_zones(self.dggrs, zone, 1)
        return tuple(subs[self._parents(subs) == np.uint64(zone)].tolist())

    def _primary_descendants(self, zone: int, depth: int) -> list[int]:
        frontier = [zone]
        for _ in range(depth):
            frontier = [c for z in frontier for c in self._primary_children(z)]
        return frontier

    def cell_to_children_size(self, cell, desired_resolution: int) -> int:
        zone = int(cell)
        depth = desired_resolution - direct.zone_level(self.dggrs, zone)
        return len(self._primary_descendants(zone, depth)) if depth >= 0 else 0

    def compaction(
        self, df: pd.DataFrame, resolution: int, parent_res: int
    ) -> pd.DataFrame:
        """
        Replace complete sets of primary descendants that share every band
        value with their ancestor COMPACTION_STEP levels up, from the finest
        level towards parent_res. Every input cell is at ``resolution``.
        """
        cells = [int(c) for c in self.valid_set(set(df.index))]
        if not cells:
            return df
        step = self.COMPACTION_STEP
        band_cols = self.band_cols(df)
        # Compared through _freeze: multi-aggregation dicts may hold pd.NA, on
        # which plain == raises rather than returning a bool.
        values = dict(
            zip(
                (int(c) for c in df.index),
                zip(*(map(_freeze, df[b].tolist()) for b in band_cols), strict=True),
                strict=True,
            )
        )
        # Each surviving zone, and the input cell whose row stands for it.
        row_of = {c: c for c in cells}
        level, at_level = resolution, set(cells)
        while level - step >= parent_res and at_level:
            merged = set()
            at = np.fromiter(at_level, dtype=np.uint64, count=len(at_level))
            for ancestor in set(self._ancestors(at, step).tolist()):
                descendants = self._primary_descendants(ancestor, step)
                if not at_level.issuperset(descendants):
                    continue
                value = values[descendants[0]]
                if any(values[d] != value for d in descendants[1:]):
                    continue
                row_of[ancestor] = row_of[descendants[0]]
                values[ancestor] = value
                for d in descendants:
                    del row_of[d]
                merged.add(ancestor)
            # only a zone formed at this step can be merged again
            at_level = merged
            level -= step
        # Rows are taken whole from the input, so every column keeps its
        # dtype, and relabelled with an explicit uint64 array: an index built
        # from Python ints would be inferred as int64 and overflow.
        result = df.loc[
            np.fromiter(row_of.values(), dtype=np.uint64, count=len(row_of))
        ]
        result.index = pd.Index(
            np.fromiter(row_of.keys(), dtype=np.uint64, count=len(row_of)),
            name=df.index.name,
        )
        return result


class DGGAL3HRasterIndexer(DGGALHexRasterIndexer):
    """Aperture 3, compacted two levels at a time (as an aperture-9 grid)."""

    COMPACTION_STEP = 2


class ISEA4RRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA4R DGGS, an equal area rhombic grid with a refinement ratio of 4 defined in the ISEA projection transformed into a 5x6 Cartesian space resulting in axis-aligned square zones.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA4R()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA4RRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the IVEA4R DGGS, an equal area rhombic grid with a refinement ratio of 4 defined in the IVEA projection transformed into a 5x6 Cartesian space resulting in axis-aligned square zones, using the same global indexing and sub-zone ordering as for ISEA4R.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA4R()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class ISEA9RRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA9R DGGS, an equal area rhombic grid with a refinement ratio of 9 defined in the ISEA projection transformed into a 5x6 Cartesian space resulting in axis-aligned square zones.
    """

    CODESPACE = _OGC_DGGRS + "ISEA9R"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA9R()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA9RRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA9R DGGS, an equal area rhombic grid with a refinement ratio of 9 defined in the IVEA projection transformed into a 5x6 Cartesian space resulting in axis-aligned square zones.
    """

    CODESPACE = _OGC_DGGRS + "IVEA9R"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA9R()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class ISEA3HRasterIndexer(DGGAL3HRasterIndexer):
    """
    A raster indexer for the ISEA3H DGGS, an equal area hexagonal grid with a refinement ratio of 3 defined in the ISEA projection.
    """

    CODESPACE = _OGC_DGGRS + "ISEA3H"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA3H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA3HRasterIndexer(DGGAL3HRasterIndexer):
    """
    A raster indexer for the IVEA3H DGGS, an equal area hexagonal grid with a refinement ratio of 3 defined in the IVEA projection, using the same global indexing and sub-zone ordering as for ISEA3H.
    """

    CODESPACE = _OGC_DGGRS + "IVEA3H"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA3H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class ISEA7HRasterIndexer(DGGALHexRasterIndexer):
    """
    A raster indexer for the ISEA7H DGGS, an equal area hexagonal grid with a refinement ratio of 7 defined in the ISEA projection.
    """

    CODESPACE = _OGC_DGGRS + "ISEA7H"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA7H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA7HRasterIndexer(DGGALHexRasterIndexer):
    """
    A raster indexer for the IVEA7H DGGS, an equal area hexagonal grid with a refinement ratio of 7 defined in the ISEA projection.
    """

    CODESPACE = _OGC_DGGRS + "IVEA7H"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA7H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class ISEA7HZ7RasterIndexer(DGGALHexRasterIndexer):
    """
    A raster indexer for the ISEA7H DGGS, which has the same Discrete Global Grid Hierarchy (DGGH) and sub-zone order as ISEA7H, but using the Z7 indexing for interoperability with DGGRID and IGEO7.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA7H_Z7()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA7HZ7RasterIndexer(DGGALHexRasterIndexer):
    """
    A raster indexer for the ISEA7H DGGS, which has the same Discrete Global Grid Hierarchy (DGGH) and sub-zone order as ISEA7H, but using the Z7 indexing for interoperability with DGGRID and IGEO7.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA7H_Z7()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA4RRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the RTEA4R DGGS, an equal-area rhombic grid with a refinement ratio of 4 defined in the RTEA projection transformed into a 5x6 Cartesian space resulting in axis-aligned square zones, using the same global indexing and sub-zone ordering as for ISEA4R.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA4R()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA9RRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the RTEA9R DGGS, an equal-area rhombic grid with a refinement ratio of 9 defined in the RTEA projection transformed into a 5x6 Cartesian space resulting in axis-aligned square zones, using the same global indexing and sub-zone ordering as for ISEA9R.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA9R()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA3HRasterIndexer(DGGAL3HRasterIndexer):
    """
    A raster indexer for the RTEA3H DGGS, an equal area hexagonal grid with a refinement ratio of 3 defined in the RTEA projection using the same global indexing and sub-zone ordering as for ISEA3H.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA3H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA7HRasterIndexer(DGGALHexRasterIndexer):
    """
    A raster indexer for the RTEA7H DGGS, an equal-area hexagonal grid with a refinement ratio of 7 defined in the RTEA projection transformed using the same global indexing and sub-zone ordering as for ISEA7H.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA7H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA7HZ7RasterIndexer(DGGALHexRasterIndexer):
    """
    A raster indexer for the RTEA7H DGGS, an equal-area hexagonal grid with a refinement ratio of 7 defined in the RTEA projection transformed using the same global indexing and sub-zone ordering as for ISEA7H.
    """

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA7H_Z7()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


# DGGAL's two HEALPix grids name the same nested cells differently. Its
# hierarchical integer is level << 56 | base << 52 | (i * 2^level + j),
# row-major within the base cell; NUNIQ is 4 * 4^level + base' * 4^level +
# morton(j, 2^level - 1 - i), with base' = base ^ 2.
_LEVEL_SHIFT, _BASE_SHIFT, _LOW_MASK = 56, 52, (1 << 52) - 1


def _interleave(x: np.ndarray, y: np.ndarray, level: np.ndarray) -> np.ndarray:
    """Morton index of (x, y), x in the even bits, for level bits each."""
    out = np.zeros_like(x, dtype=np.uint64)
    for bit in range(int(level.max()) if len(level) else 0):
        out |= ((x >> np.uint64(bit)) & np.uint64(1)) << np.uint64(2 * bit)
        out |= ((y >> np.uint64(bit)) & np.uint64(1)) << np.uint64(2 * bit + 1)
    return out


def hierarchical_to_nuniq(zones: np.ndarray) -> np.ndarray:
    """NUNIQ identifiers of DGGAL hierarchical HEALPix zones (uint64 arrays)."""
    zones = np.asarray(zones, dtype=np.uint64)
    level = zones >> np.uint64(_LEVEL_SHIFT)
    base = (zones >> np.uint64(_BASE_SHIFT)) & np.uint64(0xF)
    low = zones & np.uint64(_LOW_MASK)
    side = np.uint64(1) << level
    i, j = low // side, low % side
    within = _interleave(j, side - np.uint64(1) - i, level)
    per_base = np.uint64(4) ** level
    return np.asarray(
        np.uint64(4) * per_base + (base ^ np.uint64(2)) * per_base + within,
        dtype=np.uint64,
    )


class HEALPixRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the HEALPix DGGS, an equal area and axis-aligned grid with square zones topology and a refinement ratio of 4 defined in the HEALPix projection, using configuration Nφ/H = 4, Nθ/K = 3 (same as default PROJ implementation), the new indexing described in OGC API - DGGS Annex B, and scanline-based sub-zone ordering.

    The pipeline works on DGGAL's hierarchical grid (text identifiers like
    `GB-EFC`); --cell-id uint64 is rendered as NUNIQ (4 * 4^level + nested
    index: what healpy and MOC files read, the level recoverable from the
    value so compacted output stays decodable). DGGAL's own HEALPix_NUNIQ
    grid names the same zones; it is not used, so one working grid serves
    both identifier forms.
    """

    CODESPACE = _OGC_DGGRS + "HEALPix"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.HEALPix()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs

    def cells_to_uint64(self, cells) -> np.ndarray:
        return hierarchical_to_nuniq(super().cells_to_uint64(cells))

    def cell_renderer(self, cell_id: str):
        return self.cells_to_uint64 if cell_id == "uint64" else self.cells_to_string

    def grid_metadata(self) -> dict:
        return {
            **super().grid_metadata(),
            "identifiers": {"string": "DGGAL hierarchical", "uint64": "NUNIQ"},
        }


class GNOSISGlobalGridRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the GNOSIS Global Grid, the reference grid of OGC API
    - DGGS: nested rectangles aligned with longitude and latitude, four
    children to a zone except three for a zone touching a pole. It is not
    equal-area: zones of one level differ in area with latitude.
    """

    CODESPACE = _OGC_DGGRS + "GNOSISGlobalGrid"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.GNOSISGlobalGrid()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs

    def cell_to_children_size(self, cell, desired_resolution: int) -> int:
        # From the library, not the refinement ratio: a zone touching a pole
        # has three children.
        zone = int(cell)
        depth = desired_resolution - direct.zone_level(self.dggrs, zone)
        return direct.count_sub_zones(self.dggrs, zone, depth)

    #: Longest stretch of a parallel, in degrees of longitude, drawn as one
    #: straight segment. A parallel is a curve in every projection but
    #: longitude/latitude; a chord of this span leaves a zone's area out by
    #: about one part in 10,000.
    MAX_PARALLEL_SEGMENT_DEG: float = 360 / 256

    def _outline(self, zone: int, edge_refinement: int = 0) -> np.ndarray:
        """
        The zone's boundary, with vertices added along its north and south
        edges. DGGAL gives a zone's corners only, whatever the refinement,
        since its edges are straight in longitude/latitude. Reprojected, a
        corner-to-corner edge cuts across the parallel it stands for: by a
        third of the area of a zone at a pole, which spans 90 degrees.

        An edge is cut into a power-of-two number of equal segments. A zone
        twice the width of those below it therefore has a vertex where they
        meet, so neighbours share the vertices on their common edge.
        """
        # A corner is a whole number of the level's steps from the origin.
        # DGGAL returns it a few units in the last place away, and not the
        # same few for two zones that share it; snapped, the shared corners
        # and edges of neighbours are identical, with no slivers between.
        step = 90 / 2 ** direct.zone_level(self.dggrs, zone)
        raw = direct.refined_outline(self.dggrs, zone)
        corners = [tuple(c) for c in (np.round(raw / step) * step).tolist()]
        ring = []
        for (lon0, lat0), (lon1, lat1) in zip(
            corners, corners[1:] + corners[:1], strict=True
        ):
            ring.append((lon0, lat0))
            # A meridian is straight in any projection that will be used
            # here, and an edge at a pole is a single place.
            if lat0 != lat1 or abs(lat0) == 90:
                continue
            segments = 1
            while abs(lon1 - lon0) / segments > self.MAX_PARALLEL_SEGMENT_DEG:
                segments *= 2
            ring.extend(
                (lon0 + (lon1 - lon0) * i / segments, lat0) for i in range(1, segments)
            )
        return np.array(ring)

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        # The zone's own area, not the area of the polygon above.
        return direct.zone_area(self.dggrs, self._zone_at(resolution, lat, lon))
