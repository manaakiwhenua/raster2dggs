from abc import abstractmethod
from functools import cache, lru_cache

import dggal
import numpy as np
import pandas as pd
import pyarrow as pa
import pyproj
import shapely

from raster2dggs.indexers.rasterindexer import RasterIndexer, _freeze

# Instantiate DGGAL
dggal.pydggal_setup(dggal.Application(appGlobals=globals()))


DGGAL_NULL_ZONE: int = 2**64 - 1

# The OGC DGGRS register (OGC API - DGGS Annex B). The 4R, RTEA and Z7 grids
# are not registered.
_OGC_DGGRS = "https://www.opengis.net/def/dggrs/OGC/1.0/"


class DGGALRasterIndexer(RasterIndexer):
    """
    Provides integration for DGGRSs depending on the DGGAL API.

    Zones are handled as uint64 throughout; the structured text ID (e.g.
    ``K7-FAD45``) is produced only at the output boundary via cells_to_string,
    which needs the dggrs instance.
    """

    CELL_ARROW_TYPE: pa.DataType = pa.uint64()
    LIBRARIES = ("dggal",)
    #: The grid's URI in the OGC DGGRS register, for the grids that are in it.
    CODESPACE: str | None = None

    def cells_to_string(self, cells) -> list:
        return [self.dggrs.getZoneTextID(int(c)) for c in cells]

    def grid_metadata(self) -> dict:
        return {"codespace": self.CODESPACE, "grid": type(self.dggrs).__name__}

    @property
    @abstractmethod
    def dggrs(self) -> dggal.DGGRS:
        raise NotImplementedError

    @cache  # noqa: B019 -- keyed on self; fine since one instance lives per CLI invocation
    def _get_parent(self, zone: int) -> int | None:
        """
        Get immediate parent with caching.
        """
        # NB  All zones of GNOSIS Global Grid and *9R have single parents, whereas *3H zones have one parent if they are a centroid child, and three parents otherwise if they are a vertex child.
        # *7H zones have one parent "logically" but possibly more "geometrically". *7H zones are considered to have only one parent for the purposes of this tool, which conforms to the same assumption as H3, which has a refinement ratio of 7.
        # See dggrs.getMaxParents()
        if self.dggs in ("isea3h", "ivea3h", "rtea3h"):
            centroid_parent = self.dggrs.getZoneCentroidParent(zone)
            if centroid_parent != DGGAL_NULL_ZONE:
                return centroid_parent

        parents = self.dggrs.getZoneParents(zone)
        parent = next(
            (p for p in parents if self.dggrs.isZoneCentroidChild(zone)), parents[0]
        )
        return int(parent)

    def _get_ancestor(self, zone: int, levels_up: int = 1) -> int:
        """Get ancestor by repeatedly calling cached parent lookup."""
        parent = zone
        for _ in range(levels_up):
            parent = self._get_parent(int(parent))
        return parent

    def _index_window(self, wide, resolution: int, parent_res: int):
        cells = [
            self.dggrs.getZoneFromWGS84Centroid(resolution, dggal.GeoPoint(lon, lat))
            for lon, lat in zip(wide["y"], wide["x"], strict=True)
        ]  # Vectorised
        n = len(cells)
        wide = wide.drop(columns=["x", "y"])
        wide[self.index_col(resolution)] = np.fromiter(
            (int(z) for z in cells), dtype=np.uint64, count=n
        )
        wide[self.partition_col(parent_res)] = np.fromiter(
            (int(self._get_ancestor(zone, resolution - parent_res)) for zone in cells),
            dtype=np.uint64,
            count=n,
        )
        return wide

    def cell_to_children_size(self, cell, desired_resolution: int) -> int:
        """
        Determine total number of children at some offset resolution

        Implementation of interface function.
        """
        zone = int(cell)
        current_resolution = self.dggrs.getZoneLevel(zone)
        depth = desired_resolution - current_resolution

        if self.dggs in ("isea3h", "ivea3h", "rtea3h"):
            return self.dggrs.countSubZones(zone, depth)

        return self.dggrs.getRefinementRatio() ** depth

    @staticmethod
    def valid_set(cells: set) -> set[str]:
        """
        Implementation of interface function.
        """
        return set(filter(lambda c: (not pd.isna(c)), cells))

    def parent_cells(self, cells: set, resolution: int) -> map:
        """
        Implementation of interface function.
        """
        child_resolution = self.dggrs.getZoneLevel(int(next(iter(cells))))
        relative_depth = child_resolution - resolution

        if self.dggs in ("isea3h", "ivea3h", "rtea3h"):
            all_parents = []
            for cell in cells:
                # Get ancestors via all parent paths
                ancestors = self._get_all_ancestors_3h(int(cell), relative_depth)
                all_parents.extend(int(a) for a in ancestors)
            return all_parents

        return map(
            lambda cell: int(self._get_ancestor(int(cell), relative_depth)),
            cells,
        )

    def single_parent_cells(self, cells, resolution: int) -> map:
        """
        Override: always return exactly one parent per cell.

        For 3H grids, parent_cells() returns all ancestors (up to 3^depth per
        cell) to support compaction. For partitioning in --transfer sample we only need
        one representative parent — the centroid-parent path, which is what
        _get_ancestor already uses for all DGGAL grids.
        """
        child_resolution = self.dggrs.getZoneLevel(int(next(iter(cells))))
        relative_depth = child_resolution - resolution
        return map(
            lambda cell: int(self._get_ancestor(int(cell), relative_depth)),
            cells,
        )

    def _get_all_ancestors_3h(self, zone: int, levels_up: int) -> set:
        """
        For 3H DGGRS, get all ancestors at specified level via all parent paths.
        A vertex child has 3 parents, so this returns up to 3^levels_up ancestors.
        """
        if levels_up == 0:
            return {zone}

        # Get immediate parents
        parents = map(int, self.dggrs.getZoneParents(zone))

        if levels_up == 1:
            return set(parents)

        # Recursively get ancestors through all parent paths
        all_ancestors = set()
        for parent in parents:
            ancestors = self._get_all_ancestors_3h(parent, levels_up - 1)
            all_ancestors.update(ancestors)

        return all_ancestors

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
        bbox = dggal.GeoExtent(
            ll=dggal.GeoPoint(min_lat, min_lon),
            ur=dggal.GeoPoint(max_lat, max_lon),
        )
        zones = self.dggrs.listZones(resolution, bbox)
        result = set()
        for zone in zones:
            centroid = self.dggrs.getZoneWGS84Centroid(zone)
            lat = float(centroid.lat)
            lon = float(centroid.lon)
            if min_lat <= lat <= max_lat and min_lon <= lon <= max_lon:
                result.add(int(zone))
        return result

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        zone = self.dggrs.getZoneFromWGS84Centroid(resolution, dggal.GeoPoint(lat, lon))
        geo_points: list[dggal.GeoPoint] = self.dggrs.getZoneRefinedWGS84Vertices(
            zone, 0
        )
        polygon = shapely.Polygon([(p.lon, p.lat) for p in geo_points])
        area_m2, _ = pyproj.Geod(ellps="WGS84").geometry_area_perimeter(polygon)
        return abs(area_m2)

    def cells_to_lonlat_arrays(self, cells: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        pts = np.array(
            [
                (gp.lon, gp.lat)
                for gp in (self.dggrs.getZoneWGS84Centroid(int(c)) for c in cells)
            ],
            dtype=float,  # ecrt.Degrees objects need an explicit cast
        )
        return pts[:, 0], pts[:, 1]  # lons, lats

    def cell_to_point(self, cell) -> shapely.geometry.Point:
        geo_point: dggal.GeoPoint = self.dggrs.getZoneWGS84Centroid(int(cell))
        return shapely.Point(geo_point.lon, geo_point.lat)

    def cell_to_polygon(
        self, cell, edgeRefinement: int = 0
    ) -> shapely.geometry.Polygon:
        geo_points: list[dggal.GeoPoint] = self.dggrs.getZoneRefinedWGS84Vertices(
            int(cell), edgeRefinement
        )
        return shapely.Polygon(tuple([(p.lon, p.lat) for p in geo_points]))

    def compaction(
        self, df: pd.DataFrame, resolution: int, parent_res: int
    ) -> pd.DataFrame:
        if self.dggs in ("isea3h", "ivea3h", "rtea3h"):
            return self._compaction_3h(df, resolution, parent_res)
        return super().compaction(df, resolution, parent_res)

    def _compaction_3h(
        self, df: pd.DataFrame, resolution: int, parent_res: int
    ) -> pd.DataFrame:
        """
        Compact cells with identical values for multi-parent DGGRS (refinement ratio 3).

        For hexagonal grids with refinement ratio 3 (ISEA3H, IVEA3H, RTEA3H), vertex
        children have multiple parents in the hierarchy.
        The same logic should apply for the *4H case.

        This method performs bottom-up compaction where:

        1. Cells are grouped by their band values
        2. For each level from finest (resolution) to coarsest (parent_res):
            - A parent cell replaces its children if ALL children are present and share
              identical values across all bands
        3. A child cell is removed only if ALL of its parents successfully compact
        4. Vertex children can contribute to multiple parent compactions simultaneously

        This approach respects the multi-parent topology while maximizing data reduction,
        ensuring that regions with homogeneous values are represented at the coarsest
        appropriate level.

        Args:
            df: DataFrame indexed by fine-resolution cell IDs with band value columns
            resolution: Finest resolution level of input cells
            parent_res: Coarsest resolution level to compact to (lower limit)

        Returns:
            DataFrame with compacted cells at mixed resolutions (between parent_res and
            resolution), maintaining the fine-resolution column as index and including
            the parent_res ancestor for partitioning.

        Note:
            For single-parent DGGRS, use the standard compaction method.
        """

        band_cols = self.band_cols(df)
        index_col = self.index_col(resolution)
        partition_col = self.partition_col(parent_res)

        @lru_cache(maxsize=100000)
        def get_level(cell_id) -> int:
            return self.dggrs.getZoneLevel(int(cell_id))

        @lru_cache(maxsize=100000)
        def get_parents(cell_id) -> tuple:
            return tuple(int(p) for p in self.dggrs.getZoneParents(int(cell_id)))

        @lru_cache(maxsize=10000)
        def get_child_count(parent_id) -> int:
            return self.dggrs.countSubZones(int(parent_id), 1)

        # Column-wise extraction: a row Series would promote uint64 zone IDs
        # to float64 alongside the float bands, rounding them.
        cell_data = df[[partition_col] + band_cols].to_dict("index")
        active_cells = set(df.index)

        # Compact level by level from fine to coarse
        for current_level in range(resolution, parent_res, -1):
            level_cells = {
                cid for cid in active_cells if get_level(cid) == current_level
            }

            if not level_cells:
                continue

            # Build parent->children and child->parents mappings
            parent_groups = {}
            child_to_parents = {}

            for child_id in level_cells:
                parents = get_parents(child_id)
                child_to_parents[child_id] = parents

                for parent_id in parents:
                    parent_groups.setdefault(parent_id, []).append(child_id)

            # Identify compactable parents (all children present with equal values)
            compactable = {}
            for parent_id, children in parent_groups.items():
                if len(children) != get_child_count(parent_id):
                    continue

                # Check if all band values are equal across children. Compared
                # through _freeze: multi-aggregation dicts may hold pd.NA, on
                # which plain == raises rather than returning a bool.
                first_data = cell_data[children[0]]
                if all(
                    all(
                        _freeze(cell_data[c][band]) == _freeze(first_data[band])
                        for c in children
                    )
                    for band in band_cols
                ):
                    # compactable[parent_id] = (children, first_data.copy())
                    compactable[parent_id] = first_data.copy()

            # Remove children where ALL parents compact
            children_to_remove = {
                child
                for child, parents in child_to_parents.items()
                if all(parent in compactable for parent in parents)
            }

            # Update active cells
            active_cells -= children_to_remove
            for child_id in children_to_remove:
                del cell_data[child_id]

            # Add compacted parents
            for parent_id, data in compactable.items():
                cell_data[parent_id] = data
                active_cells.add(parent_id)

        # Build result dataframe with both fine and parent resolution columns
        if not active_cells:
            return pd.DataFrame(
                columns=[index_col, partition_col] + band_cols
            ).set_index(index_col)

        result_data = [
            {
                index_col: cid,
                **cell_data[cid],
            }
            for cid in active_cells
        ]

        result = pd.DataFrame(result_data).set_index(index_col)
        result.index = result.index.astype(df.index.dtype)
        result[partition_col] = result[partition_col].astype(df[partition_col].dtype)
        return result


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


class ISEA3HRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA3H DGGS, an equal area hexagonal grid with a refinement ratio of 3 defined in the ISEA projection.
    """

    CODESPACE = _OGC_DGGRS + "ISEA3H"
    COMPACTION_EXPANSION = "sub-zones"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA3H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA3HRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the IVEA3H DGGS, an equal area hexagonal grid with a refinement ratio of 3 defined in the IVEA projection, using the same global indexing and sub-zone ordering as for ISEA3H.
    """

    CODESPACE = _OGC_DGGRS + "IVEA3H"
    COMPACTION_EXPANSION = "sub-zones"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA3H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class ISEA7HRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA7H DGGS, an equal area hexagonal grid with a refinement ratio of 7 defined in the ISEA projection.
    """

    CODESPACE = _OGC_DGGRS + "ISEA7H"
    COMPACTION_EXPANSION = "primary-children"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA7H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA7HRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the IVEA7H DGGS, an equal area hexagonal grid with a refinement ratio of 7 defined in the ISEA projection.
    """

    CODESPACE = _OGC_DGGRS + "IVEA7H"
    COMPACTION_EXPANSION = "primary-children"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.IVEA7H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class ISEA7HZ7RasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA7H DGGS, which has the same Discrete Global Grid Hierarchy (DGGH) and sub-zone order as ISEA7H, but using the Z7 indexing for interoperability with DGGRID and IGEO7.
    """

    COMPACTION_EXPANSION = "primary-children"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.ISEA7H_Z7()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class IVEA7HZ7RasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the ISEA7H DGGS, which has the same Discrete Global Grid Hierarchy (DGGH) and sub-zone order as ISEA7H, but using the Z7 indexing for interoperability with DGGRID and IGEO7.
    """

    COMPACTION_EXPANSION = "primary-children"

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


class RTEA3HRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the RTEA3H DGGS, an equal area hexagonal grid with a refinement ratio of 3 defined in the RTEA projection using the same global indexing and sub-zone ordering as for ISEA3H.
    """

    COMPACTION_EXPANSION = "sub-zones"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA3H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA7HRasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the RTEA7H DGGS, an equal-area hexagonal grid with a refinement ratio of 7 defined in the RTEA projection transformed using the same global indexing and sub-zone ordering as for ISEA7H.
    """

    COMPACTION_EXPANSION = "primary-children"

    def __init__(self, dggs: str):
        super().__init__(dggs)
        self._dggrs = dggal.RTEA7H()

    @property
    def dggrs(self) -> dggal.DGGRS:
        return self._dggrs


class RTEA7HZ7RasterIndexer(DGGALRasterIndexer):
    """
    A raster indexer for the RTEA7H DGGS, an equal-area hexagonal grid with a refinement ratio of 7 defined in the RTEA projection transformed using the same global indexing and sub-zone ordering as for ISEA7H.
    """

    COMPACTION_EXPANSION = "primary-children"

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
        depth = desired_resolution - self.dggrs.getZoneLevel(zone)
        return self.dggrs.countSubZones(zone, depth)

    #: Longest stretch of a parallel, in degrees of longitude, drawn as one
    #: straight segment. A parallel is a curve in every projection but
    #: longitude/latitude; a chord of this span leaves a zone's area out by
    #: about one part in 10,000.
    MAX_PARALLEL_SEGMENT_DEG: float = 360 / 256

    def cell_to_polygon(
        self, cell, edgeRefinement: int = 0
    ) -> shapely.geometry.Polygon:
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
        zone = int(cell)
        # A corner is a whole number of the level's steps from the origin.
        # DGGAL returns it a few units in the last place away, and not the
        # same few for two zones that share it; snapped, the shared corners
        # and edges of neighbours are identical, with no slivers between.
        step = 90 / 2 ** self.dggrs.getZoneLevel(zone)
        corners = [
            (round(float(p.lon) / step) * step, round(float(p.lat) / step) * step)
            for p in self.dggrs.getZoneRefinedWGS84Vertices(zone, 0)
        ]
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
        return shapely.Polygon(ring)

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        # The zone's own area, not the area of the polygon above.
        zone = self.dggrs.getZoneFromWGS84Centroid(resolution, dggal.GeoPoint(lat, lon))
        return float(self.dggrs.getZoneArea(zone))
