from collections.abc import Callable
from importlib.metadata import PackageNotFoundError, version
from numbers import Number
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import shapely
import xarray as xr


class IRasterIndexer:
    """
    Provides a base class and interface for all indexers integrating a
        specific DGGS. It should never be instantiated directly because
        all methods raise a NotImplementedError by design. The methods
        should be implemented by the child classes deriving from this
        interface instead.
    """

    #: Arrow type of the working cell-ID representation. Backends with a native
    #: integer form (H3, S2, A5, DGGAL) override with pa.uint64() and carry
    #: integers through the whole pipeline; conversion to the text form happens
    #: once, at the output boundary, unless the user asks for --cell-id uint64.
    CELL_ARROW_TYPE: pa.DataType = pa.string()

    #: The grid indexed to when --grid is not given, for a backend that offers
    #: several grids; None for a backend with one grid, which takes no --grid.
    GRID_DEFAULT: str | None = None

    #: Distribution names of the libraries this backend indexes with, for the
    #: output's dataset metadata.
    LIBRARIES: tuple[str, ...] = ()

    #: What a compacted cell stands for, for the output's dataset metadata:
    #: "children" where it is every child at each finer level, and how many
    #: levels one compaction step merges.
    COMPACTION_EXPANSION: str = "children"
    COMPACTION_STEP: int = 1

    def __init__(self, dggs: str):
        """
        Value used across all child classes
        """
        self.dggs = dggs

    @property
    def has_uint64(self) -> bool:
        """Whether --cell-id uint64 is available. True for every backend whose
        working form is an integer; a string backend with an integer identifier
        of its own overrides this and cells_to_uint64."""
        return self.CELL_ARROW_TYPE == pa.uint64()

    @property
    def max_resolution(self) -> int | None:
        """The finest resolution of the grid in use, where that depends on
        --grid; None where the command's own range is the whole answer."""
        return None

    @property
    def default_parent_offset(self) -> int | None:
        """Levels between a cell and its partitioning parent, where that depends
        on --grid; None where the command's own default applies."""
        return None

    def grid_metadata(self) -> dict[str, Any]:
        """
        What identifies this indexer's grid, for the output's dataset
        metadata: its DGGRS codespace URI where one is registered, and the
        grid's name where the backend has several.
        """
        return {"codespace": None, "grid": None}

    def library_versions(self) -> dict[str, str | None]:
        versions: dict[str, str | None] = {}
        for name in self.LIBRARIES:
            try:
                versions[name] = version(name)
            except PackageNotFoundError:
                versions[name] = None
        return versions

    def cells_to_uint64(self, cells) -> np.ndarray:
        """
        Convert working-form cell IDs to the DGGS's uint64 output form. Identity
        for backends whose working form is that integer.
        """
        if self.CELL_ARROW_TYPE != pa.uint64():
            raise NotImplementedError(f"{self.dggs} has no integer cell form")
        return np.asarray(self.cell_array(cells), dtype=np.uint64)

    def cell_renderer(self, cell_id: str):
        """
        The conversion from working-form cell IDs to the --cell-id output form,
        or None where the working form is already that form.
        """
        working_is_int = self.CELL_ARROW_TYPE == pa.uint64()
        if cell_id == "uint64":
            return None if working_is_int else self.cells_to_uint64
        return self.cells_to_string if working_is_int else None

    @property
    def cell_pd_dtype(self) -> str:
        """Pandas dtype of the working cell-ID representation."""
        return "uint64" if self.CELL_ARROW_TYPE == pa.uint64() else "string"

    def cells_to_string(self, cells) -> list:
        """
        Convert working-form cell IDs to the DGGS's string form (hex for H3/A5,
        tokens for S2, structured IDs for DGGAL). Identity for backends whose
        working form is already a string.
        """
        return list(cells)

    def cell_array(self, values):
        """Working-form cell values as a column-ready array.

        Integer backends get an explicit uint64 array: pandas would otherwise
        infer int64 from a list of Python ints, which overflows for S2 cells on
        faces 4 and 5.
        """
        values = list(values)
        if self.CELL_ARROW_TYPE == pa.uint64():
            return np.fromiter(
                (int(v) for v in values), dtype=np.uint64, count=len(values)
            )
        return values

    def index_col(self, resolution: int) -> str:
        """
        Returns the primary DGGS index column name, with zero padding so that column
        names across a DGGS' full resolution space have the same length.
        """
        raise NotImplementedError()

    def partition_col(self, parent_resolution: int) -> str:
        """
        Returns the partition DGGS index column name, with zero padding so that column
        names across a DGGS' full resolution space have the same length.
        """
        raise NotImplementedError()

    def band_cols(self, df: pd.DataFrame) -> list[str]:
        """
        Returns the column names representing raster bands from an input image.
        """
        raise NotImplementedError()

    @staticmethod
    def valid_set(cells: set) -> set:
        """
        Given a set of DGGS cells of the same DGGS return the subset that are valid cell addresses.
        """
        raise NotImplementedError()

    @staticmethod
    def parent_cells(cells: set, resolution: int) -> map:
        """
        Given a set of DGGS cells, return an iterable of parent cells at given resolution
        """
        raise NotImplementedError

    def expected_count(self, parent: str, resolution: int) -> int:
        """
        Given a DGGS (parent) cell ID, and a target (child) resolution,
        return the expected number of child cells that completel represent this
        parent cell at the target resolution.
        """
        raise NotImplementedError

    def index_func(
        self,
        sdf: xr.DataArray,
        resolution: int,
        parent_res: int,
        nodata: Number = np.nan,
        band_labels: tuple[str] = None,
        nodata_policy: str = "omit",
        emit_nodata_value: Number | None = None,
        transformer=None,
        selected_indices: tuple[int] = None,
        valid_mask: np.ndarray | None = None,
    ) -> pa.Table:
        """
        Function for primary indexation.

        selected_indices must be given whenever band_labels is (and must be
        the same length): it's the raster band index each label corresponds
        to, used to rename output columns by band index rather than by
        position, since a window can have fewer bands present than were
        globally selected (e.g. a band that's entirely nodata within this
        window).
        """
        raise NotImplementedError()

    def cells_to_lonlat_arrays(self, cells: pd.Series) -> tuple[np.ndarray, np.ndarray]:
        """
        Return (lons, lats) as numpy arrays for a Series of cell IDs, without
        constructing shapely Point objects as intermediaries.
        """
        raise NotImplementedError

    def parent_groupby_nn(
        self,
        df: pd.DataFrame,
        resolution: int,
        parent_res: int,
        decimals: int | None = None,
    ) -> pd.DataFrame:
        """
        For --transfer sample: deduplicate cells that appear in more than one
        window partition. Applies decimals rounding/casting when provided.
        """
        raise NotImplementedError

    SUPPORTS_CELL_ENUMERATION: bool = False

    def cells_in_bbox(
        self,
        min_lon: float,
        min_lat: float,
        max_lon: float,
        max_lat: float,
        resolution: int,
    ) -> set:
        """
        Return cell IDs whose centres fall within the WGS84 bounding box.
        Only implemented by DGGS systems where SUPPORTS_CELL_ENUMERATION is True.
        """
        raise NotImplementedError

    def parent_groupby(
        self,
        df,
        resolution: int,
        parent_res: int,
        aggfunc: str | Callable,
        decimals: int,
    ) -> pd.DataFrame:
        """
        Function for aggregating the DGGS resolution values per parent
            partition. Each partition will be run through with a pandas
            groupby function. This step is to ensure there are no duplicate
            cell values, which will happen when indexing a high resolution
            raster at a coarser DGGS resolution.
        """
        raise NotImplementedError

    @staticmethod
    def cell_to_children_size(cell, desired_resolution: int) -> int:
        """
        Needs to be implemented by child class
        """
        raise NotImplementedError()

    def cell_area_m2(self, resolution: int, lat: float, lon: float) -> float:
        """
        Returns the area in square metres of a DGGS cell at the given resolution and
        representative location. For equal-area DGGS, lat/lon are unused. For
        non-equal-area DGGS (Geohash, Maidenhead, S2), lat/lon sample a representative cell.
        """
        raise NotImplementedError()

    @staticmethod
    def cell_to_point(cell: str) -> shapely.geometry.Point:
        """
        Needs to be implemented by child class
        """
        raise NotImplementedError()

    @staticmethod
    def cell_to_polygon(cell: str) -> shapely.geometry.Polygon:
        """
        Needs to be implemented by child class
        """
        raise NotImplementedError()

    def compaction(
        self, df: pd.DataFrame, resolution: int, parent_res: int
    ) -> pd.DataFrame:
        """
        Returns a compacted version of the input dataframe.
        Compaction only occurs if all values (i.e. bands) of the input
            share common values across all sibling cells.
        Compaction will not be performed beyond parent_res.
        It assumes that the input has unique DGGS cell values
            as the index.
        """
        raise NotImplementedError()
