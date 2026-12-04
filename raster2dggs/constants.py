import os
import tempfile
from enum import StrEnum

MIN_H3, MAX_H3 = (0, 15)
# N_side 2's maximum; N_side 3 stops at 15, enforced per grid by the indexer
MIN_RHP, MAX_RHP = (0, 24)
# rhp indexes to a registered DGGRS by URI (default: OGC rHEALPix), or to a
# WGS84 grid from a parameter spec matching RHP_GRID_SPEC: north square, south
# square, N_side (2 or 3, the two with index strings), optional central
# meridian, e.g. 003, 113, 123@50. The OGC grid is 003@50.
RHP_DEFAULT_GRID = "https://www.opengis.net/def/dggrs/OGC/1.0/rHEALPix"
RHP_GRID_SPEC = r"^(?P<north>[0-3])(?P<south>[0-3])(?P<n_side>[23])(?:@(?P<lon_0>-?[0-9]+(?:\.[0-9]+)?))?$"
MIN_GEOHASH, MAX_GEOHASH = (1, 12)
MIN_MAIDENHEAD, MAX_MAIDENHEAD = (1, 6)
MIN_S2, MAX_S2 = (0, 30)
MIN_A5, MAX_A5 = (0, 30)
MIN_ISEA4R, MAX_ISEA4R = (
    0,
    25,
)  # dggrs.getMaxDGGRSZoneLevel
MIN_ISEA9R, MAX_ISEA9R = (
    0,
    16,
)
MIN_ISEA3H, MAX_ISEA3H = (
    0,
    33,
)
MIN_ISEA7H, MAX_ISEA7H = (
    0,
    19,
)
MIN_ISEA7H_Z7, MAX_ISEA7H_Z7 = (
    0,
    19,
)
MIN_IVEA4R, MAX_IVEA4R = (
    0,
    25,
)
MIN_IVEA9R, MAX_IVEA9R = (
    0,
    16,
)
MIN_IVEA3H, MAX_IVEA3H = (
    0,
    33,
)
MIN_IVEA7H, MAX_IVEA7H = (
    0,
    19,
)
MIN_IVEA7H_Z7, MAX_IVEA7H_Z7 = (
    0,
    19,
)
MIN_RTEA4R, MAX_RTEA4R = (
    0,
    25,
)
MIN_RTEA9R, MAX_RTEA9R = (
    0,
    16,
)
MIN_RTEA3H, MAX_RTEA3H = (
    0,
    33,
)
MIN_RTEA7H, MAX_RTEA7H = (
    0,
    19,
)
MIN_RTEA7H_Z7, MAX_RTEA7H_Z7 = (
    0,
    19,
)
MIN_HEALPIX, MAX_HEALPIX = (
    0,
    26,
)
MIN_GNOSIS, MAX_GNOSIS = (
    0,
    28,
)

DEFAULT_NAME: str = "value"


def available_cpus() -> int:
    """The CPUs this process may run on, which is what a job scheduler or
    ``taskset`` grants and can be far fewer than the machine has."""
    try:
        return len(os.sched_getaffinity(0))
    except AttributeError:  # not Linux
        return os.cpu_count() or 1


def default_jobs() -> int:
    """Every CPU of a grant smaller than the machine, which is this process's
    to use in full; otherwise all but one, leaving the machine a core."""
    granted = available_cpus()
    if granted < (os.cpu_count() or 1):
        return granted
    return max(1, granted - 1)


DEFAULTS = {
    "compression": "snappy",
    "jobs": default_jobs(),
    "aggfunc": "mean",
    "decimals": 1,
    "geo": "none",
    "tempdir": tempfile.tempdir,
    "nodata_policy": "omit",
    "use_mask": True,
}


def zero_padding(dggs: str) -> int:
    max_res_lookup = {
        "h3": MAX_H3,
        "rhp": MAX_RHP,
        "geohash": MAX_GEOHASH,
        "maidenhead": MAX_MAIDENHEAD,
        "s2": MAX_S2,
        "a5": MAX_A5,
        "isea4r": MAX_ISEA4R,
        "isea9r": MAX_ISEA9R,
        "isea3h": MAX_ISEA3H,
        "isea7h": MAX_ISEA7H,
        "isea7h_z7": MAX_ISEA7H_Z7,
        "ivea4r": MAX_IVEA4R,
        "ivea9r": MAX_IVEA9R,
        "ivea3h": MAX_IVEA3H,
        "ivea7h": MAX_IVEA7H,
        "ivea7h_z7": MAX_IVEA7H_Z7,
        "rtea4r": MAX_RTEA4R,
        "rtea9r": MAX_RTEA9R,
        "rtea3h": MAX_RTEA3H,
        "rtea7h": MAX_RTEA7H,
        "rtea7h_z7": MAX_RTEA7H_Z7,
        "healpix": MAX_HEALPIX,
        "gnosis": MAX_GNOSIS,
    }
    max_res = max_res_lookup.get(dggs)
    if max_res is None:
        raise ValueError(f"Unknown DGGS type: {dggs}")
    return len(str(max_res))


class ResolutionMode(StrEnum):
    SMALLER_THAN_PIXEL = "smaller-than-pixel"
    LARGER_THAN_PIXEL = "larger-than-pixel"
    MIN_DIFF = "min-diff"


class Interp(StrEnum):
    NN = "nn"
    BILINEAR = "bilinear"
    BICUBIC = "bicubic"
    LANCZOS = "lanczos"


class OverlayMode(StrEnum):
    WEIGHTED = "weighted"
    MODE = "mode"
    MASS_PRESERVE = "mass-preserve"
    DENSITY_PRESERVE = "density-preserve"
    FRACTIONS = "fractions"
    LIST = "list"
    HISTOGRAM = "histogram"


class Transfer(StrEnum):
    ASSIGN_CENTERS = "assign_centers"
    SAMPLE = "sample"
    OVERLAY_WEIGHTED = "overlay_weighted"
    OVERLAY_MODE = "overlay_mode"
    MASS_PRESERVE = "mass_preserve"
    OVERLAY_COLLECT = "overlay_collect"


class Op(StrEnum):
    MEAN = "mean"
    MAJORITY = "majority"
    SUM = "sum"
    WSUM = "wsum"
    FRAC = "frac"
    VALUES = "values"


class OutputSchema(StrEnum):
    VALUE = "value"
    FRACTIONS = "fractions"
    HISTOGRAM = "histogram"
    LIST = "list"


class CellId(StrEnum):
    STRING = "string"
    UINT64 = "uint64"


class HistWeight(StrEnum):
    COUNT = "count"
    AREA = "area"


class HistNormalize(StrEnum):
    NONE = "none"
    CELL_AREA = "cell-area"
    VALID_OVERLAP = "valid-overlap"


# The four distinct internal transfer implementations for overlay.
# Multiple OverlayMode values can map to the same Transfer (e.g. 'weighted',
# 'density-preserve', and 'fractions' all use OVERLAY_WEIGHTED; 'list' and
# 'histogram' both use OVERLAY_COLLECT). A positive set so that adding a new
# transfer type requires an explicit decision here rather than updating every
# negative check against Transfer.SAMPLE / Transfer.ASSIGN_CENTERS.
OVERLAY_TRANSFER_KEYS: frozenset = frozenset(
    {
        Transfer.OVERLAY_WEIGHTED,
        Transfer.OVERLAY_MODE,
        Transfer.MASS_PRESERVE,
        Transfer.OVERLAY_COLLECT,
    }
)


# Surface area of the WGS84 oblate spheroid in m²
# Formula: 2π a²(1 + (b²/a²e) atanh(e)), a=6378137.0 m, b≈6356752.314140 m, e=eccentricity
WGS84_SURFACE_AREA_M2: float = 5.10065621724088e14

# Authalic mean radius of the Earth in m (GRS 80 / WGS84)
# Used when a single representative radius is needed (e.g. steradian → m² conversion)
EARTH_MEAN_RADIUS_M: float = 6_371_000.0

# Total surface of the sphere in square degrees (360° × 180°)
# Used to approximate DGGS cell size in degrees for bbox pruning
EARTH_DEGREE_SQUARE: float = 360.0 * 180.0

# Approximate metres per degree of latitude (and longitude at the equator).
# Derived from EARTH_MEAN_RADIUS_M: π × R / 180 ≈ 111 195 m/°
WGS84_APPROX_DISTANCE_DEG_M: float = 111_195.0

AGGFUNC_OPTIONS = [
    "count",
    "mean",
    "sum",
    "prod",
    "std",
    "var",
    "min",
    "max",
    "median",
    "mode",
    "majority",
    "nunique",
    "range",
]

GEOM_TYPES = ["point", "polygon", "none"]

NODATA_POLICY_OPTIONS = ["omit", "emit"]
