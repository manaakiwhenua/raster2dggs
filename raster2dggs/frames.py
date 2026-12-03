"""
Adding columns to a frame without fragmenting it.

pandas stores a frame as blocks. A column inserted into an existing frame
(``df[name] = values``, ``reset_index``) is appended as a block of its own, and
past 100 blocks each insert raises ``PerformanceWarning: DataFrame is highly
fragmented``. A frame with one block per band is already there on a raster of
more than a hundred bands, so the pipeline joins columns on instead: a
concatenation builds its result once, whatever the number of blocks.
"""

from collections.abc import Mapping

import pandas as pd


def with_columns(
    df: pd.DataFrame, columns: Mapping, first: bool = False
) -> pd.DataFrame:
    """``df`` with ``columns`` (name to values, positionally aligned with its
    rows) after its own, or before them if ``first``."""
    added = pd.DataFrame(
        {
            # Values are positional: a Series would otherwise be aligned to
            # the frame's index by label.
            name: values.to_numpy() if isinstance(values, pd.Series) else values
            for name, values in columns.items()
        },
        index=df.index,
    )
    return pd.concat([added, df] if first else [df, added], axis=1)


def consolidated(df: pd.DataFrame) -> pd.DataFrame:
    """A copy of ``df`` with one block per dtype, for handing to code that
    inserts columns into what it is given."""
    return df.copy()


def level_to_column(df: pd.DataFrame, level: int = 0) -> pd.DataFrame:
    """``df.reset_index(level=level)``: that index level as the first column."""
    values = df.index.get_level_values(level)
    return with_columns(df.droplevel(level), {values.name: values}, first=True)
