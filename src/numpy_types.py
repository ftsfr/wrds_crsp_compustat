"""
Plain NumPy column types for tables from WRDS.

Recent versions of the `wrds` package return pandas' nullable types (Float64, Int64,
string). Missing values behave differently in them: a comparison with a missing value
gives a missing value and not False. The calculations here are written for NumPy types.
"""

import pandas as pd


def to_numpy_types(df):
    """Return `df` with float64, int64, bool and object columns in place of nullable ones."""
    out = df.copy()
    for col in out.columns[out.columns.duplicated()]:
        raise ValueError(f"Column {col} appears twice")
    for col, dtype in df.dtypes.items():
        if not isinstance(dtype, pd.api.extensions.ExtensionDtype):
            continue
        s = df[col]
        if pd.api.types.is_bool_dtype(dtype) and not s.isna().any():
            out[col] = s.astype(bool)
        elif pd.api.types.is_numeric_dtype(dtype) and not pd.api.types.is_bool_dtype(dtype):
            whole = pd.api.types.is_integer_dtype(dtype) and not s.isna().any()
            out[col] = s.astype("int64") if whole else s.astype("float64")
        elif pd.api.types.is_string_dtype(dtype) or pd.api.types.is_bool_dtype(dtype):
            out[col] = s.astype(object).where(s.notna(), None)
    return out
