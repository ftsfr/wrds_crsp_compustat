import numpy as np
import pandas as pd

from numpy_types import to_numpy_types


def test_nullable_types_become_numpy_types():
    df = pd.DataFrame(
        {
            "whole": pd.array([1, 2, 3], dtype="Int64"),
            "gaps": pd.array([1, None, 3], dtype="Int64"),
            # 0/0 in a nullable column is NaN, which isna() does not count as missing
            "ratio": pd.array([0.0, 1.0, None], dtype="Float64") / pd.array([0.0, 2.0, 1.0], dtype="Float64"),
            "text": pd.array(["a", None, "c"], dtype="string"),
            "date": pd.to_datetime(["2020-01-31", None, "2020-03-31"]),
        }
    )
    out = to_numpy_types(df)
    assert out.dtypes.astype(str).tolist() == ["int64", "float64", "float64", "object", "datetime64[ns]"]
    assert out["ratio"].isna().tolist() == [True, False, True]
    assert out["text"].tolist() == ["a", None, "c"]
    assert not (out["gaps"] > 0)[1]
    assert np.isnan(out["gaps"][1])
