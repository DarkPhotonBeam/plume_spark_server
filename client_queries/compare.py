#!/usr/bin/env python3
"""Usage: compare.py <expected.pkl> <actual.pkl> [--ordered]. Exit 0 if the results are equal."""
import sys
import pandas as pd


def normalize(df: pd.DataFrame, ordered: bool) -> pd.DataFrame:
    if not ordered:   # row order is undefined without orderBy (and for ties)
        # sort by column position: a join can output the same name twice (e.g. customer_id from both sides)
        names = df.columns
        df = df.set_axis(range(len(names)), axis=1)
        df = df.sort_values(list(df.columns), na_position="last", kind="mergesort")
        df = df.set_axis(names, axis=1)
    return df.reset_index(drop=True)


expected, actual = pd.read_pickle(sys.argv[1]), pd.read_pickle(sys.argv[2])
ordered = "--ordered" in sys.argv[3:]
try:
    pd.testing.assert_frame_equal(normalize(expected, ordered), normalize(actual, ordered),
                                  check_exact=False, rtol=1e-9)   # dtypes and column names are checked too
except AssertionError as e:
    print(e)
    sys.exit(1)
