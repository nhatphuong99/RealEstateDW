"""analytics/qa/recompute_median.py

Recomputes median, p25 and p75 of the sale price per m2 with pandas and compares them with SQL.
Reads the 2 CSV files exported by export_for_pandas.sql.
Run manually from the project root (not part of the pipeline):
    python analytics/qa/recompute_median.py
Exit code 0 if everything matches, 1 otherwise.
"""
import argparse
import sys

import numpy as np
import pandas as pd

KEYS = ["property_type_name", "district_old"]
STATS = ["n", "p25", "median", "p75"]


def load_raw(path: str) -> pd.DataFrame:
    # Read all columns as text and keep empty strings (district_old can be '' in Gold)
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df["price_per_m2_vnd"] = pd.to_numeric(df["price_per_m2_vnd"])
    return df


def recompute(raw: pd.DataFrame, min_n: int) -> pd.DataFrame:
    sale = raw[raw["deal_type"] == "sale"]
    grouped = sale.groupby(KEYS)["price_per_m2_vnd"]
    res = grouped.agg(
        n="count",
        p25=lambda s: s.quantile(0.25),
        median="median",
        p75=lambda s: s.quantile(0.75),
    ).reset_index()
    return res[res["n"] >= min_n]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", default="analytics/qa/_out/latest_ready.csv")
    ap.add_argument("--sql", default="analytics/qa/_out/median_by_group.csv")
    ap.add_argument("--min-n", type=int, default=30)
    args = ap.parse_args()

    py = recompute(load_raw(args.raw), args.min_n)
    sql = pd.read_csv(args.sql, dtype={k: str for k in KEYS}, keep_default_na=False)

    merged = py.merge(sql, on=KEYS, how="outer", suffixes=("_py", "_sql"), indicator=True)
    only_py = merged[merged["_merge"] == "left_only"]
    only_sql = merged[merged["_merge"] == "right_only"]
    both = merged[merged["_merge"] == "both"]

    print(f"Groups with n >= {args.min_n}: pandas={len(py)}, SQL={len(sql)}, common={len(both)}")
    if len(only_py) or len(only_sql):
        print("Groups only in pandas:\n", only_py[KEYS].to_string(index=False))
        print("Groups only in SQL:\n", only_sql[KEYS].to_string(index=False))

    ok = len(only_py) == 0 and len(only_sql) == 0
    for col in STATS:
        diff = (both[f"{col}_py"] - both[f"{col}_sql"]).abs()
        match = np.isclose(both[f"{col}_py"], both[f"{col}_sql"], rtol=1e-9, atol=1e-6)
        print(f"{col:>6}: largest difference = {diff.max():.3e}, mismatched groups = {int((~match).sum())}")
        ok = ok and bool(match.all())

    print("RESULT:", "MATCH" if ok else "MISMATCH")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
