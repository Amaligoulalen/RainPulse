"""Validate a bounded pilot snapshot and reconcile both Lambda paths."""
import hashlib
import json
import os
import sys
os.environ["GX_ANALYTICS_ENABLED"] = "false"
from pathlib import Path

import great_expectations as gx
import numpy as np
import pandas as pd
import pyarrow as pa

from shapely.geometry import Point
from deltalake import DeltaTable, write_deltalake

from geography import boundaries
KEY = "observation_id"
FIELDS = [KEY, "product", "version", "source_file", "observed_at", "extracted_at",
          "latitude", "longitude", "raw_rate", "unit", "quality_index", "status",
          "interval_mm", "ingestion_mode", "ingested_at", "event_date"]


def classify(df, regions):
    """Assign explicit reasons before applying the GX admission checks."""
    rate = df.raw_rate
    stamp = pd.to_datetime(df.observed_at, utc=True, errors="coerce")
    def consistent(row):
        if pd.isna(row.observed_at) or pd.isna(row.latitude) or pd.isna(row.longitude):
            return False
        key = (f"{row.product}|{row.version}|{row.observed_at.isoformat()}|"
               f"{row.latitude:.4f}|{row.longitude:.4f}")
        return hashlib.sha256(key.encode()).hexdigest() == row.observation_id

    failures = {
        "required": df[[x for x in FIELDS if x not in ("quality_index", "interval_mm")]].isna().any(axis=1),
        "coordinates": ~(df.latitude.between(-90, 90) & df.longitude.between(-180, 180)),
        "timestamp": stamp.isna() | stamp.ne(stamp.dt.floor("30min")) | stamp.dt.date.ne(df.event_date),
        "product": df["product"].ne("GPM_3IMERGHH") | ~df.version.str.fullmatch("V07[A-Z]", na=False),
        "measurement": ~np.isfinite(rate) | (rate < 0) | df.status.ne("valid") |
                       df.unit.ne("mm/hr") | df.interval_mm.ne(rate * 0.5),
        "quality": df.quality_index.notna() & ~df.quality_index.between(0, 1),
        "identity": [not consistent(row) for row in df.itertuples()],
    }
    names = {}
    for x, y in df.loc[~failures["coordinates"], ["longitude", "latitude"]].drop_duplicates().values:
        hits = [name for name, polygon in regions.items() if polygon.covers(Point(x, y))]
        names[x, y] = hits[0] if len(hits) == 1 else None
    df["region"] = pd.Series([names.get(pair) for pair in zip(df.longitude, df.latitude)], dtype="string")
    failures["unmapped_or_ambiguous"] = df.region.isna()
    conflicts = df.groupby(KEY)[["observed_at", "latitude", "longitude", "raw_rate", "version",
                                 "quality_index", "interval_mm"]].transform("nunique", dropna=False)
    failures["conflict"] = conflicts.gt(1).any(axis=1)
    df["reason"] = np.select(list(failures.values()), list(failures), default="")
    redundant = df.reason.eq("") & df.duplicated(["ingestion_mode", KEY, "reason"])
    df.loc[redundant, "reason"] = "duplicate"
    return df


def validate(clean):
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas(name="pilot")
    asset = source.add_dataframe_asset(name="silver")
    definition = asset.add_batch_definition_whole_dataframe("snapshot")
    batch = definition.get_batch(batch_parameters={"dataframe": clean})
    ex = gx.expectations
    checks = [ex.ExpectTableColumnsToMatchOrderedList(column_list=FIELDS + ["region"]),
              ex.ExpectCompoundColumnsToBeUnique(column_list=["ingestion_mode", KEY]),
              ex.ExpectColumnValuesToBeBetween(column="latitude", min_value=-90, max_value=90),
              ex.ExpectColumnValuesToBeBetween(column="longitude", min_value=-180, max_value=180),
              ex.ExpectColumnValuesToBeBetween(column="raw_rate", min_value=0),
              ex.ExpectColumnValuesToBeInSet(column="status", value_set=["valid"]),
              ex.ExpectColumnValuesToBeInSet(column="unit", value_set=["mm/hr"])]
    checks.extend(ex.ExpectColumnValuesToNotBeNull(column=c) for c in clean if c != "quality_index")
    for check in checks:
        if not batch.validate(check).success:
            raise ValueError(f"Silver blocked by {check.expectation_type}")
    return len(checks)


def arrow(frame):
    return pa.Table.from_pandas(frame, preserve_index=False)


def main():
    frames = []
    for mode in ("batch", "streaming"):
        snapshot = DeltaTable(os.path.join(sys.argv[1], mode))
        if snapshot.to_pyarrow_dataset().count_rows() > 20000:
            raise ValueError("Pilot limit exceeded")
        table = snapshot.to_pyarrow_table(columns=FIELDS)
        if table["ingestion_mode"].unique().to_pylist() != [mode]:
            raise ValueError(f"Unexpected path labels in {mode}")
        frames.append(table.to_pandas())
    df = classify(pd.concat(frames, ignore_index=True), boundaries())
    bad = df[df.reason.ne("")]
    good = df[df.reason.eq("")].drop(columns="reason")
    if good.empty:
        raise ValueError("No eligible cells")
    checks = validate(good)
    write_deltalake("quarantine", arrow(bad), mode="overwrite", schema_mode="overwrite", engine="rust")
    write_deltalake("silver", arrow(good), mode="overwrite", schema_mode="overwrite", engine="rust")
    facts = good.drop(columns=["ingested_at", "ingestion_mode", "extracted_at"]).drop_duplicates(KEY)
    if facts.version.nunique() != 1:
        raise ValueError("Select one IMERG revision for analysis")
    path = "gold/fact_precipitation"
    if not DeltaTable.is_deltatable(path):
        write_deltalake(path, arrow(facts).slice(0, 0), engine="rust")
    metrics = []
    for _ in range(2):
        result = (DeltaTable(path).merge(arrow(facts), "s.observation_id = t.observation_id AND s.observed_at = t.observed_at",
                                         source_alias="s", target_alias="t")
                  .when_not_matched_insert_all().execute())
        metrics.append(result["num_target_rows_inserted"])
    stored = DeltaTable(path).to_pandas()
    pd.testing.assert_frame_equal(stored.sort_values(KEY).reset_index(drop=True),
                                  facts.sort_values(KEY).reset_index(drop=True), check_dtype=False)
    if metrics[1]:
        raise ValueError("Non-idempotent MERGE")
    report = dict(bronze=len(df), silver=len(good), quarantine=bad.reason.value_counts().to_dict(),
                  checks=checks, gold=len(stored), inserted=metrics, regions=stored.region.unique().tolist())
    Path("quality.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report))


if __name__ == "__main__":
    main()
