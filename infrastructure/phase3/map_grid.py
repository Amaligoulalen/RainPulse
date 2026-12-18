"""Create an auditable point-in-polygon lookup for one extracted IMERG grid."""
import argparse
from pathlib import Path

import pyarrow.parquet as pq
import shapely
import numpy as np
from geography import boundaries


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("sample", type=Path)
    args = parser.parse_args()
    cells = pq.ParquetFile(args.sample).read(columns=["longitude", "latitude"]).to_pandas()
    points = shapely.points(cells.longitude, cells.latitude)
    counts = np.zeros(len(cells), dtype=int)
    labels = np.full(len(cells), None, dtype=object)
    for name, polygon in boundaries().items():
        inside = shapely.covers(polygon, points)
        counts += inside
        labels[inside] = name
    labels[counts != 1] = None
    cells["region"] = labels
    cells["matches"] = counts
    cells.to_parquet("grid_lookup.parquet", index=False)
    print(cells.region.value_counts(dropna=False).to_string())


if __name__ == "__main__":
    main()
