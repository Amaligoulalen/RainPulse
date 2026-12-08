# Phase 1 precipitation schema

One row describes one grid centre for one UTC half-hour in one source revision. The executable Arrow schema is `SCHEMA` in [extract.py](../src/extraction/extract.py). This is a staging dataset. Bronze will add ingestion timestamp and mode when each path receives the record.

| Field | Arrow type | Meaning |
|---|---|---|
| observation_id | string | SHA-256 of product, revision, ISO UTC start, latitude and longitude joined with pipes. Coordinates use four decimal places. |
| product | string | NASA short name GPM_3IMERGHH |
| version | string | File revision such as V07B, distinct from collection version 07 |
| source_file | string | Original HDF5 basename |
| observed_at | timestamp[us, UTC] | Start of 30-minute interval |
| extracted_at | timestamp[us, UTC] | Processing clock, excluded from identity |
| latitude | float64 | Centre in degrees north |
| longitude | float64 | Centre in degrees east, negative west |
| raw_rate | float64 | Source value including fill, nonfinite and invalid values |
| unit | string | Original mm/hr |
| quality_index | float64, nullable | Dimensionless source index, null when absent or outside [0,1] |
| status | string | missing for fill or nonfinite, invalid for other negative rates, valid otherwise |
| interval_mm | float64, nullable | Depth in mm for that interval. Null for missing or invalid rates |

A rate of 4 mm/hr sustained for half an hour contributes 2 mm. Zero is a valid dry interval. IMERG's nominal -9999.9 fill may differ slightly in float32, so the extractor checks the file attribute and nominal value with tolerance.

Future daily totals require 48 distinct valid half-hours per cell per UTC day. Report coverage and flag incomplete days. Do not fill absent periods with zero or combine multiple revisions. Quality index alone does not establish ground truth.
