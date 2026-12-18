# Phase 4 · Casablanca daily rainfall experiment

## Reproduce on Windows

Complete the [Phase 3 pilot](ANALYTICS.md) first, keeping the exported daily Delta table, the rainpulse-pilot-spark Docker image and the Earthdata token in local .env. Use the same Docker engine. The test VM had 972 MiB RAM and 512 MiB temporary swap. Run one experiment at a time.

```powershell
.venv/analysis/Scripts/python -m pip install requests python-dotenv
py -3.13 -m venv .venv/ml
.venv/ml/Scripts/python -m pip install -r infrastructure/phase4/requirements.txt
.\scripts\phase4.ps1
```

Use -SkipTracking to omit MLflow. The script prints a new data/ml/run-* directory with a dataset manifest, runs.json, metrics.json, three Spark pipeline directories and a climatology lookup. Raw and nonnegative predictions are both retained. Spark overwrites the latest Delta snapshots at /lake/ml_features and /lake/ml_predictions in rainpulse-pilot-lake. MLflow stores parameters, periods, feature configuration, dataset hash, combined fit and scoring time, metrics, plots, predictions and model artifacts locally in data/ml/mlruns. Persistence is the one-day lag rule. To log an existing run separately, pass its directory to `.venv/ml/Scripts/python -m src.ml.track`.

## Data and cutoff

NASA Earthdata OPeNDAP supplies daily IMERG Final GPM_3IMERGDF.07 V07B for 1 January through 9 April 2024 UTC. The daily mean rate in mm/day over one day gives the daily depth in mm. The download caches 16 cells per day under data/daily. Only the nine mapped Casablanca-Settat cells from Phase 3 enter the experiment. This is a separate daily history extension. The original half-hourly pipeline covers the first week. All 63 overlapping totals agreed within 0.000001 mm. Preparation rejects discrepancies over 0.001 mm.

For each target day D, Spark uses known coordinates and calendar features (month, meteorological season and cyclic day of year). Measurements stop at D−1. Features include lags 1/2/3/7, rolling means 3/7/14/30, 30-day population standard deviation and sum, and consecutive days below 1 mm. The anomaly subtracts the cell's prior mean for D's season from yesterday's value, falling back to the prior cell mean. Dry spells are bounded by available history. An independent Python check recomputes these features for every row. It collects the pilot in memory, so it needs redesign before national scaling.

The first 30 days initialize history. Training uses January 31–March 12 (378 cell-days), validation March 13–26 (126), and testing March 27–April 9 (126). Each date belongs to one split. Earlier observed test days become available for subsequent one-day retrospective predictions. The training-only seasonal cell mean falls back to the training cell mean. Spark MLlib fits the assembler, scaler and regressor pipelines on training rows only. The Docker pilot uses Spark's JVM API on a single local thread. Tree seeds are 42.

## Results

The selection score averages overall MAE, MAE for observations ≥1 mm and MAE for observations ≥20 mm, omitting groups with no examples. These illustrative thresholds overlap to emphasize larger rainfall totals. Validation contained 47 wet cell-days and no heavy cases. Gradient-boosted trees won narrowly. The remaining columns below use only the held-out test period. Errors and bias (prediction minus observation) are in mm.

| Candidate | Validation score | RMSE | MAE | R² | Bias | Wet MAE | Heavy MAE | Wet hits / 38 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Persistence | 4.706 | 7.031 | 4.181 | −0.115 | +0.436 | 10.252 | 13.121 | 21 |
| Seasonal cell mean | 3.900 | 7.101 | 3.460 | −0.138 | −2.463 | 9.819 | 23.362 | 0 |
| Linear regression | 4.262 | 7.411 | 3.256 | −0.239 | −3.256 | 10.620 | 24.155 | 0 |
| Random forest | 4.906 | 6.915 | 3.484 | −0.079 | −2.252 | 9.507 | 22.327 | 23 |
| Gradient-boosted trees | 3.833 | 7.357 | 3.560 | −0.221 | −2.574 | 10.157 | 24.143 | 2 |

Of 126 test cell-days, 69 had zero rainfall. Linear regression achieved the lowest overall MAE while missing every wet threshold crossing. Random forest had the lowest test RMSE. All test R² values were negative. Every candidate missed all nine heavy cell-days, which came from a single date, March 30. Nearby cells share weather, so the sample provides little evidence about independent storms. Two Docker runs produced identical metrics.

**No model is ready for operational use.** Final IMERG is published with a delay of months. Yesterday's Final value would be unavailable in real time. Satellite estimates have measurement error, and local rainfall history lacks atmospheric predictors of incoming storms. The next experiment should cover multiple years and regions, use rolling time splits and reserve a new untouched test period. Real-time work would also need predictors available at the forecast cutoff.
