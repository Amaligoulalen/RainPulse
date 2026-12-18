# Phase 3 Casablanca pilot

Run after the Phase 2 volume contains both Bronze tables. Start the Linux Docker engine and use PowerShell from the repository root. The tested Windows environment used Python 3.13 with existing scientific packages, plus a separate analysis environment. Spark runs in Docker. On the 972 MiB VM allow an additional 512 MiB swap or increase memory.

```powershell
py -3.13 -m venv .venv/analysis
.venv/analysis/Scripts/python -m pip install -r infrastructure/phase3/requirements.txt
.\scripts\phase3.ps1 -Build
.\scripts\phase3.ps1 -SelfTest
Get-Content data/phase3/quality.json
```

Each run exports an independent local Bronze snapshot. Great Expectations checks the proposed Silver batch after invalid rows are classified. Quarantine and Silver are Windows Delta tables under data/phase3. Original payloads remain in Bronze. The pilot limits each path to 20,000 rows. Use one writer and the same immutable input history. The Delta merge accepts new observation keys and checks equality with the source after a retry. It assumes a single product revision. Corrections or removed rows need separate reconciliation.

Spark reads the reconciled fact table copied into rainpulse-pilot-lake at /lake/gold. It writes Delta dimensions, period totals, regional statistics, a CUBE, a seasonal ROLLUP and a heavy-event table. The region label identifies the sampled cells. Daily means use cosine latitude weights over the complete cells. The 1 and 20 mm/day cutoffs are illustrative analysis settings. A missing half-hour invalidates the cell total. An entirely absent period has no row. The synthetic test checks a complete and an incomplete day and an incomplete month.

## Geography

The [geoBoundaries gbOpen MAR ADM1 dataset](https://www.geoboundaries.org/api/current/gbOpen/MAR/ADM1/) represents 2017, boundary ID MAR-ADM1-70788906, Open Database License 1.0. The launcher pins the snapshot URL and geography.py verifies SHA-256. The join uses WGS 84 longitude and latitude with polygon covers on cell centres. Ambiguous and unmatched centres are quarantined. The source includes Western Sahara within its regional polygons. Results follow that release's coverage.

To recreate the larger grid lookup after extracting the wider rectangle, run

```powershell
$sample = (Get-ChildItem data/samples/755d59a6271e -Recurse -Filter *.parquet | Select-Object -First 1).FullName
Push-Location data/phase3
../../.venv/analysis/Scripts/python ../../infrastructure/phase3/map_grid.py $sample
Pop-Location
```

This lookup is a spatial index for subsequent work. The pilot cube represents nine cells near Casablanca. Historical seasonal anomalies require a longer reference record.
