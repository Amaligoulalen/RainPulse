# Phase 1 progress · 15 December 2026

## Windows Docker VM review

- Started the configured SSH VM. Engine 29.5.2 reported 972 MiB total memory. Another service is running. No VM settings were changed.
- After network recovery the local VM built rainpulse:dev successfully. All 14 tests passed on Windows and in the container. The PowerShell sample, discover, coverage and export commands succeeded. The exported public cutout matched the expected SHA-256.
- The coverage command checked all 48 half-hour starts on 2024-01-01 UTC in NASA CMR. All 48 were listed as V07B with no gaps or duplicate starts. This establishes catalogue availability only. Cell-level coverage requires authenticated extraction.
- [GitHub Actions verification](https://github.com/Amaligoulalen/RainPulse/actions/runs/49452816462) passed both Compose configurations on Linux, including 13 tests in each configuration and the public IMERG-to-Parquet sample check. The SSH connection and Windows launcher were checked separately on the laptop.
- All 13 tests passed on Windows Python 3.11. Added download and cache checks, malformed HDF5 detection and sample integrity validation. CMR discovery succeeded. The public V07A cutout had 30 missing and 70 dry cells. Verified both local and network sample checks.
- Earthdata credentials remain unavailable. No Moroccan observations were downloaded. Check an authenticated V07B granule before starting Phase 2. Reassess VM capacity before running Kafka, Connect and Spark.

## 8 December baseline

## Implemented

- Initialized an empty Git workspace on Windows 10 Pro with about 7.6 GiB usable RAM. Python 3.11 and 3.13 were available. Docker and Java were absent from PATH.
- Added TOML validation, NASA CMR discovery, bearer-token acquisition, a local HDF5 cache, bounded spatial extraction, measurement checks, stable IDs and Parquet output.
- Documented the Lambda design, proposed stack, source selection and staging schema. No Compose services or Phase 2 components were started.

## Verification

| Check | Outcome |
|---|---|
| Offline unittest suite | 10 passed on Python 3.13 with h5py 3.13.0, NumPy 2.4.0, PyArrow 23.0.1, Requests 2.32.5 and python-dotenv 1.0.0. Synthetic fixtures only. |
| Public CMR discovery | Passed on Python 3.11 and 3.13. First match 2024-01-01 00:00 UTC, V07B. |
| Public V07A HDF5 cutout | Read 10 × 10 Antarctic cells and wrote 100 Parquet rows in a temporary environment. Format test only. |
| Credential guard | Fetch stopped with a missing-token message. No authenticated download or Moroccan observation dataset yet. |
| Git exclusions | Checked .env and raw HDF5 paths. |

The pinned Python 3.11 environment also passed all 10 tests. Added a single-container Docker Compose runner and GitHub Actions workflow for Phase 1. Docker is unavailable on the original Windows host. Check the Actions run for the current commit before relying on the container build.

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
.\.venv\Scripts\python.exe -m src.extraction discover
```

For a clean setup use the [README](../README.md). The local verification environment is ignored by Git.

## Review gate

1. Local Docker checks completed on the development checkout.
2. Configure a private Earthdata token, run fetch and inspect the actual V07B metadata and Casablanca subset. Compare the selected centres, fill handling and half-hour depths with the original HDF5. Validate completeness before extending the study period.
3. Review the schema, provenance and sampling decisions with the team. Confirm available Docker resources later. Phase 2 awaits review.

## Later milestones

2. Kafka Connect replay, Kafka, PySpark batch and streaming, Delta Bronze.
3. Great Expectations, mapped Silver data, quarantine, Gold reconciliation and analytical cube.
4. Leakage-safe MLlib experiments, chronological baselines and MLflow.
5. Airflow, PostgreSQL, Superset, Prometheus and Grafana.
6. Governance, security, integration tests, resource measurements, demonstration, report, slides and contribution record.
