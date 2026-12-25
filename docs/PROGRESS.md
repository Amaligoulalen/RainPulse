# RainPulse progress · 22 December 2026

## Phase 5 local pilot

[Setup and operating guide](PHASE5.md). All five service images were loaded in the local Docker VM. Airflow completed all seven tasks on the first attempt in manual run `pilot_6a849e7192cc441fa127aa6346b74be8`. The input was the cached NASA selection. The standalone preview and both PostgreSQL installations use 900 daily rows, 252 held-out predictions and ten score rows. Repeated publication, read-only access and transaction rollback were verified.

Continuous Spark resumed at Kafka offset 5,376 with zero lag. Prometheus scraped the quality counts and loaded three rules. Grafana returned the 13-panel dashboard and a healthy data source. Superset saved three filters and executed nine chart queries. The checks used the service APIs inside Docker. Windows browser access to the VM dashboards requires loopback forwarding. Live service results are tracked in data/phase5/service-checks.json.

## Phase 4 pilot

[Experiment and results](PHASE4.md). Two Docker runs on 900 daily observations produced identical results. All 630 feature rows passed an independent historical check. Five candidates were logged in MLflow. All missed the heavy event. Wider geographical and seasonal validation remains open.

## Phase 3 pilot

- [Reproduction steps](ANALYTICS.md). The Windows Great Expectations 1.9.3 run passed 23 checks on 6,048 eligible rows from 10,752 Bronze records. Seven unmatched coastal grid centres accounted for 4,704 quarantined records across both paths. The retained nine centres belonged to Casablanca-Settat.
- Delta MERGE inserted 3,024 observations and zero on retry. The second complete execution inserted zero on both attempts. Spark SQL produced 1,512 hourly totals, 63 daily totals and 48 cube rows. All nine January totals were null because only seven days were present. Independent weighted calculations matched all seven daily means. Synthetic completeness tests passed.
- The wider grid lookup found 6,344 uniquely matched centres across 12 regions out of 25,102. Processing the entire wider archive through Silver and Gold, historical anomalies and predictive analytics remain pending. Quality runs on Windows because Docker dependency retrieval stalled. Temporary VM swap was removed after verification.
## Phase 2 pilot

- Downloaded 336 NASA V07B granules for 1–7 January 2024 UTC (2,426,187,389 bytes). Each of the seven days had 48 complete intervals across 16 Casablanca-area cells. The resulting 5,376 observations all had valid rates.
- Verified the [Docker pilot](PILOT.md) using a single Kafka broker, Kafka Connect, PySpark and Delta Lake. Day one published 768 records. Repeating that replay appended zero rows. Extending the history added 4,608 events. Structured Streaming resumed from its checkpoint. Spark compared each Bronze table against the input in both directions, including multiplicities. Both matched all 5,376 records.
- All 16 offline tests passed on Windows and in Docker. The VM needed temporary 512 MiB swap during streaming. Removed it after the run. The persistent volumes retain the Kafka log, checkpoints and Delta tables. Continuous mode and multi-worker processing are untested.
- Reused the archive for a wider rectangle. Verified 336 timestamps and 25,102 centres per timestamp, with 8,434,272 valid rates. These are unmasked Parquet rows, including ocean and neighbouring land. Administrative mapping and nationwide statistics remain pending.

## Windows Docker VM review

- Started the configured SSH VM. Engine 29.5.2 reported 972 MiB total memory. Another service is running. No VM settings were changed.
- After network recovery the local VM built rainpulse:dev successfully. All 14 tests passed on Windows and in the container. The PowerShell sample, discover, coverage and export commands succeeded. The exported public cutout matched the expected SHA-256.
- The coverage command checked all 48 half-hour starts on 2024-01-01 UTC in NASA CMR. All 48 were listed as V07B with no gaps or duplicate starts. This establishes catalogue availability only. Cell-level coverage requires authenticated extraction.
- [GitHub Actions verification](https://github.com/Amaligoulalen/RainPulse/actions/runs/49452816462) passed both Compose configurations on Linux, including 13 tests in each configuration and the public IMERG-to-Parquet sample check. The SSH connection and Windows launcher were checked separately on the laptop.
- All 13 tests passed on Windows Python 3.11. Added download and cache checks, malformed HDF5 detection and sample integrity validation. CMR discovery succeeded. The public V07A cutout had 30 missing and 70 dry cells. Verified both local and network sample checks.
- Authenticated Docker acquisition and Windows export succeeded for IMERG V07B on 1 January 2024, 00:00–00:30 UTC. All 16 Casablanca-area centres and rates matched the HDF5 grid. All 16 unique observations were valid with zero interval depth. Added tzdata for Windows Parquet timestamp decoding. Reassess VM capacity before running Kafka, Connect and Spark.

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

## Later milestones

3–4. Extend the quality, analytics and prediction pilots to a longer history across regions.
5. Check the live dashboards visually in a browser and assess concurrent operation on a larger engine.
6. Governance, security, integration tests, resource measurements, demonstration, report, slides and contribution record.
