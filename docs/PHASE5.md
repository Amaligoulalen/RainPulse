# Phase 5 · Casablanca services

This pilot reuses [Phase 3](ANALYTICS.md) and [Phase 4](PHASE4.md). Run from the repository root using PowerShell. The host analysis environment needs requests, PyYAML, deltalake and pyarrow. The isolated MLflow environment remains separate. Use a Docker engine with several GiB of available memory for the complete workflow. The original 972 MiB VM cannot reliably fit the scheduler, Kafka and Spark together.

## Start with the archive

### Restart this laptop

After the initial setup, use the following commands from the project directory to restore services from the latest completed run. The first command starts the SSH Docker VM if needed, publishes to both databases, refreshes the HTML, starts the background metrics collector and checks Grafana and Prometheus.

```powershell
.\scripts\phase5.ps1 start
.\scripts\phase5.ps1 business
.\scripts\phase5.ps1 verify
```

The business command starts Superset, sets up missing charts and runs their queries. The dashboard ports on this laptop are forwarded by the VM launcher. The HTML preview can always be opened directly from data/phase5. The background collector writes to data/phase5/collector.err and collector.log. Use the stop action before shutting down Docker and run `.\scripts\phase5-postgres.ps1 stop` separately to close the Windows database.

On this laptop the QEMU launcher maps the two Windows loopback ports directly to the private VM adapter. No PowerShell tunnel needs to stay open. Use [Superset](http://127.0.0.1:8088/superset/dashboard/1/) and [Grafana](http://127.0.0.1:3000/d/rainpulse). Dashboard IDs may differ on a fresh installation. Run `.venv/analysis/Scripts/python infrastructure/phase5/services.py full` after a successful DAG and dashboard startup to verify the database, live monitoring, chart queries, filters and recorded scheduler result. This writes data/phase5/service-checks.json. These API checks do not inspect browser rendering.

### Recompute the archive

To repeat the whole pilot on the Windows laptop, start the Docker VM and use the cached Phase 2 images, the Phase 3 analysis environment, the Phase 4 MLflow environment and Windows PostgreSQL 18. On the small VM allow at least 512 MiB of swap for Spark. Stop the continuous consumer before using the same checkpoint.

```powershell
.\scripts\phase5.ps1 init
.\scripts\phase5.ps1 local
.\scripts\phase5.ps1 verify
```

The local action runs the stages serially, without an Airflow dependency. It audits the cached selection, replays it through Kafka, checks the Bronze paths, validates Silver and Gold, exports a fresh Delta snapshot, fits five candidates, publishes to the Windows database, regenerates the HTML and updates the exporter. Earlier cube snapshots are retained under data/phase3/previous-cube-*. The verify action compares the report and preview to the evaluated run, checks sums and account permissions through PostgreSQL and reads the exporter over HTTP.

For the standalone preview alone, run the following checks after Phase 4.

```powershell
.\scripts\phase5.ps1 init
.\scripts\phase5.ps1 preview
Start-Process .\data\phase5\RainPulse.html
.venv/analysis/Scripts/python infrastructure/phase5/test_pilot.py
node infrastructure/phase5/test_preview.cjs
```

The local HTML works offline. Date and severity filters affect the daily summary, plot and grid. The monthly summary and model table always describe their original periods. The archive covers just nine centres in Casablanca-Settat. A single region cannot support a comparison across Morocco. A dry day is under 1 mm. Heavy rainfall starts at 20 mm. The severity categories are illustrative and do not issue warnings.

The preview and SQL publisher read the latest evaluated Phase 4 run. The input hash, daily continuity, predicted labels and all 63 overlapping Gold totals must match. Gold supplies the first week. The remaining days come from the validated daily extension. Seasonal departures use only earlier days in the same meteorological season for each cell. They are short-window comparisons. A dry spell includes the current day and is bounded by archive start.

## Windows PostgreSQL option

Use `.\scripts\phase5-postgres.ps1 publish` after initialization for a local SQL copy without Docker. The script creates a separate cluster under data/phase5/native-pg, listens on 127.0.0.1 port 55439 and verifies the pulse_reader account. It defaults to E:\Program Files\PostgreSQL18\bin. Supply -Bin for another installation. Connect to the rainpulse database with pulse_reader and the local RP_READER value. Run `.\scripts\phase5-postgres.ps1 stop` when finished. The Docker dashboard uses its own internal database and needs the Docker publish command below.

## PostgreSQL and Superset

```powershell
.\scripts\phase5.ps1 publish
.\scripts\phase5.ps1 business
.\scripts\phase5.ps1 status
```

PostgreSQL stays on the Compose network. The publisher atomically replaces pulse.daily and pulse.scores after validation. A failed load rolls back. The pulse.periods view exposes both observed and complete depths by cell. April and annual complete totals stay null. Delta remains the analytical source. The database volume is dedicated to this pilot.

The local VM launcher at `E:\DockerVM\docker\docker-start.ps1` forwards 127.0.0.1 ports 8088 and 3000 to the same ports on 10.0.2.15 in QEMU user networking. The laptop's ignored data/phase5/.env sets RP_DASHBOARD_IP to that private adapter address. Preserve that entry if regenerating the environment here. Other installations default to 127.0.0.1. Avoid binding to all interfaces.

Only for an SSH VM with the default guest loopback bindings and no QEMU dashboard forwarding, run the following in a separate terminal.

```powershell
ssh -N -L 8088:127.0.0.1:8088 -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 local-docker-vm
```

The local admin username is admin. Find RP_ADMIN in data/phase5/.env. Keep it private and preserve the file across restarts. Initialization generates the keys once. PostgreSQL access from Superset uses pulse_reader with SELECT on the three objects. The bootstrap creates missing charts by name and reapplies the pilot dashboard layout. Use a dedicated Superset volume. The local single-process settings and shared admin password are for a private laptop only.

## Airflow

The Airflow 2 scheduler uses a local SQLite metadata database, SequentialExecutor and manual triggers. Start with the Phase 2 images already built and the Phase 3 and 4 environments installed. Stop the continuous consumer before the bounded DAG. The 972 MiB pilot VM used 1,664 MiB temporary swap. Temporary swap is not automatically activated after reboot. To conserve memory on this VM, pause Grafana and Superset during Spark processing and restore them afterwards.

```powershell
.\scripts\phase5.ps1 orchestration
.\scripts\phase5.ps1 run
```

The DAG publishes the Docker SQL database and refreshes the HTML. If using the separate Windows database, run `.\scripts\phase5-postgres.ps1 publish` to sync it after the DAG. The bridge checks the scheduler's final state before reporting success. The parser timeout was raised to ten minutes after the sequential executor delayed heartbeat processing during the first full run.

Keep the bridge terminal open. The scheduler orders seven tasks. It checks availability, fetches missing history or audits the immutable week, runs bounded Kafka and Bronze ingestion, runs the quality/Silver/Gold/cube script, runs feature engineering/training/prediction, publishes SQL and writes data/phase5/report.json. The two grouped tasks preserve the existing scripts' internal order and retry together. The bridge accepts fixed stage names through per-run files in the container. It never runs shell commands supplied by the DAG. No Docker socket or NASA token is mounted in Airflow.

Requests expire after one hour and retry once after 30 seconds. The bridge checks for requests for up to two hours between stages. Inspect data/phase5/pilot_*/ for stage logs and data/phase5/state.json for durations and failures. Stage time includes host transfers and startup. If the existing selection is incomplete, inspect it before resuming. Do not rewrite a partially replayed selection in place.

## Streaming and monitoring

With PostgreSQL and Prometheus downloaded, the following commands work independently of Grafana. Keep watch running in another terminal while checking freshness. The sample timestamp uses the Docker VM clock. This avoids spurious alerts when the two operating systems disagree about time.

```powershell
.\scripts\phase5.ps1 publish
.\scripts\phase5.ps1 prometheus
.\scripts\phase5.ps1 watch
```

Run `.venv/analysis/Scripts/python infrastructure/phase5/services.py` for a live SQL and Prometheus check. If Grafana is installed, start monitoring before checking. The optional `services.py wait` command also polls the local image list for up to eight hours. It starts Grafana and checks the provisioned dashboard, starts Superset for dashboard setup and starts Airflow for DAG discovery. It stops Superset and Airflow after their individual checks to conserve memory. Follow results in data/phase5/service-checks.json. Discovery alone does not verify a scheduled DAG run.

Continuous mode uses the existing Spark checkpoint. Run it separately with sufficient memory after [the pilot](PILOT.md) has initialized its input and topic. Rebuild the Spark image for the heartbeat code.

```powershell
docker compose -f compose.phase2.yml build spark
docker compose -f compose.phase2.yml --profile events --profile live up -d broker connect continuous
docker compose -f compose.phase2.yml --profile events --profile live ps
docker compose -f compose.phase2.yml --profile events --profile live stop continuous connect broker
```

The heartbeat indicates that the driver is waiting on an active query. It does not imply new input. The input rate is the Spark consumer's reported rows per second. Lag is the maximum reported offset gap. Missing stream progress yields missing metrics. A stopped stream is never reported as zero lag.

```powershell
.\scripts\phase5.ps1 monitoring
.\scripts\phase5.ps1 watch
```

The foreground collector samples Docker and report files every 30 seconds. Ctrl+C stops collection. Use the sample action for one update. [Prometheus](http://localhost:9090) scrapes every 15 seconds. [Grafana](http://localhost:3000/d/rainpulse) displays record counts, quarantine, stage times, streaming metrics, resource use and freshness. Archive age measures the time since the final observation date. Collector age measures monitoring health. Quality failure means the grouped quality and cube task failed. Quarantine alone does not trigger a failure. Technical rules cover collector staleness and failed jobs. Rainfall severity belongs to the business dashboard.

Stop the Phase 5 services without deleting their volumes using `.\scripts\phase5.ps1 stop`. The continuous consumer belongs to Phase 2 and requires the separate stop command above.
