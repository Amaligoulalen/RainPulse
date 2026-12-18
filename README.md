# RainPulse

**Satellite-Based Precipitation Monitoring and Prediction over Morocco Using Distributed Big Data Analytics**

Phase 1 provides a Windows-friendly Python workflow to discover NASA IMERG Final V07 granules, download original HDF5 files, and extract a geographic subset to Parquet. No Docker, Java, GPU or running service is needed. Phase 2 adds a [Docker pilot for Kafka Connect, Spark and Delta Lake](docs/PILOT.md).

## Windows with an SSH Docker VM

Continue with the [Phase 3 quality and analytics guide](docs/ANALYTICS.md) and [Phase 4 Spark MLlib experiment and results](docs/PHASE4.md) after completing the Docker pilot.

From the project root in PowerShell, run each command after the previous one succeeds.

```powershell
.\scripts\phase1.ps1 check
.\scripts\phase1.ps1 test
.\scripts\phase1.ps1 sample
.\scripts\phase1.ps1 discover
.\scripts\phase1.ps1 coverage
```

The launcher starts the configured `local-linux` VM when `docker-start.cmd` is available. The check validates the engine and Compose configuration. Test builds the image and runs 16 offline tests. Sample checks 100 Antarctic cells against a known public V07A cutout. It reads `data/fixtures/public-v07a.HDF5` if present or downloads a checksum-verified copy. Discovery queries NASA for the configured dates. Coverage checks all 48 UTC half-hour starts per configured day, ignoring sampling and download caps. It reports missing, duplicate and unexpected timestamps and the available product revisions. This checks catalogue entries only. No credentials are needed for these steps.

After creating your private `.env` as described below, use the following to acquire one granule and copy the VM data to a new local directory.

```powershell
.\scripts\phase1.ps1 fetch
.\scripts\phase1.ps1 export
```

SSH engines cannot mount Windows paths directly. The launcher uses Compose 2.24.4 or newer with `compose.vm.yml` and the persistent `rainpulse-observations` volume. Export copies that volume to `data/export-YYYYMMDD-HHMMSS/`. The VM uses the configuration baked into the image. After editing `configs/dev.toml`, repeat the test build. If the registry times out, retry the test command when the connection recovers.

## First run with Docker Desktop

Start Docker Desktop in Linux container mode. With Git and Docker Compose v2 installed, open PowerShell and run the following. The first build downloads Python and dependencies. No NASA token or local Python installation is needed for tests or discovery.

```powershell
git clone https://github.com/Amaligoulalen/RainPulse.git
cd RainPulse
docker compose run --build --rm rainpulse
docker compose run --rm rainpulse python -m src.extraction discover
```

Expect 16 tests and `OK`, then a JSON line containing a NASA HDF5 URL. The container exits after each command. Phase 1 is a command-line tool with no web page or dashboard. If Docker cannot connect to the engine, wait for Docker Desktop to finish starting and run `docker info`.

For real data, follow the Earthdata account instructions below, copy `.env.example` to `.env` and save your token there. Compose reads it automatically. Then run

```powershell
docker compose run --rm rainpulse python -m src.extraction fetch
Get-ChildItem data/samples -Recurse -Filter *.parquet
```

The data directory persists on the laptop. Configuration files are mounted read-only in the container. After pulling code changes, repeat the test command with `--build`. Avoid sharing expanded Compose configuration or container inspection output because they can include your token.

## Alternative local Python setup from PowerShell

From the repository root, create an isolated Python 3.11 environment. Calling its interpreter directly avoids script activation policy changes.

```powershell
py -3.11 -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
& $py -m unittest discover -s tests -v
& $py -m src.extraction discover
```

The tests run offline. Discovery queries NASA CMR without credentials and prints JSON lines containing public granule URLs.

### Download a first subset

1. Create an [Earthdata Login](https://urs.earthdata.nasa.gov/). Authorize GES DISC access when prompted by opening a discovered URL while signed in. Generate a user token in your Earthdata profile.
2. Run the following once, paste the token after `EARTHDATA_TOKEN=` in the editor and save. Existing environment variables take precedence. Never commit or share the token.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
& $py -m src.extraction fetch --config configs/dev.toml
```

The default is one global file starting at 00:00 UTC on 1 January 2024. The extractor retains only centres inside a small Casablanca-area rectangle. Expect 16 cells on a complete 0.1° grid. This is a smoke test, insufficient for daily totals or modelling.

To repeat extraction from a local file without NASA access, keep its original name.

```powershell
$file = Get-ChildItem data/raw/*.HDF5 | Select-Object -First 1
& $py -m src.extraction extract --file $file.FullName
& $py -c "import pathlib,pyarrow.parquet as pq; p=next(pathlib.Path('data/samples').rglob('*.parquet')); print(p, pq.ParquetFile(p).read().slice(0,3).to_pylist())"
```

### Change the experiment

Copy `configs/dev.toml` to `configs/local.toml` and pass `--config configs/local.toml`. Dates are inclusive UTC days. Set `max_granules = 0` for all matches, up to 48 files per day at native cadence. Check disk space and network costs before increasing the period. Review discovery output for gaps.

- Coordinates are west, south, east, north. Spatial stride keeps every nth centre on each axis, beginning at the first included centre.
- Temporal sampling selects interval starts at multiples of the configured minutes since the first midnight. A 60-minute step omits half the observations. It does **not** produce hourly totals.
- Batch size bounds buffered output rows. Replay speed controls the simulated stream. Only the verified product family passes configuration validation.
- Local extraction applies spatial settings to the specified file regardless of date or sampling schedule. Use a separate `--data` directory per experiment to avoid mixing runs. Reprocessing the same source and selection replaces that Parquet file.
- On HTTP 401/403 or an HTML login response, renew the token and verify GES DISC access. On a corrupt cached file, move it aside and rerun fetch. Avoid concurrent writers to the same output.

## Project guide

[Architecture](docs/ARCHITECTURE.md) · [Compatibility](docs/COMPATIBILITY.md) · [NASA sources and methodology](docs/DATA_SOURCES.md) · [Schema](docs/DATA_DICTIONARY.md) · [Progress](docs/PROGRESS.md)

RainPulse is an individual engineering project covering ingestion, quality, analytics, ML, orchestration, visualization and governance.
