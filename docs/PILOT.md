# Phase 2 pilot on Windows

Use the Python 3.11 environment and local Earthdata setup in the README. Start Docker first. The PowerShell script supports the local Linux VM over SSH. It uses named volumes and transfers only the selected Parquet files. Docker Desktop also works with Linux containers.

## Acquire and validate

The week configuration selects 16 cells around Casablanca, including possible sea cells, from 1 through 7 January 2024 UTC. A complete run downloads 336 global HDF5 files, about 2.43 GB in this experiment. On this laptop the week is already present. Run fetch only to create a fresh selection. It rewrites extraction timestamps, so preserve the original Parquet files for a resumed replay.

```powershell
.\.venv\Scripts\python.exe -m src.extraction fetch --config configs/week.toml
.\.venv\Scripts\python.exe -m src.extraction.audit data/samples/926d925109f3
```

The audit checks the exact set of expected grid centres at every half hour, counts positive intervals and flags incomplete UTC days. It assumes the native 0.1° grid. Missing values retain their classification. Admission controls with Great Expectations belong to Silver in Phase 3.

## Run the Lambda pilot

Use a dedicated pilot volume set for one immutable input selection. The VM used for development has two virtual CPUs and 972 MiB RAM. The successful streaming test used 512 MiB of temporary Linux swap. On a similarly constrained VM, provision swap or additional memory before starting. Check memory with `ssh local-docker-vm free -m`. The script does not change VM memory settings.

```powershell
.\scripts\phase2.ps1 -Build
```

For subsequent runs with the same image omit `-Build`. The launcher checks all seven days, starts the events profile, feeds chronological JSON lines to the Kafka Connect FileStreamSource connector, and waits for Kafka partition 0 to reach the expected end offset. A replay speed of 86400 represents one day per second, subject to disk and network delays. This is simulated streaming of archived observations.

The launcher stops Connect, copies the input into the lake volume, runs Spark Structured Streaming with an AvailableNow trigger, then stops Kafka before the batch and verification jobs. This order limits concurrent memory use. The offline batch reads only Parquet. The stream reads Kafka and uses the extracted schema to parse JSON. Both write Delta tables partitioned by UTC date.

| Volume path | Purpose |
|---|---|
| /lake/input | Phase 1 Parquet snapshot |
| /lake/replay.jsonl | Append-only Connect input |
| /lake/connect.offsets | File source offsets |
| /lake/checkpoints/kafka | Spark streaming checkpoint |
| /lake/bronze/batch | Historical Delta snapshot |
| /lake/bronze/streaming | Streaming Delta records with Kafka metadata and raw payload |

The replay checks the existing file against the exact SHA-256 of the same input prefix before appending new rows. Use one writer at a time. Keep the broker volume, Connect offsets, lake and checkpoint together. If source history changes, use a separate deployment with a new project and lake volume. An interruption during a partial line requires inspection before resuming. Connect delivery is at least once. Final Gold reconciliation remains a separate task.

Verification compares all source columns in both directions using Spark EXCEPT ALL, so extra rows, missing rows and changed values fail the run. To rerun only that check or inspect service logs, use

```powershell
docker compose -f compose.phase2.yml run --rm spark verify
docker compose -f compose.phase2.yml logs --tail 30 broker connect
docker compose -f compose.phase2.yml --profile events stop
```

The optional `continuous` Spark command keeps the stream active in 30-second micro-batches. The finite pilot is the tested path. Kafka runs as one KRaft broker on the internal Docker network. Spark runs with one local task thread. This setup demonstrates both execution paths on one machine. Multi-worker scaling and fault tolerance require separate evaluation.

## Wider study area

`configs/morocco.toml` selects a rectangular geographic envelope for January and caps downloads at one granule by default. It includes ocean, neighbouring countries and Western Sahara. Regional analysis requires an agreed administrative boundary release and explicit decisions about territorial coverage. The first seven days can be extracted from the cached global files with the following command.

```powershell
Get-ChildItem data/raw/3B-HHR.*.2024010[1-7]-*.HDF5 | ForEach-Object {
    .\.venv\Scripts\python.exe -m src.extraction extract --file $_.FullName --config configs/morocco.toml
}
```
