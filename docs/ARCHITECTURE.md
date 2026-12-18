# Architecture and delivery boundaries

The implemented pilot covers extraction, replay, Kafka Connect, Kafka, PySpark batch, Structured Streaming and both Bronze Delta tables. The [Phase 3 pilot](ANALYTICS.md) also covers Great Expectations, geographic assignment, quarantine, Silver, Gold reconciliation and Spark SQL aggregates. ML, orchestration and dashboards are planned. See [pilot execution](PILOT.md) for memory limits and verification.

```mermaid
flowchart TD
  subgraph P1[Phase 1]
    C[NASA CMR] --> D[GES DISC download]
    D --> H[Local raw HDF5]
    H --> E[Bounded spatial extraction]
    E --> P[Date-partitioned Parquet]
  end
  P --> B[PySpark historical batch]
  P --> R[Chronological replay]
  R --> K[Kafka Connect source]
  K --> T[Kafka]
  T --> S[Spark Structured Streaming]
  B --> BB[Delta Bronze batch]
  S --> BS[Delta Bronze stream]
  BB --> Q[Shared checks and Great Expectations]
  BS --> Q
  Q --> X[Quarantine]
  Q --> L[Delta Silver with path provenance]
  L --> G[Gold observation MERGE]
  G --> A[Spark SQL cube and aggregates]
  G --> F[Past-only features]
  F --> M[MLlib and MLflow]
  M --> Y[Gold predictions]
  A --> DB[PostgreSQL]
  Y --> DB
  DB --> U[Superset]
  O[Airflow finite tasks] -.-> B
  O -.-> A
  O -.-> M
  S -.-> V[Prometheus]
  T -.-> V
  V --> W[Grafana]
```

Historical backfills need repeatable bulk processing. Simulated streaming demonstrates incremental updates from the same observations. Two paths increase operational cost and risk inconsistent transformations. Share the validation logic, retain mode and ingestion time in Bronze, and compare results on identical inputs.

Before Gold aggregation, deduplicate by observation ID and check event time. Merge each observation once into Delta. Quarantine conflicting values for the same ID. Recompute affected windows after late arrivals. Select a single processing revision for a given analysis. A future acceptance test must replay the batch twice and compare counts and totals.

On an 8 GB host, stage Compose profiles for ingestion, analytics, serving and monitoring. Run a single local Spark worker configuration initially and measure actual memory before setting limits. Keep streaming supervised independently of finite Airflow tasks. Restrict ports to loopback, keep account data and tokens out of the scientific catalogue and redact operational logs. Security and GDPR review remain pending.
