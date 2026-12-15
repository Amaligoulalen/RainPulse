# Technology compatibility

| Component | Version or target | Evidence and boundary |
|---|---|---|
| Windows 10 Pro x64 | Python 3.11.9 | Local target for Phase 1. Python 3.13 is also installed. |
| NumPy / h5py | 1.26.4 / 3.13.0 | CPython 3.11 Windows wheels, HDF5 array reads |
| PyArrow | 19.0.1 | CPython 3.11 Windows wheel, Parquet with UTC microseconds |
| Requests / python-dotenv | 2.32.5 / 1.1.1 | HTTPS and local environment configuration |
| Spark / PySpark / MLlib | 3.5.6, Java 17, Scala 2.12 | Candidate only. Match Spark Kafka connector to Spark and Scala. |
| Delta Lake | 3.3.x | Compatible with Spark 3.5.x per the [release matrix](https://docs.delta.io/releases/). Verify exact patch and JVM together in Phase 2. |
| Docker Compose | v2.24.4+ for SSH override | Windows Compose 5.8.1 validated the configuration with Engine 29.5.2. Phase 1 limits the Python 3.11.14 container to 768 MiB and one CPU. |
| Kafka and Connect, Great Expectations, Airflow, MLflow, PostgreSQL, Superset, Prometheus, Grafana | Future stages | No installed or tested stack. Pin images and connector versions when integrated. |

See [Spark documentation](https://spark.apache.org/docs/3.5.6/) and [PyPI](https://pypi.org/) for runtime constraints. Requirements pin direct dependencies only. See the progress report for actual executions.
