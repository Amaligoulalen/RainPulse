# Local data

The CLI creates raw/ for original HDF5 files and samples/ for extracted Parquet.
Each output is partitioned by UTC date under a configuration-specific directory.
Neither directory belongs in Git. Keep the source files for provenance. Tests generate
synthetic HDF5 only inside temporary directories. Never use those files for research.
