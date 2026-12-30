# Notices

`hirsel.ai/parquet` is licensed under the repository's MIT License (see
`LICENSE`).

The package implements the Apache Parquet file format, the Apache Thrift
Compact Protocol and the Snappy framing-free format from their published
specifications. It includes no code from Apache Parquet, Apache Thrift,
Snappy or any other implementation.

DuckDB, PyArrow, Thrift and Zstandard are test dependencies with their own
licenses (`tools/interop/requirements.txt`). Interop fixtures are generated
from formulas in this repository.

`suite/parquet-testing/bad_data/` and `suite/parquet-testing/data/` are copied
unmodified from [apache/parquet-testing](https://github.com/apache/parquet-testing) at
commit `dd09f35`, licensed under the Apache License 2.0
(`suite/parquet-testing/LICENSE.txt`). The files under
`suite/parquet-testing/expected/` hold PyArrow's reading of `data/`. All of it
is test data and is not part of the package.

The skip test in `laws/scan_laws.hirsel` and the benchmark in `tools/scan/`
adapt test cases and workloads from
[Apache Arrow Rust 57.1.0](https://github.com/apache/arrow-rs/tree/779e9bd2ee43d7d882782e6bf6a11ee0944af229/parquet),
licensed under the [Apache License 2.0](https://github.com/apache/arrow-rs/blob/779e9bd2ee43d7d882782e6bf6a11ee0944af229/LICENSE.txt).
The [benchmark notes](tools/scan/README.md) identify the source functions
and differences. The Hirsel code was written independently.
