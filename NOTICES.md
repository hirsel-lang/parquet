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
