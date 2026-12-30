# Inspect a Parquet dataset before writing a query

Use `inspect` to choose column names, check types across files and estimate
the stored bytes of a projection. The tool calls `parquet.open_io` once per
file. It reads the header, trailer and footer and never decodes data pages.
For a programmatic caller, use the same `parquet.File` and `parquet.plan`
directly.

## Run the packed consumer

From the repository root with a populated package store, bind the consumer
to the checkout's package in a temporary directory.

```sh
repo=$PWD
work=$(mktemp -d)
cp -r tools/inspect "$work/driver"
hirsel pack . --frozen -o "$work/parquet.hpkg" > "$work/packed.txt"
cd "$work/driver"
hirsel add ../parquet.hpkg --allow Tasks
hirsel test . --frozen --grant Fs --fixture suite="$repo/suite"
hirsel build . --frozen --release -o inspect
cd "$repo/suite/parquet-testing/data"
"$work/driver/inspect" alltypes_plain.parquet alltypes_dictionary.parquet
"$work/driver/inspect" --groups --column string_col --column id alltypes_tiny_pages.parquet
```

Run the executable from the root of your dataset. Supply immutable files
as relative paths in the desired order. Use `--` before names beginning
with a dash. Repeating a file counts it twice. With no `--column`, every
leaf is listed in file order. A null `kind` and an `unsupported` reason
identify unmapped leaves. Explicit columns go through the reader's
projection checks on every file. Missing, repeated or unmapped selections
fail. Compare per-file kinds before using a common projection in
`scan_files_parallel`, which also checks agreement across files.

## Read the JSON lines

1. Each `file` record names the path, total leaf count, selected columns and
   totals. `physical` is the Parquet storage type, `kind` the reader's
   logical type and `nullable` the leaf's optional flag. For a nested
   unsupported field this flag describes only the leaf. `partition_labels`
   preserves literal `key=value` directory components in order, splitting
   on the first equals sign. It makes no claim about values inside the file.
2. With `--groups`, each `group` record lists the selected chunks in that
   group. File, group and original column ordinals start at zero. `codec`
   is the Parquet CompressionCodec number. Index flags indicate footer
   references. The tool never loads the indexes. `type_order_defined`
   means the footer declares a comparison order for statistics. **It
   proves nothing about sorted rows.** `lower` and `upper` are bounds and
   may be conservative. Legacy signed bounds can appear without a declared
   type order. Byte bounds use a `{"hex":"..."}` object because even a text
   bound can end inside a UTF-8 sequence. Infinite floats use `"Infinity"`
   and `"-Infinity"`. Use an integer-preserving JSON reader for 64-bit values.
3. A final `summary` gives combined totals. Require a successful exit and
   this record before consuming totals. Earlier lines can survive a later
   input error. A missing statistic is JSON null. A column count of nulls
   or NaNs is unknown if any group lacks a usable count.

`metadata_bytes` counts bytes requested by the metadata reader.
`selected_chunk_bytes` sums stored chunk lengths before filtering. It
excludes metadata and separate indexes. For the tiny-pages example above,
the tool reads 1,733 bytes and reports 50,408 stored bytes for two columns.
Reading that projection still depends on page encodings and decode limits.
The file's actual size supplies the address limit. All other
`parquet.limits()` defaults apply, including the 16 MiB footer limit.

## Reproduce the checks and profile

The [laws](laws.hirsel) use the repository's [Apache Parquet fixtures](../../NOTICES.md).
The file sizes, footer lengths, projected chunk sizes, null counts and
bounds come from DuckDB 2.0.1's
[`parquet_file_metadata` and `parquet_metadata`](https://duckdb.org/docs/stable/data/parquet/metadata).
Add 12 bytes to DuckDB's footer size for the header and trailer.
A generated fixture exercises unsorted unsigned values and nulls.

To profile a repeatable warm-file workload, use Bash after the build above.
This measures repeated opens, range reads, metadata parsing, JSON generation
and output. The same fixture is opened 8,192 times and the summary should
report 14,196,736 metadata bytes.

```bash
cd "$work/driver"
cp "$repo/suite/parquet-testing/data/alltypes_tiny_pages.parquet" sample.parquet
samples=()
for i in {1..8192}; do samples+=(sample.parquet); done
hirsel prof run . --release --frozen --out "$work/inspect.hprof" -- \
  --groups "${samples[@]}" > "$work/inspect.jsonl"
tail -1 "$work/inspect.jsonl"
hirsel prof summary "$work/inspect.hprof" --work-units 8192:files
hirsel prof losses "$work/inspect.hprof"
hirsel prof annotate "$work/inspect.hprof" std/json/builder_key --code
```

Use `--column id` to isolate a narrower report. Omit `--groups` to
measure the file listing alone. Keep the arguments and output destination
fixed for comparisons and check sample quality before attributing cost.
Use [the scan workload](../scan/README.md) to measure actual decoding.
