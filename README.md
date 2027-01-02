# Hirsel parquet

`hirsel.ai/parquet@3.0.0` reads and writes Apache Parquet files in pure Hirsel.
A structural declaration supplies the fields used to write a table and read it back. Files from
other writers are read through the same typed reader or as untyped cells. The
package depends on toolchain `std@1`, `hirsel.ai/bitpack@1` and `hirsel.ai/snappy@1`. The
single-threaded API holds no authority: the caller supplies bytes to read and
receives bytes to store. Opt-in multi-core row-group parallelism accepts an
explicit `Tasks` capability (`*_parallel` functions).

```hirsel
pub type Order: readable + buildable {
    id: u64,
    customer: String,
    amount: u32,
    note: Option[String],
}

fn write(orders: List[Order]) -> Result[Bytes, parquet.Fault] {
    let mut t: parquet.Table[Order] = parquet.table(Zstd(3), 10000)?
    for o in orders {
        parquet.append(mut t, o)?
    }
    Ok(parquet.table_finish(take t))
}

fn read(data: Bytes) -> Result[List[Order], parquet.Fault] {
    let f = parquet.open(data, parquet.limits())?
    let r: parquet.Reader[Order] = parquet.reader(f, Exact)?
    let p = parquet.plan(f, parquet.typed_query(r, None, None))?
    let mut out: List[Order] = list.new()
    for n in 0u64 .. list.len(p.groups) {
        let rows = parquet.read_rows(r, f, p, n, data, [], parquet.limits())?
        for take o in take rows {
            list.push(mut out, take o)
        }
    }
    Ok(take out)
}
```

`examples/consumer` is a complete dependent. CI runs it against the packed
archive.

## Hybrid page payloads

For decompressed payloads, `hybrid_decode_u8(bytes, start, end, count, mut levels)`
appends one byte per definition level and returns the number present.
`hybrid_decode_into(bytes, start, end, width, count, mut ids)` appends u32 indices.
`page_gather_u32(bytes, width, count, dictionary, mut values)` decodes indices and
appends their dictionary words in order. Supply the hybrid runs without a length
prefix or width byte. For indices and gathers, count only the present values.
The last packed group must be complete, but padding never indexes the dictionary.
Clear the destination between pages for reuse. Discard its new suffix on error.

## Writing

`table[T](compression, group_rows)` opens a streaming writer whose columns are
derived from the fields of `T: readable`. `append` adds one value as one row and cuts a row
group every `group_rows` rows. `table_release` hands back the bytes completed
so far, so a caller can stream a file to storage while holding at most one
row group. `table_note` adds a footer key/value pair, and `table_finish`
returns the remaining bytes.

The untyped `writer(columns, compression, group_rows)` takes an explicit
`Column` list and one `push_*` call per cell in column order. Columns are
required or optional `Bool`, `Int(bits)` or `Uint(bits)` with 8, 16, 32 or
64 bits, `Float16`, `Float`, `Double`, `Text`, `Blob` and UTC `Micros`. The writer emits
V1 pages with PLAIN or dictionary encoding and an uncompressed or Zstandard
body. Row-group statistics use logical order, keep unsigned extrema and signed
zero, and exclude NaN from the extrema. Large byte extrema are omitted in
pairs.

## Layout

The reader builds `T: buildable` from the following flat columns.

- A record field is `path.name` and a tuple element is `path.i`.
- A sum writes its variant name as Text at `path.$tag`, with positional arguments at
  `path.Variant.j` and named arguments at `path.Variant.field`. A `Result` uses `path.$tag` with `path.Ok.0` and
  `path.Error.0`.
- An `Option` of a scalar, `Bytes`, list or map is a nullable column at the
  same path. An `Option` of a tuple or record adds a Bool `path.$present`, and
  an `Option` of an `Option` nests its payload at `path.Some`.
- `Bytes` is Blob and unit is Text `"null"`.
- Lists, maps and recursive types are one JSON Text column. The JSON keeps
  every value exact: 64-bit integers as decimal strings, NaN and the
  infinities as strings, `Bytes` as base64, and positional variants as `{"Name":[...]}`.
  Named variants use `{"Name":{"field":...}}` even for a single field.

Integer widths are kept: a `u16` field is a `Uint(16)` column, stored as INT32
with the UINT_16 logical type.

| Hirsel | Kind | Row writer | Column input | Parquet storage |
| --- | --- | --- | --- | --- |
| `f16` | `Float16` | `push_f16` | `Float16Col` | FLOAT16 on FIXED_LEN_BYTE_ARRAY(2), little-endian binary16 |
| `f32` | `Float` | `push_f32` | `Float32Col` | FLOAT |
| `f64` | `Double` | `push_f64` | `Float64Col` | DOUBLE |

The parallel row writer has the same calls with an `_parallel` suffix.
`Float16` fields and predicates use `Real` cells. The columnar reader widens
each value exactly to `f32` bits in `Fixed32Layout` or `Dict32Layout`.
The two-byte representation is used for pages, dictionary entries and
statistics. Hirsel canonicalizes all binary16 NaNs to `0x7e00`.

### Bounded files

For a byte-limited stream call `bounded(take w, bounds)` after adding notes
to a new writer. The `WriteLimits` fields are `row_bytes`, `group_bytes`,
`footer_bytes`, `row_groups` and `file_bytes`. The last three must fit the
default reader limits. The row charge counts buffered values (four bytes for `Float16`) plus one
validity byte per column and twelve bytes per variable value for its length
and offset. The group reserves four times that charge plus 64 bytes per cell
for encoding and dictionary work, capped at the default page limit. The row
count supplied to `writer` still cuts a group.

Call `admit(mut part, cells)` once per row. On `Ok(true)` stream
`drain(mut part)` before continuing. On `Ok(false)` write
`finish_part(take part)`, open a new file and retry the unchanged row.
An indivisible excess returns `Over`. Finish the last part even if empty.
The writer reserves room for the open group's pages and worst-case statistics,
then retains each closed group's exact encoded metadata. Conservative
reservations can close a part before it reaches the file limit.

## Reading

Use `open(data, limits)` for a complete file. For remote data call
`open_staged(size, [], [], limits)`. On `Need(ranges)` acquire the requested
ranges and call again with the available bytes and their spans until
`Ready(file)`. Keep all reads pinned to the same file revision. The initial
ranges cover both magic numbers and the trailer length. A supplied suffix can
include the footer. Replace a partial suffix with the entire requested range.

`plan(f, query)` checks the projection, groups and predicate.
`group_ranges(f, plan, n, limits)` returns checked (offset, length) pairs
for the nth surviving group. Pass `read_group(f, plan, n, data, spans, limits)`
the concatenated bytes in span order. Each requested range must fit inside
one supplied span. Larger coalesced spans are valid. Include gap bytes in
your I/O budget. Overlapping spans fail with `Shape` and absent ranges
with `MissingRange`. A complete local file uses empty spans and the decoder
borrows its bytes. The typed, columnar and parallel readers take the same
inputs.

The reader handles PLAIN, dictionary, RLE and bit-packed data in V1 and V2
pages, compressed with nothing, Snappy, gzip or Zstandard. It also reads
BYTE_STREAM_SPLIT for FLOAT16. A FLOAT16 annotation requires a fixed-length
byte array of exactly two bytes. Other fixed-length byte arrays and other
uses of BYTE_STREAM_SPLIT return `Unsupported` on selection, as do INT96,
DELTA and ALP encodings, decimals stored as bytes, timestamps outside UTC
microseconds and nested repetition. The reader skips page checksum verification.
Flat siblings remain readable across an unselected nested subtree.
Schema paths are limited to 64 components.

A DATE column and a DECIMAL column stored as INT32 or INT64 read as their
stored integers, and so do their statistics and filter bounds. `Field.unit`
says what they count: `Days` since 1970-01-01, or `Decimal(scale)` for units of
10^-scale, where 12.34 at scale 2 is 1234. A typed read binds a date to any
integer field that holds 32 signed bits. It refuses a decimal with fraction
digits as `Incompatible`, because the field could not show the scale.

The filter is a `Pred`: comparisons, `IsNull`, `NotNull`, `And` and `Or`.
Both `Chars` and `Octets` compare with `Text` and `Blob` columns in unsigned
byte order. Text uses its UTF-8 bytes. An `Octets` bound may contain any
bytes, including an incomplete UTF-8 prefix. Returned cells keep the
column's declared type.
Comparisons with null are false. A group is skipped only when its statistics
prove that no row can match. Missing statistics and NaN keep the group, and
`plan.skipped` lists the skipped groups. A skipped group is never fetched.
Text in a row that the filter removes is not checked for valid UTF-8, so a
filtered read can accept a file that an unfiltered read refuses with `Corrupt`.

### Scanning a set of files

`open_io(mut handle, size, limits, load)` reads the header, trailer and
footer through `open_staged` and returns the file metadata and bytes read.
To execute one query across immutable files, call
`scan_files_parallel(tasks, workers, files, query, limits, context, open_file, load, fold, merge)`.

- `context()` runs on the calling unit, at most once for each worker. Its result is
  the `ctx` of the other callbacks, and the worker keeps it for the whole scan. It
  holds whatever they need, such as a directory and the file names in the order you
  chose. It may hold a `Client`, so a fold can send its rows on instead of returning
  them to `merge`, and lists that each fold fills again.
- `open_file(ctx, i)` returns a handle on file `i`, counted from zero, and its
  byte length. The workers first open every file to read its footer, so a file
  that cannot be read or does not fit fails the scan before anything is merged.
  Then a worker opens it again for each row group it reads.
- `load(mut handle, offset, length, mut out)` appends exactly `length` bytes.
  The buffer has that much spare capacity. Short reads fail with
  `MissingRange` unless the callback reports its own error first. Every worker
  runs `open_file` and `load`, several at once.
- The scanner checks projected names, logical kinds and units across files. It
  skips groups using their statistics. For the rest, a worker loads and decodes
  projected and predicate chunks a few pages at a time, the predicate columns
  first, and neither loads nor decodes the other columns' pages when none of
  their rows pass.
- `fold(mut rows, mut ctx)` runs once for each of those row groups, or for each
  part of one that holds much of what the scan has left, and returns its
  partial result. It calls `each_rows(mut rows, step)`, which calls
  `step(group)` with a few pages of rows at a time, in order, and leaves out
  stretches without a selected row. A part that has none still gets its fold.
  `rows_group_index(rows)` is the row group's index in its file.
  `rows_stats(rows, col)` has the bounds that the footer gives for a projected
  column, and the null count when `rows` is a whole group. A fold that needs no
  more can skip `each_rows`, and then nothing is loaded.
- `each_value(mut rows, step)` reads the projected columns by their values instead, for
  a fold that counts or adds them up. `step(group, col)` gets the dictionary of each
  column once, as a group without rows. `value_counts(group)` then has the number of
  selected rows for each entry and one more number for the nulls, and the `col_agg_*`
  helpers use those. Without a filter, or with one on the only projected column, which tests
  the entries, it counts the ids where they are stored. Values stored outside the dictionary
  come as rows, with no counts.
- Each `group` has all projected columns together, in projection order, for
  the same rows. `col_cell(group, col, row)` reads one owned cell at a
  physical row, counted from the first one of this `group`.
  `col_var_at(group, col, row)` borrows text or binary bytes, resolving any
  dictionary ID. Nulls and excluded rows give `Missing` or empty bytes.
  `group_row_kept` and `col_cell` tell them apart from empty values.
- `merge(place, take partial)` runs on the coordinator as soon as a fold has
  finished, so the results come in any order. `place` has the `file`, the `group` and
  the first `row` of the fold. Places compare in the order of the rows. Sort by them when the
  order matters, as it does for a list of rows or a sum of floats. Returning an error
  from `merge` stops further merges and closes the pool.

Each worker folds one group or part and has the next one waiting, so at most
two per worker are started and not merged. A waiting one costs only
its plan and a finished one only its partial result. The plans of all files stay
in memory for the whole scan. Set the root memory limit
for a few decoded pages of every column per worker, those partials, your
context and your own accumulator.
`ScanStats` gives the admitted width, file count, groups decoded and skipped,
and range bytes including metadata. `workers <= 1` runs serially. A scan
opens its pool once even when individual files have only one group.

To find the first rows by one column, such as the ten earliest matches, call
`scan_files_top` instead. It takes the column after the query, as
`Lowest(name)` or `Highest(name)`, and its `merge` returns the key of the last
row you would still keep, or `None` while you have room. The scan starts with
the row groups whose statistics allow the best keys. Each later group is
skipped when its statistics cannot reach that key, and otherwise decodes only
rows that can, ties included. Rows with a null or NaN key must rank last.

See the [real file and range tests](laws/scan_laws.hirsel) and the
[scan benchmark](tools/scan/README.md). To choose a projection,
[inspect the footers](tools/inspect/README.md) for per-file schemas,
row-group bounds and stored column sizes.

### Typed reads and projection

`reader[T](file, evolution)` binds each leaf of `T` to a file column. The
`T` comes from the result's type. `read_rows` builds each row directly in `T`'s fields, so every value it returns is a complete, validated `T`.

To read fewer columns, declare a smaller type with the fields you need, such
as `pub type Amount: buildable { amount: u32 }`. Only that type's columns are fetched.
A `Batch` is the only partial form: it carries cells, not a `T`.
`decode_batch` refuses a batch that lacks a bound column with `Partial`.

### Evolution

| Rule | `Exact` | `Widen` | `Checked` |
| --- | --- | --- | --- |
| Same kind and nullability | reads | reads | reads |
| Column missing from the file | `MissingColumn` | absent or the field default if `T` allows it, else `MissingColumn` | same as `Widen` |
| Narrower integer, unsigned into wider signed, Float16 into `f32` or `f64`, Float into `f64`, `Micros` into `i64`, Text into `Bytes` | `Incompatible` | reads | reads |
| Wider integer, Float or Double into `f16`, Double into `f32`, Blob into `String` | `Incompatible` | `Narrowing` | per value, `OutOfRange` |
| Required column into an `Option` | `Nullability` | reads | reads |
| Nullable column into a required field | `Nullability` | `Nullability` | per value, `UnexpectedNull` |
| Any other kind change | `Incompatible` | `Incompatible` | `Incompatible` |

Field defaults come from the declaration, for example `level: u8 = 7`.

### Limits

`limits()` gives the defaults, and callers can lower any of them:

| Limit | Default |
| --- | --- |
| File size | 1 GiB |
| Footer | 16 MiB |
| Columns | 4096 |
| Row groups | 65536 |
| Rows per group | 2^24 |
| Stored column chunk | 256 MiB |
| Decompressed page | 64 MiB |
| Decompressed bytes per `read_group` | 512 MiB |
| Decode work per group | 512 MiB |
| Materialized output per group | 512 MiB |

`work_bytes` charges stored ranges, row buffers and page scratch.
`output_bytes` charges 32 bytes per surviving row plus 64 per projected cell
and three times its length-prefixed variable payload for copies and assembly.
These are per-group admission charges. The caller budgets input and accumulated
results separately. Dictionary IDs survive filtering, so only matching rows
pay for expansion. The writer uses TYPE_ORDER for FLOAT16, FLOAT and DOUBLE.
It counts NaNs separately, including an explicit zero, and omits bounds when
all non-null values are NaN. A zero minimum is written as −0 and a zero
maximum as +0. The reader also accepts IEEE_754_TOTAL_ORDER and treats NaN
bounds as missing. Missing NaN counts cannot prove a comparison true for every row.

An input that breaks one fails with `Over("<limit>")`.
Truncated or malformed input fails with `Truncated`, `NotParquet` or
`Corrupt`.

## Parallel row groups

The `*_parallel` functions accept an explicit `tasks: Tasks` capability and a
`workers: u64` concurrency cap, fanning row-group work across multi-core helper
units over bounded in-flight windows while keeping single-threaded exports
zero-authority:

- **Writing**:
  - `write_groups_parallel[T, C](tasks, workers, groups, compression, group_rows, notes, take ctx, fill, emit)`
    generates, shreds, encodes and compresses independent row groups in parallel
    and emits complete Parquet bytes in deterministic group order (bit-for-bit
    identical to single-threaded writes).
  - `ParallelTable[T]` (`table_parallel`, `append_parallel`, `table_rows_parallel`,
    `table_note_parallel`, `table_release_parallel`, `table_finish_parallel`) and
    `ParallelWriter` (`writer_parallel`, `push_*_parallel`, `flush_group_parallel`,
    `release_parallel`, `finish_parallel`) overlap streaming row ingestion with
    parallel row-group encoding and compression.
- **Reading**:
  - `fold_rows_parallel[T, C, A](tasks, workers, r, f, p, data, spans, l, take ctx, init, step)`
    decompresses, decodes, filters, reassembles and folds surviving planned row
    groups in parallel without materializing a `List[T]` in memory.
  - `read_rows_parallel` / `read_all_rows_parallel` decode planned row groups in
    parallel and deliver typed rows in deterministic plan order.
  - `read_groups_parallel` decodes planned row groups into untyped `Batch`es in
    parallel in deterministic plan order.
  - `pool_fold_morsels_io_parallel(pool, f, p, l, take ctx, load, fold)` folds the
    columns of a file that is not in memory. Every worker calls
    `load(ctx, offset, length, out)` for the pages it decodes next, and `load`
    appends exactly those bytes to `out`. `open_fold_pool_parallel` and
    `close_fold_pool_parallel` open and close the pool.

When a fold sends a result between worker units, its owned strings and
lists must fit the result connection's content room. Each string or list
contributes its length times element size, rounded up to eight bytes.
For a planned worker count `w`, column folds and scans have
`max(65536, 1024 * (4 * w + 4))` bytes of room. Typed row folds have
`max(65536, 1024 * (3 * w + 4))`. The room is shared by queued items.
A result that fits waits for enough free room. One that exceeds the
entire room fails the worker with `Bounds`.

For variable-size results, put large buffers in `Shared` so only their
handles cross. The payload remains charged to its originating unit until
the last holder releases it. The [scan laws](laws/scan_laws.hirsel)
exercise 64 KiB owned results and 1 MiB shared results retained after
the worker pool closes. Serial folds do not cross a connection.

For single-file group folds, passing `workers <= 1` or having at most one
surviving group uses single-threaded execution without spawning workers. Build
parallel callers with `--set build.workers=N` (and an appropriate
`build.root_limit` for concurrent row-group working sets) to enable multi-core
unit execution.

## Runtime-described schemas

A program that only has codec descriptions at run time, such as a store
export, uses the layout directly:

- `layout(versions, root)` takes `(version, std.codec.Schema)` pairs and
  builds one widened column set. A path whose kinds no widening joins splits
  into `path@version` columns. A path missing from some version is nullable.
- `writer(columns(layout), ...)` opens the file.
- `push_cells(mut w, shred(layout, version, raw)?)` writes one codec-encoded
  value as one row.
- Each `Leaf` carries its Hirsel `type_text` and an `encoding` label, which a
  caller can record with `note`.

## Verification

```sh
hirsel fmt --check .
hirsel test . --frozen --all --grant Tasks --grant Fs --fixture suite=suite
python -m pip install --require-hashes -r tools/interop/requirements.txt
mkdir interop-out
python -I tools/interop/verify.py generate interop-out
```

The interop job in [laws.yml](.github/workflows/laws.yml) then packs the
package, binds `tools/interop` to that archive with `hirsel add`, builds it with `--dir interop-out` and runs
it, and finishes with `python -I tools/interop/verify.py check interop-out`.

The laws cover:

- typed round trips over every layout shape
- all 65,536 binary16 patterns, including signed zeros and noncanonical NaNs
- evolution rules and refusals
- projection, including the exact bytes fetched
- a brute-force oracle for statistics pruning
- hand-built Snappy vectors
- refusal of every truncated prefix, corrupt framing and every limit before
  its bytes are fetched
- `parquet_testing_bad_data`: every file in the vendored
  `apache/parquet-testing` `bad_data/` corpus (`suite/parquet-testing`, at
  `dd09f35`) is refused, read with the broken column shielded, or read to
  the values PyArrow reads; a file without a row fails the law
- `parquet_testing_data`: 67 files of the same corpus's `data/`. Every column
  reads to PyArrow's cells through the row and the columnar reader, or is
  refused for the reason listed in `laws/data_laws.hirsel`
- `damaged_files_read_alike_or_are_refused`: with any one byte of a small file
  damaged, both readers refuse it or return the same cells within the test's
  memory limit
- `hybrid_streams_read_by_the_format_grammar`: a reference decoder written
  from the Parquet Encodings grammar agrees with `hybrid_decode` on generated
  mixed RLE and bit-packed streams from a foreign writer and from this
  encoder, whose bytes also match `hybrid_size`

The interop job checks both directions:

- DuckDB and PyArrow read the shared fixtures. PyArrow checks the FLOAT16
  fixture and the test checks its Thrift annotations, encodings and raw bounds.
- This package reads PyArrow and DuckDB files in every combination of
  compression (none, Snappy, gzip, Zstandard), V1 and V2 pages, and
  dictionary or plain encoding.
- It checks each cell and typed value.
- It also checks the groups a selective query skips and the exact bytes it
  fetches.

`hirsel audit` reports that the single-threaded exports hold no authority and
only the opt-in `*_parallel` exports reach `Tasks`.
