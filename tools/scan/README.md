# Projected Parquet scans

This executable measures `parquet.scan_files_parallel` against generated,
in-memory Parquet files. Use the same input count when comparing worker
counts. Range reads, footer parsing, projection, worker startup and shutdown,
decompression, filtering, grouped aggregates and ordered merging are timed.
Generating the input and comparing answers happen outside each
sample. A warm-up scan runs first. This workload excludes disk and network
latency.

## Run the packed consumer

From the repository root with a populated package store, use a temporary
directory so the benchmark always binds to the package under test.

```sh
work=$(mktemp -d)
cp -r tools/scan "$work/driver"
hirsel pack . --frozen -o "$work/parquet.hpkg" > "$work/packed.txt"
cd "$work/driver"
hirsel add ../parquet.hpkg --allow Tasks
hirsel build . --frozen --release -o scan
./scan 1 4 5 composite project
./scan 4 4 5 composite project
```

Arguments are `WORKERS FILES SAMPLES CASE all|project|strings|adjacent|separated [agg|views|compact [GROUP_ROWS]]`. The executable
defaults to four available workers. It checks both the runtime capacity
and the actual decode width. Each successful sample writes a JSON line
with elapsed nanoseconds, selected rows, column totals, range bytes and
group counts. A difference from the independent row totals fails the run.
Floating-point scores are multiples of 1/1024 to keep these sums exact.
The merge callback also verifies increasing file and group ordinals.
`load_ns` and `merge_ns` sum the time inside the range and merge callbacks.
These intervals overlap worker execution. They exclude coordinator work
outside the callbacks and do not measure worker idle time.

## Compare contiguous and separated reads

The `adjacent` and `separated` projections select the same four columns
from uncompressed files with one distinct URL per row. Both layouts check
the same generated totals. The second fixture puts an unselected integer
column between each pair. The scanner can coalesce the four adjacent
chunks in `adjacent` and must fetch the four ranges individually in `separated`.
The `reads` count includes metadata and data callbacks. Compare the times
for each layout at a fixed group size and worker count.

```sh
for layout in adjacent separated
do
  ./scan 1 4 9 none "$layout" agg 100000
  ./scan 4 4 9 none "$layout" agg 100000
  ./scan 4 4 9 point "$layout" agg 10000
done
```

## Measure projected string delivery

`strings` projects just the text column. Each mode computes the same total
number of surviving text bytes. The default `agg` uses `col_agg_var`.
`views` visits every physical row with `col_var_at`. `compact` calls
`col_var_append` and resolves the output offsets through the row mask and
dictionary IDs. The mode only affects projections that contain text.

Use the same file count and group size within a comparison. The first
loop exercises one large group per file. The point case reads just one
of each file's ten groups and the composite case keeps sparse rows across
the groups.

```sh
for mode in agg views compact
do
  for workers in 1 4
  do
    ./scan "$workers" 4 5 none strings "$mode" 100000
    ./scan "$workers" 4 5 point strings "$mode" 10000
    ./scan "$workers" 4 5 composite strings "$mode" 10000
  done
done
```

## Run the filter matrix

```sh
for q in none point rare cluster moderate dense wide_cluster composite nonempty
do
  for p in all project
  do
    for files in 1 4
    do
      for workers in 1 4
      do
        ./scan "$workers" "$files" 5 "$q" "$p" || exit 1
      done
    done
  done
done > "$work/samples.jsonl"
```

## Profile a case

```sh
hirsel prof run . --frozen --release --set host.prof.stack_bytes=32768 \
  --out "$work/scan.hprof" -- 4 4 300 composite project
hirsel prof summary "$work/scan.hprof" --limit 8
hirsel prof top "$work/scan.hprof" --json --limit 20 > "$work/top.json"
hirsel prof costs "$work/scan.hprof" --json --limit 20 > "$work/costs.json"
hirsel prof annotate "$work/scan.hprof" \
  hirsel.ai/parquet@3/parquet/decode_chunk_raw --code --limit 20
```

The profile covers the process, including one-time input generation.
Use a high repetition count to amortize setup. Check the sample quality
and source verification before attributing cost. Profile projected and
full reads separately, then time changes with the unprofiled binary.

## Reference and scope

The workloads adapt Apache Arrow Rust 57.1.0's
[`benchmark_filters_and_projections`](https://github.com/apache/arrow-rs/blob/779e9bd2ee43d7d882782e6bf6a11ee0944af229/parquet/benches/arrow_reader_row_filter.rs#L418)
and its four actual source columns, licensed under Apache-2.0. Each file
has 100,000 rows. Integer fields contain one 9999 point and otherwise
values in [0,100). Scores are in [0,100). Ticks repeat every 10,000 rows.
The `all`, `project` and `strings` fixtures use Zstd level 3 and runs of 1–3
identical strings that are empty 85% of the time. The `adjacent` and
`separated` fixtures use the uncompressed URLs described above.

| Case | Kept rows |
|---|---|
| `none` | All rows |
| `point` | Integer equals 9999 |
| `rare` | Score above 99 |
| `cluster` | Tick at least 9000 |
| `moderate` | Integer above 90 |
| `dense` | Score at most 99 |
| `wide_cluster` | Tick below 9000 |
| `composite` | Score above 99 and tick at least 9000 |
| `nonempty` | Nonempty string |

`all` returns the four columns. `project` hides the predicate columns,
or selects integer and tick for `none`. Every projected column contributes
to a checked sum or byte total. The generator uses Hirsel's seeded
`std.rand` and integer ticks. Group size defaults to
10,000 rows. Choose a size up to 100,000 that fits the reader's default
group count and footer limits. A point query
must read exactly one group per file. These choices exercise
Hirsel's writer, pruning and merges across files. The Rust benchmark
uses Snappy, other random inputs and Arrow batches. Its
[`UnselectiveUnclustered` branch](https://github.com/apache/arrow-rs/blob/779e9bd2ee43d7d882782e6bf6a11ee0944af229/parquet/benches/arrow_reader_row_filter.rs#L374)
repeats the rare comparison. Here `dense` uses the documented complement.

[`scan_files_skips_middle_groups_and_whole_files`](../../laws/scan_laws.hirsel)
adapts Arrow's
[`test_row_filter_full_page_skip_is_handled`](https://github.com/apache/arrow-rs/blob/779e9bd2ee43d7d882782e6bf6a11ee0944af229/parquet/src/arrow/arrow_reader/mod.rs#L5314).
It moves the twelve-row first/last-match pattern from page boundaries
to row-group and file boundaries, hides the predicate column and checks
the precise bytes fetched. The other scan laws cover merge errors and
actual Apache Parquet files with PyArrow answers. See [notices](../../NOTICES.md).
