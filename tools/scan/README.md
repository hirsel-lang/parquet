# Projected Parquet scans

This executable measures `parquet.scan_files_parallel` against generated,
in-memory Parquet files. Use the same input count when comparing worker
counts. Range reads, footer parsing, projection, worker startup and shutdown,
decompression, filtering, grouped aggregates and ordered merging are timed.
Generating the compressed input and comparing answers happen outside each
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

Arguments are `WORKERS FILES SAMPLES CASE all|project`. The executable
defaults to four available workers. It checks both the runtime capacity
and the actual decode width. Each successful sample writes a JSON line
with elapsed nanoseconds, selected rows, column totals, range bytes and
group counts. A difference from the independent row totals fails the run.
Floating-point scores are multiples of 1/1024 to keep these sums exact.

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
values in [0,100). Scores are in [0,100). Runs of 1–3 identical strings
are empty 85% of the time. Ticks repeat every 10,000 rows.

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
`std.rand`, integer ticks, Zstd level 3 and ten row groups per file.
A point query must prune nine groups per file. These choices exercise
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
