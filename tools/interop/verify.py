"""Two-way Parquet interoperability with PyArrow and DuckDB.

`generate DIR` writes files with PyArrow and DuckDB into DIR/foreign.
`check DIR` checks the Hirsel-written fixtures with both readers and an
independent page walk, and checks the Hirsel reader's dumps of the foreign
files against PyArrow's own reading of them.
`corpus SUITE` writes the cells PyArrow reads from each flat column of
SUITE/data into SUITE/expected, for laws/data_laws.hirsel.
"""

import base64
import datetime as dt
import decimal
import json
import math
import struct
import sys
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import zstandard as zstd
from thrift.Thrift import TType
from thrift.protocol.TCompactProtocol import TCompactProtocol
from thrift.transport.TTransport import TMemoryBuffer

EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)

FIELDS = (
    ("event_us", "event_alt", pa.timestamp("us", tz="UTC"), "TIMESTAMP WITH TIME ZONE"),
    ("u", "u_alt", pa.uint64(), "UBIGINT"),
    ("i", "i_alt", pa.int64(), "BIGINT"),
    ("x", "x_alt", pa.float64(), "DOUBLE"),
    ("truth", "truth_alt", pa.bool_(), "BOOLEAN"),
    ("label", "label_alt", pa.string(), "VARCHAR"),
    ("blob", "blob_alt", pa.binary(), "BLOB"),
)
SCHEMA = pa.schema(
    [pa.field(name, kind, nullable=index == 1)
     for required, optional, kind, _ in FIELDS
     for index, name in enumerate((required, optional))]
    + [pa.field("all_null", pa.int64())]
)


def reference(i):
    special = (-0.0, 0.0, math.inf, -math.inf, math.nan)
    real = special[i] if i < len(special) else (i / 2 if i < 65 else 0.0)
    values = (
        EPOCH + dt.timedelta(microseconds=i - 100),
        2**64 - 1 - i,
        i,
        real,
        i % 3 == 0,
        "" if i % 3 == 0 else "海",
        bytes([i]) * 18000,
    )
    out = {"all_null": None}
    for (name, optional, _, _), value in zip(FIELDS, values, strict=True):
        out[name] = value
        out[optional] = None if i % 2 else (b"\x00\xff" if name == "blob" else value)
    return out


def assert_value(actual, expected, context):
    if isinstance(expected, float) and math.isnan(expected):
        assert isinstance(actual, float) and math.isnan(actual), context
    elif isinstance(expected, float) and expected == 0.0:
        assert actual == 0.0, context
        assert math.copysign(1, actual) == math.copysign(1, expected), context
    else:
        assert actual == expected, (context, actual, expected)


def read_value(protocol, kind):
    match kind:
        case TType.BOOL:
            return protocol.readBool()
        case TType.BYTE:
            return protocol.readByte()
        case TType.I16:
            return protocol.readI16()
        case TType.I32:
            return protocol.readI32()
        case TType.I64:
            return protocol.readI64()
        case TType.STRING:
            return protocol.readBinary()
        case TType.STRUCT:
            return read_struct(protocol)
        case TType.LIST:
            element, count = protocol.readListBegin()
            values = [read_value(protocol, element) for _ in range(count)]
            protocol.readListEnd()
            return values
        case _:
            raise AssertionError(f"unexpected Thrift type {kind}")


def read_struct(protocol):
    protocol.readStructBegin()
    fields = {}
    while True:
        _, kind, tag = protocol.readFieldBegin()
        if kind == TType.STOP:
            break
        assert tag not in fields
        fields[tag] = read_value(protocol, kind)
        protocol.readFieldEnd()
    protocol.readStructEnd()
    return fields


def decode_struct(data):
    transport = TMemoryBuffer(data)
    obj = read_struct(TCompactProtocol(transport))
    return obj, transport.cstringio_buf.tell()


def check_pages(path, compressed):
    data = path.read_bytes()
    assert data[:4] == data[-4:] == b"PAR1"
    footer_len = struct.unpack_from("<I", data, len(data) - 8)[0]
    footer_at = len(data) - 8 - footer_len
    assert footer_at > 4
    footer, used = decode_struct(data[footer_at:-8])
    assert used == footer_len
    assert footer[1] == 1 and footer[3] == 130
    assert footer[7] == [{1: {}}] * len(SCHEMA), "missing TYPE_ORDER"
    position = 4
    for group_index, group in enumerate(footer[4]):
        assert group[3] == 65
        uncompressed_group = compressed_group = 0
        for field, chunk in zip(SCHEMA, group[1], strict=True):
            column = chunk[3]
            assert column[3] == [field.name.encode()]
            assert column[4] == (6 if compressed else 0)
            assert column[5] == 65
            assert position == column.get(11, column[9])
            start = position
            uncompressed_chunk = page_rows = pages = 0
            while position < start + column[7]:
                header, header_len = decode_struct(data[position:position + 128])
                end = position + header_len + header[3]
                assert end <= footer_at
                payload = data[position + header_len:end]
                if compressed:
                    frame = zstd.get_frame_parameters(payload)
                    assert not frame.has_checksum, (path, group_index, field.name)
                    assert frame.window_size <= 1 << 18, (path, group_index, field.name)
                    payload = zstd.ZstdDecompressor().decompress(payload)
                assert len(payload) == header[2]
                uncompressed_chunk += header_len + len(payload)
                if header[1] == 2:
                    assert position == start == column[11] < column[9]
                    assert header[7][1] > 0 and header[7][2] == 0
                else:
                    assert header[1] == 0 and 5 in header
                    assert header[5][2] == (8 if 11 in column else 0)
                    assert header[5][3] == header[5][4] == 3
                    if pages == 0:
                        assert position == column[9]
                    page_rows += header[5][1]
                    pages += 1
                position = end
            assert page_rows == 65
            assert position - start == column[7]
            assert uncompressed_chunk == column[6]
            uncompressed_group += uncompressed_chunk
            compressed_group += column[7]
            if field.name == "blob":
                assert pages >= 2 and 11 not in column, "large unique values need multiple PLAIN pages"
            if field.name in {"label", "blob_alt"}:
                assert 11 in column, "repeated and singleton values must use a dictionary"
            stats = column[12]
            if group_index == 1 and field.name == "x":
                assert stats[6] == struct.pack("<d", -0.0)
                assert stats[5] == struct.pack("<d", 0.0)
            if field.name == "all_null":
                assert stats == {3: 65}
        assert group[2] == uncompressed_group and group[6] == compressed_group
    assert position == footer_at


def duck_type(name):
    return next((kind for required, optional, _, kind in FIELDS if name in (required, optional)),
                "BIGINT")


def check_reader_stats(path, metadata, rows, connection, compressed):
    reader_rows = connection.execute(
        "SELECT row_group_id, path_in_schema, stats_null_count, "
        "stats_min_value, stats_max_value, compression, encodings "
        "FROM parquet_metadata(?) ORDER BY row_group_id, column_id", [str(path)]
    ).fetchall()
    assert len(reader_rows) == 2 * len(SCHEMA)
    for g in range(2):
        for i, field in enumerate(SCHEMA):
            col = metadata.row_group(g).column(i)
            stats = col.statistics
            values = [r[field.name] for r in rows[g * 65:(g + 1) * 65]]
            nulls = values.count(None)
            expected_codec = "ZSTD" if compressed else "UNCOMPRESSED"
            dg, name, dn, dmin, dmax, codec, enc = reader_rows[g * len(SCHEMA) + i]
            assert (dg, name, dn, codec) == (g, field.name, nulls, expected_codec)
            assert stats.null_count == nulls and col.compression == expected_codec
            assert ("RLE_DICTIONARY" in enc) == ("RLE_DICTIONARY" in col.encodings)
            ordered = [v for v in values if v is not None
                       and not (isinstance(v, float) and math.isnan(v))]
            if not ordered or field.name == "blob":
                assert not stats.has_min_max
                assert dmin is None and dmax is None
                continue
            low, high = min(ordered), max(ordered)
            if isinstance(low, float):
                low = -0.0 if low == 0.0 else low
                high = 0.0 if high == 0.0 else high
            assert_value(stats.min, low, (path, g, field.name, "min"))
            assert_value(stats.max, high, (path, g, field.name, "max"))
            for raw, expected in ((dmin, low), (dmax, high)):
                # DuckDB's finite numeric statistics omit infinite bounds.
                if isinstance(expected, float) and math.isinf(expected):
                    assert raw is None
                    continue
                assert raw is not None
                cast = connection.execute(
                    f"SELECT CAST(? AS {duck_type(field.name)})", [raw]
                ).fetchone()[0]
                assert_value(cast, expected, (path, g, field.name, "DuckDB bound"))


def verify_flat(path, compressed):
    expected = [reference(i) for i in range(130)]
    parquet = pq.ParquetFile(path)
    assert parquet.schema_arrow.remove_metadata() == SCHEMA
    assert parquet.metadata.metadata[b"parquet.fixture"] == b"flat"
    assert parquet.metadata.num_row_groups == 2 and parquet.metadata.num_rows == len(expected)
    arrow = parquet.read().to_pylist()
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    relation = connection.from_parquet(str(path))
    assert relation.columns == SCHEMA.names
    assert list(map(str, relation.types)) == [duck_type(name) for name in SCHEMA.names]
    duck = [dict(zip(SCHEMA.names, row, strict=True)) for row in relation.fetchall()]
    assert len(arrow) == len(duck) == len(expected)
    for source in (arrow, duck):
        for index, (actual, goal) in enumerate(zip(source, expected, strict=True)):
            for name in SCHEMA.names:
                assert_value(actual[name], goal[name], (path, index, name))
    check_reader_stats(path, parquet.metadata, expected, connection, compressed)
    dataset = ds.dataset(path, format="parquet")
    expressions = [
        ("i BETWEEN 67 AND 95", (ds.field("i") >= 67) & (ds.field("i") <= 95),
         lambda r: 67 <= r["i"] <= 95),
        ("label = ''", ds.field("label") == "", lambda r: r["label"] == ""),
        ("x_alt IS NULL", ds.field("x_alt").is_null(), lambda r: r["x_alt"] is None),
        ("u > 18446744073709551600", ds.field("u") > pa.scalar(18446744073709551600, pa.uint64()),
         lambda r: r["u"] > 18446744073709551600),
        ("event_us < TIMESTAMPTZ '1970-01-01 00:00:00+00'", ds.field("event_us") < EPOCH,
         lambda r: r["event_us"] < EPOCH),
    ]
    for sql, expression, oracle in expressions:
        ids = [r["i"] for r in expected if oracle(r)]
        assert dataset.to_table(columns=["i"], filter=expression)["i"].to_pylist() == ids
        assert [row[0] for row in relation.filter(sql).project("i").order("i").fetchall()] == ids
    fragment = next(dataset.get_fragments())
    groups = fragment.split_by_row_group(filter=expressions[0][1])
    assert [item.row_groups[0].id for item in groups] == [1], "range filter did not prune group 0"
    check_pages(path, compressed)
    print(f"{path.name}: 130 rows, 2 groups, values, statistics, pages and predicates agree")


def data_page_payload(path, column_index, compressed):
    data = path.read_bytes()
    parquet = pq.ParquetFile(path)
    column = parquet.metadata.row_group(0).column(column_index)
    position = column.data_page_offset
    header, used = decode_struct(data[position:position + 128])
    assert header[1] == 0
    payload = data[position + used:position + used + header[3]]
    if compressed:
        payload = zstd.ZstdDecompressor().decompress(payload)
    assert len(payload) == header[2]
    return header, payload


def check_hybrid(path, compressed):
    expected = [{"run": (i // 512) % 2,
                 "run_alt": None if i % 16 == 15 else (i // 512) % 2}
                for i in range(1024)]
    parquet = pq.ParquetFile(path)
    assert parquet.metadata.num_row_groups == 1 and parquet.metadata.num_rows == 1024
    assert parquet.read().to_pylist() == expected
    connection = duckdb.connect()
    rows = connection.execute("SELECT run, run_alt FROM read_parquet(?)", [str(path)]).fetchall()
    assert rows == [(row["run"], row["run_alt"]) for row in expected]
    for column_index in range(2):
        column = parquet.metadata.row_group(0).column(column_index)
        assert column.compression == ("ZSTD" if compressed else "UNCOMPRESSED")
        assert "RLE_DICTIONARY" in column.encodings
    _, payload = data_page_payload(path, 0, compressed)
    assert payload == b"\x01\x80\x08\x00\x80\x08\x01"
    print(f"{path.name}: 1024 rows decode in both readers and the required column uses two repeated runs")


def check_zstd_levels(root):
    expected = [{"value": i // 4} for i in range(8)]
    for level in range(1, 20):
        path = root / f"zstd-level-{level}.parquet"
        parquet = pq.ParquetFile(path)
        assert parquet.metadata.num_row_groups == 1 and parquet.metadata.num_rows == 8
        assert parquet.metadata.row_group(0).column(0).compression == "ZSTD"
        assert parquet.read().to_pylist() == expected
        connection = duckdb.connect()
        assert connection.execute("SELECT value FROM read_parquet(?)", [str(path)]).fetchall() == [
            (row["value"],) for row in expected
        ]
    print("zstd levels 1..19: every nonempty group decodes in DuckDB and PyArrow")


def shipment(i):
    """The columns of tools/interop/main.hirsel's shipment(i), derived by hand
    from the layout rules in layout.hirsel."""
    size = ("Small", None, None, None) if i % 3 == 0 else (
        ("Crate", i, 65535, None) if i % 3 == 1 else ("Custom", None, None, f"c{i}"))
    return {
        "id": 2**64 - 1 - i,
        "weight": 0.5 + i,
        "label": f"ship-{i}",
        "note": None if i % 4 == 0 else f"n{i}",
        "size.$tag": size[0],
        "size.Crate.0": size[1],
        "size.Crate.1": size[2],
        "size.Custom.0": size[3],
        "outcome.$tag": "Ok" if i % 2 == 0 else "Error",
        "outcome.Ok.0": -1000 * i if i % 2 == 0 else None,
        "outcome.Error.0": None if i % 2 == 0 else f"e{i}",
        "tags": json.dumps([f"t{t}" for t in range(i % 3)], separators=(",", ":")),
        "dims.0": i % 256,
        "dims.1": -9000000000 - i,
    }


TYPED_SCHEMA = pa.schema([
    pa.field("id", pa.uint64(), nullable=False),
    pa.field("weight", pa.float32(), nullable=False),
    pa.field("label", pa.string(), nullable=False),
    pa.field("note", pa.string()),
    pa.field("size.$tag", pa.string(), nullable=False),
    pa.field("size.Crate.0", pa.uint16()),
    pa.field("size.Crate.1", pa.uint16()),
    pa.field("size.Custom.0", pa.string()),
    pa.field("outcome.$tag", pa.string(), nullable=False),
    pa.field("outcome.Ok.0", pa.int32()),
    pa.field("outcome.Error.0", pa.string()),
    pa.field("tags", pa.string(), nullable=False),
    pa.field("dims.0", pa.uint8(), nullable=False),
    pa.field("dims.1", pa.int64(), nullable=False),
])


def check_typed(path):
    expected = [shipment(i) for i in range(100)]
    parquet = pq.ParquetFile(path)
    assert parquet.metadata.metadata[b"parquet.fixture"] == b"typed"
    assert parquet.schema_arrow.remove_metadata() == TYPED_SCHEMA, parquet.schema_arrow
    assert parquet.metadata.num_row_groups == 3 and parquet.metadata.num_rows == 100
    arrow = parquet.read().to_pylist()
    for index, (actual, goal) in enumerate(zip(arrow, expected, strict=True)):
        for name in TYPED_SCHEMA.names:
            assert_value(actual[name], goal[name], (path.name, index, name))
    connection = duckdb.connect()
    names = ", ".join(f'"{name}"' for name in TYPED_SCHEMA.names)
    duck = connection.execute(f"SELECT {names} FROM read_parquet(?)", [str(path)]).fetchall()
    for index, (row, goal) in enumerate(zip(duck, expected, strict=True)):
        for name, value in zip(TYPED_SCHEMA.names, row, strict=True):
            assert_value(value, goal[name], (path.name, "duckdb", index, name))
    totals = connection.execute(
        'SELECT "size.$tag", count(*), sum(CAST(json_array_length(tags) AS BIGINT)) '
        'FROM read_parquet(?) GROUP BY 1 ORDER BY 1', [str(path)]).fetchall()
    want = {}
    for row in expected:
        count, tags = want.get(row["size.$tag"], (0, 0))
        want[row["size.$tag"]] = (count + 1, tags + len(json.loads(row["tags"])))
    assert totals == [(tag, *want[tag]) for tag in sorted(want)], totals
    print("typed.parquet: 100 typed rows in 3 streamed groups agree in PyArrow and DuckDB, "
          "including sum tags, Result payloads and JSON lists")


FOREIGN_SCHEMA = pa.schema([
    pa.field("id", pa.uint64(), nullable=False),
    pa.field("small", pa.int16()),
    pa.field("tiny", pa.uint8(), nullable=False),
    pa.field("ratio", pa.float32()),
    pa.field("score", pa.float64(), nullable=False),
    pa.field("name", pa.string()),
    pa.field("blob", pa.binary()),
    pa.field("flag", pa.bool_()),
    pa.field("at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("big", pa.int64(), nullable=False),
    pa.field("word", pa.uint32()),
    pa.field("day", pa.date32()),
    pa.field("cost", pa.decimal128(15, 2)),
])
UNTYPED = 2  # The last columns have no field in the typed Foreign record.
ROWS = 1000
GROUP = 300


def foreign_table():
    specials = [math.nan, math.inf, -math.inf, -0.0, 0.0, 5e-324, 1.7976931348623157e308]
    columns = {
        "id": [i for i in range(ROWS)],
        "small": [None if i % 7 == 3 else (i * 37) % 65536 - 32768 for i in range(ROWS)],
        "tiny": [i % 256 for i in range(ROWS)],
        "ratio": [None if i % 5 == 0 else struct.unpack("<f", struct.pack("<f", i / 8))[0]
                  for i in range(ROWS)],
        "score": [specials[i] if i < len(specials) else i * 0.25 - 100 for i in range(ROWS)],
        "name": [None if i % 3 == 0 else ("海-" if i % 2 else "name-") + str(i % 13)
                 for i in range(ROWS)],
        "blob": [None if i % 11 == 0 else bytes([i % 256, 0, 255]) * (i % 4) for i in range(ROWS)],
        "flag": [None if i % 4 == 1 else i % 3 == 0 for i in range(ROWS)],
        "at": [EPOCH + dt.timedelta(microseconds=1_700_000_000_000_000 + i * 1000 - 5)
               for i in range(ROWS)],
        "big": [-(2**63) if i == 1 else (2**63 - 1 if i == 2 else i * -1000000007)
                for i in range(ROWS)],
        "word": [None if i % 6 == 5 else (2**32 - 1 - i) for i in range(ROWS)],
        "day": [None if i % 9 == 4 else EPOCH.date() + dt.timedelta(days=i * 31 - 9000)
                for i in range(ROWS)],
        "cost": [None if i % 8 == 6 else decimal.Decimal(i * 7919 - 3_000_000).scaleb(-2)
                 for i in range(ROWS)],
    }
    return pa.table(columns, schema=FOREIGN_SCHEMA)


def foreign_variants():
    yield "arrow-no-stats", dict(
        compression="NONE", write_statistics=False, row_group_size=GROUP, store_decimal_as_integer=True)
    for compression in ("NONE", "SNAPPY", "GZIP", "ZSTD"):
        for version in ("1.0", "2.0"):
            for dictionary in (True, False):
                name = f"arrow-{compression.lower()}-v{version[0]}-{'dict' if dictionary else 'plain'}"
                yield name, dict(compression=compression, data_page_version=version,
                                 use_dictionary=dictionary, row_group_size=GROUP,
                                 store_decimal_as_integer=True,
                                 data_page_size=2048, write_statistics=True)


def generate(root):
    out = root / "foreign"
    out.mkdir(parents=True, exist_ok=True)
    table = foreign_table()
    half = [None, -0., 0., 2.**-24, 65504., -1.5, math.nan, math.inf, -math.inf]
    arrow = table.append_column("half", pa.array([half[i % len(half)] for i in range(ROWS)],
                                                 type=pa.float16()))
    names = []
    for name, options in foreign_variants():
        pq.write_table(arrow, out / f"{name}.parquet", **options)
        names.append(f"{name}.parquet")
    # PyArrow gives the chunks of an empty group no page and offset zero.
    with pq.ParquetWriter(out / "arrow-empty-group.parquet", table.schema, use_dictionary=False,
                          store_decimal_as_integer=True) as writer:
        for part in (table[:GROUP], table[:0], table[GROUP:]):
            writer.write_table(part)
    names.append("arrow-empty-group.parquet")
    connection = duckdb.connect()
    connection.execute("SET TimeZone = 'UTC'")
    connection.register("source", table)
    for codec in ("uncompressed", "snappy", "zstd", "gzip"):
        name = f"duckdb-{codec}.parquet"
        connection.execute(
            f"COPY (SELECT * FROM source ORDER BY id) TO '{out / name}' "
            f"(FORMAT parquet, COMPRESSION {codec}, ROW_GROUP_SIZE {GROUP})")
        names.append(name)
    (out / "list.txt").write_text("".join(f"{name}\n" for name in names))
    print(f"generated {len(names)} foreign files")


def undump(cell):
    if cell is None or isinstance(cell, bool):
        return cell
    (kind, value), = cell.items()
    match kind:
        case "i" | "u":
            return int(value)
        case "f":
            return struct.unpack("<d", struct.pack("<Q", int(value)))[0]
        case "t":
            return base64.b64decode(value).decode("utf-8")
        case "b":
            return base64.b64decode(value)
    raise AssertionError(kind)


def micros(value):
    return (value - EPOCH) // dt.timedelta(microseconds=1)


def as_cells(row):
    out = dict(row)
    out["at"] = micros(row["at"])
    out["day"] = None if row["day"] is None else (row["day"] - EPOCH.date()).days
    out["cost"] = None if row["cost"] is None else int(row["cost"].scaleb(2))
    return list(out.values())


KINDS = {"id": "uint64", "small": "int16", "tiny": "uint8", "ratio": "float", "score": "double",
         "name": "text", "blob": "blob", "flag": "bool", "at": "micros", "big": "int64",
         "word": "uint32", "half": "float16", "day": "int32 days", "cost": "int64 scale 2"}


REQUIRED_IN_FOREIGN = ("id", "tiny", "score", "at", "big")


def check_foreign(root):
    out = root / "foreign"
    names = out.joinpath("list.txt").read_text().split()
    assert len(names) == 22, names
    for name in names:
        path = out / name
        assert not root.joinpath(f"dump-{name}.refused").exists(), f"Hirsel refused {name}"
        dump = json.loads(root.joinpath(f"dump-{name}.json").read_text())
        parquet = pq.ParquetFile(path)
        fields = [(base64.b64decode(n).decode(), kind, nullable) for n, kind, nullable in dump["fields"]]
        columns = FOREIGN_SCHEMA.names
        if name.startswith("arrow-") and name != "arrow-empty-group.parquet":
            columns.append("half")
        assert [f[0] for f in fields] == columns, (name, fields)
        for field_name, kind, nullable in fields:
            assert kind == KINDS[field_name], (name, field_name, kind)
            assert nullable == parquet.schema_arrow.field(field_name).nullable, (name, field_name)
        rows = [as_cells(r) for r in parquet.read().to_pylist()]
        assert len(dump["rows"]) == len(rows) == ROWS, name
        for index, (got, want) in enumerate(zip(dump["rows"], rows, strict=True)):
            for column, (g, w) in enumerate(zip(got, want, strict=True)):
                assert_value(undump(g), w, (name, index, columns[column]))
        # Typed Foreign values: `at` widens from Micros to i64, every other
        # field reads at its own width.
        # Widen refuses a file column that is optional where Foreign requires
        # it; only then is the file read Checked.
        loosened = any(parquet.schema_arrow.field(n).nullable for n in REQUIRED_IN_FOREIGN)
        assert dump["mode"] == ("checked" if loosened else "widen"), (name, dump["mode"])
        assert len(dump["typed"]) == ROWS, name
        for index, (got, want) in enumerate(zip(dump["typed"], rows, strict=True)):
            for column, (g, w) in enumerate(zip(got, want[:len(FOREIGN_SCHEMA) - UNTYPED], strict=True)):
                assert_value(undump(g), w, (name, "typed", index, FOREIGN_SCHEMA.names[column]))
        # id >= 500: ids are 0..999 in order, so the groups whose statistics
        # put them wholly below 500 are skipped and never fetched.
        selected = [[undump(a), undump(b)] for a, b in dump["selected"]]
        assert selected == [[r[0], r[5]] for r in rows if r[0] >= 500], name
        assert dump["matching"] == [r[0] for r in rows if r[4] >= 0 or r[3] is None or r[3] < 1], name
        metadata = parquet.metadata
        # A group without min/max (DuckDB omits it for UBIGINT) must be read.
        def wholly_below(g):
            stats = metadata.row_group(g).column(0).statistics
            return stats is not None and stats.has_min_max and stats.max < 500
        below = [g for g in range(metadata.num_row_groups) if wholly_below(g)]
        assert dump["skipped"] == below, (name, dump["skipped"], below)
        kept = [g for g in range(metadata.num_row_groups) if g not in below]
        expected_bytes = 0
        for g in kept:
            for c in (0, 5):
                expected_bytes += metadata.row_group(g).column(c).total_compressed_size
        assert dump["fetched"] == expected_bytes, (name, dump["fetched"], expected_bytes)
    print(f"{len(names)} PyArrow/DuckDB files (none, snappy, gzip, zstd; v1, v2; dictionary, plain): "
          "every cell, typed value, projection, skipped group and fetched byte agrees")


def check_half(path):
    data = path.read_bytes()
    length = struct.unpack_from("<I", data, len(data) - 8)[0]
    footer, used = decode_struct(data[-8-length:-8])
    assert used == length and footer[7] == [{1: {}}, {1: {}}]
    for leaf in footer[2][1:]:
        assert leaf[1] == 7 and leaf[2] == 2 and leaf[10] == {15: {}} and 6 not in leaf
    plain, dictionary = [chunk[3] for chunk in footer[4][0][1]]
    assert 11 not in plain and 8 in dictionary[2] and 11 in dictionary
    assert plain[12] == {3: 0, 5: b"\xff\x00", 6: b"\x00\x80", 9: 0}
    assert dictionary[12] == {3: 64, 5: b"\x00\x00", 6: b"\x00\x80", 9: 64}
    rows = pq.ParquetFile(path).read().to_pylist()
    assert len(rows) == 256
    for i, row in enumerate(rows):
        assert_value(row["plain"], i * 2.**-24, i)
        assert_value(row["dict"], [-0., 0., math.nan, None][i % 4], i)
    print("half.parquet: PyArrow values, plain and dictionary pages, binary16 bounds and NaN counts agree")


def check_floating(path):
    data = path.read_bytes()
    length = struct.unpack_from("<I", data, len(data) - 8)[0]
    footer, used = decode_struct(data[-8-length:-8])
    assert used == length and footer[7] == [{1: {}}, {1: {}}]
    rows = pq.ParquetFile(path).read().to_pylist()
    expected = [1., 3., 2., 1., math.nan, -math.inf, math.inf, math.nan,
                *([math.nan] * 4), -0., 0., -0., 0., math.nan, *([None] * 7)]
    assert len(footer[4]) == 6 and len(rows) == len(expected)
    for index, row in enumerate(rows):
        for value in row.values():
            assert_value(value, expected[index], index)
    for index, group in enumerate(footer[4]):
        values = expected[index * 4:index * 4 + 4]
        numbers = [v for v in values if v is not None and not math.isnan(v)]
        for chunk, fmt in zip(group[1], ("<f", "<d"), strict=True):
            stats = chunk[3][12]
            assert stats[3] == values.count(None)
            assert stats[9] == len(values) - len(numbers) - stats[3]
            if numbers:
                assert stats[6] == struct.pack(fmt, min(numbers) or -0.)
                assert stats[5] == struct.pack(fmt, max(numbers) or 0.)
            else:
                assert 5 not in stats and 6 not in stats


def check(root):
    files = {path.name for path in root.glob("*.parquet")}
    assert files == {
        "half.parquet", "floating.parquet", "plain.parquet", "zstd.parquet", "zstd-wide-input.parquet", "hybrid.parquet",
        "hybrid-zstd.parquet", "typed.parquet",
        *{f"zstd-level-{level}.parquet" for level in range(1, 20)}
    }, files
    check_half(root / "half.parquet")
    check_floating(root / "floating.parquet")
    verify_flat(root / "plain.parquet", compressed=False)
    verify_flat(root / "zstd.parquet", compressed=True)
    verify_flat(root / "zstd-wide-input.parquet", compressed=True)
    check_hybrid(root / "hybrid.parquet", compressed=False)
    check_hybrid(root / "hybrid-zstd.parquet", compressed=True)
    check_zstd_levels(root)
    check_typed(root / "typed.parquet")
    check_foreign(root)


FLAT_PHYSICAL = {"BOOLEAN", "INT32", "INT64", "FLOAT", "DOUBLE", "BYTE_ARRAY"}
FLAT_CONVERTED = {"NONE", "UTF8", "JSON", "ENUM", "TIMESTAMP_MICROS",
                  *(f"{sign}INT_{bits}" for sign in ("", "U") for bits in (8, 16, 32, 64))}
UNITS = {("INT32", "DATE"), ("INT32", "DECIMAL"), ("INT64", "DECIMAL")}
# PyArrow 22 ends the column at the first empty page. data/empty_data_pages.md gives the values.
DESCRIBED = {name: "int64\ti1\ti2\ti3\n"
             for name in ("empty_data_pages_v1.parquet", "empty_data_pages_v2.parquet")}


def cell_text(value):
    match value:
        case None:
            return "-"
        case bool() | int():
            return f"i{int(value)}"
        case float() if math.isnan(value):
            return "f9221120237041090560"  # Hirsel has one NaN
        case float():
            return f"f{struct.unpack('<Q', struct.pack('<d', value))[0]}"
        case str():
            return "b" + value.encode().hex()
        case bytes():
            return "b" + value.hex()
        case dt.datetime():
            return f"i{micros(value if value.tzinfo else value.replace(tzinfo=dt.timezone.utc))}"
        case dt.date():
            return f"i{(value - EPOCH.date()).days}"
        case decimal.Decimal():
            return f"i{int(value.scaleb(-value.as_tuple().exponent))}"
    raise AssertionError(type(value))


def corpus(suite):
    out = suite / "expected"
    out.mkdir(exist_ok=True)
    for path in sorted((suite / "data").glob("*.parquet")):
        text = DESCRIBED.get(path.name)
        if text is None:
            text = ""
            try:
                parquet = pq.ParquetFile(path)
            except OSError as error:
                print(f"{path.name}: PyArrow refuses it: {error}")
                (out / f"{path.name}.txt").write_text(text)
                continue
            for index in range(parquet.metadata.num_columns):
                column = parquet.metadata.schema.column(index)
                half = (column.physical_type == "FIXED_LEN_BYTE_ARRAY" and column.length == 2
                        and column.logical_type.type == "FLOAT16")
                if (column.max_repetition_level or "." in column.path
                        or column.physical_type not in FLAT_PHYSICAL and not half
                        or column.converted_type not in FLAT_CONVERTED
                        and (column.physical_type, column.converted_type) not in UNITS):
                    continue
                try:
                    cells = parquet.read(columns=[column.path]).column(0).to_pylist()
                except OSError as error:
                    print(f"{path.name} {column.path}: PyArrow refuses it: {error}")
                    continue
                text += "\t".join([column.path, *map(cell_text, cells)]) + "\n"
        (out / f"{path.name}.txt").write_text(text)


if __name__ == "__main__":
    mode, directory = sys.argv[1], Path(sys.argv[2])
    {"generate": generate, "check": check, "corpus": corpus}[mode](directory)
