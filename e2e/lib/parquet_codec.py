"""Pure-Python Parquet (Thrift Compact Protocol + Zstd) reader and writer.

Produces genuine PAR1 + Zstd Parquet files compatible with arrow-rs (`parquet` 60.2)
and supports reading both UNCOMPRESSED and ZSTD files (PLAIN & RLE_DICTIONARY)
for pre-Rust fallback inspection in --self-test mode.
"""

from __future__ import annotations

import datetime as dt
import math
import struct
from pathlib import Path
from typing import Any

import zstandard as zstd

# Parquet Thrift enum constants (from apache/parquet-format parquet.thrift)
TYPE_BOOLEAN = 0
TYPE_INT32 = 1
TYPE_INT64 = 2
TYPE_FLOAT = 4
TYPE_DOUBLE = 5
TYPE_BYTE_ARRAY = 6

REP_REQUIRED = 0
REP_OPTIONAL = 1
REP_REPEATED = 2

CONVERTED_UTF8 = 0
CONVERTED_DATE = 6
CONVERTED_TIMESTAMP_MICROS = 10

ENCODING_PLAIN = 0
ENCODING_PLAIN_DICTIONARY = 2
ENCODING_RLE = 3
ENCODING_BIT_PACKED = 4
ENCODING_RLE_DICTIONARY = 8

CODEC_UNCOMPRESSED = 0
CODEC_SNAPPY = 1
CODEC_GZIP = 2
CODEC_LZO = 3
CODEC_BROTLI = 4
CODEC_LZ4 = 5
CODEC_ZSTD = 6
CODEC_LZ4_RAW = 7

CODEC_NAMES = {
    CODEC_UNCOMPRESSED: "UNCOMPRESSED",
    CODEC_SNAPPY: "SNAPPY",
    CODEC_GZIP: "GZIP",
    CODEC_LZO: "LZO",
    CODEC_BROTLI: "BROTLI",
    CODEC_LZ4: "LZ4",
    CODEC_ZSTD: "ZSTD",
    CODEC_LZ4_RAW: "LZ4_RAW",
}

PAGE_DATA = 0
PAGE_INDEX = 1
PAGE_DICTIONARY = 2
PAGE_DATA_V2 = 3

# Thrift Compact Protocol type tags
CT_STOP = 0
CT_BOOL_TRUE = 1
CT_BOOL_FALSE = 2
CT_BYTE = 3
CT_I16 = 4
CT_I32 = 5
CT_I64 = 6
CT_DOUBLE = 7
CT_BINARY = 8
CT_LIST = 9
CT_SET = 10
CT_MAP = 11
CT_STRUCT = 12


# ---------------------------------------------------------------------------
# Thrift Compact Protocol Encoder / Decoder
# ---------------------------------------------------------------------------


def _encode_uvarint(val: int) -> bytes:
    out = bytearray()
    v = val & 0xFFFFFFFFFFFFFFFF
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v)
    return bytes(out)


def _zigzag_encode(n: int) -> int:
    return (n << 1) ^ (-1 if n < 0 else 0)


def _zigzag_decode(n: int) -> int:
    return (n >> 1) ^ -(n & 1)


class _CompactWriter:
    def __init__(self) -> None:
        self.buf = bytearray()
        self._last_field_stack: list[int] = [0]

    def write_field_header(self, field_id: int, ctype: int) -> None:
        last = self._last_field_stack[-1]
        delta = field_id - last
        if 0 < delta <= 15:
            self.buf.append((delta << 4) | ctype)
        else:
            self.buf.append(ctype)
            self.buf.extend(_encode_uvarint(_zigzag_encode(field_id)))
        self._last_field_stack[-1] = field_id

    def begin_struct(self) -> None:
        self._last_field_stack.append(0)

    def end_struct(self) -> None:
        self.buf.append(CT_STOP)
        self._last_field_stack.pop()

    def write_bool_field(self, field_id: int, val: bool) -> None:
        self.write_field_header(field_id, CT_BOOL_TRUE if val else CT_BOOL_FALSE)

    def write_i32_field(self, field_id: int, val: int) -> None:
        self.write_field_header(field_id, CT_I32)
        self.buf.extend(_encode_uvarint(_zigzag_encode(val)))

    def write_i64_field(self, field_id: int, val: int) -> None:
        self.write_field_header(field_id, CT_I64)
        self.buf.extend(_encode_uvarint(_zigzag_encode(val)))

    def write_string_field(self, field_id: int, val: str) -> None:
        raw = val.encode("utf-8")
        self.write_field_header(field_id, CT_BINARY)
        self.buf.extend(_encode_uvarint(len(raw)))
        self.buf.extend(raw)

    def write_list_header(self, field_id: int, elem_ctype: int, count: int) -> None:
        self.write_field_header(field_id, CT_LIST)
        if count < 15:
            self.buf.append((count << 4) | elem_ctype)
        else:
            self.buf.append(0xF0 | elem_ctype)
            self.buf.extend(_encode_uvarint(count))

    def write_i32_list(self, field_id: int, values: list[int]) -> None:
        self.write_list_header(field_id, CT_I32, len(values))
        for v in values:
            self.buf.extend(_encode_uvarint(_zigzag_encode(v)))

    def write_string_list(self, field_id: int, values: list[str]) -> None:
        self.write_list_header(field_id, CT_BINARY, len(values))
        for s in values:
            raw = s.encode("utf-8")
            self.buf.extend(_encode_uvarint(len(raw)))
            self.buf.extend(raw)


class _CompactReader:
    def __init__(self, data: bytes | memoryview, pos: int = 0) -> None:
        self.data = data
        self.pos = pos

    def read_u8(self) -> int:
        b = self.data[self.pos]
        self.pos += 1
        return b

    def read_uvarint(self) -> int:
        shift = 0
        res = 0
        while True:
            b = self.data[self.pos]
            self.pos += 1
            res |= (b & 0x7F) << shift
            if not (b & 0x80):
                return res
            shift += 7

    def read_zigzag(self) -> int:
        return _zigzag_decode(self.read_uvarint())

    def read_value(self, ctype: int) -> Any:
        if ctype == CT_BOOL_TRUE:
            return True
        if ctype == CT_BOOL_FALSE:
            return False
        if ctype == CT_BYTE:
            b = self.read_u8()
            return b - 256 if b >= 128 else b
        if ctype in (CT_I16, CT_I32, CT_I64):
            return self.read_zigzag()
        if ctype == CT_DOUBLE:
            raw = bytes(self.data[self.pos : self.pos + 8])
            self.pos += 8
            return struct.unpack("<d", raw)[0]
        if ctype == CT_BINARY:
            n = self.read_uvarint()
            raw = bytes(self.data[self.pos : self.pos + n])
            self.pos += n
            return raw
        if ctype in (CT_LIST, CT_SET):
            hdr = self.read_u8()
            size = (hdr >> 4) & 0x0F
            elem_type = hdr & 0x0F
            if size == 15:
                size = self.read_uvarint()
            out = []
            for _ in range(size):
                if elem_type == CT_BOOL_TRUE or elem_type == CT_BOOL_FALSE:
                    out.append(self.read_u8() == 1)
                else:
                    out.append(self.read_value(elem_type))
            return out
        if ctype == CT_MAP:
            size = self.read_uvarint()
            if size == 0:
                return {}
            kv = self.read_u8()
            ktype = (kv >> 4) & 0x0F
            vtype = kv & 0x0F
            out_map = {}
            for _ in range(size):
                k = self.read_value(ktype)
                v = self.read_value(vtype)
                out_map[k] = v
            return out_map
        if ctype == CT_STRUCT:
            return self.read_struct()
        raise ValueError(f"Unsupported Thrift Compact type: {ctype}")

    def read_struct(self) -> dict[int, Any]:
        fields: dict[int, Any] = {}
        last_id = 0
        while True:
            hdr = self.read_u8()
            if hdr == CT_STOP:
                break
            ctype = hdr & 0x0F
            delta = (hdr >> 4) & 0x0F
            if delta == 0:
                field_id = self.read_zigzag()
            else:
                field_id = last_id + delta
            last_id = field_id
            fields[field_id] = self.read_value(ctype)
        return fields


# ---------------------------------------------------------------------------
# Date / Timestamp Helpers
# ---------------------------------------------------------------------------

_EPOCH_DATE = dt.date(1970, 1, 1)
_EPOCH_DT = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)


def _to_date32(val: Any) -> int:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, dt.datetime):
        return (val.date() - _EPOCH_DATE).days
    if isinstance(val, dt.date):
        return (val - _EPOCH_DATE).days
    if isinstance(val, str):
        parsed = dt.date.fromisoformat(val[:10])
        return (parsed - _EPOCH_DATE).days
    raise TypeError(f"Unsupported Date32 value: {val!r}")


def _from_date32(days: int) -> str:
    return (_EPOCH_DATE + dt.timedelta(days=days)).isoformat()


def _to_timestamp_micros(val: Any) -> int:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, dt.datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=dt.timezone.utc)
        else:
            val = val.astimezone(dt.timezone.utc)
        delta = val - _EPOCH_DT
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    if isinstance(val, str):
        s = val.strip()
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        parsed = dt.datetime.fromisoformat(s)
        return _to_timestamp_micros(parsed)
    raise TypeError(f"Unsupported Timestamp value: {val!r}")


def _from_timestamp_micros(micros: int) -> str:
    secs, rem = divmod(micros, 1_000_000)
    ts = _EPOCH_DT + dt.timedelta(seconds=secs, microseconds=rem)
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# ---------------------------------------------------------------------------
# Parquet Type Mapping & Writing
# ---------------------------------------------------------------------------


def _parse_schema_type(data_type: str) -> tuple[int, int | None, str]:
    """Return (physical_type, converted_type, logical_kind)."""
    if data_type == "Utf8":
        return TYPE_BYTE_ARRAY, CONVERTED_UTF8, "string"
    if data_type == "Float64":
        return TYPE_DOUBLE, None, "none"
    if data_type == "Date32":
        return TYPE_INT32, CONVERTED_DATE, "date"
    if data_type == 'Timestamp(Microsecond, Some("UTC"))':
        return TYPE_INT64, CONVERTED_TIMESTAMP_MICROS, "timestamp_utc"
    if data_type == "Timestamp(Microsecond, None)":
        return TYPE_INT64, CONVERTED_TIMESTAMP_MICROS, "timestamp_naive"
    if data_type == "Int32":
        return TYPE_INT32, None, "none"
    if data_type == "Int64":
        return TYPE_INT64, None, "none"
    if data_type == "Boolean":
        return TYPE_BOOLEAN, None, "none"
    raise ValueError(f"Unsupported schema data_type: {data_type}")


def _encode_def_levels_rle(levels: list[int]) -> bytes:
    """Encode bit_width=1 definition levels using RLE runs + 4-byte LE length prefix."""
    out = bytearray()
    i = 0
    n = len(levels)
    while i < n:
        val = levels[i]
        j = i + 1
        while j < n and levels[j] == val:
            j += 1
        run_len = j - i
        out.extend(_encode_uvarint(run_len << 1))
        out.append(1 if val else 0)
        i = j
    return struct.pack("<I", len(out)) + bytes(out)


def _encode_plain_values(data_type: str, values: list[Any]) -> bytes:
    buf = bytearray()
    if data_type == "Utf8":
        for v in values:
            raw = str(v).encode("utf-8")
            buf.extend(struct.pack("<I", len(raw)))
            buf.extend(raw)
    elif data_type == "Float64":
        for v in values:
            fv = float(v)
            if not math.isfinite(fv):
                raise ValueError(f"Non-finite Float64: {v!r}")
            buf.extend(struct.pack("<d", fv))
    elif data_type == "Date32":
        for v in values:
            buf.extend(struct.pack("<i", _to_date32(v)))
    elif data_type.startswith("Timestamp(Microsecond"):
        for v in values:
            buf.extend(struct.pack("<q", _to_timestamp_micros(v)))
    elif data_type == "Int32":
        for v in values:
            buf.extend(struct.pack("<i", int(v)))
    elif data_type == "Int64":
        for v in values:
            buf.extend(struct.pack("<q", int(v)))
    elif data_type == "Boolean":
        byte_val = 0
        bit_pos = 0
        for v in values:
            if v:
                byte_val |= 1 << bit_pos
            bit_pos += 1
            if bit_pos == 8:
                buf.append(byte_val)
                byte_val = 0
                bit_pos = 0
        if bit_pos > 0:
            buf.append(byte_val)
    else:
        raise ValueError(f"Unsupported type for PLAIN encoding: {data_type}")
    return bytes(buf)


def _write_schema_element(
    w: _CompactWriter, name: str, data_type: str, nullable: bool
) -> None:
    phys_type, converted_type, logical_kind = _parse_schema_type(data_type)
    w.begin_struct()
    w.write_i32_field(1, phys_type)
    w.write_i32_field(3, REP_OPTIONAL if nullable else REP_REQUIRED)
    w.write_string_field(4, name)
    if converted_type is not None:
        w.write_i32_field(6, converted_type)
    if logical_kind == "string":
        w.write_field_header(10, CT_STRUCT)
        w.begin_struct()
        w.write_field_header(1, CT_STRUCT)
        w.begin_struct()
        w.end_struct()
        w.end_struct()
    elif logical_kind == "date":
        w.write_field_header(10, CT_STRUCT)
        w.begin_struct()
        w.write_field_header(6, CT_STRUCT)
        w.begin_struct()
        w.end_struct()
        w.end_struct()
    elif logical_kind in ("timestamp_utc", "timestamp_naive"):
        w.write_field_header(10, CT_STRUCT)
        w.begin_struct()
        w.write_field_header(8, CT_STRUCT)
        w.begin_struct()
        w.write_bool_field(1, logical_kind == "timestamp_utc")
        w.write_field_header(2, CT_STRUCT)
        w.begin_struct()
        w.write_field_header(2, CT_STRUCT)  # TimeUnit::MICROS
        w.begin_struct()
        w.end_struct()
        w.end_struct()
        w.end_struct()
        w.end_struct()
    w.end_struct()


def _write_page_header(
    num_values: int, uncompressed_size: int, compressed_size: int
) -> bytes:
    w = _CompactWriter()
    w.write_i32_field(1, PAGE_DATA)
    w.write_i32_field(2, uncompressed_size)
    w.write_i32_field(3, compressed_size)
    w.write_field_header(5, CT_STRUCT)
    w.begin_struct()
    w.write_i32_field(1, num_values)
    w.write_i32_field(2, ENCODING_PLAIN)
    w.write_i32_field(3, ENCODING_RLE)
    w.write_i32_field(4, ENCODING_RLE)
    w.end_struct()
    w.buf.append(CT_STOP)
    return bytes(w.buf)


def write_parquet(
    path: Path | str,
    columns: list[tuple[str, str, bool]],
    rows: list[dict[str, Any]],
    compression: str = "ZSTD",
) -> None:
    """Write a Parquet file conforming to Arrow/Parquet 60.2 schemas."""
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    codec_upper = compression.upper()
    if codec_upper == "ZSTD":
        codec_id = CODEC_ZSTD
        compressor = zstd.ZstdCompressor(level=3)
    elif codec_upper == "UNCOMPRESSED":
        codec_id = CODEC_UNCOMPRESSED
        compressor = None
    else:
        raise ValueError(f"Unsupported write compression: {compression}")

    file_buf = bytearray(b"PAR1")
    num_rows = len(rows)

    col_chunks_meta: list[dict[str, Any]] = []
    total_rg_uncompressed = 0

    if num_rows > 0:
        for col_name, data_type, nullable in columns:
            phys_type, _, _ = _parse_schema_type(data_type)
            def_levels: list[int] = []
            non_null_vals: list[Any] = []
            for row in rows:
                val = row.get(col_name)
                if val is None:
                    if not nullable:
                        raise ValueError(
                            f"Null value in non-nullable column '{col_name}'"
                        )
                    def_levels.append(0)
                else:
                    def_levels.append(1)
                    non_null_vals.append(val)

            uncompressed_payload = bytearray()
            if nullable:
                uncompressed_payload.extend(_encode_def_levels_rle(def_levels))
            uncompressed_payload.extend(_encode_plain_values(data_type, non_null_vals))

            uncompressed_bytes = bytes(uncompressed_payload)
            if compressor is not None:
                compressed_bytes = compressor.compress(uncompressed_bytes)
            else:
                compressed_bytes = uncompressed_bytes

            page_hdr = _write_page_header(
                num_values=num_rows,
                uncompressed_size=len(uncompressed_bytes),
                compressed_size=len(compressed_bytes),
            )

            data_page_offset = len(file_buf)
            file_buf.extend(page_hdr)
            file_buf.extend(compressed_bytes)

            total_uncomp = len(page_hdr) + len(uncompressed_bytes)
            total_comp = len(page_hdr) + len(compressed_bytes)
            total_rg_uncompressed += total_uncomp

            encodings = [ENCODING_PLAIN, ENCODING_RLE] if nullable else [ENCODING_PLAIN]
            col_chunks_meta.append(
                {
                    "name": col_name,
                    "phys_type": phys_type,
                    "encodings": encodings,
                    "codec": codec_id,
                    "num_values": num_rows,
                    "total_uncompressed_size": total_uncomp,
                    "total_compressed_size": total_comp,
                    "data_page_offset": data_page_offset,
                }
            )

    # Encode FileMetaData
    meta = _CompactWriter()
    meta.write_i32_field(1, 1)  # version = 1

    # field 2: schema (root + leaf columns)
    meta.write_list_header(2, CT_STRUCT, 1 + len(columns))
    meta.begin_struct()
    meta.write_string_field(4, "schema")
    meta.write_i32_field(5, len(columns))
    meta.end_struct()
    for col_name, data_type, nullable in columns:
        _write_schema_element(meta, col_name, data_type, nullable)

    meta.write_i64_field(3, num_rows)

    # field 4: row_groups
    if num_rows > 0:
        meta.write_list_header(4, CT_STRUCT, 1)
        meta.begin_struct()
        meta.write_list_header(1, CT_STRUCT, len(col_chunks_meta))
        for cm in col_chunks_meta:
            meta.begin_struct()
            meta.write_i64_field(2, cm["data_page_offset"])  # file_offset
            meta.write_field_header(3, CT_STRUCT)  # meta_data
            meta.begin_struct()
            meta.write_i32_field(1, cm["phys_type"])
            meta.write_i32_list(2, cm["encodings"])
            meta.write_string_list(3, [cm["name"]])
            meta.write_i32_field(4, cm["codec"])
            meta.write_i64_field(5, cm["num_values"])
            meta.write_i64_field(6, cm["total_uncompressed_size"])
            meta.write_i64_field(7, cm["total_compressed_size"])
            meta.write_i64_field(9, cm["data_page_offset"])
            meta.end_struct()
            meta.end_struct()
        meta.write_i64_field(2, total_rg_uncompressed)
        meta.write_i64_field(3, num_rows)
        meta.end_struct()
    else:
        meta.write_list_header(4, CT_STRUCT, 0)

    meta.write_string_field(6, "au-fuel-archive-e2e-parquet-codec")
    meta.buf.append(CT_STOP)

    meta_bytes = bytes(meta.buf)
    file_buf.extend(meta_bytes)
    file_buf.extend(struct.pack("<I", len(meta_bytes)))
    file_buf.extend(b"PAR1")

    out_path.write_bytes(bytes(file_buf))


# ---------------------------------------------------------------------------
# Parquet Reading (Metadata, Decompression, PLAIN & RLE_DICTIONARY)
# ---------------------------------------------------------------------------


def _schema_elem_to_type(elem: dict[int, Any]) -> str:
    phys = elem.get(1)
    converted = elem.get(6)
    logical = elem.get(10)

    if isinstance(logical, dict):
        if 1 in logical:
            return "Utf8"
        if 6 in logical:
            return "Date32"
        if 8 in logical:
            ts = logical[8]
            is_utc = bool(ts.get(1, False)) if isinstance(ts, dict) else False
            tz_part = 'Some("UTC")' if is_utc else "None"
            return f"Timestamp(Microsecond, {tz_part})"

    if phys == TYPE_BYTE_ARRAY and converted == CONVERTED_UTF8:
        return "Utf8"
    if phys == TYPE_DOUBLE:
        return "Float64"
    if phys == TYPE_INT32 and converted == CONVERTED_DATE:
        return "Date32"
    if phys == TYPE_INT64 and converted == CONVERTED_TIMESTAMP_MICROS:
        return "Timestamp(Microsecond, None)"
    if phys == TYPE_INT32:
        return "Int32"
    if phys == TYPE_INT64:
        return "Int64"
    if phys == TYPE_BOOLEAN:
        return "Boolean"
    if phys == TYPE_BYTE_ARRAY:
        return "Binary"
    return f"Unknown({phys})"


def _decompress_page(payload: bytes, codec: int, uncompressed_size: int) -> bytes:
    if codec == CODEC_UNCOMPRESSED:
        out = payload
    elif codec == CODEC_ZSTD:
        dctx = zstd.ZstdDecompressor()
        out = dctx.decompress(payload, max_output_size=max(uncompressed_size, 1024))
    else:
        raise ValueError(f"Unsupported compression codec id in fallback reader: {codec}")
    if len(out) != uncompressed_size:
        raise ValueError(
            f"Decompressed page size mismatch: got {len(out)}, expected {uncompressed_size}"
        )
    return out


def _read_uvarint_at(buf: bytes, pos: int) -> tuple[int, int]:
    shift = 0
    val = 0
    while True:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7


def _decode_rle_hybrid(
    buf: bytes, bit_width: int, count: int
) -> list[int]:
    """Decode Parquet RLE/bit-packed hybrid stream without 4-byte length prefix."""
    out: list[int] = []
    pos = 0
    byte_width = max(1, (bit_width + 7) // 8)
    mask = (1 << bit_width) - 1
    while len(out) < count and pos < len(buf):
        header, pos = _read_uvarint_at(buf, pos)
        if header & 1:
            # Bit-packed run of (header >> 1) * 8 values
            num_groups = header >> 1
            num_vals = num_groups * 8
            total_bits = num_vals * bit_width
            total_bytes = (total_bits + 7) // 8
            chunk = buf[pos : pos + total_bytes]
            pos += total_bytes
            bit_cursor = 0
            for _ in range(num_vals):
                val = 0
                for b_idx in range(bit_width):
                    abs_bit = bit_cursor + b_idx
                    byte_idx = abs_bit >> 3
                    bit_in_byte = abs_bit & 7
                    if byte_idx < len(chunk) and (chunk[byte_idx] >> bit_in_byte) & 1:
                        val |= 1 << b_idx
                bit_cursor += bit_width
                if len(out) < count:
                    out.append(val & mask)
        else:
            run_len = header >> 1
            val = int.from_bytes(buf[pos : pos + byte_width], "little")
            pos += byte_width
            take = min(run_len, count - len(out))
            out.extend([val & mask] * take)
    if len(out) < count:
        raise ValueError(f"Short RLE stream: decoded {len(out)} < {count}")
    return out


def _decode_plain_values(
    buf: bytes, data_type: str, count: int
) -> tuple[list[Any], int]:
    pos = 0
    out: list[Any] = []
    if data_type == "Utf8":
        for _ in range(count):
            (slen,) = struct.unpack_from("<I", buf, pos)
            pos += 4
            out.append(buf[pos : pos + slen].decode("utf-8"))
            pos += slen
    elif data_type == "Float64":
        for _ in range(count):
            (v,) = struct.unpack_from("<d", buf, pos)
            pos += 8
            out.append(v)
    elif data_type == "Date32":
        for _ in range(count):
            (days,) = struct.unpack_from("<i", buf, pos)
            pos += 4
            out.append(_from_date32(days))
    elif data_type.startswith("Timestamp(Microsecond"):
        for _ in range(count):
            (micros,) = struct.unpack_from("<q", buf, pos)
            pos += 8
            out.append(_from_timestamp_micros(micros))
    elif data_type == "Int32":
        for _ in range(count):
            (v,) = struct.unpack_from("<i", buf, pos)
            pos += 4
            out.append(v)
    elif data_type == "Int64":
        for _ in range(count):
            (v,) = struct.unpack_from("<q", buf, pos)
            pos += 8
            out.append(v)
    elif data_type == "Boolean":
        for idx in range(count):
            b = buf[pos + (idx >> 3)]
            out.append(bool((b >> (idx & 7)) & 1))
        pos += (count + 7) // 8
    else:
        raise ValueError(f"Unsupported type for decoding: {data_type}")
    return out, pos


def read_parquet_metadata_and_rows(
    path: Path | str,
    dump_rows: bool = False,
    max_rows: int | None = None,
) -> dict[str, Any]:
    """Read Parquet file metadata and optionally decode rows."""
    raw = Path(path).read_bytes()
    if len(raw) < 12 or raw[:4] != b"PAR1" or raw[-4:] != b"PAR1":
        raise ValueError(f"Invalid Parquet magic header/footer in {path}")

    (meta_len,) = struct.unpack_from("<I", raw, len(raw) - 8)
    meta_start = len(raw) - 8 - meta_len
    if meta_start < 4:
        raise ValueError(f"Corrupt Parquet metadata length {meta_len} in {path}")

    meta_reader = _CompactReader(raw, meta_start)
    file_meta = meta_reader.read_struct()

    schema_elems: list[dict[int, Any]] = file_meta.get(2, [])
    if not schema_elems:
        raise ValueError("Parquet FileMetaData has empty schema")

    # Flatten leaf schema elements (num_children absent or 0)
    schema_list: list[dict[str, Any]] = []
    for elem in schema_elems[1:]:
        if elem.get(5, 0) > 0:
            continue
        name = elem[4].decode("utf-8") if isinstance(elem[4], bytes) else str(elem[4])
        rep = elem.get(3, REP_OPTIONAL)
        nullable = rep != REP_REQUIRED
        dtype = _schema_elem_to_type(elem)
        schema_list.append({"name": name, "data_type": dtype, "nullable": nullable})

    num_rows = int(file_meta.get(3, 0))
    row_groups: list[dict[int, Any]] = file_meta.get(4, [])

    column_compressions: dict[str, str] = {}
    codec_set: set[str] = set()

    for rg in row_groups:
        for col_chunk in rg.get(1, []):
            cm = col_chunk.get(3, {})
            path_parts = [
                p.decode("utf-8") if isinstance(p, bytes) else str(p)
                for p in cm.get(3, [])
            ]
            col_name = ".".join(path_parts)
            codec_id = int(cm.get(4, CODEC_UNCOMPRESSED))
            codec_name = CODEC_NAMES.get(codec_id, f"UNKNOWN({codec_id})")
            codec_set.add(codec_name)
            prev = column_compressions.get(col_name)
            if prev is not None and prev != codec_name:
                column_compressions[col_name] = "MIXED"
            else:
                column_compressions[col_name] = codec_name

    if not codec_set:
        compression = "NONE"
    elif len(codec_set) == 1:
        compression = next(iter(codec_set))
    else:
        compression = "MIXED"

    rows_out: list[dict[str, Any]] = []
    if dump_rows and num_rows > 0:
        schema_by_name = {col["name"]: col for col in schema_list}
        for rg in row_groups:
            rg_num_rows = int(rg.get(3, 0))
            col_values: dict[str, list[Any]] = {}
            for col_chunk in rg.get(1, []):
                cm = col_chunk.get(3, {})
                path_parts = [
                    p.decode("utf-8") if isinstance(p, bytes) else str(p)
                    for p in cm.get(3, [])
                ]
                col_name = ".".join(path_parts)
                col_meta = schema_by_name[col_name]
                dtype = col_meta["data_type"]
                nullable = col_meta["nullable"]
                codec_id = int(cm.get(4, CODEC_UNCOMPRESSED))
                total_comp_size = int(cm.get(7, 0))
                dict_offset = cm.get(11)
                data_offset = int(cm.get(9, 0))
                start_offset = int(dict_offset) if dict_offset is not None else data_offset
                end_offset = start_offset + total_comp_size

                cursor = start_offset
                dictionary: list[Any] | None = None
                decoded_col: list[Any] = []

                while len(decoded_col) < rg_num_rows and cursor < end_offset:
                    hdr_reader = _CompactReader(raw, cursor)
                    page_hdr = hdr_reader.read_struct()
                    cursor = hdr_reader.pos
                    page_type = int(page_hdr[1])
                    uncomp_sz = int(page_hdr[2])
                    comp_sz = int(page_hdr[3])
                    comp_payload = raw[cursor : cursor + comp_sz]
                    cursor += comp_sz
                    page_bytes = _decompress_page(comp_payload, codec_id, uncomp_sz)

                    if page_type == PAGE_DICTIONARY:
                        dph = page_hdr[7]
                        n_dict = int(dph[1])
                        dictionary, _ = _decode_plain_values(page_bytes, dtype, n_dict)
                    elif page_type == PAGE_DATA:
                        dph = page_hdr[5]
                        n_vals = int(dph[1])
                        enc = int(dph[2])
                        p_cursor = 0
                        if nullable:
                            (def_len,) = struct.unpack_from("<I", page_bytes, p_cursor)
                            p_cursor += 4
                            def_levels = _decode_rle_hybrid(
                                page_bytes[p_cursor : p_cursor + def_len],
                                bit_width=1,
                                count=n_vals,
                            )
                            p_cursor += def_len
                        else:
                            def_levels = [1] * n_vals

                        non_null_count = sum(1 for d in def_levels if d == 1)
                        if enc == ENCODING_PLAIN:
                            vals, _ = _decode_plain_values(
                                page_bytes[p_cursor:], dtype, non_null_count
                            )
                        elif enc in (ENCODING_RLE_DICTIONARY, ENCODING_PLAIN_DICTIONARY):
                            if dictionary is None:
                                raise ValueError("Dictionary page missing before RLE_DICTIONARY")
                            if non_null_count == 0:
                                vals = []
                            else:
                                bw = page_bytes[p_cursor]
                                p_cursor += 1
                                if bw == 0:
                                    idxs = [0] * non_null_count
                                else:
                                    idxs = _decode_rle_hybrid(
                                        page_bytes[p_cursor:],
                                        bit_width=bw,
                                        count=non_null_count,
                                    )
                                vals = [dictionary[idx] for idx in idxs]
                        else:
                            raise ValueError(f"Unsupported page encoding: {enc}")

                        val_iter = iter(vals)
                        for dl in def_levels:
                            decoded_col.append(next(val_iter) if dl == 1 else None)
                    else:
                        raise ValueError(f"Unsupported page type: {page_type}")

                col_values[col_name] = decoded_col[:rg_num_rows]

            for r_idx in range(rg_num_rows):
                if max_rows is not None and len(rows_out) >= max_rows:
                    break
                row_obj = {
                    col["name"]: col_values[col["name"]][r_idx] for col in schema_list
                }
                rows_out.append(row_obj)
            if max_rows is not None and len(rows_out) >= max_rows:
                break

    return {
        "compression": compression,
        "column_compressions": column_compressions,
        "num_rows": num_rows,
        "schema": schema_list,
        "rows": rows_out,
    }
