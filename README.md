# parquet-bd

Pure-Blood, byte-slice Apache Parquet columnar reader (`namespace parquet_bd`) with Thrift
TCompactProtocol metadata decoding, row-group statistics pruning, and bounded allocation guards.

**Status:** early (alpha) · Blood 0.0.27 · `caps: []` (no host I/O) · zero `unsafe` · zero FFI.
Derived from Blood's Parquet reader with additional column materialization;
see [NOTICE.md](NOTICE.md) and [LICENSE](LICENSE).

## Install and verify

```sh
blood pkg add github:arobida/parquet-bd@v0.8.1 --name parquet_bd
```

From this repository, run `blood test`, `blood check` and `blood lint`.
The package contains 91 tests, including PyArrow fixtures and malformed-input
controls. It is a library, not a CLI. The only dependency is Blood's pure-Blood
`snappy` package; `package.lock` pins it to the 0.0.27 baseline.

## Usage

Callers supply the file bytes as a `[u8]` slice (for example, read or memory-mapped via
`std.sys.Fs` in the calling application). Only the requested columns' chunks are decoded.

```blood
fn sum_price_for_region(file: [u8], region_id: i64) -> parquet_bd.FilterSumResult fails { parquet_bd.Error } {
    let meta = parquet_bd.read_metadata_slice(file)?
    let region_col = parquet_bd.find_column(meta, "region")?
    let price_col = parquet_bd.find_column(meta, "price")?
    let preds: Vec<parquet_bd.Predicate> = Vec.new()
    preds.push(parquet_bd.Predicate {
        col_index: region_col,
        op: .Eq,
        value: .Int { v: region_id },
    })
    let sum_cols: Vec<u64> = Vec.new()
    sum_cols.push(price_col)
    parquet_bd.filter_sum_slice(file, meta, preds, sum_cols)?
}
```

Other entry points over `[u8]`:

- `parquet_bd.read_metadata_slice(file)` — validates header/trailer `PAR1` magic and parses the Thrift footer without reading data pages.
- `parquet_bd.sum_column_slice(file, meta, col_idx)` — exact 128-bit signed sum (`I128`), non-null count, and null count for `INT32` / `INT64` columns.
- `parquet_bd.stats_column_slice(file, meta, col_idx)` — exact count, nulls, and min/max across `INT32`, `INT64`, `DOUBLE`, and `BYTE_ARRAY` columns.
- `parquet_bd.read_utf8_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<str>>` for a flat `BYTE_ARRAY` column, with UTF-8 validation and nulls preserved. `limit` counts input rows; 0 reads all. Supports plain and dictionary values, V1/V2 pages and the existing codecs. Skips later pages/row groups once the limit is reached; this is not whole-file validation. Output is bounded by `MAX_LIST_LEN` rows and `MAX_PAGE_BYTES` text bytes. Metadata must be parsed from the same file.
- `parquet_bd.read_int64_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<i64>>` for a flat `INT64` column, with nulls preserved. Same plain/dictionary, page, codec and limit rules as `read_utf8_column_slice`; output is bounded by `MAX_LIST_LEN` rows.
- `parquet_bd.read_int32_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<i32>>` for a flat `INT32` column, with nulls preserved and the same plain/dictionary, page, codec and limit rules as `read_int64_column_slice`.
- `parquet_bd.read_double_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<f64>>` for a flat `DOUBLE` column, with nulls and bit patterns preserved and the same rules as `read_int64_column_slice`.
- `parquet_bd.read_float_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<f32>>` for a flat `FLOAT` column, with nulls and bit patterns preserved and the same rules as `read_double_column_slice`.
- `parquet_bd.read_bool_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<bool>>` for a flat `BOOLEAN` column. Handles `PLAIN` bit-packed values and the deprecated `RLE` encoding (4-byte length prefix plus hybrid bit-packed data, as PyArrow 22 writes); dictionary-encoded booleans are rejected.
- `parquet_bd.read_int96_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<i64>>` for a flat `INT96` column, converted to i64 nanoseconds since the Unix epoch (`(julian_day - 2440588) * 86400e9 + nanos_of_day`). `PLAIN` only; dictionary pages are rejected.
- `parquet_bd.read_fixed_len_binary_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<std.bytes.Bytes>>` for a flat `FIXED_LEN_BYTE_ARRAY` column, `type_length` bytes per value. `PLAIN` only; dictionary pages are rejected.
- `parquet_bd.read_float_list_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<Vec<Option<f32>>>>` for a top-level three-level `LIST` of `FLOAT`. Preserves null lists, empty lists, null elements and floating-point bit patterns. Supports required/optional lists and elements, plain/dictionary values, V1/V2 RLE levels and the existing codecs. Limits count rows (0 reads all); V1 rows spanning pages are completed before returning, so a limit can require reading the next page. Output is bounded by `MAX_LIST_LEN` rows and total elements. Metadata must be parsed from the same file.
- `parquet_bd.read_double_list_column_slice(file, meta, col_idx, limit)` — owned `Vec<Option<Vec<Option<f64>>>>` for a top-level three-level `LIST` of `DOUBLE`, with the same list/element null, encoding, page and limit rules as the FLOAT reader, including non-finite and signed-zero bit patterns.
- `parquet_bd.read_json_column_slice(file, meta, column, limit)` — owned `Vec<std.json.Value>` for a top-level flat column or standard LIST/MAP/STRUCT tree, including nested lists, maps (`[[key, value], ...]`), and lists/maps of structs. Preserves nulls and empty containers, merges all leaves of a struct or map, validates UTF-8, converts INT96 to nanoseconds and fixed-length binary to lowercase hex, and rejects non-finite floats. Supports the same plain/dictionary values, V1/V2 RLE levels, codecs, row limits and allocation bounds as the typed readers.
- `parquet_bd.row_group_can_match(meta, rg_idx, preds)` / `parquet_bd.stats_can_match(st, num_rows, leaf, pred)` — conservative row-group pruning checks.

Metadata resolves nested schema trees into leaves with dotted names, paths,
schema indices and maximum definition/repetition levels. `find_column` accepts
a dotted path or an unambiguous top-level name (`embedding` for a single-leaf
LIST). Flat queries reject nested/repeated selected columns; unrelated nested
columns do not prevent reading a flat text column. Schema traversal is bounded
by `MAX_THRIFT_DEPTH`; expanded path names are capped at `MAX_FOOTER_BYTES`.

For unsigned integer columns, sums and comparisons use the full unsigned value.
Integer predicate literals are signed 64-bit values. For non-null unsigned values,
`has_uint` marks exact `min_uint` and `max_uint` bounds. The signed fields
`min_int` and `max_int` are also available (`has_int`) when both bounds fit in `i64`.

### Nested validation and boundaries

For each decoded JSON V2 page, `num_rows` must equal the number of zero
repetition levels. `num_nulls` must equal one of two exact counts:

- All definition levels below the leaf's maximum (the full Parquet null count).
- Null slots at or above the deepest repeated ancestor's definition level.
  Older Arrow spaced writers omit levels below this threshold: null or empty
  ancestor lists have no leaf-array slot. Null structs and null leaves *within*
  that ancestor still count. With no repeated ancestor, the two counts agree.

No intermediate count is accepted. This is a compatibility rule, not proof of
which writer produced a file: a corrupted header equal to the other accepted
count cannot be distinguished. Payload decoding always uses the decoded levels,
not the header's null count. The typed FLOAT/DOUBLE LIST readers retain their
full-count validation.

The compatibility rule follows Arrow's `MaybeCalculateValidityBits`,
`DefLevelsToBitmap` and `CommitWriteAndCheckPageLimit` paths; see
[Arrow 23 column_writer.cc](https://github.com/apache/arrow/blob/apache-arrow-23.0.0/cpp/src/parquet/column_writer.cc)
and [Arrow issue 51097](https://github.com/apache/arrow/issues/51097).

Metadata traversal can describe unannotated MAP-shaped and legacy repeated trees;
this does not make them readable as JSON. JSON LISTs require an annotated,
non-repeated LIST group with one repeated single-child group, followed by a
non-repeated element (scalar, STRUCT or another LIST). JSON MAPs require an
annotated, non-repeated MAP group with one repeated two-child group (`key` and
`value`, both non-repeated), and materialize as JSON arrays of `[key, value]`
pairs (`[[k, v], ...]`). Child names need not be `list`/`element` or
`key_value`/`key`/`value`. Two-level LISTs, repeated primitives and repeated groups
outside these shapes are unsupported. Schema rejection is not eager: null
ancestors or zero selected rows can avoid visiting an unsupported node. Flat APIs
still reject selected nested/repeated columns. V1/V2 nested levels require RLE,
not legacy BIT_PACKED level encoding.

## Modules

- `thrift.blood` — `Error`, exact two's-complement `I128`, allocation bounds (`MAX_THRIFT_DEPTH`, `MAX_FOOTER_BYTES`, `MAX_PAGE_BYTES`, `MAX_RG_ROWS`, `MAX_PAGE_VALUES`, `MAX_LIST_LEN`), and TCompactProtocol cursor/decoder.
- `meta.blood` — Parquet Thrift metadata types (`FileMetaData`, `RowGroup`, `ColumnChunk`, `PageHeader`, `Statistics`, `LeafColumn`) and footer/page-header parsers.
- `snappy.blood` — pure-Blood raw Snappy block decompressor (with 22x expansion-ratio guard) and page codec dispatch reusing `std.compress.zstd` and `std.compress.gzip`.
- `encoding.blood` — selection/null bitsets, RLE/Bit-Packed hybrid decoder, SWAR dictionary-code filter and sum kernels, and `DELTA_BINARY_PACKED` decoder.
- `reader.blood` — pure byte-slice reader (`read_metadata_slice`, `sum_column_slice`, `stats_column_slice`, `filter_sum_slice`), dictionary pushdown, late materialization, and row-group pruning.
- `reader/json.blood` — flat and standard nested LIST/STRUCT/MAP materialization to `std.json.Value`, including multi-leaf struct merging.

## Supported vs Missing

| Area | Supported | Missing |
|---|---|---|
| Direction | Read-only (`[u8]` slices) | Writer; streaming or positioned file I/O |
| Pages | Parquet V1 (`DataPage`) and V2 (`DataPageV2`), flat columns, standard LIST/STRUCT/MAP JSON materialization and top-level three-level FLOAT/DOUBLE LISTs | External `file_path` chunks |
| Metadata | Thrift TCompactProtocol footer and page headers, `FileMetaData.column_orders` | Bloom filters, Parquet `ColumnIndex` / `OffsetIndex` |
| Repetition | `REQUIRED` and `OPTIONAL` (flat null bitmaps); RLE definition/repetition levels for standard LIST/MAP/STRUCT trees | Non-standard repeated groups, legacy BIT_PACKED LIST/MAP levels |
| Physical types | `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `BOOLEAN`, `BYTE_ARRAY`, `INT96` (as i64 nanos), `FIXED_LEN_BYTE_ARRAY` (raw bytes) (sums over `INT32`/`INT64` into `I128`), `FLOAT`/`DOUBLE` LIST elements | `DECIMAL` decoding; flat FLOAT aggregates |
| Encodings | `PLAIN`, `PLAIN_DICTIONARY`, `RLE_DICTIONARY`, `RLE` and legacy `BIT_PACKED` def levels, `DELTA_BINARY_PACKED` (`INT32`/`INT64`) | `DELTA_LENGTH_BYTE_ARRAY`, `DELTA_BYTE_ARRAY`, `BYTE_STREAM_SPLIT` |
| Compression | `UNCOMPRESSED`, `SNAPPY`, `ZSTD` (`std.compress.zstd`), `GZIP` (`std.compress.gzip`) | `LZ4`, `LZ4_RAW`, `BROTLI`, `LZO` |
| Statistics pruning | Row-group min/max pruning (requires `TYPE_DEFINED_ORDER` and modern `min_value`/`max_value`; signed integers, finite `DOUBLE` excluding `!=`, and lexicographic `BYTE_ARRAY`; skips unsigned integers and `DECIMAL`/`INTERVAL`/`UUID`; NaN-safe; prunes empty/all-null row groups) plus exported `stats_can_match` helper | Automatic per-page statistics pruning, unsigned min/max pruning |
| Integrity & security | Bounded Thrift nesting, footer/page/list/row-group size limits, expansion-ratio guard, duplicate-dictionary and signed-zero handling | Page CRC verification, modular encryption |
| Query API | Nested metadata inspection; flat exact `sum`, exact `stats`, predicate `filter_sum`; nullable scalar, FLOAT/DOUBLE LIST and standard LIST/STRUCT/MAP JSON materialization | Non-standard repetition and general row materialization |
