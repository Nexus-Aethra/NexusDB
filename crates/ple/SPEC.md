# PLE Image Format (`.ple`) — Version 1

A `.ple` file stores a read-only, token-major Per-Layer Embedding table as one
memory-mappable byte image. It has no indexes, no checksums per row, and no
mutable state: the hot path is `data_offset + token * stride + layer * layer_bytes`.

All integers are little-endian.

## Layout

```
0 .. 128        header (fixed size, see table below)
128 .. 4096     zero padding
4096 .. EOF     data region: `rows` tokens, each `stride` bytes
```

`data_offset` is always `4096` (page aligned).

### Header fields (128 bytes)

| Offset | Size | Field | Meaning |
| --- | --- | --- | --- |
| 0 | 4 | magic | ASCII `PLE1` |
| 4 | 2 | version | u16, currently `1` |
| 6 | 1 | layout_kind | `0` = Dense, `1` = Blocked |
| 7 | 1 | reserved | 0 |
| 8 | 2 | scalar_or_quant | Dense: `Scalar` code; Blocked: ggml type code |
| 10 | 2 | block_elems | Blocked only, otherwise 0 |
| 12 | 2 | block_bytes | Blocked only, otherwise 0 |
| 14 | 2 | layers | number of PLE layers L |
| 16 | 4 | dim | per-layer embedding dimension d |
| 20 | 4 | rows | number of token rows (addressing upper bound) |
| 24 | 4 | layer_bytes | exact bytes of one layer row |
| 28 | 4 | stride | token stride = align64(layers * layer_bytes) |
| 32 | 4 | data_offset | always 4096 |
| 36 | 4 | vocab | logical vocabulary size (informational) |
| 40 | 8 | generation | caller-defined version counter |
| 48 | 4 | data_crc32c | CRC32C of the whole data region (optional verification) |
| 52 | 4 | reserved | 0 |
| 56 | 64 | reserved | 0 |
| 120 | 4 | reserved | 0 |
| 124 | 4 | header_crc32c | CRC32C of bytes `0..124` |

## Addressing

```
layer_offset(t, l) = 4096 + t * stride + l * layer_bytes
token_offset(t)    = 4096 + t * stride
token payload      = layers * layer_bytes bytes (excludes token-end padding)
```

`layer_bytes` is always exact (no per-layer padding). For block-quantized
layouts (`Blocked`), `layer_bytes = (dim / block_elems) * block_bytes` and the
block byte layout is preserved verbatim; the file stores raw ggml blocks and
never decodes them.

Only the token tail is padded: `stride = align64(layers * layer_bytes)`. This
keeps every token 64-byte aligned without moving any block boundary.

## Layout kinds

### Dense

`layer_bytes = dim * elem_bytes`.

Scalar codes: `1`=F16, `2`=BF16, `3`=F32, `4`=F8_E4M3, `5`=I8.

### Blocked

Block geometry is derived from the ggml type code; header `block_elems` and
`block_bytes` must match it exactly. `dim % block_elems == 0` is required.

Known codes (first version):

| Code | Name | elems | bytes |
| --- | --- | --- | --- |
| 2 | Q4_0 | 32 | 18 |
| 3 | Q4_1 | 32 | 20 |
| 6 | Q5_0 | 32 | 22 |
| 7 | Q5_1 | 32 | 24 |
| 8 | Q8_0 | 32 | 34 |
| 9 | Q8_1 | 32 | 36 |
| 10 | Q2_K | 256 | 84 |
| 11 | Q3_K | 256 | 110 |
| 12 | Q4_K | 256 | 144 |
| 13 | Q5_K | 256 | 176 |
| 14 | Q6_K | 256 | 210 |
| 15 | Q8_K | 256 | 292 |
| 16 | IQ2_XXS | 256 | 66 |
| 17 | IQ2_XS | 256 | 74 |
| 18 | IQ3_XXS | 256 | 98 |
| 19 | IQ1_S | 256 | 50 |
| 20 | IQ4_NL | 32 | 18 |
| 21 | IQ3_S | 256 | 110 |
| 22 | IQ2_S | 256 | 82 |
| 23 | IQ4_XS | 256 | 136 |
| 29 | IQ1_M | 256 | 56 |
| 34 | TQ1_0 | 256 | 54 |
| 35 | TQ2_0 | 256 | 66 |

## Validation rules

1. `magic == "PLE1"`, `version == 1`, `header_crc32c` matches bytes `0..124`.
2. `data_offset == 4096`, `layers > 0`, `rows > 0`, `dim > 0`.
3. `layer_bytes` equals the exact layout computation, and `stride` equals
   `align64(layers * layer_bytes)`.
4. File length must equal `4096 + rows * stride` exactly (never `<=`).
5. `token_id >= rows` is rejected by checked accessors; unchecked accessors
   require the caller to uphold the bound.

## File replacement rule (important for mmap)

Readers map the file read-only with `MAP_SHARED`. Never truncate or overwrite
a `.ple` file in place while readers may exist: truncation of a mapped file can
raise `SIGBUS` on access. Writers must create a temporary file and atomically
`rename` it over the target path (new inode), or `unlink` old files. Existing
mappings keep reading the old inode safely until they are dropped.

## Importing (`import` feature, enabled by default)

The `import` module and the `ple_tool` binary read safetensors and GGUF
model files without decoding tensor values. Safetensors dtypes map to `Dense`
(`F16`, `BF16`, `F32`, `F8_E4M3`, `I8`); GGUF types map to `Dense`
(`F32`/`F16`/`BF16`/`I8`) or `Blocked` (the ggml `Q*`/`IQ*`/`TQ*` block
types listed above). Other tensor types are reported by `ple_tool inspect` but
cannot be selected for packing.

Format version 1 requires every PLE layer of one `.ple` file to share one
`RowLayout` (same dtype/quant, `dim`, `rows`, `layer_bytes`). Mixed per-layer
layouts are rejected by the packer; they would need a future format version.

```sh
ple_tool inspect model.gguf --filter blk.
ple_tool pack --in model.gguf --out model.ple \
  --pattern 'blk.{layer}.ple.weight' [--layers N] [--dim N] [--rows N] [--vocab N]
```

`--layers` requires the tensor for layer `N` to be absent, so a partial layer
subset is rejected. `--dim`/`--rows`/`--vocab` are validation overrides: any
mismatch with file metadata is an error, never a silent coercion.

## Streaming writer

`PleBuilder` writes the 4096-byte placeholder first, streams token rows (and
token-tail padding) with an incremental CRC32C, then rewrites the header,
`fsync`s, and atomically renames the temporary file. Peak memory is O(1)
relative to the table size.
