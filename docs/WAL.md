# WAL Format and Lifecycle Contract

This document describes the on-disk format and failure semantics of the
per-shard write-ahead log implemented in `crates/storage/src/wal` (v3 segment
format, with read-only compatibility for legacy v2 segments).

## 1. Files and segment lifecycle

- Segment path: `{wal_dir}/shard_{shard_id}.wal.{seq:06}`, with `seq`
  monotonically increasing.
- Checkpoint manifest: `{wal_dir}/shard_{shard_id}.wal-manifest` stores the
  durable checkpoint LSN watermark (atomic tmp + fsync + rename + dir fsync).
- `cur`: active segment receiving appends.
- `rolled`: older segments closed by reaching `WAL_SEGMENT_MAX_BYTES`
  (default 32 MiB); still required for replay.
- `sealed`: segments closed at a pager-flush snapshot boundary. The engine
  calls `drop_sealed` only after the checkpoint is durable
  (`meta_all_flushed && !has_dirty_nowchunks && segments_clean &&
  vector_tables_checkpointed`).
- `drop_sealed` first advances the manifest watermark to the maximum LSN of
  sealed segments, then reclaims contiguous leading sealed/rolled segments
  whose `max_lsn <= watermark`. Newer rolled segments are retained. Deletion
  stops at the first failure so the remaining suffix stays contiguous.
- `open` starts at `max(existing seq) + 1` and resumes `next_lsn` above the
  persisted watermark. Segment creation uses `create_new` and never appends to
  an existing non-empty segment; creation/deletion fsync the parent directory.
- Existing segments must be contiguous in sequence order before replay. A gap
  fails startup and retains all remaining segments.
- When retained WAL reaches `WAL_SEALED_RETAIN_CAP_BYTES` (128 MiB), the shard
  first attempts prefix reclamation and only then runs a full flush.

## 2. v3 segment format

All newly written segments are v3:

```
Header (32 bytes):
  [0..8]   magic          "NXWAL\0\0\0"
  [8..10]  version        u16 = 3
  [10..12] flags          u16 = 0
  [12..16] shard_id       u32
  [16..24] segment_seq    u64
  [24..28] header crc32   IEEE CRC32 over bytes [0..24]
  [28..32] reserved       u32 = 0

Records:
  [u32 payload_len][u32 crc32][payload]

Footer (32 bytes):
  [0..8]   magic          "NXEOF\0\0\0"
  [8..16]  record_count   u64
  [16..24] max_lsn        u64
  [24..28] flags          u32 (bit 0 = has_txn_records)
  [28..32] footer crc32   IEEE CRC32 over bytes [0..28]
```

The footer is written and fsynced before a segment is rolled or sealed. The
active final segment may end without a footer (clean EOF is allowed only for
the final segment). A v3 non-final segment without a valid footer is corrupt.

Payload starts with `[u8 type][u64 lsn]` where LSN is non-zero and strictly
increasing within a segment. Type-specific fields:

| type | kind | fields after lsn |
|------|------|------------------|
| 1 | SegmentPut | db(u32+bytes), table(u32+bytes), key(u32+bytes), data_id u64, txn_id u64, seq u64, value(u32+bytes) |
| 2 | SegmentDelete | db, table, key, data_id u64, txn_id u64, seq u64 |
| 3 | TxnCommit | db, table, txn_id u64, seq u64 |
| 4 | VectorPut | db, table, key, vector_id u64, generation u64, wal_seq u64, value(u32+bytes) |
| 5 | VectorDelete | db, table, key, vector_id u64, generation u64, wal_seq u64 |

Validation: db/table names are UTF-8 and at most `u16::MAX` bytes, length
arithmetic is checked, encoded payload must not exceed 64 MiB, and no trailing
bytes are permitted. Payload encoding is
validated before touching the output buffer (put records require a value,
delete/commit records forbid one).

## 3. Legacy v2 compatibility

Legacy v2 segments have no header/footer:

```
[u32 len][u32 crc][payload]
payload: [op u8][u16 db_len][db][u16 tbl_len][tbl][u32 key_len][key]
         [u64 data_id][u64 txn_id][u64 seq][u32 val_len][val]
ops: 3 SegmentPut, 4 SegmentDelete, 5 TxnCommit, 6 VectorPut, 7 VectorDelete
```

v2 records decode with `lsn = 0`. Replay auto-detects v2 by the absence of
the v3 magic; new writers never emit v2. Legacy segments still undergo the
same CRC/truncation validation and are purged after a successful replay.

## 4. Replay, integrity, and single-pass fast path

Replay reads segments in ascending sequence order. It validates the v3 header
shard_id/segment_seq against the expected shard and filename sequence. Record
CRC, payload structure, LSN monotonicity, and footer summary
(record_count/max_lsn/has_txn_records) are verified.

Segment end states:

- `CleanEof`: record boundary at EOF (legacy v2 or active final v3 segment).
- `Complete { record_count, max_lsn, has_txn_records }`: verified v3 footer.
- `TornTail { offset }`: incomplete header/frame/footer at EOF; allowed only
  on the final segment.
- `Corrupt { offset, reason }`: complete frame/header/footer failed
  validation; never discarded.

Any non-final torn tail, non-final v3 segment missing a footer, corrupt frame,
unreadable file, sequence gap, or failed record application fails replay and
retains every WAL segment. `StorageEngine::open` still flushes already-applied
idempotent state before returning the error.

Fast path: when every finalized v3 footer records `has_txn_records = false`,
replay skips the first-pass commit scan entirely. Segments flagged true, v2
segments, and active segments without a footer are scanned for `TxnCommit`
ids; other segments are not scanned. Pass 2 streams records and applies only
committed transactions (untagged `txn_id == 0` and vector records bypass the
commit set).

After a successful replay, the engine advances the manifest watermark to the
maximum replayed LSN before removing replayed segments.

## 5. Write and failure semantics

- Appends validate fields, assign the next LSN, and encode into an in-memory
  buffer; failed validation leaves both buffer and LSN untouched.
- Buffered records are written at offset `32 + cur_bytes` with explicit
  seek+write; `cur_bytes` advances only after a complete write, making partial
  write retries safe without duplicating prefixes.
- `flush_and_sync` writes the buffer, writes the v3 footer and fsyncs when
  rolling at `WAL_SEGMENT_MAX_BYTES`, and otherwise fsyncs dirty data.
- `seal` writes the buffer, writes/syncs the footer, creates/syncs the next
  segment, and only then moves the old segment into `sealed` (promoting
  `rolled` segments). On failure it keeps retry state; an empty seal does not
  create an extra segment.
- `wal_seal`, `wal_drop_sealed_if_meta_flushed`, `purge_replayed`, and
  `purge_all` return `io::Result`. Deletion failure keeps failed segments
  tracked and returns an error for retry.
- Normal `close` flushes all state, then calls `purge_all` (closing the cur
  handle before deleting files).

## 6. Observability

`WalWriter::stats()` / `StorageEngine::wal_stats()` expose `WalStats`:
`bytes_written`, `bytes_synced`, `sync_count`, `segments_rolled`,
`segments_sealed`, `segments_deleted`, `seal_failures`,
`delete_failures`, and `checkpoint_lsn`. `StorageEngine::wal_checkpoint_lsn()`
returns the durable watermark.

## 7. Tests

- `crates/storage/src/wal/tests.rs`: v2 roundtrip, rolling/sealed lifecycle,
  stats.
- `tests_phase_a.rs`: strict stream outcomes, error-path retries.
- `tests_phase_b.rs`: v3 record/header/footer validation, manifest watermark,
  prefix reclamation, footer txn flag.
- `crates/storage/tests/wal_phase_a_tests.rs`: multi-segment torn-tail and
  corruption retention.
- `crates/storage/tests/wal_phase_b_tests.rs`: legacy v2 replay, unsupported
  version/header mismatch retention, checkpoint watermark recovery.
- `wal_bench_tests.rs`: ignored micro-benchmarks for write/replay throughput
  and vector WAL amplification.
