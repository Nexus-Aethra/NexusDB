# nexusdb-scanner

Read-only offline scanner / data-rescue tool for NexusDB.

This binary exists for one reason: when the engine refuses to open a data
directory, *something* should still be able to read the on-disk artifacts.
That something is this tool.

The scanner accepts segment_v2 tables only. 8-byte table entries and the old
terminal directory layout are rejected; B+Tree index pages may still use
4/8/16/32 KiB runtime page sizes.

> See [`docs/DESIGN.md`](docs/DESIGN.md) for the architecture, invariants, and
> CLI reference. This README is the user manual.

---

## When to use this

Use it when **the engine cannot open the database but you still have the
files**. Typical triggers:

- engine init crashes mid-recovery with `rebuild_composite_counts: btree
  error: bad page type at vpid N`,
- the directory contains segments that did not yet make it to a `.block`
  file (i.e. WAL contains live writes that have not been checkpointed),
- you want to audit the physical layout (vpids, page types, checksum
  coverage) without booting the engine.

Do not use it as a normal admin tool. The server (`nexus-study-server`) and
the embedded API carry every operation you need under normal conditions.

---

## Building

```bash
cargo build -p nexusdb-scanner
```

The crate is `edition = "2021"` with `rust-version = "1.75"`. The binary
names `nexusdb-scanner`.

### Cross-platform guarantees

The same binary, byte-for-byte identical output, on:

- Windows + NTFS,
- Linux + ext4 (and any POSIX filesystem),
- macOS + APFS.

No OS-specific dependencies are pulled in. There are no
`[target.'cfg(target_os = ...)'.dependencies]` in `Cargo.toml`. If a future
feature needs platform-conditional code, it must go behind a runtime
feature flag, not a `cfg`.

---

## Quick start

```bash
# 1. See what tables live in the directory
nexusdb-scanner --dir /var/data/nexusdb dbs

# 2. Look at one suspect vpid
nexusdb-scanner --dir /var/data/nexusdb header -vpid 5
nexusdb-scanner --dir /var/data/nexusdb vpid   -vpid 5

# 3. Verify an entire tree
nexusdb-scanner --dir /var/data/nexusdb verify -tree 192

# 4. Export a segment_v2 table — this is the rescue path
nexusdb-scanner --dir /var/data/nexusdb export-table --table kv --db app --format json > rescue.ndjson

# 5. Inspect WAL segments
nexusdb-scanner --dir /var/data/nexusdb wal list
nexusdb-scanner --dir /var/data/nexusdb wal dump -seq 1

# 6. Full rescue with WAL replay
nexusdb-scanner --dir /var/data/nexusdb merge -tree 192 -include-wal -format json > full_rescue.ndjson

# 7. Inspect the vpid map
nexusdb-scanner --dir /var/data/nexusdb map

# 8. Find a specific key
nexusdb-scanner --dir /var/data/nexusdb lookup -tree 192 -key 48656c6c6f

# 9. Per-page range scan
nexusdb-scanner --dir /var/data/nexusdb range -vpid 192 -start 00 -end ff
```

---

## Real-world runbook

The 21 MB single-shard case study the scanner was originally designed for
presents as follows:

```text
[ERROR][shard] shard-0 engine init failed:
  "rebuild_composite_counts: btree error: bad page type at vpid 5:
   expected Leaf/Internal, got Meta"
```

Steps to recover:

```bash
# Confirm what we are dealing with — should report page_type=Meta on vpid 5
nexusdb-scanner --dir E:\study header -vpid 5

# List every table so we know which root_vpid to walk
nexusdb-scanner --dir E:\study dbs

# (pick a root_vpid — say 192 for "chapters")
# Walk it; we are hunting for bad pages
nexusdb-scanner --dir E:\study walk -tree 192 -items-limit 5

# Run a structural verification; bad pages are reported inline
nexusdb-scanner --dir E:\study verify -tree 192

# Export whatever is reachable
nexusdb-scanner --dir E:\study export-table --table chapters --db study --format json > rescued.ndjson
wc -l rescued.ndjson
```

If the directory also has WAL segments with live but uncheckpointed writes
(those `shard_0.wal.NNNNNN` siblings of the `.block` files):

```bash
nexusdb-scanner --dir E:\study wal list
nexusdb-scanner --dir E:\study --limit 50 wal dump -seq 180
# --limit is the global flag; 0 = unlimited
# (full WAL replay into a clean database is on the roadmap under `merge`)
```

The scanner never modifies the directory. It is safe to keep running against
the same directory across multiple sessions.

---

## Flags in one place

| Flag | Effect |
|---|---|
| `--dir <PATH>` | required data directory |
| `--tolerant` | default; never exit non-zero on bad pages |
| `--strict` | abort on first bad page (CI use) |
| `--json` | machine-readable JSON output |
| `--limit N` | cap emitted rows / `wal dump` frames (0 = unlimited) |
| `--hex-vpid` | vpid values are hex in input and output |
| `--block-file-id-override N` | add N to every resolved DiskCoord.file_id (fixes engine bug where page.mate stores file_id=0 but blocks live under file_id=1). All commands benefit. |
| `--no-color` | disable ANSI escapes |
| `-h`, `--help` | per-command help |

---

## Status

All PRs (PR1–PR5) are implemented. The scanner supports the full CLI surface:

- **dbs** — list tables
- **header** — decode page header
- **vpid** — full page decode
- **verify** — walk and validate an entire btree
- **blame** — locate a bad page's context within a tree
- **rescue** — one-click diagnosis pipeline
- **export** — key-order tree traversal (kv/json output)
- **wal list** — enumerate WAL segments
- **wal dump** — decode WAL segments byte-by-byte
- **merge** — export with optional WAL replay (scoped to the exported table; `--db/--table` override or catalog auto-resolve)
- **map** — dump vpid → disk coordinate mapping
- **lookup** — find a specific key in a tree
- **range** — per-page key range scan
- **fix-mate** — repair page.mate slots in-place (`--auto` or `--vpid N --page-idx M` + `--apply`)
- **export-force** — brute-force scan every page, decode Leaf items, dedup by later-writes-wins (kv/json output)
- **segments / segment-dump / handle-dump / segment-verify** — inspect and validate segment_v2 stores
- **export-table** — resolve a segment_v2 table index through handles and segment records

### Global flags

`--block-file-id-override N` remaps every `DiskCoord.file_id` by adding `N` before the block file is looked up. This fixes datasets where `page.mate` was written with `file_id=0` but the actual `.block` files on disk are numbered `file_id=1` (the engine bug INC-001). Apply it as a global flag alongside any command; no in-place file repair is needed.

### Example: `export-force` without any repair

```bash
nexusdb-scanner --dir E:\study --block-file-id-override 1 export-force
```

This scans all 640 pages in the single `.block` file, decodes the 13 Leaf pages (117 items total), deduplicates by later-writes-wins, and emits 105 key-value rows in key order — **without modifying any file on disk**.

See [`docs/DESIGN.md`](docs/DESIGN.md) for the architecture and CLI reference.
