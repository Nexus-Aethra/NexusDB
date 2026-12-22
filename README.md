<div align="center">
  <a href="./README-CN.md">简体中文</a> · <b>English</b>
</div>

<p align="center">
  <img src="./docs/assets/brand/logo.svg" width="112" height="112" alt="NexusDB logo">
</p>

<h1 align="center">NexusDB</h1>

<p align="center">
  <b>Single-node KV + SQL database engine</b><br/>
  <sub>One storage kernel · five protocol facades · one copy of every byte · zero async runtime</sub>
</p>

<p align="center">
  <img alt="Rust 2024" src="https://img.shields.io/badge/Rust-2024-111113?style=for-the-badge&logo=rust&logoColor=f2ede3">
  <img alt="io_uring" src="https://img.shields.io/badge/io__uring-ff6a3d?style=for-the-badge&logo=linux&logoColor=111113">
  <img alt="Tests 1400+" src="https://img.shields.io/badge/Tests-1%2C400%2B%20listed-2f6b45?style=for-the-badge">
  <img alt="Clippy 0 warnings" src="https://img.shields.io/badge/Clippy-0%20warnings-2f6b45?style=for-the-badge">
  <img alt="License Apache 2.0" src="https://img.shields.io/badge/License-Apache--2.0-c2411c?style=for-the-badge">
</p>

<p align="center">
  <img src="./docs/assets/readme/hero-en.svg" alt="NexusDB data plane: five protocol facades feed an autoscaling worker pool that routes to six share-nothing shards over one storage kernel" width="100%">
</p>

<p align="center">
  <a href="#quick-start"><b>Quick Start</b></a> ·
  <a href="#architecture"><b>Architecture</b></a> ·
  <a href="#worker-autoscaling"><b>Autoscaling</b></a> ·
  <a href="#performance"><b>Performance</b></a> ·
  <a href="#storage-engine"><b>Storage</b></a> ·
  <a href="#protocol-facades"><b>Protocols</b></a> ·
  <a href="#configuration"><b>Configuration</b></a> ·
  <a href="#documentation-index"><b>Docs</b></a>
</p>

## What is NexusDB?

**NexusDB** is a high-performance **single-node KV + SQL database engine** written in Rust 2024, engineered for **write-heavy, low-latency, high-concurrency** services. Five protocol facades — Redis RESP2, MySQL wire, PostgreSQL wire, HTTP REST, and an internal binary protocol — share **one worker pool, one shard layer, and one copy of every byte**.

No async runtime. The storage and network paths run on **io_uring + a hand-written coroutine scheduler**, with share-nothing shard threads, copy-on-write pages, WAL, GC, and auto-scaling workers.

| `01` · INTERFACE | `02` · CONCURRENCY | `03` · STORAGE | `04` · OPERATIONS |
|:---|:---|:---|:---|
| **5 facades · 1 process**<br>RESP2 · MySQL wire · PostgreSQL wire · HTTP REST · Binary. Tools from different ecosystems read and write the same data directly. | **Share-Nothing shards**<br>One OS thread + one scheduler + one io_uring per shard. Cross-shard traffic only through lock-free inboxes and reply buses. | **COW pages + io_uring**<br>16 KB LCB-Tree pages, 1 MB NowChunks, flat meta cache, WAL, GC, and automatic overflow pages up to 1 MB values. | **Elastic workers**<br>`WorkerManager` auto-scales from `min` to `min×4` (cap 1024); new connections use least-loaded dispatch; idle-only reclaim. |

> Architecture: [docs/DESIGN.md](./docs/DESIGN.md) · usage guide: [docs/GUIDE.md](./docs/GUIDE.md) · fix history: [docs/CHANGELOG.md](./docs/CHANGELOG.md) · handoff: [docs/AGENTS.md](./docs/AGENTS.md)

---

## Quick Start

~~~bash
git clone https://github.com/Nexus-Aethra/NexusDB.git
cd NexusDB
RUST_MIN_STACK=8388608 cargo build --release --workspace
cp config/nexusdb.toml /tmp/nexus.toml        # tune listen_addr / block_root if needed
RUST_MIN_STACK=8388608 ./target/release/NexusDB --config /tmp/nexus.toml
~~~

One process, five ways in:

~~~bash
# RESP2 (Redis-compatible)
redis-cli -p 6379 PING
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello                    # "world"

# MySQL wire / PostgreSQL wire
mysql -h127.0.0.1 -P5434 -uroot --default-auth=mysql_native_password -e "SELECT 1"
psql "host=127.0.0.1 port=5435 user=root dbname=default" -c "SELECT 1"

# HTTP REST + Prometheus metrics
curl -s localhost:6778/v1/status
curl -s localhost:6778/metrics | grep nexusdb_worker
~~~

> `worker_count = 2` plus `[server.worker_scale] auto = true` are the defaults: NexusDB starts with 2 workers and can grow to 8 automatically under load. Set `auto = false` for a hard-coded fixed pool.

5-minute self-check:

~~~bash
RUST_MIN_STACK=8388608 cargo test --workspace --no-fail-fast
~~~

> Docker packaging: [container/Dockerfile](./container/Dockerfile) + [container/docker-compose.yml](./container/docker-compose.yml) · deployment notes: [docs/GUIDE.md](./docs/GUIDE.md#docker-deployment).

---

## Architecture

~~~mermaid
flowchart LR
  subgraph C["clients · 5 ecosystems"]
    c1["redis-cli / RESP"]
    c2["mysql / psql"]
    c3["curl / AI tools"]
    c4["binary bench"]
  end
  subgraph N["network crate · one shared worker pool"]
    p["5 facades<br/>RESP2 6379 · MySQL 5434<br/>PostgreSQL 5435 · HTTP 6778 · Binary 5433"]
    wm["WorkerManager<br/>auto 1..N · least-loaded<br/>retired-bus safe replies"]
    r["Router<br/>hash(db, table, key)"]
    p --> wm --> r
  end
  subgraph S["shard_manager · share-nothing"]
    s0["shard 0<br/>Scheduler + io_uring"]
    s1["shard 1"]
    sx["... shard N"]
  end
  subgraph K["storage kernel · one copy of every byte"]
    lcb["LCB-Tree<br/>16 KB pages"]
    nc["NowChunks<br/>1 MB COW chunks"]
    mc["MetaCache<br/>flat vpid table"]
    wal["WAL<br/>data → meta → pid.state"]
    gc["GC<br/>compact · drain"]
  end
  c1 --> p
  c2 --> p
  c3 --> p
  c4 --> p
  r --> s0
  r --> s1
  r --> sx
  s0 --> lcb
  s1 --> lcb
  sx --> lcb
  lcb --> nc
  lcb --> mc
  nc --> wal
  mc --> wal
  wal --> gc
  classDef hot fill:#0891b2,stroke:#22d3ee,color:#fff,stroke-width:2px;
  classDef core fill:#0f766e,stroke:#34d399,color:#fff,stroke-width:2px;
  class wm hot;
  class lcb,nc,mc,wal,gc core;
~~~

**One request, four hard guarantees** — take `SET user:1000 x`:

~~~text
client ──▶ worker (parse · auth · KvLimits · route)
             │  hash(key) → shard k
             ▼
      shard thread (single-threaded, share-nothing)
             │  COW leaf update → commit point
             ▼
      TaskReplyBus ──▶ worker ──▶ client  (+OK only after commit)
             │
             └─ async flush coroutine: data chunk → meta window → pid.state
~~~

- **One key, one shard** — routing is hashed by `(db, table, key)`; point operations are naturally single-shard and need no distributed lock.
- **Reply after commit** — workers never touch storage; `+OK` is emitted only after the shard commit point.
- **Flush off the hot path** — persistence runs in a separate coroutine; the shard loop keeps serving.
- **Fixed crash order** — data chunk → meta window → `pid.state`; recovery replays the newest complete prefix.

---

## Worker autoscaling

Previous versions treated worker count as a hard-coded number. Now every layer speaks `auto`: fixed pool or system-managed elasticity.

~~~toml
[server]
worker_count = 2               # fixed count when auto=false; floor when auto=true

[server.worker_scale]
auto = true                    # default ON
min_workers = 0                # 0 → server.worker_count
max_workers = 0                # 0 → min_workers × 4 (hard cap 1024)
high_watermark = 64            # average active connections per worker
low_watermark = 16
pending_high_watermark = 1024  # reply backlog signal (0 = off)
scale_up_window_ms = 1000      # sustained high load before scale-up
scale_down_idle_ms = 30000     # idle time before reclaiming a worker
cooldown_ms = 1000
tick_ms = 200
adaptive_lb = true             # least-loaded dispatch for new connections
~~~

| Mode | Configuration | Behavior |
|---|---|---|
| **Hard-coded** | `auto = false` with `worker_count = N` (or `max_workers = N`) | Exactly N workers; no automatic scale-up or scale-down. |
| **Auto** | `auto = true` (default) | Starts at min; scales up on sustained watermarks; reclaims only idle workers down to min. |

- **New connections only** — v1 does not migrate pinned connections; scale-up benefits new arrivals after the new worker joins the directory.
- **Idle-only reclaim** — scale-down requires `active_conns == 0`; shard count never changes.
- **Safe retirement** — a stopped worker retires its reply bus; late shard replies are safely discarded, and slot reuse uses a new generation plus globally unique connection IDs.
- **Observability** — `/metrics` exposes `nexusdb_workers_active`, `nexusdb_worker_connections_active`, `nexusdb_worker_scale_ups_total` and `nexusdb_worker_scale_downs_total`; `/v1/status` includes the worker block. `WorkerManager::metrics()` gives per-worker load and backlog snapshots.
- **Backward compatible name** — old TOML key `enabled` is accepted as a serde alias for `auto`.

---

## Performance

<p align="center">
  <img src="./docs/assets/readme/benchmark-en.svg" alt="Worker scaling RESP benchmark: fixed 1/2/4 workers and auto 1 to 4 workers" width="100%">
</p>

**Latest scaling snapshot** — RESP facade, 64 connections, `pipeline=16`, `SET:GET=1:9`, 64 B values, 6 shards, `io_uring`, `wal_mode=off`, loopback, release build, 20-core Linux host, 8 seconds per run. Medians of 4 runs (old-main baseline 3 runs); host noise is roughly ±10–20%.

| Configuration | ops/s (median) | vs 1 worker | p50 / p99 |
|---|---:|---:|---:|
| Fixed 1 worker | 318,738 | — | 2.62 ms / 6.24 ms |
| Fixed 2 workers | 511,284 | +60% | 1.80 ms / 4.74 ms |
| **Auto 1 → 4 workers** (scaled, then new connections) | **857,303** | **+169%** | **1.06 ms / 2.88 ms** |
| Fixed 4 workers | 988,659 | +210% | 0.97 ms / 3.55 ms |
| Old `main` @ `4615a6e`, fixed 2 workers | 476,138 | +49% | 1.64 ms / 4.02 ms |

> v1 boundary: if all connections are established before scale-up, there is nothing to migrate; auto throughput then stays near the fixed minimum-worker baseline. The gain appears when new connections / reconnects / client-pool growth arrive after scale-up.

<details>
<summary><b>Historical performance snapshots, SQL baseline, and tuning guide</b></summary>

### Historical small-value write baseline

`memtier_benchmark --ratio=1:1 --pipeline=16 --threads=4 --clients=8 --data-size=64 --test-time=30`

| Metric | Current (String commands + hot-path optimization) | Before hot-path optimization | Before GC |
|---|---:|---:|---:|
| Throughput | **240–310K ops/s** | 201K | 198K |
| p50 | **1.8–2.0 ms** | 2.46 ms | 2.5 ms |
| p99 | **3.4–4.7 ms** | 5.34 ms | 5.4 ms |
| MSET (10 keys, `redis-benchmark -P 16`) | **107–132K cmd/s ≈ 1.1–1.3M key/s** | — | — |

### Multi-scenario snapshot (2026-07-28, 4 threads × 25 conns, pipeline=16)

| Scenario | Throughput | Notes |
|---|---:|---|
| GET (warm) | **395K ops/s** | three-source read lookup |
| SET, pipeline=1 | 174K, **p50 0.51 ms** | single-request latency |
| Mixed 1:9 (read-heavy) | 315K | |
| Mixed 1:1 | 249K | String hot path unchanged after data structures |
| HSET/SADD/ZADD/LPUSH (1M keys spread) | 44–97K | composite op multi-traversal; optimization direction identified |

### Repo-script snapshot (2026-10-19, `scripts/run_memtier_bench.sh` defaults)

4 threads × 8 clients, pipeline 16, 64 B value, 100K preloaded keys; 4 workers / 4 shards / io_uring / wal off.

| Scenario | Throughput | p50 | p99 |
|---|---:|---:|---:|
| overwrite (1:0, 100K keys) | 62–88K ops/s | 3.9–4.9 ms | 70–86 ms |
| fresh-write (1:0, new keys) | 15–17K ops/s | 30–33 ms | 62–69 ms |
| mixed (1:1) | 19–21K ops/s | 25.6–26.5 ms | 57–59 ms |
| read-heavy (1:9) | 21–23K ops/s | 25.3–25.6 ms | 55–56 ms |
| hot-read (1:99) | 20–22K ops/s | 25.0–25.5 ms | 51–52 ms |

> These are snapshots from a loaded development desktop (browser / IM / IDE resident), so session-to-session variance can be large. They are not procurement guarantees; see [docs/CODE-AUDIT-REPORT-2026-10-16.md](./docs/CODE-AUDIT-REPORT-2026-10-16.md) for back-to-back A/B notes.

### Hot-path latency probes (`NLOG_PROBE=1`, dump on SIGTERM)

| Stage | 1–10 µs bucket | 2–5 ms bucket | Meaning |
|---|---:|---:|---|
| `flush_coroutine_total_ns` | dominant | ≈ 0% | fsync moved off the main loop |
| `drive_async_flush_round_ns` | dominant | ≈ 0% | shard loop never blocks |
| `drive_until_idle_ns` | dominant | ≈ 0% | low coroutine scheduling cost |
| `block_on_io_ns` | dominant | ≈ 0% | sync IO path not triggered |
| `backpressure_sync_write_ns` | dominant | ≈ 0% | backpressure not degraded |

### Large-value snapshot

`memtier_benchmark --data-size=65536 --pipeline=4 --threads=2 --clients=4 --test-time=20`

| Metric | Value |
|---|---:|
| Throughput | **31K ops/s (~2 GB/s write bandwidth)** |
| p50 | **0.74 ms** |
| p99 | **5.15 ms** |
| Single value cap | 1 MB (64 + 1 overflow pages) |

### Crash recovery & GC observations

| Scenario | Result |
|---|---|
| periodic flush → `kill -9` → reopen | data intact; `pid.state` fast path skips header scan |
| 20 × overwrite 512 KB → reopen | live page count stable (no resurrection / leak) |
| half-empty block → drain | block file unlinked; data directory stable |
| 1 MB × 20 SET → reopen | data does not diverge; `du` ≈ 17 MB / 6 blocks |

### Tuning guide

| Parameter | Recommendation |
|---|---|
| `io_backend` | `io_uring` (+30–50% vs `stdfs` on NVMe); use `stdfs` in containers/sandboxes without support |
| `chunk_cache_size` | default 16 (16 MB hot cache); usually no need to raise after GC |
| `num_shards` | ≤ physical CPU cores; oversubscription causes cross-core jitter |
| `max_key_bytes` | keep 1024 B (keys participate in internal-page routing) |
| `max_value_bytes` | default 1 MB; ≤ 4 KB inline, otherwise overflow-page chain |

Probe with `NLOG_PROBE=1` → inspect `flush_coroutine_total_ns` / `drive_async_flush_round_ns` histograms → tune → re-run memtier; always finish with `cargo test --workspace`.

### SQL baseline (5000 rows × 2 indexes, 4 conns, full MySQL wire path)

| Scenario | Throughput | p50 |
|---|---:|---:|
| pk point lookup | ~57K qps | 55 µs |
| UNIQUE equality (early stop) | ~37K qps | 60 µs |
| equality miss (zero-task short circuit) | ~62K qps | 35 µs |
| equality 100 rows (covering index) | ~4–5.7K qps | 0.7 ms |
| ORDER BY + LIMIT (indexed 100 rows) | ~2.9K qps | 1.2 ms |
| DELETE / INSERT (pk) | ~11K qps | 0.11 ms |
| full scan 5K rows (+ filter / COUNT) | ~70 qps | 55 ms |

</details>

---

## Storage Engine

~~~text
┌─ 1 MB chunk ─────────────────────────────────────────────────────┐
│  P00   P01   P02   ...   P63         each page = 16 KB          │
└──────────────────────────────────────────────────────────────────┘
      │ COW leaf update → commit point → reply
      ▼
  data chunk  ──▶  meta window  ──▶  pid.state
  (content)        (vpid→location)   (last confirmed flush)
~~~

| Quantity | Value | Where it appears |
|---|---:|---|
| Page | 16 KB | LCB-Tree node; overflow-page payload unit |
| Chunk | 1 MB = 64 pages | write / flush / GC unit |
| Meta entry | 8 B `PidLocation` per vpid | meta : data = 1 : 2048 |
| Hot chunk cache | 16 chunks = 16 MB (`chunk_cache_size`) | ChunkList LRU |
| Async flush depth | ≤ 8 chunks (`MAX_INFLIGHT_CHUNKS`) | overflow degrades to sync write |
| Key / value caps | 1 KB / 1 MB | protocol layer; values > ~4 KB become overflow chains |

### Single-layer vector tables (Phase 1)

- **Dedicated vector tables** are created with a fixed `VectorIndexType` (`Flat` now; `Ivf`/`Hnsw` are reserved). The DB TableDirectory stores only table metadata and the `VectorMeta` root; there is no per-vector B+Tree. An empty `segment_v2` table is upgraded on first `PUTVEC` for backwards compatibility.
- **Packed extents in existing `.block` files** — vector records live in contiguous 4 MiB chunk runs allocated by `ExtentAllocator` (4 × 1 MiB chunks, never crossing a file). Small metadata is COW-updated in `VectorMeta` pages, spilling to `VectorBlock` chains. The active buffer is sealed into immutable extents.
- **Soft delete + incremental compaction** — deletes publish tombstones; only extents whose dead ratio crosses the threshold are rewritten, and freed runs are reused after checkpoint.
- **CPU Flat exact search** supports `L2`, `IP`, and `COSINE`; table schema/metric is fixed on first insert. IVF/PQ/HNSW and GPU execution are later phases.
- **Bounded tiering** shares one Host RAM budget per shard, keys cached extents by table incarnation, and reads whole extents on lazy worker threads. `VECSEARCH` runs as a scheduler coroutine, yields on cold reads, and preserves per-connection pipeline order.
- **Shared WAL and recovery** — vector puts/deletes use the existing per-shard `VectorPut`/`VectorDelete` WAL records; recovery replays unflushed records and rebuilds the live key map from `VectorMeta` + extents. `WalMode::Off` persists on flush/close.
- **Legacy `TAG_VEC`** data is not migrated; generic `GET` still rejects it with `ERR vector value requires GETVEC`.

<details>
<summary><b>GC & space reclamation · recovery · large-value overflow details</b></summary>

### GC & space reclamation

- **Liveness counting** — `ChunkLiveness::live[]` holds a 1-byte live-page count per chunk (0..64); `block_active[]` aggregates to file. vpids are never reclaimed, but physical chunk/block space is reclaimed by GC.
- **Write-path advancement** — COW alloc / delete / compact increment/decrement; a chunk reaching zero live pages enters `pending_free`.
- **Restart rebuild** — `rebuild_from_meta` walks the flat meta and rebuilds liveness in tens of ms.

~~~text
victim B → dead slot in A → fill A's empty 16 KB pages → fsync
                                      ↓
                 meta CAS (vpid == B.pid ? → A.pid) → meta fsync → promote(B)
~~~

- **Chunk compact** — in-place fill of dead slots; CAS commit prevents concurrent COW writes from rolling back moved pages; deferred free avoids reuse before meta is confirmed; low-priority coroutine runs at the tail of the wave.
- **Block drain** — scans half-empty blocks (`0 < block_active ≤ 3`), migrates one chunk per round through the compact pipeline, and unlinks the block once all chunks are dead.
- **Recover source switch** — `page.mate` is primary; `.block` scans only fill gaps; `pid.state` is a fast path (take the larger location; lagging is safe). Dead pages are not resurrected.

Implementation: [`crates/storage/src/chunk_liveness.rs`](./crates/storage/src/chunk_liveness.rs) · [`crates/scheduler/src/scheduler.rs:spawn_on_low`](./crates/scheduler/src/scheduler.rs) · [`crates/storage/src/pager.rs:start_compact`](./crates/storage/src/pager.rs)

### Large-value overflow pages

~~~text
leaf item value:
  inline:   [raw bytes]                                  (first byte != 0x00)
  indirect: [0x00][head_vpid u64 LE][total_len u32 LE]   (13 B descriptor)

OverflowIndex page (head_vpid):
  [0..0x28] standard header (page_type = 5)
  [0x28..0x2A] count u16 LE
  [0x2A..] count × vpid u64 LE

Overflow data page:
  [0..0x28] standard header (page_type = 4)
  [0x28..] payload slice (last page truncated)
~~~

| Item | Decision | Rationale |
|---|---|---|
| Indirect marker | **0x00** (first byte) | value_codec tags start at 0x01+; zero migration for existing data |
| Threshold | `key_len + value_len > 4000` | aligned with the 4096 page-item buffer |
| Single-level indirect | 1 index page + 64 data pages ≈ 1 MB | inline-buf headroom; multi-level streaming reserved |
| Standard page header | full LCBP header | recover / compact compatibility |

Leak-prevention invariants: overwrite success frees the old chain; leaf commit failure rolls back and frees the new chain; freeing writes a `PID_FREED` tombstone; recover uses `has_record` so stale on-disk headers never resurrect dead pages.

Implementation: [`crates/storage/src/overflow.rs`](./crates/storage/src/overflow.rs) · [`crates/storage/src/pager.rs:free_overflow_vpid`](./crates/storage/src/pager.rs) · [`crates/storage/src/meta_cache.rs`](./crates/storage/src/meta_cache.rs)

</details>

---

## Protocol Facades

| Protocol | Port | Status | Notes |
|---|---:|---|---|
| **RESP2** (Redis-compatible) | **6379** | Stable | 5 data structures + Geo + Bitmap; automatic large-value overflow |
| **HTTP REST** | **6778** | Stable | KV + SQL JSON API + CORS + Bearer auth + Prometheus `/metrics` |
| **MySQL wire** | **5434** | Stable SQL subset | `mysql` CLI / drivers direct connect; native/caching_sha2 auth + opt-in TLS |
| **PostgreSQL wire** | **5435** | Stable SQL subset | `psql` / drivers; SCRAM-SHA-256 + opt-in TLS; shares kernel with MySQL facade |
| **Binary** (internal) | **5433** | Internal | test / benchmark tooling; use REST/RESP/SQL for external access |
| MongoDB (BSON) | — | Roadmap | see [docs/DESIGN.md `10](./docs/DESIGN.md) |

### RESP2 surface

| Structure | Commands |
|---|---|
| String | `SET/GET/DEL/EXISTS/STRLEN/TYPE`, `MGET/MSET/MSETNX`, `INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT/APPEND/SETNX`, `GETRANGE/SETRANGE/GETDEL/GETSET` |
| Hash | `HSET/HMSET/HSETNX/HGET/HMGET/HDEL/HEXISTS/HLEN/HGETALL/HKEYS/HVALS/HSCAN/HINCRBY/HINCRBYFLOAT/HSTRLEN/HRANDFIELD` |
| Set | `SADD/SREM/SISMEMBER/SMISMEMBER/SCARD/SMEMBERS/SSCAN/SPOP/SRANDMEMBER`, `SINTER/SUNION/SDIFF/SINTERCARD/SINTERSTORE/SUNIONSTORE/SDIFFSTORE` |
| List | `LPUSH/RPUSH/LPOP/RPOP` (with count), `LLEN/LRANGE/LINDEX/LSET`, `LREM/LTRIM/LPOS/LINSERT` |
| ZSet | `ZADD/ZREM/ZSCORE/ZMSCORE/ZCARD/ZCOUNT/ZINCRBY`, `ZRANGE/ZREVRANGE/ZRANGEBYSCORE/ZRANK/ZREVRANK`, `ZPOPMIN/ZPOPMAX`, `ZINTERSTORE/ZUNIONSTORE` |
| Geo / Bitmap | `GEOADD/GEOPOS/GEODIST/GEOSEARCH` (52-bit geohash reusing ZSet dual index); `SETBIT/GETBIT/BITCOUNT/BITPOS` |
| Vector | `PUTVEC/GETVEC/VECSEARCH/DELVEC` (single-layer vector table + packed block extents + CPU Flat exact Top-K) |
| Connection | `PING/ECHO/AUTH/QUIT/HELLO/SELECT/COMMAND` (pipeline FIFO reordering, TCP_NODELAY) |

> Not supported (recorded): TTL family, cross-key atomics (`BITOP/SMOVE/LMOVE/BLPOP`), ZSTORE `WEIGHTS/AGGREGATE`, Stream, HyperLogLog; MSETNX / Set algebra / `*STORE` are non-atomic across shards.

**Sharding by db & table**: `SELECT n` picks a persisted db id; key colon prefix picks a table (`SET user:1000 x` → table `user`, key `1000`; only the first colon splits). Tables are lazily created by the owning shard on first read/write. `precreate_dbs = N` pre-creates `db1..dbN`.

**Vector namespace**: `vec:` is reserved and is not split as a `table:key` prefix. Point keys use `vec:{scope}:{id}`; `VECSEARCH` accepts only a single-scope prefix such as `vec:docs:` and requires affinity routing with domain depth 2 and `:` as separator. Reply scores are L2 distance, positive dot product for `IP`, and cosine similarity for `COSINE`.

~~~bash
redis-cli PUTVEC vec:docs:a 3 L2 model-a v1 1 0 0
redis-cli GETVEC vec:docs:a
redis-cli VECSEARCH vec:docs: 3 L2 2 1 0 0
redis-cli DELVEC vec:docs:a
~~~

### SQL facades — MySQL + PostgreSQL wire

Both facades share the same parser, planner, aggregation state machine, and storage kernel; only framing and result-set encoding differ. MySQL-write / psql-read consistency is verified.

~~~bash
mysql -h127.0.0.1 -P5434 -uroot -ps3cret --default-auth=mysql_native_password
psql "host=127.0.0.1 port=5435 user=root dbname=default password=s3cret"
~~~

~~~sql
CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64) UNIQUE,
                    name TEXT NOT NULL, score DOUBLE PRECISION, INDEX(name), INDEX(score));
INSERT INTO users VALUES (1,'a@x','alice',95.5), (2,'b@x','bob',80.0);
SELECT name, id FROM users WHERE name = 'alice';           -- covering index, no table lookup
SELECT id FROM users WHERE score BETWEEN 80 AND 99 AND name != 'bob'
  ORDER BY score DESC, id LIMIT 10 OFFSET 5;
SELECT COUNT(*) FROM users WHERE name IN ('alice', 'bob');
UPDATE users SET score = 99.0 WHERE id = 1;
DELETE FROM users WHERE score < 60;
~~~

**Transactions**: `BEGIN / START TRANSACTION / COMMIT / ROLLBACK` on both protocols. Writes buffer per connection; COMMIT applies shard-grouped batches with validate-then-write and replies only after WAL fsync — **COMMIT return means durable**, independent of `wal_mode`.

| Isolation level | Implementation | Semantics |
|---|---|---|
| READ UNCOMMITTED / READ COMMITTED | RC (default) | read committed + RYOW for this transaction's pk point reads |
| REPEATABLE READ / SERIALIZABLE | row-level OCC validation | pk point reads record a fingerprint and re-check at commit; concurrent modification → **40001 / 1213**; prevents dirty read / non-repeatable read / lost update / row-level write skew, **does not prevent phantoms** |

<details>
<summary><b>Prepared statements, types, SQL capability boundaries, and gaps</b></summary>

- **Prepared statements / ORM**: `?` (MySQL) and `$n` (PG) placeholders with AST template binding; MySQL `COM_STMT_*` and PG extended query protocol (Parse/Bind/Describe/Execute/Sync). Verified drivers: mysql-connector-python (prepared), psycopg3; Go database/sql, JDBC, mysql2, node-postgres, pgx take the same path. `asyncpg` is not yet guaranteed (Flush timing dependency).
- **Types**: `INT/BIGINT/SMALLINT → I64`, `BOOLEAN → Bool`, `DOUBLE/FLOAT/REAL → F64`, `DECIMAL/NUMERIC(p,s) → fixed-point i128`, `TEXT/VARCHAR/CHAR → Str`, `BLOB/BYTEA → Bytes`, `DATE/TIME/TIMESTAMP/DATETIME → i64 µs (naive UTC)`, `JSON/JSONB → text Bytes`, `UUID → 16 B`. Time/boolean/UUID/DECIMAL render natively per column type on both facades.
- **Execution model**: index and data rows coexist on the same shard (routed by pk hash); `WHERE pk =` hits one shard; indexed columns broadcast local index scan + local table lookup; no index → full scan + residual filter. Two-layer bloom pruning (worker route cache + shard-local bloom) for equality. Covering index skips table lookup; UNIQUE equality stops early. DELETE/UPDATE with index/scan predicates are two-phase (collect pks, then dispatch; non-atomic, gap recorded).
- **Syntax boundary**: `UNION/INTERSECT/EXCEPT`, window functions, `GROUP_CONCAT/STRING_AGG/ARRAY_AGG`, `RETURNING`, standalone `CREATE INDEX`, `WITH` (CTE), `LIKE` with non-prefix wildcards, and column-column comparison are rejected (explicit errors). Like prefix `LIKE 'a%'` → range.
- **Transactional boundary**: single-shard transactions are strictly atomic; cross-shard transactions are best-effort; ROLLBACK/disconnect discards at zero cost; DDL is rejected inside a transaction. Plain UNIQUE is cross-shard best-effort — use `GLOBAL UNIQUE` for global uniqueness.
- **Scope gaps**: no client-cert mutual auth / SCRAM channel binding; single `sql_password` (no per-user permission system); no top-k ORDER BY pushdown; schema broadcast is non-atomic (idempotent retry); aggregates lack `GROUP_CONCAT`/window functions. Full matrix: [docs/SQL-FEATURES.md](./docs/SQL-FEATURES.md).

</details>

### REST facade (HTTP/1.1, 6778)

Zero-dependency hand-written HTTP/1.1 (keep-alive; Content-Length only) for AI tools, web frontends, and monitoring.

~~~bash
# KV (string or number; numbers use the native binary tag, interop with RESP)
curl -X PUT localhost:6778/v1/kv/user/alice -d '{"value":"hello"}'
curl localhost:6778/v1/kv/user/alice              # {"value":"hello"}  (404 = not found)
curl -X DELETE localhost:6778/v1/kv/user/alice    # {"deleted":true}

# SQL
curl -X POST localhost:6778/v1/sql -d '{"query":"SELECT * FROM rt WHERE id = 1", "db":"optional"}'

# Observability
curl localhost:6778/metrics                       # Prometheus text
curl localhost:6778/v1/status                     # version / uptime / shards / protocols / workers
curl localhost:6778/v1/debug/sql-cache            # worker route-cache stats (auth required)
~~~

- **Auth**: non-empty `http_token` requires `Authorization: Bearer <token>` except `/metrics` and `/v1/status`.
- **Error mapping**: syntax / unknown column / unknown db → 400; duplicate key → 409; engine error → 500; KV not found → 404.
- **CORS**: `http_cors_origin = "*"` or a specific origin; OPTIONS preflight returns 204.

> Unified record encoding + value tag (`TAG_RAW/TAG_I64/TAG_F64/TAG_STR/TAG_DOC`) means a new protocol needs only a parser + adapter under `crates/network/src/protocol/<x>/`, with no storage-layer change.

---

## Embedded Library

Use the `nexusdb` library target when an application needs the same shard, storage, and WAL engine in-process without opening network listeners. The embedded API exposes sync and runtime-agnostic async methods:

- **Point KV**: `set` / `get` / `del` (sync + async)
- **Batched KV**: `set_many` / `get_many` (sync + async)
- **Type-aware reads**: `get_typed` / `get_many_typed_async` decode the internal value tag into `TypedValue`
- **Scans**: `list` / `list_prefix` / `list_limit` / `list_range` / `list_range_prefix` (sync + async), plus typed variants

`EmbeddedOptions` configures shard-thread count, per-shard cache capacity, WAL mode, and `StdFs` or Linux `io_uring` persistence.

~~~rust
use nexusdb::{EmbeddedOptions, NexusDb};

let db = NexusDb::open(EmbeddedOptions::new("./app-data"))?;
let app = db.ensure_database("app")?;
let cache = app.create_table("name_to_id")?;

// Batch write + type-aware scan in one round-trip
cache.set_many(&[(b"alice", b"1001"), (b"bob", b"1002")])?;
for (name, typed) in cache.list_typed()? {
    let id = typed.as_bytes().unwrap();  // raw payload, no tag
    println!("{name:?} -> {id:?}");
}

// Range scan: closed-open [b, d) over the key space
let range = cache.list_range(b"b", b"d", 0)?;
drop(cache);
drop(app);
db.close()?;
~~~

See [Embedded KV API](./docs/EMBEDDED-KV.md) for dependency setup, table provisioning, async/batched operations, scans, type-aware reads, lifecycle rules, and Windows compatibility; SQL dialect details live in [docs/SQL-FEATURES.md](./docs/SQL-FEATURES.md).

---

## Configuration

Full commented template: [`config/nexusdb.toml`](./config/nexusdb.toml).

~~~toml
[server]
listen_addr = "0.0.0.0:5433"     # Binary protocol
redis_addr = "0.0.0.0:6379"      # RESP (empty = disable)
sql_addr = "0.0.0.0:5434"        # MySQL wire (empty = disable)
pg_addr = "0.0.0.0:5435"         # PostgreSQL wire (empty = disable)
http_addr = "0.0.0.0:6778"       # HTTP REST (empty = disable)
worker_count = 2                 # fixed size when auto=false; floor when auto=true
sql_password = ""                # shared by MySQL/PG; non-empty → PG SCRAM-SHA-256
redis_password = ""              # RESP AUTH
http_token = ""                  # REST Bearer token
http_cors_origin = ""            # "*" or a specific origin
tls_cert = ""                    # SQL/PG opt-in TLS
tls_key = ""
max_key_bytes = 1024
max_value_bytes = 1048576        # values > ~4 KB auto overflow

[server.worker_scale]
auto = true                      # default ON
min_workers = 0                  # 0 = server.worker_count
max_workers = 0                  # 0 = min_workers * 4 (cap 1024)
high_watermark = 64
low_watermark = 16
pending_high_watermark = 1024
scale_up_window_ms = 1000
scale_down_idle_ms = 30000
cooldown_ms = 1000
tick_ms = 200
adaptive_lb = true

[storage]
block_root = "./data"
num_shards = 6                   # cross-shard only hash(key), lock-free
io_backend = "io_uring"          # "stdfs" | "io_uring"
chunk_cache_size = 16            # ChunkList LRU capacity
create_if_missing = true
default_db = "default"
default_table = "default"
precreate_dbs = 0                # pre-create db1..dbN for SELECT n

[log]
level = "info"                   # error|warn|info|debug|trace
dir = "./logs"                   # empty = stderr only
buffer_kb = 64
flush_interval_ms = 500
stderr = true
~~~

> `max_value_bytes` defaults to **1 MB** (1 MiB + 64 B headroom for tag bytes); `max_key_bytes` stays at 1024 B because keys participate in internal-page routing and do not overflow.

<details>
<summary><b>Windows (Beta) — status, build, and gotchas</b></summary>

> Status (2026-08-13): Windows build runs end-to-end with blocking `std::net::TcpListener` + one `std::thread` per connection. Linux continues with io_uring + epoll + coroutine scheduler. Full design and pitfalls: [docs/plans/2026-08-13-windows-portability.md](./docs/plans/2026-08-13-windows-portability.md) + [docs/plans/2026-08-13-windows-iocp.md](./docs/plans/2026-08-13-windows-iocp.md).

- **Works today**: Binary (5433) + RESP2 (6380); RESP commands `PING/AUTH/SELECT/SET/GET/DEL/MGET/MSET/EXISTS/STRLEN/TYPE/INCR/APPEND/SETNX/GETSET`; WAL persistence and crash recovery with the same disk format as Linux; Ctrl-C graceful shutdown; default `stdfs` backend (config `io_uring` auto-corrected).
- **Not yet on Windows**: MySQL/PostgreSQL/HTTP/TLS facades; IOCP/RIO runtime; io_uring backend; Linux memtier/performance numbers do not apply.
- **Build / run**:

~~~bash
rustup default stable-x86_64-pc-windows-msvc
git clone https://github.com/Nexus-Aethra/NexusDB.git
cd NexusDB
cargo build --release --workspace
# minimal config with redis_addr = "127.0.0.1:6380", worker_count = 1,
# sql_addr/pg_addr/http_addr = "", io_backend = "stdfs", num_shards = 2
./target/release/NexusDB.exe --config config/nexusdb-test.toml
~~~

- **Gotchas**: avoid local redis-server on 6379 (use 6380); listener `set_nonblocking(true)` is inherited by child sockets from winsock — connection threads must treat `WSAEWOULDBLOCK`/`WSAETIMEDOUT` as backpressure, never close the connection; future IOCP `OverlappedData` needs `#[repr(C)]` with `OVERLAPPED` first.

</details>

---

## Crate Map & Quality

| Crate | Responsibility |
|---|---|
| [`crates/scheduler`](./crates/scheduler) | single-thread coroutine scheduler + io_uring bridge (`SchedHandle`, `drive_blocking`, `io_ops`, `FdPool`, `spawn_on_low`) |
| [`crates/page`](./crates/page) | LCB-Tree pages: leaf/insert/split/delete/checkpoint/prefix compression/item encoding |
| [`crates/storage`](./crates/storage) | `Pager`, flat `MetaCache` + dirty window, `NowChunks`, `ChunkList` LRU, `ChunkLiveness` + GC, overflow pages, recovery, tombstones |
| [`crates/network`](./crates/network) | five protocol facades, `WorkerManager` autoscaling, dynamic `ReplyBusSet`, `KvLimits`, TLS |
| [`crates/shard_manager`](./crates/shard_manager) | `ShardManager` / `Router` / `Inbox` / `TaskReplyBus`, latency probe, stress bench |
| [`crates/config`](./crates/config) | TOML config + `[server.worker_scale]` validation |
| [`crates/scanner`](./crates/scanner) | offline scanner CLI |
| [`src/main.rs`](./src/main.rs) | server entry, signal handling, graceful shutdown |

~~~bash
# Full regression (1,400+ listed tests; expect 0 failed)
RUST_MIN_STACK=8388608 cargo test --workspace --no-fail-fast

# Formatting / lints (0-warning hard constraint)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# Release build + run
cargo build --release --workspace
RUST_MIN_STACK=8388608 ./target/release/NexusDB --config config/nexusdb.toml

# Perf probe: histogram dumped to stderr on SIGTERM
NLOG_PROBE=1 ./target/release/NexusDB --config config/nexusdb.toml

# Focused dev iteration
cargo test -p storage --lib
cargo test -p shard_manager --lib
cargo test -p network --test worker_autoscaling
~~~

Design highlights: modularized source tree, every source file roughly ≤1250 lines; large-data SQL e2e suite (`sql_bigdata.rs`) exercises 20K-row COUNT/filter/aggregation/GROUP BY/pagination/JOIN/UPDATE/DELETE and reconnect durability.

---

## Troubleshooting & Boundaries

| Symptom | Likely cause / action |
|---|---|
| startup `permission denied` / `disk full` | check `[storage].block_root` permissions / disk space |
| startup hangs at io_uring init | container/sandbox without io_uring support; set `io_backend = "stdfs"` |
| `RST_STREAM` tail-latency spikes | TCP_NODELAY / network caveats; see [docs/AGENTS.md](./docs/AGENTS.md) |
| p99 spikes to ms level | usually disk fsync queuing; use NVMe and compare with `NLOG_PROBE=1` |
| large-value GET returns `ERR ... value too long` | payload exceeds `max_value_bytes` (default 1 MB) |
| data not found | multi-db: confirm the db used at SET (`SELECT dbname`); the default db is always valid |

<details>
<summary><b>Known gaps and debug probes</b></summary>

### Known gaps

- **vpid reclamation**: vpids are not reclaimed; under heavy-delete workloads `Vec<PidLocation>` grows to the max vpid.
- **per-db per-mate**: currently all dbs share one mate file; can be split for many dbs + large vpid.
- **PG / MySQL / MongoDB protocols**: DESIGN `10 roadmap; MySQL/PG delivered, MongoDB pending unified record encoding adapter.
- **Range scan / cursor**: dependency for List/ZSet/Stream, planned next.
- **Transaction / MVCC**: single-thread Pager is naturally serial; no urgent need for MVCC today.

### Debug probes

Start with `NLOG_PROBE=1`; on SIGTERM a 16-bucket histogram is dumped to stderr:

- `flush_coroutine_total_ns` — total time of one flush coroutine (write + fsync)
- `drive_async_flush_round_ns` / `drive_until_idle_ns` — shard event-loop stages
- `block_on_io_ns` / `poll_wait_ns` — sync wait / poll wakeup
- `backpressure_sync_write_ns` — backpressure-degraded sync write (≈0 = not triggered)
- `in_flight_peak` — async flush depth peak

</details>

---

## Documentation Index

| Reader | Document |
|---|---|
| Evaluation / day one | this README + [docs/GUIDE.md](./docs/GUIDE.md) usage guide |
| In-process Rust KV use | [docs/EMBEDDED-KV.md](./docs/EMBEDDED-KV.md) |
| Architecture (10 sections) | [docs/DESIGN.md](./docs/DESIGN.md) |
| SQL dialect authority | [docs/SQL-FEATURES.md](./docs/SQL-FEATURES.md) |
| Development handoff (progress / gotchas / TODO) | [docs/AGENTS.md](./docs/AGENTS.md) |
| Fix history (F1–F…) | [docs/CHANGELOG.md](./docs/CHANGELOG.md) |
| Audit remediation status | [docs/CODE-AUDIT-REPORT-2026-10-16.md](./docs/CODE-AUDIT-REPORT-2026-10-16.md) |
| Active plans, incident reports, archive | [docs index](./docs/README.md) |
| Bug root-cause investigation example | [`docs/bug-report-btree-split-routing.md`](./docs/bug-report-btree-split-routing.md) |

---

## License

NexusDB source is licensed under the **Apache License 2.0** — see [LICENSE](./LICENSE).

Acknowledgments: the protocol layer draws on [monoio](https://github.com/bytedance/monoio) / `tokio`'s io_uring experimental branch; performance baselines reference [memtier_benchmark](https://github.com/RedisLabs/memtier_benchmark).
