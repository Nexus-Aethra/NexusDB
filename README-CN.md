<div align="center">
  <a href="./README.md">English</a> · <b>简体中文</b>
</div>

<p align="center">
  <img src="./docs/assets/brand/logo.svg" width="112" height="112" alt="NexusDB logo">
</p>

<h1 align="center">NexusDB</h1>

<p align="center">
  <b>单机 KV + SQL 数据库引擎</b><br/>
  <sub>一套存储内核 · 五种协议入口 · 同一份数据 · 零异步运行时</sub>
</p>

<p align="center">
  <img alt="Rust 2024" src="https://img.shields.io/badge/Rust-2024-111113?style=for-the-badge&logo=rust&logoColor=f2ede3">
  <img alt="io_uring" src="https://img.shields.io/badge/io__uring-ff6a3d?style=for-the-badge&logo=linux&logoColor=111113">
  <img alt="Tests 1400+" src="https://img.shields.io/badge/Tests-1%2C400%2B%20listed-2f6b45?style=for-the-badge">
  <img alt="Clippy 0 warnings" src="https://img.shields.io/badge/Clippy-0%20warnings-2f6b45?style=for-the-badge">
  <img alt="License Apache 2.0" src="https://img.shields.io/badge/License-Apache--2.0-c2411c?style=for-the-badge">
</p>

<p align="center">
  <img src="./docs/assets/readme/hero-zh.svg" alt="NexusDB 数据面：五种协议入口经自调节 worker 池分发到六个 share-nothing shard，共用一套存储内核" width="100%">
</p>

<p align="center">
  <a href="#快速开始"><b>快速开始</b></a> ·
  <a href="#架构总览"><b>架构总览</b></a> ·
  <a href="#worker-自动扩缩容"><b>自动扩缩容</b></a> ·
  <a href="#性能"><b>性能</b></a> ·
  <a href="#存储引擎"><b>存储引擎</b></a> ·
  <a href="#协议门面"><b>协议门面</b></a> ·
  <a href="#配置"><b>配置</b></a> ·
  <a href="#文档索引"><b>文档</b></a>
</p>

## 这是什么

**NexusDB** 是一个用 Rust 2024 编写的高性能**单机 KV + SQL 数据库引擎**，面向**写密集、低延迟、高并发**的数据服务。五种协议门面 —— Redis 兼容 RESP2、MySQL wire、PostgreSQL wire、HTTP REST 以及内部 Binary 协议 —— 共享**同一个 worker 池、同一层 shard 分片和同一份字节数据**。

没有异步运行时。存储与网络路径运行在 **io_uring + 自研协程调度器**之上：Share-Nothing shard 线程、写时复制页、WAL、GC、以及可自动扩缩容的 worker 层。

| `01` · 协议接入 | `02` · 并发模型 | `03` · 存储内核 | `04` · 运维弹性 |
|:---|:---|:---|:---|
| **5 个门面 · 1 个进程**<br>RESP2 · MySQL wire · PostgreSQL wire · HTTP REST · Binary。不同生态的工具直接读写同一份数据。 | **Share-Nothing shards**<br>每个 shard 独占 1 个 OS 线程 + 1 个调度器 + 1 个 io_uring 实例；跨 shard 只走无锁 inbox 和 reply bus。 | **COW 页 + io_uring**<br>16 KB LCB-Tree 页、1 MB NowChunks、平坦 meta 缓存、WAL、GC，以及单个 value 最大 1 MB 的自动溢出页。 | **弹性 worker**<br>`WorkerManager` 自动从 `min` 扩到 `min×4`（上限 1024）；新连接按 least-loaded 分发；缩容只回收空闲 worker。 |

> 架构设计：[docs/DESIGN.md](./docs/DESIGN.md) · 上手指南：[docs/GUIDE-CN.md](./docs/GUIDE-CN.md) · 修复历史：[docs/CHANGELOG.md](./docs/CHANGELOG.md) · 开发交接：[docs/AGENTS.md](./docs/AGENTS.md)

---

## 快速开始

~~~bash
git clone https://github.com/Nexus-Aethra/NexusDB.git
cd NexusDB
RUST_MIN_STACK=8388608 cargo build --release --workspace
cp config/nexusdb.toml /tmp/nexus.toml        # 按需调整 listen_addr / block_root
RUST_MIN_STACK=8388608 ./target/release/NexusDB --config /tmp/nexus.toml
~~~

一个进程，五种接入方式：

~~~bash
# RESP2（Redis 兼容）
redis-cli -p 6379 PING
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello                    # "world"

# MySQL wire / PostgreSQL wire
mysql -h127.0.0.1 -P5434 -uroot --default-auth=mysql_native_password -e "SELECT 1"
psql "host=127.0.0.1 port=5435 user=root dbname=default" -c "SELECT 1"

# HTTP REST + Prometheus 指标
curl -s localhost:6778/v1/status
curl -s localhost:6778/metrics | grep nexusdb_worker
~~~

> 默认 `worker_count = 2` 且 `[server.worker_scale] auto = true`：NexusDB 以 2 个 worker 启动，负载上升时可自动扩展到 8 个；将 `auto = false` 即回到固定 worker 池。

5 分钟自检：

~~~bash
RUST_MIN_STACK=8388608 cargo test --workspace --no-fail-fast
~~~

> Docker 打包：[container/Dockerfile](./container/Dockerfile) + [container/docker-compose.yml](./container/docker-compose.yml) · 部署说明：[docs/GUIDE-CN.md](./docs/GUIDE-CN.md#docker-deployment)。

---

## 架构总览

~~~mermaid
flowchart LR
  subgraph C["客户端 · 五种生态"]
    c1["redis-cli / RESP"]
    c2["mysql / psql"]
    c3["curl / AI 工具"]
    c4["binary 压测"]
  end
  subgraph N["network crate · 全局共享 worker 池"]
    p["5 个协议门面<br/>RESP2 6379 · MySQL 5434<br/>PostgreSQL 5435 · HTTP 6778 · Binary 5433"]
    wm["WorkerManager<br/>auto 1..N · least-loaded<br/>退休总线安全回包"]
    r["Router<br/>hash(db, table, key)"]
    p --> wm --> r
  end
  subgraph S["shard_manager · share-nothing"]
    s0["shard 0<br/>Scheduler + io_uring"]
    s1["shard 1"]
    sx["... shard N"]
  end
  subgraph K["storage kernel · 同一份字节数据"]
    lcb["LCB-Tree<br/>16 KB 页"]
    nc["NowChunks<br/>1 MB COW chunk"]
    mc["MetaCache<br/>平坦 vpid 表"]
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

**一次请求，四条硬保证** —— 以 `SET user:1000 x` 为例：

~~~text
client ──▶ worker（解析 · 认证 · KvLimits · 路由）
             │  hash(key) → shard k
             ▼
      shard 线程（单线程独占，share-nothing）
             │  COW leaf 更新 → 提交点
             ▼
      TaskReplyBus ──▶ worker ──▶ client  （提交点之后才回 +OK）
             │
             └─ 异步刷盘协程：data chunk → meta window → pid.state
~~~

- **一个 key 只落一个 shard** —— 路由按 `(db, table, key)` 哈希；点操作天然单 shard，无需分布式锁。
- **先提交再回包** —— worker 线程不碰存储；`+OK` 只在 shard 提交点之后产生。
- **刷盘不在热路径** —— 持久化由独立协程执行；shard 主循环继续服务。
- **崩溃顺序固定** —— data chunk → meta window → `pid.state`；恢复时取最新完整前缀重放。

---

## Worker 自动扩缩容

以前 worker 数量是写死的数字；现在各层配置统一使用 `auto`：既可以固定池，也可以交给系统自动调节。

~~~toml
[server]
worker_count = 2               # auto=false 时固定数量；auto=true 时作为下限

[server.worker_scale]
auto = true                    # 默认开启
min_workers = 0                # 0 → server.worker_count
max_workers = 0                # 0 → min_workers × 4（硬上限 1024）
high_watermark = 64            # 每 worker 平均活跃连接高水位
low_watermark = 16
pending_high_watermark = 1024  # 待回复队列积压信号（0 = 关闭）
scale_up_window_ms = 1000      # 高负载持续时间后扩容
scale_down_idle_ms = 30000     # 空闲 worker 持续空闲后回收
cooldown_ms = 1000
tick_ms = 200
adaptive_lb = true             # 新连接 least-loaded 分发
~~~

| 模式 | 配置 | 行为 |
|---|---|---|
| **写死固定池** | `auto = false` + `worker_count = N`（或 `max_workers = N`） | 恰好 N 个 worker；不自动扩缩。 |
| **系统自调节** | `auto = true`（默认） | 从 min 启动；持续高水位自动扩容；只回收到 min 的空闲 worker。 |

- **只影响新连接** —— v1 不迁移已有连接；扩容收益来自新 worker 加入目录之后到达的新连接。
- **只回收空闲 worker** —— 缩容要求 `active_conns == 0`；shard 数量不自动调节。
- **安全退休** —— 停用 worker 会 retire 其 reply bus，迟到 shard 回包安全丢弃；槽位复用时 generation 递增且连接 id 全局唯一。
- **可观测性** —— `/metrics` 暴露 `nexusdb_workers_active`、`nexusdb_worker_connections_active`、`nexusdb_worker_scale_ups_total`、`nexusdb_worker_scale_downs_total`；`/v1/status` 包含 worker 信息；`WorkerManager::metrics()` 提供 per-worker 负载与积压快照。
- **兼容旧键名** —— TOML 旧键 `enabled` 作为 `auto` 的 serde alias 继续可用。

---

## 性能

<p align="center">
  <img src="./docs/assets/readme/benchmark-zh.svg" alt="Worker 扩缩容 RESP 吞吐基准：固定 1/2/4 worker 与自动 1→4" width="100%">
</p>

**最新扩缩容快照** —— RESP 门面，64 连接，`pipeline=16`，`SET:GET=1:9`，64 B value，6 shards，`io_uring`，`wal_mode=off`，本机 loopback，release 构建，20 核 Linux，每轮 8 秒。4 轮中位数（旧 main 基线 3 轮）；本机重复波动约 ±10–20%。

| 配置 | ops/s（中位数） | 相对固定 1 worker | p50 / p99 |
|---|---:|---:|---:|
| 固定 1 worker | 318,738 | — | 2.62 ms / 6.24 ms |
| 固定 2 worker | 511,284 | +60% | 1.80 ms / 4.74 ms |
| **自动 1 → 4 worker**（扩容后接入新连接） | **857,303** | **+169%** | **1.06 ms / 2.88 ms** |
| 固定 4 worker | 988,659 | +210% | 0.97 ms / 3.55 ms |
| 旧 `main` @ `4615a6e`，固定 2 worker | 476,138 | +49% | 1.64 ms / 4.02 ms |

> v1 边界：如果所有连接在扩容前一次性建立，v1 不会迁移连接；自动扩缩容吞吐会停留在最小 worker 基线附近。收益出现在扩容完成后继续有新连接 / 重连 / 客户端池扩张到达时。

<details>
<summary><b>历史性能快照、SQL 基线与调优指南</b></summary>

### 历史小 value 写密集基线

`memtier_benchmark --ratio=1:1 --pipeline=16 --threads=4 --clients=8 --data-size=64 --test-time=30`

| 指标 | 当前（String 命令集 + 热路径优化） | 热路径优化前 | GC 启用前 |
|---|---:|---:|---:|
| 吞吐 | **240–310K ops/s** | 201K | 198K |
| p50 | **1.8–2.0 ms** | 2.46 ms | 2.5 ms |
| p99 | **3.4–4.7 ms** | 5.34 ms | 5.4 ms |
| MSET（10 keys，`redis-benchmark -P 16`） | **107–132K cmd/s ≈ 1.1–1.3M key/s** | — | — |

### 多场景快照（2026-07-28，4 线程 × 25 连接，pipeline=16）

| 场景 | 吞吐 | 备注 |
|---|---:|---|
| GET（预热后） | **395K ops/s** | 读路径三源查找 |
| SET，pipeline=1 | 174K，**p50 0.51 ms** | 单请求延迟视角 |
| 混合 1:9（读多） | 315K | |
| 混合 1:1 | 249K | 数据结构接入后 String 热路径无回退 |
| HSET/SADD/ZADD/LPUSH（百万 key 分散） | 44–97K | 复合 op 多次 BTree 遍历，优化方向已识别 |

### 仓库脚本快照（2026-10-19，`scripts/run_memtier_bench.sh` 默认参数）

4 线程 × 8 客户端，pipeline 16，64 B value，预载 10 万 key；4 workers / 4 shards / io_uring / wal off。

| 场景 | 吞吐 | p50 | p99 |
|---|---:|---:|---:|
| overwrite（1:0，10 万 key 覆盖写） | 62–88K ops/s | 3.9–4.9 ms | 70–86 ms |
| fresh-write（1:0，新 key 写） | 15–17K ops/s | 30–33 ms | 62–69 ms |
| mixed（1:1） | 19–21K ops/s | 25.6–26.5 ms | 57–59 ms |
| read-heavy（1:9） | 21–23K ops/s | 25.3–25.6 ms | 55–56 ms |
| hot-read（1:99，1% 热 key） | 20–22K ops/s | 25.0–25.5 ms | 51–52 ms |

> 该表在高负载开发桌面机上测得（浏览器 / IM / IDE 常驻），会话间波动可能很大，不作为采购依据；同条件背靠背 A/B 见 [docs/CODE-AUDIT-REPORT-2026-10-16.md](./docs/CODE-AUDIT-REPORT-2026-10-16.md)。

### 热路径延迟探针（`NLOG_PROBE=1` 启动，SIGTERM dump）

| 阶段 | 1–10 µs 桶占比 | 2–5 ms 桶占比 | 说明 |
|---|---:|---:|---|
| `flush_coroutine_total_ns` | 主导 | ≈ 0% | fsync 全部从主循环搬出 |
| `drive_async_flush_round_ns` | 主导 | ≈ 0% | shard 事件循环零阻塞 |
| `drive_until_idle_ns` | 主导 | ≈ 0% | 协程调度低开销 |
| `block_on_io_ns` | 主导 | ≈ 0% | 同步 IO 路径未被触发 |
| `backpressure_sync_write_ns` | 主导 | ≈ 0% | 背压未退化 |

### 大 value 快照

`memtier_benchmark --data-size=65536 --pipeline=4 --threads=2 --clients=4 --test-time=20`

| 指标 | 数值 |
|---|---:|
| 吞吐 | **31K ops/s（约 2 GB/s 写带宽）** |
| p50 | **0.74 ms** |
| p99 | **5.15 ms** |
| 单 key 上限 | 1 MB（64 + 1 个溢出页） |

### 崩溃恢复与 GC 空间观测

| 场景 | 结果 |
|---|---|
| 周期刷盘后 `kill -9` → reopen | 数据完整；`pid.state` 快速路径跳过 header 扫描 |
| 20 × 覆盖写 512 KB → reopen | 活页数与上轮持平（防复活 + 防泄漏） |
| 半空 block → drain 排空 | block 文件 unlink，data 目录稳定 |
| 1 MB × 20 SET → reopen | data 不发散，`du` ≈ 17 MB / 6 block |

### 调优指南

| 参数 | 建议 |
|---|---|
| `io_backend` | `io_uring`（NVMe 上 +30–50% vs `stdfs`）；容器 / 沙箱不支持时改 `stdfs` |
| `chunk_cache_size` | 默认 16（16 MB 热缓存）；GC 后一般无需调大 |
| `num_shards` | ≤ CPU 物理核数；超过核心数会导致线程跨核调度毛刺 |
| `max_key_bytes` | 维持 1024 B（key 参与 internal page 路由） |
| `max_value_bytes` | 默认 1 MB；≤ 4 KB inline，否则走溢出页链 |

调优方法：`NLOG_PROBE=1` 压测 → 看 `flush_coroutine_total_ns` / `drive_async_flush_round_ns` 直方图定位瓶颈 → 改参 → 复跑 memtier；调优后必跑 `cargo test --workspace`。

### SQL 基线（5000 行 × 2 索引表，4 连接，MySQL wire 全链路）

| 场景 | 吞吐 | p50 |
|---|---:|---:|
| pk 点查 | ~57K qps | 55 µs |
| UNIQUE 等值（早停） | ~37K qps | 60 µs |
| 等值 miss（零任务短路） | ~62K qps | 35 µs |
| 等值 100 行（覆盖索引） | ~4–5.7K qps | 0.7 ms |
| ORDER BY + LIMIT（索引 100 行） | ~2.9K qps | 1.2 ms |
| DELETE / INSERT（pk） | ~11K qps | 0.11 ms |
| 全表扫 5K 行（+ 过滤 / COUNT） | ~70 qps | 55 ms |

</details>

---

## 存储引擎

~~~text
┌─ 1 MB chunk ─────────────────────────────────────────────────────┐
│  P00   P01   P02   ...   P63         每个 page = 16 KB          │
└──────────────────────────────────────────────────────────────────┘
      │ COW leaf 更新 → 提交点 → 回包
      ▼
  data chunk  ──▶  meta window  ──▶  pid.state
  （数据内容）      （vpid→位置）      （最后确认刷盘点）
~~~

| 量 | 数值 | 出现位置 |
|---|---:|---|
| 页 | 16 KB | LCB-Tree 节点；溢出页载荷单元 |
| chunk | 1 MB = 64 页 | 写 / 刷盘 / GC 的单元 |
| meta 条目 | 每 vpid 8 B `PidLocation` | meta : data = 1 : 2048 |
| 热 chunk 缓存 | 16 chunk = 16 MB（`chunk_cache_size`） | ChunkList LRU |
| 异步刷盘深度 | ≤ 8 chunk（`MAX_INFLIGHT_CHUNKS`） | 超限退化为同步写 |
| key / value 上限 | 1 KB / 1 MB | 协议层；value > ~4 KB 自动切溢出页链 |

### 单层向量表（Phase 1）

- **专用向量表**建表时固定 `VectorIndexType`（当前支持 `Flat`，`Ivf`/`Hnsw` 预留）。DB TableDirectory 只保存表元数据与 `VectorMeta` 根页，不再为每个向量维护 B+Tree；首次 `PUTVEC` 时可将空的 `segment_v2` 表升级为向量表以兼容旧调用。
- **复用现有 `.block` 的连续 extent** —— 向量记录存放在由 `ExtentAllocator` 分配的 4 MiB 连续 chunk run 中（4 × 1 MiB，不跨文件）。小元数据在 `VectorMeta` 页中 COW 更新，溢出时写入 `VectorBlock` 链；active buffer 满后封存为不可变 extent。
- **软删除 + 增量 compaction** —— 删除写入 tombstone；只重写死记录比例超过阈值的 extent，释放的 chunk run 在 checkpoint 后复用。
- **CPU Flat 精确检索**支持 `L2`、`IP`、`COSINE`，表 schema/metric 在首次写入时固定；IVF/PQ/HNSW 与 GPU 执行属于后续阶段。
- **有界分层**同一 shard 共享一份 Host RAM 预算，缓存键包含表 incarnation，整块 extent 读取由懒创建 worker 线程执行；`VECSEARCH` 运行在 scheduler 协程中，冷读时让出 shard，并保持同连接 pipeline 顺序。
- **复用现有 WAL 与恢复** —— 向量 put/delete 使用 per-shard WAL 的 `VectorPut`/`VectorDelete` 记录；恢复时重放未刷盘记录，并从 `VectorMeta` + extent 重建 live key 映射。`WalMode::Off` 在 flush/close 时持久化。
- **旧 `TAG_VEC` 数据不迁移**；通用 `GET` 仍返回 `ERR vector value requires GETVEC`。

<details>
<summary><b>GC 与空间回收 · 恢复 · 大 value 溢出页细节</b></summary>

### GC 与空间回收

- **活性计数** —— `ChunkLiveness::live[]` 每个 chunk 1 B 活页计数（0..64），`block_active[]` 聚合到文件。vpid 不回收，chunk/block 物理空间由 GC 回收。
- **写路径推进** —— COW alloc / delete / compact 增删计数；chunk 活页归零 → `pending_free`。
- **重启重建** —— `rebuild_from_meta` 遍历平坦 meta 重建活性，几十毫秒完成。

~~~text
victim B → 写入 A 的死槽 → 填充 A 的空 16 KB 页 → fsync
                                      ↓
                 meta CAS（vpid == B.pid ? → A.pid）→ meta fsync → promote(B)
~~~

- **chunk compact** —— 原位填充死槽；CAS 提交防并发 COW 回滚已迁移页；延迟释放避免 meta 确认前复用；低优先级协程在波次尾部运行。
- **block drain** —— 扫描半空 block（`0 < block_active ≤ 3`），每轮迁移一个 chunk，全部死亡后 unlink 文件。
- **recover 主源切换** —— `page.mate` 为主；`.block` 扫描只补缺口；`pid.state` 是快速路径（取较大位置，滞后安全），死页不会复活。

实现：[`crates/storage/src/chunk_liveness.rs`](./crates/storage/src/chunk_liveness.rs) · [`crates/scheduler/src/scheduler.rs:spawn_on_low`](./crates/scheduler/src/scheduler.rs) · [`crates/storage/src/pager.rs:start_compact`](./crates/storage/src/pager.rs)

### 大 value 溢出页

~~~text
leaf item value:
  inline:   [raw bytes]                                  （首字节 != 0x00）
  indirect: [0x00][head_vpid u64 LE][total_len u32 LE]   （13 B 描述符）

OverflowIndex 页（head_vpid）:
  [0..0x28]   标准页头（page_type = 5）
  [0x28..0x2A] count u16 LE
  [0x2A..]   count × vpid u64 LE

Overflow 数据页:
  [0..0x28]   标准页头（page_type = 4）
  [0x28..]   payload 切片（末页截断）
~~~

| 项 | 决定 | 理由 |
|---|---|---|
| 间接标记 | **0x00**（首字节） | value_codec tag 从 0x01+ 开始，存量数据零迁移 |
| 阈值 | `key_len + value_len > 4000` | 与 4096 page-item 缓冲对齐 |
| 单层间接 | 1 index 页 + 64 数据页 ≈ 1 MB | inline-buf 富余；多层流式预留 |
| 标准页头 | 完整 LCBP header | recover / compact 零改动兼容 |

防泄漏不变量：覆盖写成功释放旧链；叶子提交失败回滚并释放新链；释放写 `PID_FREED` 墓碑；recover 用 `has_record` 防旧页 header 复活死页。

实现：[`crates/storage/src/overflow.rs`](./crates/storage/src/overflow.rs) · [`crates/storage/src/pager.rs:free_overflow_vpid`](./crates/storage/src/pager.rs) · [`crates/storage/src/meta_cache.rs`](./crates/storage/src/meta_cache.rs)

</details>

---

## 协议门面

| 协议 | 端口 | 状态 | 说明 |
|---|---:|---|---|
| **RESP2**（Redis 兼容） | **6379** | Stable | 五大数据结构 + Geo + Bitmap；大 value 自动溢出页 |
| **HTTP REST** | **6778** | Stable | KV + SQL JSON API + CORS + Bearer 鉴权 + Prometheus `/metrics` |
| **MySQL wire** | **5434** | Stable SQL 子集 | `mysql` CLI / 驱动直连；native/caching_sha2 认证 + opt-in TLS |
| **PostgreSQL wire** | **5435** | Stable SQL 子集 | `psql` / 驱动；SCRAM-SHA-256 + opt-in TLS；与 MySQL 门面共内核同数据 |
| **Binary**（内部） | **5433** | Internal | 测试 / 压测工具；对外接入走 REST/RESP/SQL |
| MongoDB（BSON） | — | Roadmap | 见 [docs/DESIGN.md `10](./docs/DESIGN.md) |

### RESP2 命令面

| 结构 | 命令 |
|---|---|
| String | `SET/GET/DEL/EXISTS/STRLEN/TYPE`、`MGET/MSET/MSETNX`、`INCR/DECR/INCRBY/DECRBY/INCRBYFLOAT/APPEND/SETNX`、`GETRANGE/SETRANGE/GETDEL/GETSET` |
| Hash | `HSET/HMSET/HSETNX/HGET/HMGET/HDEL/HEXISTS/HLEN/HGETALL/HKEYS/HVALS/HSCAN/HINCRBY/HINCRBYFLOAT/HSTRLEN/HRANDFIELD` |
| Set | `SADD/SREM/SISMEMBER/SMISMEMBER/SCARD/SMEMBERS/SSCAN/SPOP/SRANDMEMBER`、`SINTER/SUNION/SDIFF/SINTERCARD/SINTERSTORE/SUNIONSTORE/SDIFFSTORE` |
| List | `LPUSH/RPUSH/LPOP/RPOP`（含 count）、`LLEN/LRANGE/LINDEX/LSET`、`LREM/LTRIM/LPOS/LINSERT` |
| ZSet | `ZADD/ZREM/ZSCORE/ZMSCORE/ZCARD/ZCOUNT/ZINCRBY`、`ZRANGE/ZREVRANGE/ZRANGEBYSCORE/ZRANK/ZREVRANK`、`ZPOPMIN/ZPOPMAX`、`ZINTERSTORE/ZUNIONSTORE` |
| Geo / Bitmap | `GEOADD/GEOPOS/GEODIST/GEOSEARCH`（52-bit geohash 复用 ZSet 双索引）；`SETBIT/GETBIT/BITCOUNT/BITPOS` |
| Vector | `PUTVEC/GETVEC/VECSEARCH/DELVEC`（单层向量表 + .block 连续 extent + CPU Flat 精确 Top-K） |
| 连接 | `PING/ECHO/AUTH/QUIT/HELLO/SELECT/COMMAND`（pipeline FIFO 重排，TCP_NODELAY） |

> 未支持（记录在案）：TTL 族、跨 key 原子（`BITOP/SMOVE/LMOVE/BLPOP`）、ZSTORE 的 `WEIGHTS/AGGREGATE`、Stream、HyperLogLog；MSETNX / Set 代数 / `*STORE` 跨 shard 非原子。

**分库分表**：`SELECT n` 选择持久化 db id；key 冒号前缀选表（`SET user:1000 x` → 表 `user`、key `1000`；只拆第一个冒号）。表由所属 shard 首次读写时惰性创建；`precreate_dbs = N` 预建 `db1..dbN`。

**Vector 命名空间**：`vec:` 为保留前缀，不再按 `table:key` 拆分。点 key 使用 `vec:{scope}:{id}`；`VECSEARCH` 只接受 `vec:docs:` 这样的单 scope 前缀，并且要求 affinity 路由的 domain depth 为 2、分隔符为 `:`。返回分数中，L2 为距离，IP 为正点积，COSINE 为余弦相似度。

~~~bash
redis-cli PUTVEC vec:docs:a 3 L2 model-a v1 1 0 0
redis-cli GETVEC vec:docs:a
redis-cli VECSEARCH vec:docs: 3 L2 2 1 0 0
redis-cli DELVEC vec:docs:a
~~~

### SQL 门面 —— MySQL + PostgreSQL wire

两个门面共享同一套解析器、规划器、聚合状态机与存储内核，仅 framing 与结果集编码不同；MySQL 写 / psql 读实测一致。

~~~bash
mysql -h127.0.0.1 -P5434 -uroot -ps3cret --default-auth=mysql_native_password
psql "host=127.0.0.1 port=5435 user=root dbname=default password=s3cret"
~~~

~~~sql
CREATE TABLE users (id BIGINT PRIMARY KEY, email VARCHAR(64) UNIQUE,
                    name TEXT NOT NULL, score DOUBLE PRECISION, INDEX(name), INDEX(score));
INSERT INTO users VALUES (1,'a@x','alice',95.5), (2,'b@x','bob',80.0);
SELECT name, id FROM users WHERE name = 'alice';           -- 覆盖索引免回表
SELECT id FROM users WHERE score BETWEEN 80 AND 99 AND name != 'bob'
  ORDER BY score DESC, id LIMIT 10 OFFSET 5;
SELECT COUNT(*) FROM users WHERE name IN ('alice', 'bob');
UPDATE users SET score = 99.0 WHERE id = 1;
DELETE FROM users WHERE score < 60;
~~~

**事务**：双协议支持 `BEGIN / START TRANSACTION / COMMIT / ROLLBACK`。写操作先在连接层缓冲；COMMIT 按 shard 分组批量应用，先验证后写入，WAL fsync 之后才回复 —— **COMMIT 返回即持久**，独立于 `wal_mode`。

| 隔离级别 | 实现 | 语义 |
|---|---|---|
| READ UNCOMMITTED / READ COMMITTED | RC（默认） | 读已提交 + 本事务 pk 点查 RYOW |
| REPEATABLE READ / SERIALIZABLE | 行级 OCC 验证 | 事务内 pk 点查记录指纹，commit 时重读比对；并发修改 → **40001 / 1213**；防脏读 / 不可重复读 / 丢失更新 / 行级写偏斜，**不防幻读** |

<details>
<summary><b>预处理语句、类型、SQL 能力边界与 gap</b></summary>

- **预处理语句 / ORM**：MySQL `?`、PG `$n` 占位符，AST 模板绑定；MySQL `COM_STMT_*` 与 PG 扩展查询协议（Parse/Bind/Describe/Execute/Sync）。已验证驱动：mysql-connector-python（prepared）、psycopg3；Go database/sql、JDBC、mysql2、node-postgres、pgx 走同协议路径。`asyncpg` 暂不保证。
- **类型**：`INT/BIGINT/SMALLINT → I64`、`BOOLEAN → Bool`、`DOUBLE/FLOAT/REAL → F64`、`DECIMAL/NUMERIC(p,s) → 定点 i128`、`TEXT/VARCHAR/CHAR → Str`、`BLOB/BYTEA → Bytes`、`DATE/TIME/TIMESTAMP/DATETIME → i64 µs（naive UTC）`、`JSON/JSONB → 文本 Bytes`、`UUID → 16 B`。时间 / 布尔 / UUID / DECIMAL 按列类型在双门面原生渲染。
- **执行模型**：索引行与数据行同 shard 共存（按 pk hash 路由）；`WHERE pk =` 单 shard；索引列广播"本地索引扫 + 本地回表"；无索引走全表扫 + 残余过滤。等值查询两层布隆剪枝（worker 路由缓存 + shard 本地 bloom）。覆盖索引免回表，UNIQUE 等值首命中早停。索引/扫描条件的 DELETE/UPDATE 为两阶段（先收 pk 再逐 pk 下发，非原子，记录 gap）。
- **语法边界**：`UNION/INTERSECT/EXCEPT`、窗口函数、`GROUP_CONCAT/STRING_AGG/ARRAY_AGG`、`RETURNING`、独立 `CREATE INDEX`、`WITH`（CTE）、非前缀 `LIKE` 通配符、列列比较均显式报错。前缀 `LIKE 'a%'` 走范围扫描。
- **事务边界**：单 shard 事务严格原子；跨 shard 事务 best-effort；ROLLBACK / 断连零成本丢弃；事务内拒绝 DDL。普通 UNIQUE 跨 shard best-effort —— 需要全局唯一请用 `GLOBAL UNIQUE`。
- **功能 gap**：无客户端证书双向认证 / SCRAM channel binding；单一 `sql_password`（无 per-user 权限体系）；ORDER BY 无通用 top-k；schema 广播非原子（幂等重试）；聚合缺 `GROUP_CONCAT` / 窗口函数。完整清单见 [docs/SQL-FEATURES.md](./docs/SQL-FEATURES.md)。

</details>

### REST 门面（HTTP/1.1，6778）

零依赖手写 HTTP/1.1（keep-alive；仅 Content-Length），面向 AI 工具、Web 前端和监控接入。

~~~bash
# KV（字符串或数值；数值走原生二进制 tag，与 RESP 互通）
curl -X PUT localhost:6778/v1/kv/user/alice -d '{"value":"hello"}'
curl localhost:6778/v1/kv/user/alice              # {"value":"hello"}  (404 = 不存在)
curl -X DELETE localhost:6778/v1/kv/user/alice    # {"deleted":true}

# SQL
curl -X POST localhost:6778/v1/sql -d '{"query":"SELECT * FROM rt WHERE id = 1", "db":"optional"}'

# 可观测性
curl localhost:6778/metrics                       # Prometheus 文本
curl localhost:6778/v1/status                     # version / uptime / shards / protocols / workers
curl localhost:6778/v1/debug/sql-cache            # worker 路由缓存统计（需鉴权）
~~~

- **鉴权**：`http_token` 非空时，除 `/metrics`、`/v1/status` 外要求 `Authorization: Bearer <token>`。
- **错误映射**：语法 / 未知列 / 未知库 → 400；duplicate key → 409；引擎错误 → 500；KV 不存在 → 404。
- **CORS**：`http_cors_origin = "*"` 或具体 origin；OPTIONS preflight 返回 204。

> 统一记录编码 + value tag（`TAG_RAW/TAG_I64/TAG_F64/TAG_STR/TAG_DOC`）让新协议只需在 `crates/network/src/protocol/<x>/` 增加 parser + adapter，无需修改存储层。

---

## 嵌入式库

当应用需要在不监听网络端口的情况下使用同一套 shard、存储与 WAL 引擎，可使用 `nexusdb` 库目标。嵌入式 API 同时提供同步与运行时无关的异步方法：

- **单点 KV**：`set` / `get` / `del`（同步 + 异步）
- **批量 KV**：`set_many` / `get_many`（同步 + 异步）
- **类型感知读取**：`get_typed` / `get_many_typed_async` 将内部 value tag 解码为 `TypedValue`
- **扫描**：`list` / `list_prefix` / `list_limit` / `list_range` / `list_range_prefix`（同步 + 异步），以及类型感知变体

`EmbeddedOptions` 配置 shard 线程数、per-shard 缓存容量、WAL 模式，以及 `StdFs` 或 Linux `io_uring` 持久化后端。

~~~rust
use nexusdb::{EmbeddedOptions, NexusDb};

let db = NexusDb::open(EmbeddedOptions::new("./app-data"))?;
let app = db.ensure_database("app")?;
let cache = app.create_table("name_to_id")?;

// 批量写 + 一次往返完成类型感知扫描
cache.set_many(&[(b"alice", b"1001"), (b"bob", b"1002")])?;
for (name, typed) in cache.list_typed()? {
    let id = typed.as_bytes().unwrap();  // 原始 payload（无 tag）
    println!("{name:?} -> {id:?}");
}

// 范围扫描：闭开区间 [b, d)
let range = cache.list_range(b"b", b"d", 0)?;
drop(cache);
drop(app);
db.close()?;
~~~

完整 API（依赖、表创建/选择、异步与批量操作、列表/范围扫描、类型读取、生命周期、Windows 兼容）见 [Embedded KV API](./docs/EMBEDDED-KV.md)；SQL 方言见 [docs/SQL-FEATURES.md](./docs/SQL-FEATURES.md)。

---

## 配置

完整带注释模板：[`config/nexusdb.toml`](./config/nexusdb.toml)。

~~~toml
[server]
listen_addr = "0.0.0.0:5433"     # Binary 协议
redis_addr = "0.0.0.0:6379"      # RESP（空字符串 = 禁用）
sql_addr = "0.0.0.0:5434"        # MySQL wire（空字符串 = 禁用）
pg_addr = "0.0.0.0:5435"         # PostgreSQL wire（空字符串 = 禁用）
http_addr = "0.0.0.0:6778"       # HTTP REST（空字符串 = 禁用）
worker_count = 2                 # auto=false 时固定数量；auto=true 时作为下限
sql_password = ""                # MySQL/PG 共用；非空时 PG 走 SCRAM-SHA-256
redis_password = ""              # RESP AUTH
http_token = ""                  # REST Bearer token
http_cors_origin = ""            # "*" 或具体 origin
tls_cert = ""                    # SQL/PG opt-in TLS
tls_key = ""
max_key_bytes = 1024
max_value_bytes = 1048576        # 超过约 4 KB 自动走溢出页

[server.worker_scale]
auto = true                      # 默认开启
min_workers = 0                  # 0 = server.worker_count
max_workers = 0                  # 0 = min_workers * 4（上限 1024）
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
num_shards = 6                   # 跨 shard 仅 hash(key)，无锁
io_backend = "io_uring"          # "stdfs" | "io_uring"
chunk_cache_size = 16            # ChunkList LRU 容量
create_if_missing = true
default_db = "default"
default_table = "default"
precreate_dbs = 0                # 预建 db1..dbN 供 SELECT n 选库

[log]
level = "info"                   # error|warn|info|debug|trace
dir = "./logs"                   # 空 = 仅 stderr
buffer_kb = 64
flush_interval_ms = 500
stderr = true
~~~

> `max_value_bytes` 默认 **1 MB**（1 MiB + 64 B tag 余量）；`max_key_bytes` 维持 1024 B（key 参与 internal page 路由，不走溢出）。

<details>
<summary><b>Windows (Beta) —— 状态、编译与踩坑</b></summary>

> 状态（2026-08-13）：Windows 构建端到端跑通，采用阻塞 `std::net::TcpListener` + 每连接一个 `std::thread`。Linux 继续使用 io_uring + epoll + 协程调度器。完整设计与踩坑见 [docs/plans/2026-08-13-windows-portability.md](./docs/plans/2026-08-13-windows-portability.md) + [docs/plans/2026-08-13-windows-iocp.md](./docs/plans/2026-08-13-windows-iocp.md)。

- **目前可用**：Binary（5433）+ RESP2（6380）；RESP 命令 `PING/AUTH/SELECT/SET/GET/DEL/MGET/MSET/EXISTS/STRLEN/TYPE/INCR/APPEND/SETNX/GETSET`；WAL 持久化与崩溃恢复（与 Linux 同一磁盘格式）；Ctrl-C 优雅退出；默认 `stdfs` 后端（配置 `io_uring` 会自动纠正）。
- **尚未支持**：MySQL / PostgreSQL / HTTP / TLS 门面；IOCP / RIO runtime；io_uring 后端；Linux 上的 memtier / 性能数字不适用于 Windows。
- **编译 / 运行**：

~~~bash
rustup default stable-x86_64-pc-windows-msvc
git clone https://github.com/Nexus-Aethra/NexusDB.git
cd NexusDB
cargo build --release --workspace
# 最小配置：redis_addr = "127.0.0.1:6380", worker_count = 1,
# sql_addr/pg_addr/http_addr = "", io_backend = "stdfs", num_shards = 2
./target/release/NexusDB.exe --config config/nexusdb-test.toml
~~~

- **踩坑**：本地 redis-server 占 6379 时用 6380；winsock 会把 listener 的 `set_nonblocking(true)` 继承给子 socket，连接线程必须把 `WSAEWOULDBLOCK`/`WSAETIMEDOUT` 当作背压重试、不能关连接；未来 IOCP 的 `OverlappedData` 必须 `#[repr(C)]` 且 `OVERLAPPED` 在首字段。

</details>

---

## crate 地图与质量

| crate | 职责 |
|---|---|
| [`crates/scheduler`](./crates/scheduler) | 单线程协程调度器 + io_uring 桥（`SchedHandle`、`drive_blocking`、`io_ops`、`FdPool`、`spawn_on_low`） |
| [`crates/page`](./crates/page) | LCB-Tree 页：leaf/insert/split/delete/checkpoint/前缀压缩/item 编码 |
| [`crates/storage`](./crates/storage) | `Pager`、平坦 `MetaCache` + dirty window、`NowChunks`、`ChunkList` LRU、`ChunkLiveness` + GC、溢出页、恢复、墓碑 |
| [`crates/network`](./crates/network) | 五协议门面、`WorkerManager` 自动扩缩容、动态 `ReplyBusSet`、`KvLimits`、TLS |
| [`crates/shard_manager`](./crates/shard_manager) | `ShardManager` / `Router` / `Inbox` / `TaskReplyBus`、延迟探针、压测 |
| [`crates/config`](./crates/config) | TOML 配置加载 + `[server.worker_scale]` 校验 |
| [`crates/scanner`](./crates/scanner) | 离线扫描 CLI |
| [`src/main.rs`](./src/main.rs) | 服务器入口、信号处理、优雅退出 |

~~~bash
# 全量回归（1,400+ listed tests；预期 0 failed）
RUST_MIN_STACK=8388608 cargo test --workspace --no-fail-fast

# 格式化 / lint（0 警告硬约束）
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings

# release 构建 + 运行
cargo build --release --workspace
RUST_MIN_STACK=8388608 ./target/release/NexusDB --config config/nexusdb.toml

# 性能探针：SIGTERM 时直方图输出到 stderr
NLOG_PROBE=1 ./target/release/NexusDB --config config/nexusdb.toml

# 单 crate / 单测试快速迭代
cargo test -p storage --lib
cargo test -p shard_manager --lib
cargo test -p network --test worker_autoscaling
~~~

设计亮点：源码按职责模块化拆分，全部源文件约 ≤1250 行；大数据 SQL 端到端套件（`sql_bigdata.rs`）覆盖 2 万行 COUNT / 过滤 / 聚合 / GROUP BY / 分页 / JOIN / UPDATE / DELETE 与重连持久化。

---

## 故障排查与边界

| 现象 | 可能原因 / 处置 |
|---|---|
| 启动报 `permission denied` / `disk full` | 检查 `[storage].block_root` 权限 / 磁盘空间 |
| 启动卡在 io_uring 初始化 | 容器 / 沙箱无 io_uring 支持；设置 `io_backend = "stdfs"` |
| `RST_STREAM` 长尾突增 | TCP_NODELAY / 网络注意事项；见 [docs/AGENTS.md](./docs/AGENTS.md) |
| p99 突刺到 ms 级 | 多为磁盘 fsync 排队；切换 NVMe 并用 `NLOG_PROBE=1` 对照 |
| 大 value GET 返回 `ERR ... value too long` | payload 超过 `max_value_bytes`（默认 1 MB） |
| 数据读不到 | 多 db：确认 SET 时使用的 db（`SELECT dbname`）；默认 db 始终有效 |

<details>
<summary><b>已知 gap 与调试探针</b></summary>

### 已知 gap

- **vpid 回收**：vpid 不回收；大量删除负载下 `Vec<PidLocation>` 按最大 vpid 占用内存。
- **per-db per-mate**：当前所有 db 共用单 mate 文件；多 db + 大 vpid 场景可拆。
- **PG / MySQL / MongoDB 协议**：DESIGN `10 roadmap；MySQL/PG 已交付，MongoDB 待统一记录编码适配。
- **Range scan / cursor**：List/ZSet/Stream 的依赖项，计划下阶段。
- **Transaction / MVCC**：单线程 Pager 天然串行，当前不紧急。

### 调试探针

`NLOG_PROBE=1` 启动 → SIGTERM 时 16 桶直方图 dump 到 stderr：

- `flush_coroutine_total_ns` —— 单个落盘协程总耗时（write + fsync）
- `drive_async_flush_round_ns` / `drive_until_idle_ns` —— shard 事件循环阶段
- `block_on_io_ns` / `poll_wait_ns` —— 同步等待 / poll 唤醒
- `backpressure_sync_write_ns` —— 背压退化同步写（≈0 表示未触发）
- `in_flight_peak` —— 异步落盘深度峰值

</details>

---

## 文档索引

| 读者 | 文档 |
|---|---|
| 评估 / 第一天 | 本 README + [docs/GUIDE-CN.md](./docs/GUIDE-CN.md) 使用指南 |
| 进程内 Rust KV | [docs/EMBEDDED-KV.md](./docs/EMBEDDED-KV.md) |
| 架构设计（10 节） | [docs/DESIGN.md](./docs/DESIGN.md) |
| SQL 方言权威清单 | [docs/SQL-FEATURES.md](./docs/SQL-FEATURES.md) |
| 开发交接（进度 / gotchas / TODO） | [docs/AGENTS.md](./docs/AGENTS.md) |
| 修复历史（F1–F…） | [docs/CHANGELOG.md](./docs/CHANGELOG.md) |
| 审计整改状态 | [docs/CODE-AUDIT-REPORT-2026-10-16.md](./docs/CODE-AUDIT-REPORT-2026-10-16.md) |
| 活跃计划、故障报告与历史记录 | [文档索引](./docs/README.md) |
| Bug 根因调查示例 | [`docs/bug-report-btree-split-routing.md`](./docs/bug-report-btree-split-routing.md) |

---

## 许可证

NexusDB 源码采用 **Apache License 2.0** —— 见 [LICENSE](./LICENSE)。

致谢：协议层借鉴 [monoio](https://github.com/bytedance/monoio) / `tokio` 的 io_uring 实验分支；性能基线参照 [memtier_benchmark](https://github.com/RedisLabs/memtier_benchmark)。
