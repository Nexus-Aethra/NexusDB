# 向量 Canonical Arena 与分层存储架构

> 日期：2026-12-22
> 状态：架构设计稿，未实施
> 范围：packed VectorArena canonical 存储、B+Tree VectorRef、VectorArena WAL/Manifest/GC、有界 Host RAM、NVMe 分层、未来 DeviceBuffer/GPU
> 决策：彻底改造，不保留旧 TAG_VEC 向量记录作为 canonical；旧向量数据不迁移，升级后重新导入

## 1. 目标

1. 向量本体以 packed、固定 stride、连续 extent 的形式持久化，VectorArena 是唯一 canonical 存储。
2. B+Tree 只负责 `key → VectorRef` 目录，不再承载向量 value。
3. Host RAM 只是有界缓存，数据量可以超过内存；冷 chunk 常驻 NVMe。
4. 第一阶段实现 CPU Flat 精确检索，同时预留 GPU DMA、DeviceBuffer 和 GPUDirect Storage 接口。
5. 热索引参数（质心、codebook）可 pin；冷向量、posting list、PQ code 按 chunk 在 RAM/NVMe 间迁移。
6. 大块 NVMe 读取必须异步化，不能阻塞 shard 主循环。
7. 旧 `TAG_VEC` 向量记录不再使用；不提供旧向量数据迁移。

## 2. 非目标

- 本阶段不实现 GPU/NPU、cuFile、GPUDirect Storage、SPDK 或厂商 Runtime。
- 不实现 IVF/PQ/ScaNN/HNSW 算法本身，只定义它们需要的 packed page 和分层接口。
- 不修改普通 KV 的 B+Tree、overflow、SQL secondary index 页格式。
- 不做 macOS 适配。
- 不承诺 O_DIRECT 在所有平台可用；它是后续优化项。
- 不迁移旧 `TAG_VEC` 向量数据。

## 3. 当前事实与约束

| 事实 | 影响 |
|---|---|
| `memory_manager` 是 per-shard buddy 池，root 默认约 64 MiB，分配 4–64 KiB `PageBuf` | 不能直接承载 1–8 MiB extent、pinned buffer 或 GPU device memory |
| 普通 `SegmentStore` 记录头 64 B，inline 上限 60 KiB | 适合普通 KV；向量改用独立 packed arena，避免 per-record 开销 |
| `FileAt` 是同步 `read_exact_at/write_all_at` | 大 extent 读取会阻塞 shard，需要异步 reader |
| `IoBackendConfig.o_direct` 已存在 | 仍需对齐 buffer、平台校验和 IO 路径支持 |
| 旧 `TAG_VEC` 在 payload 前占 1 B | 新 arena 不再使用该前缀；extent 和 slot 必须显式定义对齐 |
| handle table 会复用 `data_id` | 向量引用使用 `VectorId + generation`，不能只存 id |
| `CommitEpoch` 已实现 | 用于 arena manifest、索引水位和缓存一致性 |

## 4. Canonical Arena 总体结构

```text
B+Tree Directory
  key → VectorRef { vector_id, generation }
          │
          ▼
VectorArena Manifest
  vector_id → ArenaLocation { arena_id, slot, extent_id, offset, len, generation }
          │
          ▼
NVMe Packed Extent
  VectorPage / DeltaPage / TombstoneBitmap
          │
          ▼
VectorArena WAL
  Put / Delete / ManifestUpdate / Compaction
```

### 4.1 为什么 B+Tree 仍然保留

B+Tree 继续提供点查、`vec:{scope}:` 前缀枚举、key 排序和与普通 KV 一致的目录语义。B+Tree leaf 不再存向量 value，只存固定长度 `VectorRef`。

### 4.2 为什么 VectorArena 是 canonical

- 避免 `TAG_VEC + 64 B record header` 的额外开销；
- 向量按 `layout_id + dim + dtype` 分 arena，每个 arena 内固定 stride；
- 连续 extent 可直接用于 CPU SIMD、GPU DMA 和未来 GDS；
- 不再存在 canonical segment 与 packed plane 双份数据。

### 4.3 Arena 分区

一个 arena 只容纳相同 `layout_id + dim + dtype` 的向量：

```text
ArenaKey = (scope_id, layout_id, dim, dtype)
```

不同维度、dtype 或 layout 的向量必须使用不同 scope/arena。`PUTVEC` 必须与目标 arena 的 schema 一致，否则显式报错。

## 5. 分层模型

```text
DeviceMemory（未来 GPU/NPU）
        ▲ DMA / GDS
        │
Host RAM Vector Cache（有界、可 pin、LRU/Clock）
        ▲ 异步回读
        │
NVMe VectorArena Extent（canonical、append-only、compaction）
        ▲
        │
B+Tree Directory + VectorArena Manifest + WAL
```

Host RAM 不是 canonical，只是 canonical NVMe arena 的缓存。缓存丢失不影响正确性。

### 5.1 数据单位

- `Arena`：固定 `layout_id + dim + dtype` 的向量集合。
- `Extent`：NVMe 上连续文件区间，默认 4–8 MiB，4 KiB 对齐。
- `Chunk`：extent 内一组 packed page，默认 4 MiB。
- `Page`：16/32 KiB packed page。
- `Slot`：page 内固定 stride 向量槽位，建议 64 B 对齐。

迁移和驱逐以 chunk 为单位，不以单个向量为单位。

### 5.2 参数分类

| 数据 | 默认位置 | 原因 |
|---|---|---|
| IVF centroids | Host RAM，pin | 每次查询都访问，体积小 |
| PQ codebook | Host RAM，pin | 距离估计必需，体积小 |
| HNSW 上层图 | Host RAM/mmap | 随机访问多 |
| posting list | Host RAM LRU + NVMe | 可按簇 chunk 化 |
| PQ code | Host RAM LRU + NVMe | 必须 packed |
| f32/f16 vector body | Host RAM LRU + NVMe | canonical arena，数据量大 |
| GPU device buffer | DeviceMemory（未来） | 由 Provider 管理 |

## 6. 核心接口

### 6.1 VectorRef 与 ArenaLocation

```rust
struct VectorRef {
    pub vector_id: u64,
    pub generation: u64,
}

struct ArenaLocation {
    pub arena_id: u64,
    pub slot: u32,
    pub extent_id: u64,
    pub offset: u64,
    pub len: u32,
    pub generation: u64,
}
```

`generation` 用于防止 vector_id 复用后旧索引误命中。

### 6.2 BufferTier 与 BufferDescriptor

```rust
enum BufferTier {
    HostRam,
    Nvme,
    DeviceMemory,
}

struct BufferDescriptor {
    pub tier: BufferTier,
    pub extent_id: u64,
    pub offset: u64,
    pub len: u64,
    pub alignment: usize,
    pub epoch: CommitEpoch,
    pub generation: u64,
}
```

### 6.3 TieredVectorStore

```rust
trait TieredVectorStore {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError>;
    fn read(&self, desc: BufferDescriptor) -> Result<BufferHandle, TierError>;
    /// BufferHandle 持有 PinGuard；handle 存活期间 chunk 不会被驱逐。
    fn pin(&self, chunk: ChunkId) -> Result<PinGuard, TierError>;
    fn prefetch(&self, chunks: &[ChunkId]) -> Result<PrefetchHandle, TierError>;
    fn placement(&self, chunk: ChunkId) -> BufferTier;
}
```

`read` 必须异步化：NVMe miss 时通过 scheduler IO 或 reader pool 完成。

### 6.4 PinGuard / Lease

- 扫描、GPU DMA、compaction 读取时持有 `PinGuard`。
- pin 期间 chunk 不被驱逐、不回收 extent。
- cancel 和正常完成都必须释放 pin，且只能释放一次。
- 未来 `ExternalWakeHandle` 接入后，必须防止 double-completion。

### 6.5 VectorBudget

```text
VectorBudget（per-shard）
  host_vector_cache_bytes    默认 512 MiB
  host_index_cache_bytes     默认 128 MiB
  max_pinned_bytes           默认 128 MiB
  max_inflight_reads         默认 16
  max_chunk_bytes             默认 8 MiB
  device_bytes（未来）
```

`VectorBudget` 由每个 shard 独立 enforcement，进程总预算约为 `num_shards × per_shard_budget`。它独立于 `memory_manager` 的 Index/Data 页池。

### 6.6 DeviceBuffer（GPU-ready stub）

```rust
trait DeviceBuffer: Send + Sync {
    fn device_handle(&self) -> u64;
    fn len(&self) -> usize;
    fn alignment(&self) -> usize;
    fn copy_from_host(&self, src: &[u8]) -> Result<(), DeviceError>;
}
```

第一阶段只定义 trait 和 `UnsupportedDevice` 错误，不提供厂商实现。

### 6.7 PlacementPolicy

```rust
trait PlacementPolicy {
    fn initial_tier(&self, kind: VectorObjectKind) -> BufferTier;
    fn should_promote(&self, chunk: ChunkId, stats: &ChunkStats) -> bool;
    fn should_evict(&self, chunk: ChunkId, pressure: VectorPressure) -> bool;
}
```

v1 使用 LRU/Clock：热 chunk 提升到 Host RAM，冷 chunk 保持 NVMe；质心/codebook 强制 pin。`VectorPressure` 不复用 `memory_manager::MemoryPressure`。

## 7. VectorArena 持久化格式

### 7.1 Manifest

```text
magic / version
arena_key: scope / layout / dim / dtype
chunk_count
extent table: chunk_id → file_id / offset / len / checksum
vector directory delta: vector_id → ArenaLocation + generation
free/bitmap
compaction_epoch
```

Manifest 更新采用临时文件 + fsync + rename + 父目录 fsync。

### 7.2 二进制契约

所有整数 little-endian；结构体固定长度并带 CRC。

**VectorRef（16 B，B+Tree leaf value）**

| 偏移 | 字段 | 类型 |
|---:|---|---|
| 0 | vector_id | u64 |
| 8 | generation | u64 |

**ArenaLocation（48 B，manifest entry）**

| 偏移 | 字段 | 类型 |
|---:|---|---|
| 0 | arena_id | u64 |
| 8 | extent_id | u64 |
| 16 | offset | u64 |
| 24 | slot | u32 |
| 28 | len | u32 |
| 32 | generation | u64 |
| 40 | reserved | u32 |
| 44 | crc32 | u32（前 44 B） |

**Packed Page Header（48 B）**

| 偏移 | 字段 | 类型 |
|---:|---|---|
| 0 | magic | u32 |
| 4 | version | u16 |
| 6 | page_type | u16 |
| 8 | arena_id | u64 |
| 16 | epoch | u64 |
| 24 | payload_len | u32 |
| 28 | slot_count | u32 |
| 32 | header_crc | u32（前 32 B） |
| 36 | payload_crc | u32 |
| 40 | reserved | u32 |
| 44 | page_len | u32（header + payload + padding） |

**Manifest Header（48 B）**

| 偏移 | 字段 | 类型 |
|---:|---|---|
| 0 | magic | u32 |
| 4 | version | u16 |
| 6 | header_len | u16 |
| 8 | arena_id | u64 |
| 16 | epoch | u64 |
| 24 | chunk_count | u32 |
| 28 | extent_count | u32 |
| 32 | vector_count | u64 |
| 40 | manifest_crc | u32 |
| 44 | reserved | u32 |

**VectorArena WAL Record Header（32 B）**

| 偏移 | 字段 | 类型 |
|---:|---|---|
| 0 | magic | u32 |
| 4 | version | u16 |
| 6 | record_type | u16 |
| 8 | record_len | u32 |
| 12 | reserved | u32 |
| 16 | epoch | u64 |
| 24 | crc32 | u32（header + payload） |
| 28 | reserved | u32 |

### 7.3 Packed Page

```text
page header: magic / version / type / arena_id / epoch / checksum / payload_len
payload: fixed-stride slots 或 packed array
```

page 类型：`VectorPage`、`DeltaPage`、`TombstonePage`/bitmap，以及后续的 `CentroidPage`、`PostingListPage`、`CodebookPage`、`CodePage`、`GraphNodePage`、`AdjacencyPage`。

### 7.4 对齐与 stride

- extent 文件偏移 4 KiB 对齐；
- page 64 B 对齐；
- slot 按 `max(64, dim * dtype_size)` 向上对齐；
- canonical metadata header 仍为 8 B 相对对齐；
- GPU buffer 必须使用显式 aligned/pinned 拷贝，不能继承普通 segment 对齐。

### 7.5 WAL

VectorArena WAL 记录：

- `PutVector { vector_id, generation, location, checksum }`
- `DeleteVector { vector_id, generation }`
- `ManifestUpdate { epoch, delta }`
- `Compaction { old_extents, new_extents, epoch }`

写入顺序：

```text
append packed data → fsync（按持久性档位）→ append WAL
→ publish manifest delta → ack
```

恢复时先加载 manifest，再 replay WAL，最后校验 page/slot checksum。

### 7.6 GC 与 compaction

- 删除通过 tombstone/bitmap，不立即改写 packed page。
- 后台 compaction 将 live slot 写入新 extent，更新 manifest，再回收旧 extent。
- B+Tree key 删除必须持久化后，vector_id 才允许复用。
- compaction 期间旧 extent 仍被 pin/lease 保护。

## 8. CPU 执行流程

### 8.1 PUTVEC

```text
校验 scope schema / dim / dtype / metric
  → 分配或复用 vector_id
  → append VectorPage/DeltaPage
  → 写 VectorArena WAL
  → 更新 manifest + B+Tree VectorRef
  → 推进 CommitEpoch
  → ack
```

### 8.2 GETVEC

```text
B+Tree key → VectorRef
  → manifest 定位 ArenaLocation
  → TieredVectorStore read（RAM 或 NVMe）
  → 校验 page/slot/metadata CRC
  → 返回 f32 values + metadata
```

### 8.3 VECSEARCH

```text
捕获 start_epoch
  → B+Tree 前缀枚举 vec:{scope}:
  → manifest 解析 ArenaLocation
  → 批量 locate/prefetch
  → RAM hit 或异步 NVMe read
  → ComputeBackend 距离计算 / Top-K
  → 捕获 end_epoch
  → 若 epoch 变化则重试一次，仍变化返回 Stale
```

### 8.4 DELETE

```text
B+Tree 删除 key
  → manifest tombstone vector_id/generation
  → VectorArena WAL
  → 推进 CommitEpoch
  → 后台 compaction 回收 slot/extent
```

## 9. 未来 GPU 接入

### 9.1 GPU Staging

```text
NVMe extent → Host pinned staging buffer → PCIe → DeviceBuffer → GPU kernel
```

### 9.2 GPUDirect Storage

```text
NVMe extent → DeviceMemory
```

需要受支持硬件/OS/文件系统/驱动和 cuFile 等厂商路径。存储层保证 extent 连续且 4 KiB 对齐、可提供 file offset/length、device buffer 由 Provider 管理、不绕过 manifest/epoch/generation 校验。

### 9.3 GPU 索引参数

- centroids/codebook 上传后常驻 device memory；
- posting list/PQ code 按 chunk 流式读取；
- HNSW 图优先整体加载到 device memory。

## 10. 恢复与一致性

- VectorArena + Manifest + WAL 是唯一 canonical 真相。
- Host RAM 缓存丢失后从 NVMe 回读。
- manifest/WAL 版本不匹配时拒绝打开并报错，不静默重建 canonical 数据。
- 普通 KV 的恢复路径不变。
- 旧 `TAG_VEC` 向量数据不迁移；升级后需要重新导入。
- 搜索捕获 `CommitEpoch`，变化时重试或返回 `Stale`。

## 11. 分阶段实施

### Phase 1：Canonical VectorArena + CPU Flat + 分层缓存

- 定义 `VectorRef/ArenaLocation/BufferTier/BufferDescriptor/TieredVectorStore/PinGuard/VectorBudget/DeviceBuffer`。
- 实现 VectorArena page、manifest、WAL、CRC、GC、compaction、recovery。
- B+Tree leaf 改为保存 `VectorRef`。
- PUTVEC/GETVEC 走 VectorArena。
- FlatIndex 直接扫描 arena packed page。
- Host RAM LRU/Clock + NVMe 异步回读。
- 旧 `TAG_VEC` 向量写入路径废弃。

### Phase 2：IVF packed index

- CentroidPage、PostingListPage。
- 质心 pin，posting list chunk 化。
- 索引 sidecar 引用 VectorId + generation。

### Phase 3：PQ / ScaNN packed index

- CodebookPage、CodePage。
- codebook pin，code chunk 化。

### Phase 4：GPU staging

- DeviceBuffer 实现。
- Host pinned staging buffer。
- 异步 DMA 完成桥接。

### Phase 5：GPUDirect Storage（可选）

- cuFile/厂商路径。
- NVMe → DeviceMemory。

## 12. 验收门槛

- 数据集大于 Host RAM 时仍能正确搜索，内存不超过 `VectorBudget`。
- chunk 驱逐后结果不变。
- pin 期间 chunk 不被驱逐。
- NVMe 大块读取不阻塞 shard 主循环。
- VectorArena 写入、崩溃、恢复后 bytes/metadata/搜索结果一致。
- 删除后不返回过期向量。
- compaction 后 live 向量完整、旧 extent 回收。
- 旧 `TAG_VEC` 数据不被误读为新 canonical 向量。
- 记录 cache hit rate、NVMe bytes read、p50/p99、pinned bytes。

## 13. 可并行拆分

| 任务 | 负责文件 | 交付 |
|---|---|---|
| A. Arena 格式与 WAL | `crates/storage/src/vector_arena.rs`、`vector_arena_wal.rs` | page、manifest、WAL、CRC、recovery |
| B. B+Tree VectorRef | `crates/storage/src/segment_table.rs`、`btree.rs` | key → VectorRef 目录 |
| C. Tier/Cache | `crates/storage/src/vector_tier.rs`、`vector_cache.rs` | BufferTier、PinGuard、LRU/Clock、prefetch |
| D. CPU Flat 集成 | `crates/shard_manager/src/vector_manager.rs`、`exec_cmds.rs` | PUTVEC/GETVEC/VECSEARCH |
| E. GPU-ready 接口 | `crates/compute/src/device.rs` | DeviceBuffer stub、extent descriptor |
| F. 测试与文档 | `crates/storage/tests/vector_arena_tests.rs`、本文档 | 崩溃恢复、GC、分层缓存、基准 |

共享契约必须先固定：`VectorId`、`VectorRef`、`ArenaLocation`、`ChunkId`、`ExtentId`、`BufferDescriptor`、`PinGuard`、`VectorBudget`、`DeviceBuffer`。

## 14. 关键风险

- VectorArena WAL 与 manifest 的崩溃一致性。
- 异步 NVMe reader 的取消/超时。
- pin 泄漏。
- compaction 与读取 pin 的竞态。
- vector_id 复用。
- GPU DMA 与 Host buffer 生命周期。
- O_DIRECT 对齐和平台差异。

## 15. 结论

第一阶段直接建立 **packed VectorArena canonical 存储**：B+Tree 只保存 `VectorRef`，向量本体位于连续、固定 stride、4 KiB 对齐的 NVMe extent；Host RAM 是有界缓存，未来 GPU 通过 DeviceBuffer/DMA/GDS 直接消费同一份 canonical extent。旧 `TAG_VEC` 向量路径废弃，不迁移旧数据。
