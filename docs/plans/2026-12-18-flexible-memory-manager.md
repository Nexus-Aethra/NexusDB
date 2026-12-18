# 灵活内存管理器（分池 + Buddy + 保底/扩容/感知）推进计划

> 状态：M1–M5 已实现并通过 storage/workspace 全量测试与 strict clippy；PageBuf 已支持 4/8/16/32 KiB 运行时页大小

## 1. 背景与目标

当前 storage 的页缓冲由 `page_pool`（每线程固定 16 KiB 缓冲缓存）和 `ChunkList` / chunk 缓存管理，没有容量配额、分池与压力语义；如果索引页与数据段共享同一内存池，极端写入/数据缓存可能把内存吃光，导致索引页分配失败或抖动，形成雪崩。

目标：

1. 引入基于 buddy allocator 的**内存池核心**：4 KiB base unit，chunk 为管理域，支持按 2 的幂分配连续块、对半分裂与 buddy 合并。
2. 支持**逻辑分池**：`IndexPool` 与 `DataPool`（枚举可扩展），每池有 `min_reserve_bytes` 硬保底和可选 `max_bytes` 配额。
3. 隔离保证：任何池的保底额度不能被其他池抢占；数据池不能把索引池挤到保底以下。
4. 动态扩容与感知：池在需要时向 root pool 申请新 chunk；root 在 `max_bytes` 限制内按需扩容；空 elastic chunk 归还 root 复用/裁剪；提供每池/根池统计与 `Normal/Elevated/Critical` 压力等级。

非目标（本轮不做）：

- 不修改 `crates/page` 页格式、`pager`/chunk 磁盘布局、`page.mate`、WAL、scanner；
- 不做 `4/8/16/32 KiB` 持久化页大小运行时参数化；
- 不改变现有 `page_pool` 公共 API 行为（接入在 M4 单独推进）。

## 2. 核心设计

### 2.1 Buddy 基础

- `BASE_UNIT = 4096` 字节（对齐 4 KiB）。
- `chunk_size` 为 2 的幂且为 `BASE_UNIT` 的倍数（默认 1 MiB = 256 base units，order 0..=8）；chunk 内存按 4 KiB 对齐分配。
- 每个 chunk 维护 per-order 空闲链表与空闲集合：
  - 分配：从目标 order 向上找空闲块，取出后向下对半分裂，右半块归还对应 order；
  - 释放：与 buddy 合并直到不可合并或到最高 order；
  - 记录 `free_units`，chunk 全空时允许归还 root（仅限 elastic chunk）。
- 分配请求按 `next_power_of_two` 向上取整到 order；4/8/16/32 KiB 分别对应 order 0/1/2/3（base 4 KiB）。

### 2.2 RootPool 与 Pool

```
MemoryConfig {
  chunk_size: usize,          // 2 的幂, >= 4 KiB
  max_bytes: usize,           // root 可分配 chunk 总上限, 为 chunk_size 整数倍
  index: PoolConfig,          // min_reserve_bytes, max_bytes: Option<usize>
  data: PoolConfig
}
```

- `reserved_chunks(pool) = ceil(min_reserve_bytes / chunk_size)`；`reserved_total = sum(reserved_chunks)`。
- 校验：`max_chunks = max_bytes / chunk_size >= reserved_total`，否则配置非法。
- `elastic_cap = max_chunks - reserved_total`；任意时刻所有池超出各自 `reserved_chunks` 的 chunk 总数不得超过 `elastic_cap`。这保证一个池即使还没申请自己的保底 chunk，其他池的 elastic 申请也无法把所有容量占满。
- 池分配顺序：
  1. 在池已拥有的 chunks 中按 buddy 找空闲块；
  2. 没有空闲块时向 root 申请新 chunk：
     - 若 `owned_chunks < reserved_chunks`：保底申请，root 必须满足（可扩容或在 `max_chunks` 内分配）；
     - 否则为 elastic 申请：受 `elastic_cap` 与该池 `max_bytes` 限制；root 优先复用空闲 chunk，否则在 `allocated_chunks < max_chunks` 时扩容；
  3. 新 chunk 取得后在该 chunk 分配请求块。
- 释放时归还 buddy；若池 chunk 全空且 `owned_chunks > reserved_chunks`，把该 elastic chunk 归还 root 空闲链表（可被其他池复用或 trim 释放）。
- 一次分配失败（池配额、弹性上限或 root 耗尽）返回显式 `MemoryError` 并累计 `alloc_failed`，不会静默降级。

### 2.3 观测与压力

```
PoolStats {
  kind, min_reserve_bytes, reserved_bytes, reserved_chunks,
  owned_chunks, elastic_chunks, used_bytes, peak_bytes, free_bytes,
  alloc_count, free_count, alloc_failed,
  chunks_acquired, chunks_returned
}
MemorySnapshot {
  chunk_size, max_bytes, max_chunks,
  allocated_chunks, free_chunks, reserved_chunks_total, elastic_cap,
  used_bytes, peak_bytes, grow_count, trim_count,
  total_alloc_count, total_free_count, total_alloc_failed, pressure
}
```

- 压力等级按 `allocated_chunks / max_chunks` 计算：`< 75% Normal`，`75%..90% Elevated`，`>= 90% Critical`（使用整数比较避免浮点）。
- 统计可由 shard 维护循环/管理面读取；后续可接入 `information_schema` 或专门的 admin 指标。
- `trim()` 释放 root 空闲 chunk 的内存，返回释放 chunk 数。

- 块/chunk 复用时不清零（与现有 page_pool 缓冲语义一致）：调用方必须先写满/覆盖后再读；跨池复用 elastic chunk 时也不做清零。

## 3. 阶段与验收

- **M1 Buddy/Root 核心**：`crates/storage/src/memory_manager.rs` 实现 4 KiB 对齐 chunk、per-order buddy 分裂/合并、真实内存块 `PoolBlock`（`Deref/DerefMut`、Drop 自动归还）；验收：分配非重叠/对齐/分裂合并/回收复用测试。
- **M2 分池与保底**：`PoolKind::{Index,Data}`、`min_reserve_bytes`、`max_bytes`、elastic cap、空闲 elastic chunk 归还；验收：数据池耗尽弹性额度后索引池仍能拿到保底容量、池配额拒绝与恢复测试。
- **M3 扩容/感知**：`allocated_chunks` 动态扩容、`trim()`、`PoolStats`/`MemorySnapshot`/`Pressure`；验收：压力等级、扩容/归还/裁剪计数与分配失败统计测试。
- **M4 接入 storage**：以 `page_pool` 为单一接入点接入 M1–M3（不重复在 `ChunkList` 记账）；按调用来源区分 Index/Data 缓冲（索引页 vs overflow/数据页），保留现有 `Box<[u8; PAGE_SIZE]>` API 兼容；验收：全量 storage/workspace 回归 + 内存池统计可见。
- **M5 文档与集成测试**：补计划文档状态、必要配置项与回归测试。

## 4. 风险与约束

- `PoolBlock` 使用稳定对齐内存 + 原始指针暴露切片，必须遵守“同一块只存在一个独占 handle，buddy 保证区间不重叠，chunk 仅在无活块时释放”的不变量；用单元测试覆盖非重叠、金丝雀写入和 Drop 后复用。
- root/pool 状态在单线程（shard 线程）内使用 `Rc<RefCell<...>>`；跨线程共享不是本阶段目标（当前 storage 单线程模型）。
- 不做跨池借出保底（严格保底），后续若需要“空闲保底可召回借用”单独立项。
- 不把此模块与 Phase 3B 页大小参数化混在同一 PR。

## 5. 实现进展

- M1–M3 新增 `crates/storage/src/memory_manager.rs` 并导出 `pub mod memory_manager`：
  - `MemoryConfig`/`PoolConfig`/`PoolKind::{Index,Data}`：chunk 大小、root `max_bytes`、各池 `min_reserve_bytes` 与可选 `max_bytes`，构造时校验保留 chunk 总和不超过 root 上限。
  - per-chunk buddy allocator（4 KiB base unit，4 KiB 对齐的 arena 内存），支持按 order 分裂/合并、空闲块复用与可空 elastic chunk 归还 root。
  - `MemoryManager::{alloc, stats, snapshot, pressure, trim}` 与 RAII `PoolBlock`（`Deref/DerefMut`，Drop 时自动归还；持有 manager 克隆保证生命周期）。
  - 严格保底：elastic chunk 总数受 `elastic_cap = max_chunks - reserved_chunks_total` 限制，数据池不能占用索引池预留 chunk；池 `max_bytes` 独立校验。
  - 压力等级按已分配（系统实际申请）chunk 比例计算：Normal/Elevated/Critical；`trim()` 只释放 root 空闲 chunk，不触碰含活块的 chunk。
- 单元测试（`cargo test -p storage --lib memory_manager`，7 passed）：buddy 分裂/合并/对齐/非重叠/金丝雀写入、Index/Data 保底隔离与 elastic cap、池配额/root 扩容/压力/trim、配置与非法请求校验、块 Drop 归还与 manager 生命周期。

## 6. M4 接入进展

- page_pool 已改为 MemoryManager 后端：
  - 每线程一个 MemoryManager（默认配置：1 MiB chunk / 64 MiB root 上限 / Index 8 MiB、Data 16 MiB 保底）；
  - PageBuf 包装 PoolBlock，Deref/DerefMut 到 [u8]，按 4/8/16/32 KiB 变长分配，Drop 自动归还 buddy/pool；旧 Box<[u8; PAGE_SIZE]> 调用方改为 PageBuf，并提供 From<[u8; PAGE_SIZE]> / From<Box<[u8; PAGE_SIZE]>> / From<Vec<u8>> 兼容转换；
  - page_pool::alloc()/alloc_zeroed() 走 Index 池；新增 alloc_data()/alloc_zeroed_data() 走 Data 池，overflow 数据页缓冲已改用 Data 池；
  - 新增 manager_snapshot()/pool_stats()/pressure()/try_alloc_for()；StorageEngine::{memory_snapshot,memory_pressure} 暴露当前 shard 线程的池状态。
- crates/storage/src/memory_manager.rs 的 M1–M3 单元测试保持 7 passed；page_pool 测试覆盖 Index/Data 池归属、按页计入/归还和请求校验。
