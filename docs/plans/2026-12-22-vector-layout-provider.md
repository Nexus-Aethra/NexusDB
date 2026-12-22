# 向量存储布局与外部计算 Provider 设计

> 日期：2026-12-22
> 状态：架构设计稿，未实施
> 范围：向量 canonical layout、布局适配、内部 ComputeBackend、外部 Provider C ABI、CPU 参考后端与完成事件桥接
> 前置：本文件不实现 embedding 生成，不实现 GPU/NPU 驱动，不改变既有 KV/SQL 语义

## 1. 目标

为 NexusDB 建立一套可演进的向量计算边界，使得：

1. 数据库拥有稳定、版本化的 canonical vector layout，外部 Provider 不能改变存储真相。
2. 检索算法只依赖逻辑计算契约，不直接调用 CUDA、OpenCL、Metal 或厂商 NPU Runtime。
3. 外部动态库可以声明支持的布局、dtype、metric、alignment、tile 和批量上限。
4. Planner 能选择零拷贝、布局转换或明确失败，并知道转换成本。
5. CPU 参考后端内置，始终可用；GPU/NPU/厂商加速通过动态 Provider 接入。
6. 外部计算可以异步完成，并通过线程安全完成队列接回 NexusDB 的单线程调度器。
7. 第一阶段即可完成“存 vec + 精确匹配 vec”，但不会把后续硬件适配堵死。

## 2. 非目标

- 不实现 embedding 模型或文本向量化。
- 不在第一阶段实现 IVF、ScaNN、PQ 训练或 ANN 索引。
- 不实现 GPU/NPU 驱动、CUDA Runtime、OpenCL、Vulkan、Metal 或具体厂商 SDK。
- 不把远程计算服务当作进程内 DLL；远程服务使用同一逻辑契约，但走独立 transport adapter。
- 不修改普通 KV 的 segment、WAL、handle table 持久化格式；向量使用独立 packed VectorArena canonical 格式，旧 TAG_VEC 向量记录不再使用且不迁移。
- 不承诺任意第三方布局都能自动转换；没有注册 Converter 的布局必须显式拒绝。

## 3. 当前架构事实

这些事实直接约束本设计：

| 事实 | 位置 | 影响 |
|---|---|---|
| 普通 segment 记录头 64 B，记录按 8 B 对齐 | `crates/storage/src/segment_store.rs` | 普通 KV 路径不变；向量改用独立 packed arena |
| 旧 `TAG_VEC` 在 payload 前占 1 B | `crates/shard_manager/src/value_num.rs` | 新向量写入不再使用该 tag；绝对对齐由 VectorArena 重新定义 |
| 旧 4000 B inline 限制属于 legacy 页路径 | `crates/storage/src/overflow.rs` | 当前 `segment_v2` 写入不适用该限制 |
| `seg_table_scan` 按 B+Tree 键顺序逐条读 | `crates/storage/src/segment_table.rs` | 当前不是物理顺序扫描；向量性能优化需补物理排序预读 |
| 非活跃 segment 每次读重新 `File::open` | `segment_store.rs::read_record` | 需增加打开文件缓存，否则 Flat 扫描 IO 代价高 |
| scheduler waker 是 `Rc` 单线程实现 | `crates/scheduler/src/waker.rs` | 设备回调线程不能直接 wake，必须经完成事件桥接 |
| scheduler 接受 `Future + 'static`，不要求 Send | `crates/scheduler/src/task.rs` | 可接入自定义 Future，但跨线程完成需线程安全队列 |
| 当前无计算线程池 | `crates/network`、`crates/shard_manager` | CPU 密集打分不能直接堵住 shard IO 线程 |
| `memory_manager` 只有 `Index/Data` 两池 | `crates/storage/src/memory_manager.rs` | compute/device buffer 需要独立预算，不能复用页缓冲池 |

## 4. 分层架构

```text
Vector API
  PUTVEC / GETVEC / VECSEARCH
          │
          ▼
Retrieval Planner
  Exact / IVF / ScaNN（后续）
  metadata filter / top-k / budget
          │
          ▼
Compute Broker
  capability negotiation / backend selection
  layout decision / fallback / accounting
          │
          ▼
ComputeBackend（内部 Rust trait）
  CPU built-in / Mock / GPU / NPU / Remote adapter
          │
          ▼
Provider ABI（外部 C ABI，仅动态 Provider）
```

存储层只负责 canonical bytes 与 metadata；检索层只提交逻辑计算请求；Provider 只看到缓冲区和计算参数，看不到 segment、WAL、handle table 或 shard 内部指针。

### 4.1 v1 API 与 key 命名空间

v1 只暴露以下逻辑命令；具体 RESP/Binary 编码复用现有协议风格，不改变既有 KV 命令语义。

| 命令 | 语义 |
|---|---|
| `PUTVEC key dim metric model_id model_version <f32...>` | 校验参数后写入 canonical bytes 与 metadata；同一个 key 再次写入时替换旧向量 |
| `GETVEC key` | 读回向量的 canonical metadata 与 f32 值；key 不存在时返回 nil |
| `VECSEARCH vec:{scope}: dim metric k <f32...>` | 在单个 scope 内执行 Flat 精确 Top-K，返回 `(id, score)` 列表 |

`metric` 只接受 `L2`、`IP`、`COSINE`；`dim` 必须大于 0，`k` 必须大于 0。`model_id` 与 `model_version` 为可为空的 UTF-8 字符串。L2 按距离升序返回，IP 与 cosine 按分数降序返回；同分时按 id 的字节序升序，保证结果确定。

key 固定为：

```text
key = vec:{scope}:{id}
```

- 按字节解析前两个 `:`：scope 与 id 均必须非空，scope 不允许包含 `:`；id 是剩余的非空后缀，可以包含 `:`。
- 例如 `vec:docs:article-1` 的 scope 为 `docs`、id 为 `article-1`；`vec::article-1` 与 `vec:docs:` 都是非法 point key。
- scope 是逻辑向量集合，id 在 scope 内唯一。v1 不引入跨 scope 聚合。
- `VECSEARCH` 只接受形如 `vec:{scope}:` 的单 scope 前缀，不接受完整 key、空 scope、通配符、scope 列表或跨 scope 前缀。`vec:docs:` 是合法搜索前缀但不是合法 point key。

`PUTVEC` 要求 f32 值个数恰好等于 `dim`，并按第 5 章编码为：

```text
[metadata binary][canonical f32 payload]
```

向量写入独立 packed VectorArena：B+Tree 只保存 `key → VectorRef`，manifest 将 `VectorRef` 映射到 arena extent/slot，VectorArena WAL 负责持久化。`GETVEC` 校验 metadata CRC、version、layout、dtype、dim、payload length 和 page/slot CRC。旧 `TAG_VEC` 记录仅属于 legacy 数据，新 `PUTVEC` 不写该 tag，也不迁移旧向量数据。

`VECSEARCH` 只做 Flat 精确扫描：枚举目标 scope 的 B+Tree key，解析 VectorRef/ArenaLocation，从 packed arena 批量读取 canonical 向量，计算精确距离后取 Top-K。query 的 dim/metric 与 arena schema 不一致时整次请求报错，不静默跳过候选。v1 不支持 ANN、候选剪枝或近似召回。

### 4.2 affinity 路由约束

`PUTVEC` / `GETVEC` 按完整 key 使用现有点查路由；`VECSEARCH` 必须按 scope 亲和域路由，并且只访问唯一目标 shard。标准配置为：

```text
routing = affinity
routing_domain_depth = 2
routing_separator = ':'
```

这样 `vec:{scope}` 是完整亲和域，`vec:{scope}:{id}` 无论 id 是否包含 `:` 都落在同一 shard。向量数据目录从首次写入起就必须保持该路由身份；现有 route guard 负责拒绝路由算法、域参数或 shard 数变化。

只有能够证明整个 scope 位于单一 shard 时才允许 `VECSEARCH`。hash 路由、域深度/分隔符不匹配、route identity 不一致或无法证明单 shard 时，必须返回 `ERR_VECSEARCH_REQUIRES_AFFINITY`。不得静默广播、跨 shard fan-out、全局扫描或合并部分 Top-K；即使当前数据偶然集中在同一 shard，也不能放宽该约束。

### 4.3 错误与空集合语义

下列错误是逻辑错误类；协议层可映射为现有错误格式，但不得吞错、降级或返回部分结果。

| 场景 | 结果 |
|---|---|
| `dim = 0`、维度溢出或 query/candidate dim 不一致 | `ERR_INVALID_DIM` |
| f32 值个数不等于 dim、`payload_len != dim * 4`、metadata/vector 截断或存在多余字节 | `ERR_INVALID_LENGTH` |
| 非 canonical 或未知 `layout_id`、dtype、stride、alignment | `ERR_INVALID_LAYOUT` |
| metadata version 或 layout version 未知/不受支持 | `ERR_UNSUPPORTED_VERSION` |
| metadata CRC 或 record 完整性校验失败 | `ERR_CORRUPT_VECTOR` |
| key 或搜索前缀的 scope 为空 | `ERR_EMPTY_SCOPE` |
| point key 的 id 为空或 key 不符合 `vec:{scope}:{id}` | `ERR_INVALID_KEY` |
| `VECSEARCH` 前缀不是单 scope 前缀 | `ERR_VECSEARCH_SINGLE_SCOPE` |
| metric 不是 `L2` / `IP` / `COSINE` | `ERR_UNSUPPORTED_METRIC` |
| 同一 scope 内出现混合 dim 或 metric | `ERR_VECTOR_MISMATCH` |
| scan、Top-K 或临时 buffer 的预估/实际开销超过 Compute Budget | `ERR_BUDGET_EXCEEDED` |
| 无法保证 affinity 单 shard/scope | `ERR_VECSEARCH_REQUIRES_AFFINITY` |
| 通用 `GET` 读到 `TAG_VEC` | `ERR vector value requires GETVEC` |

空 scope 是非法命名空间，必须报错；空集合是合法 scope 下没有任何 vector，`VECSEARCH` 必须在完成参数与路由校验后返回空列表 `[]`，不能报“集合不存在”，也不能创建集合或广播到其他 shard。预算超限时终止整个请求，不返回部分 Top-K。

### 4.4 v1 验收门槛

- **roundtrip**：768/1024/1536/4096 维 f32 全部通过 `PUTVEC` → `GETVEC`；向量值、dim、metric、model metadata、layout/version 与 canonical bytes 完全一致。
- **WAL 恢复**：上述四档维度写入后关闭并重新打开数据目录，恢复后的 canonical bytes、metadata 与 `VECSEARCH` 结果与恢复前一致，无丢失或重复。
- **CPU 参考一致**：L2、IP、cosine 的 CPU Flat 结果与独立标量参考实现比较；Top-K id 集合与顺序完全一致，分数在约定 f32 容差内一致，同分 tie-break 稳定。
- **空集合**：合法空 scope 返回 `[]`；空 scope、非法前缀和非 affinity 路由分别返回规定错误，且不发生 shard 广播。
- **错误矩阵**：第 4.3 节每类错误都有测试，确认不会截断向量、补零、猜测 layout/version、静默跳过或返回部分结果。
- **性能与内存**：10K / 100K / 1M 向量三档均在单 scope、单 shard 上记录 p50/p99 延迟、吞吐（QPS 与 vectors/s）、峰值与稳态内存。基准前固定维度、metric、k、并发、冷/热缓存、硬件/构建参数与 SLO；三档都须满足预先固定的 Compute Budget/SLO，且保持 Flat 精确语义。

### 4.5 v1 阶段边界

本章 v1 只交付 canonical 向量存储、`GETVEC` 读回和 CPU Flat 精确 Top-K。以下内容不在本阶段：

- 动态 Provider 加载、Provider C ABI 与热插拔；
- GPU/NPU 驱动与 CUDA、OpenCL、Vulkan、Metal 或厂商 SDK 适配；
- `ExternalWakeHandle`、跨线程 completion queue 与异步完成桥接；
- IVF、ScaNN、PQ 或任何 ANN 索引；
- SQL `VECTOR` 类型、SQL parser/planner 集成；
- macOS 移植与验收。

后文保留这些方向的演进设计，不作为 v1 实现或验收前置。Phase 1C 中的基准与 Compute Budget 验收并入 v1；其异步完成桥接以及 Phase 2 及之后仍属后续阶段。

## 5. Canonical Layout

### 5.1 默认布局

```text
LayoutId: nexus.vec.f32.aos.v1

dtype:    f32
endian:   little-endian
order:    AoS / row-major
packing:  tightly packed
stride:   dim * 4
alignment: 8 bytes（相对 canonical vector payload 起点）
metadata: dim, dtype, metric_hint, model_id, model_version, layout_version
```

### 5.2 Metadata 二进制编码

所有整数使用 little-endian；`header_len` 必须为 8 的倍数，确保向量数据相对 canonical payload 起点为 8 B 对齐。VectorArena 的 extent 文件偏移为 4 KiB 对齐，page 为 64 B 对齐，slot 按 `max(64, dim * dtype_size)` 向上对齐；Provider/adapter 只能依赖 arena 声明的 alignment，不能继承普通 segment 或旧 TAG_VEC 的对齐。

| 偏移 | 字段 | 类型 | 说明 |
|---:|---|---|---|
| 0 | magic | u32 | `NXV1` |
| 4 | version | u16 | metadata 版本，当前 1 |
| 6 | header_len | u16 | 头部总长，8 的倍数 |
| 8 | layout_id | u16 | canonical layout 枚举，当前 1 = `nexus.vec.f32.aos.v1` |
| 10 | dtype | u8 | 当前 1 = f32 |
| 11 | flags | u8 | bit0 normalized；其余保留 |
| 12 | dim | u32 | 向量维度，必须 > 0 |
| 16 | metric_hint | u8 | 0 unknown / 1 L2 / 2 IP / 3 cosine |
| 17 | reserved | u8[3] | 必须为 0 |
| 20 | model_id_len | u16 | model_id 字节数 |
| 22 | model_version_len | u16 | model_version 字节数 |
| 24 | payload_len | u32 | 向量字节数，必须等于 `dim * dtype_size` |
| 28 | header_crc | u32 | 前 28 B 的 CRC32 |
| 32 | model_id | bytes | UTF-8，可为空 |
| 32 + model_id_len | model_version | bytes | UTF-8，可为空 |
| 32 + model_id_len + model_version_len | padding | bytes | 必须为 0；长度 = `header_len - (32 + model_id_len + model_version_len)` |
| header_len | vector payload | bytes | canonical layout 数据 |

未知 `version`、`layout_id`、`dtype` 或非法 `dim/payload_len` 必须显式报错。header CRC 用于在进入距离计算前拒绝损坏 metadata；payload 完整性由 VectorArena page/slot CRC 负责。

### 5.3 为什么选 AoS f32

Canonical layout 是数据库的唯一持久化真相。它的版本写入向量 metadata；版本未知或不受支持时显式报错，不静默按错误布局解释。

- 每个向量在 arena slot 内连续，便于 CPU SIMD 和 GPU DMA。
- arena 按 `layout_id + dim + dtype` 分区，slot 固定 stride。
- CPU 可直接读取对齐 slot；不对齐时由 adapter 拷贝。
- 不依赖任何厂商偏好，升级 Provider 不需要迁移 canonical 数据。

### 5.4 对齐边界

VectorArena 的 extent 文件偏移为 4 KiB 对齐，page 为 64 B 对齐，slot 按 `max(64, dim * dtype_size)` 向上对齐；canonical vector 的 `header_len` 为 8 的倍数，因此向量数据相对 slot 起点为 8 B 对齐。需要 AVX-2/AVX-512/NPU tile 对齐时，由 Layout Adapter 拷贝到独立对齐 buffer。旧 `TAG_VEC` 的 1 B 前缀不再参与新向量存储。

### 5.5 布局版本与迁移

- `LayoutId` 必须版本化，例如 `nexus.vec.f32.aos.v1`。
- 新增 canonical layout 必须显式迁移；不能通过改默认值静默切换。
- Provider 偏好布局变化只影响派生 buffer，不影响 canonical bytes。
- 向量 metadata 必须记录 canonical layout version，恢复时校验。

## 6. Layout Descriptor 与 Requirement

### 6.1 LayoutDescriptor

外部 Provider 通过 manifest 或 C ABI 返回布局描述：

```text
LayoutId
version
dtype:          f32 / f16 / bf16 / i8 / binary
order:          AoS / SoA / tiled / blocked
endian
stride
padding
alignment
tile_shape
max_dim
max_batch
quantization:   none / scalar / pq / vendor
```

### 6.2 LayoutRequirement

“偏好”和“硬要求”必须区分：

```text
layout:            LayoutId
requirement:       required | preferred
zero_copy:         supported | unsupported
conversion_cost:   bytes / estimated_ns / temporary_bytes
```

Planner 决策顺序：

1. Provider 支持 canonical layout → 零拷贝提交。
2. Provider 支持另一种已注册布局 → 调 Converter 生成派生 buffer。
3. Provider 只声明 preferred，但同时声明支持 canonical layout → 可忽略偏好，直接使用 canonical layout；否则仍需 Converter 生成该 preferred 布局。
4. Provider 声明 required 但没有 Converter → 显式拒绝，不静默乱读。
5. 转换超出 Compute Budget → 拒绝或回退 CPU。

### 6.3 已知布局示例

```text
nexus.vec.f32.aos.v1       canonical
nexus.vec.f32.soa.v1       批量 SoA
nexus.vec.f16.aos.v1       f16 AoS
nexus.vec.i8.pq.v1         PQ code
vendor.<name>.<layout>.v1 厂商布局
```

厂商布局必须有对应 Converter；Provider 不能自行解释任意字节。

## 7. Converter Registry

```rust
trait LayoutConverter {
    fn source(&self) -> LayoutId;
    fn target(&self) -> LayoutId;
    fn convert(&self, input: &VectorBatchView) -> Result<ComputeBuffer>;
    fn estimate(&self, input: &VectorBatchView) -> ConversionCost;
}
```

Converter 是纯计算适配，不访问存储内部结构。转换结果计入 Compute Budget，使用完毕后可淘汰。

常见 Converter：

- AoS f32 → SoA f32
- AoS f32 → 对齐 AoS f32
- AoS f32 → f16
- AoS f32 → int8 scalar quantization
- AoS f32 → PQ code（后续）

## 8. 内部 ComputeBackend 契约

```rust
trait VectorCompute {
    fn capabilities(&self) -> ComputeCapabilities;
    fn submit(&self, request: ComputeRequest) -> Result<ComputeTask, ComputeError>;
}

struct ComputeRequest {
    op: ComputeOp,
    inputs: Vec<BufferView>,
    output: BufferView,
    dim: u32,
    dtype: DataType,
    metric: Metric,
    params: ComputeParams,
    budget: ComputeBudget,
}
```

约束：

- 检索算法不直接依赖具体后端类型。
- dispatch 粒度是 batch，不是 per-vector。
- Provider 不支持某操作时返回明确 capability error，由 Broker 决定回退。
- 正确性参考实现始终由内置 CPU 后端提供。

## 9. 外部 Provider C ABI

### 9.1 适用范围

C ABI 用于**进程内动态库 Provider**：GPU Runtime、NPU SDK、厂商加速库、第三方 SIMD 库。远程服务不使用该 ABI，而使用同一逻辑请求的 transport adapter。

### 9.2 版本与结构

```c
#define NX_COMPUTE_PROVIDER_ABI_VERSION 1

typedef struct {
    uint32_t abi_version;
    uint32_t struct_size;
    uint32_t flags;
} NxComputeProviderInfo;
```

所有结构体必须带 `struct_size`，便于前向兼容。

### 9.3 Provider 发现与入口

每个动态库必须导出唯一入口符号：

```c
NxComputeProviderVTable *nx_compute_provider_entry_v1(void);
```

返回值指向的 vtable 必须包含：

```text
abi_version
struct_size
query_capabilities
submit
poll
cancel
destroy
```

Loader 校验顺序：

1. 符号存在且版本匹配；
2. `abi_version == NX_COMPUTE_PROVIDER_ABI_VERSION`；
3. `struct_size >=` 当前头部大小；
4. 必需函数指针非空；
5. capabilities 与 manifest 一致。

可选 manifest（例如 `<provider>.json` 或 `manifest.toml`）用于声明布局要求、支持的 metric、dtype、设备名称和默认参数。manifest 是声明数据，不是可执行代码；最终仍以 `query_capabilities` 返回值为准，两者不一致时拒绝加载。

### 9.4 必需函数

```text
query_capabilities(out NxComputeCapabilities)
submit(in NxComputeRequest, out task_id)
poll(task_id, out status/result)
cancel(task_id)
destroy(task_id)
```

### 9.5 Buffer 描述

```text
data pointer
length
alignment
dtype
dim
stride
location: host | device
layout: LayoutId
```

v1 建议由调用方提供 output buffer，Provider 只写入；减少跨 ABI 的内存所有权复杂度。若后续需要 Provider 分配输出，必须提供配套 `release_buffer`。

### 9.6 线程安全

Provider 必须声明：

- `submit/poll/cancel` 是否可并发调用；
- 内部是否需要 Broker 串行化；
- 回调线程是否可能调用 `poll` 或 `cancel`；
- buffer 在 task 生命周期内是否保持 pinned。

### 9.7 错误码

至少包括：

- `OK`
- `UNSUPPORTED_CAPABILITY`
- `INVALID_LAYOUT`
- `INVALID_DIMENSION`
- `OUT_OF_MEMORY`
- `CANCELLED`
- `DEVICE_ERROR`
- `INTERNAL_ERROR`

未知错误必须映射为明确错误，不能吞掉。

### 9.8 信任边界

动态 Provider 是本机原生代码，属于**受信任代码**。加载前应校验路径、版本和必要签名；Provider 不得访问数据库内部指针。沙箱化不是 v1 目标，但必须在文档中明确。

## 10. Buffer 所有权与生命周期

- canonical bytes 属于 VectorArena，Provider 不能修改。
- 输入 buffer 在 task 期间必须保持有效；device buffer 必须 pinned 或由 Provider 自行管理。
- 输出 buffer 由调用方预分配，Provider 写入后通知完成。
- cancel 不保证立即终止设备内核，但必须保证结果不会被错误提交。
- task 完成后必须释放 device buffer、临时 staging buffer 和事件对象。
- 任何跨 ABI 的 Rust 类型、String、Vec、trait object 都禁止。

## 11. 完成事件桥接

当前 waker 是 `Rc` 单线程实现，设备回调线程不能直接调用。设计如下：

```text
Provider callback thread
    → lock-free MPSC completion queue
    → eventfd / scheduler wake source
    → shard driver loop drains queue
    → 找到 task 对应的本地 waker
    → 重新入队并 poll Future
```

要求：

- completion queue 必须线程安全。
- 每个 task 恰好完成一次；重复回调视为错误。
- cancel 与 completion 竞争时，以 task 状态机为准。
- driver loop 每次唤醒批量 drain，避免 per-task syscall。
- portable scheduler 使用同等线程安全队列，不依赖 io_uring 专属机制。

当前 scheduler 只有 `StopHandle`，没有通用外部唤醒入口。实现时需新增 `ExternalWakeHandle`（或等效接口）：

```text
ExternalWakeHandle
  wake()       // Send + Sync，可被 Provider 回调线程调用
  drain()      // 仅在 scheduler driver 线程调用
```

Linux 后端可用 eventfd 实现；portable 后端用线程安全队列 + 条件变量/唤醒钩子实现。该接口必须同时覆盖 io_uring 与 portable scheduler，不能把 GPU/NPU 完成路径做成 Linux-only。

## 12. Capability Negotiation 与回退

Broker 启动时收集所有 Provider capabilities：

- dtype
- metric
- max_dim / max_batch
- supported ops
- supported layouts
- alignment / tile
- device memory
- thread safety
- latency profile

回退规则：

1. 首选零拷贝且满足预算的 Provider。
2. 需要转换时，只有转换成本可接受才选择。
3. Provider 失败时默认回退 CPU，但必须记录原因和指标。
4. 近似算法由 Planner 显式选择，不能因为后端失败而静默改变召回语义。
5. CPU 参考后端始终内置，不依赖动态库加载成功。

## 13. Compute Budget 与调度

当前 `memory_manager` 的 `Index/Data` 池面向 4–64 KiB 页缓冲，不适合 device graph 或临时计算 buffer。新增独立：

```text
ComputeBudget
  host_staging_bytes
  device_bytes
  max_inflight_tasks
  max_batch
  queue_timeout
```

执行策略：

- 小批量 Flat 打分可在 shard 线程内联，阈值由基准决定。
- 大批量 CPU 打分进入独立 CPU compute pool，避免阻塞 io_uring。
- GPU/NPU task 通过完成事件桥接异步返回。
- 多 shard 共享设备时，由 Compute Broker 统一排队，避免各自争抢。

## 14. 向量扫描性能前置

本设计不假设当前扫描已经物理顺序化。Flat 向量检索前需要：

1. `seg_table_scan` 收集 `(key, data_id, RecordLoc)` 后按 `(segment_id, offset)` 排序。
2. 批量预读记录，减少随机读。
3. 缓存非活跃 segment 的打开文件句柄。
4. 跳过 tombstone 和无关 record。
5. 后续可增加专用向量 record stream，避免向量与普通 KV payload 交错。

如果第一阶段只要求功能正确，上述项可作为性能任务；但基准必须诚实反映当前扫描路径。

## 15. 小向量与记录开销

segment 记录头 64 B：

- 768 维 f32 = 3072 B，记录头开销约 2%。
- 4 B PQ code，记录头开销超过 90%。

因此 PQ code、IVF posting list 等小对象不应逐条写普通 segment record。后续应采用批量/固定 stride 的向量索引记录，或独立 index segment。

## 16. 分阶段实施

### Phase 1A：Canonical VectorArena 与存储

- 定义 `nexus.vec.f32.aos.v1` 与 metadata。
- 实现 packed VectorArena page、manifest、WAL、CRC、GC、compaction、recovery。
- B+Tree leaf 保存 `VectorRef { vector_id, generation }`，不再存向量 value。
- PUTVEC/GETVEC 走 VectorArena；旧 TAG_VEC 向量写入路径废弃且不迁移旧数据。
- 验收：768/1024/1536/4096 维 roundtrip；崩溃恢复后 bytes/metadata 一致；compaction 后 live 向量完整。

### Phase 1B：ComputeBackend 与 CPU 精确匹配

- 定义内部 `VectorCompute` trait。
- 内置 CPU 参考后端：L2、内积、余弦、Top-K。
- Mock Provider 用于契约测试。
- `VECSEARCH` 走 Flat 精确扫描。
- 验收：CPU 与 Mock 结果一致；算法切换不改 API。

### Phase 1C：完成桥接、预算与基准

- 实现线程安全 completion queue 与 scheduler 桥接。
- CPU compute pool 与小批量内联阈值。
- Compute Budget、capability negotiation、回退指标。
- 基准：10K / 100K / 1M 向量，记录 p50/p99、吞吐、内存。
- 验收：异步 Mock 完成能正确唤醒；失败回退 CPU 可观测。

### Phase 2：Layout Adapter 与动态 Provider

- Converter Registry。
- Provider C ABI 与版本握手。
- CPU/GPU/NPU Provider adapter。
- 验收：Provider 换布局不改 canonical storage；无 Converter 明确拒绝。

### Phase 3：IVF 候选生成

- Planner 使用同一 ComputeBackend 计算质心距离和候选距离。
- IVF posting list 与元数据过滤。
- 验收：召回/延迟可调，CPU/Provider 结果一致。

### Phase 4：ScaNN / PQ

- 码本训练、量化、压缩打分。
- 小 code 使用批量/固定 stride index record。
- 验收：recall@k 与内存/延迟折中可量化。

## 17. CPU 内置体积实测

当前 NexusDB release：

- 文件大小：约 8.5 MiB。
- 默认 release 的 `size` total：约 6.8 MiB；`.text`：约 5.3 MiB。

本地最小原型实测（`rustc -O -C target-cpu=native -C strip=symbols`）：

| 原型 | 文本段增量 |
|---|---:|
| 标量 + AVX2 L2 + Top-K | 约 15 KiB |
| 多度量 + f16/i8 转换 + 量化 + Top-K | 约 18.5 KiB |
| 再加 IVF/PQ 训练与量化 | 预计 50–200 KiB（未实测） |
| 静态链接 Faiss / oneDNN | 数 MiB–数十 MiB（依赖构建配置） |

结论：手写 CPU 参考内核内置成本很低；重量级数值库不适合直接静态内置。GPU/NPU/厂商加速应走动态 Provider。

## 18. 验收清单

- [ ] canonical layout 版本化，metadata 可校验。
- [ ] 8 B 对齐边界明确，不声称 64 B。
- [ ] Provider 不能修改 canonical bytes。
- [ ] required/preferred 布局语义明确。
- [ ] 未注册布局显式拒绝。
- [ ] C ABI 无 Rust 类型，带版本与 struct_size。
- [ ] buffer 所有权、cancel、线程安全有测试。
- [ ] completion queue 恰好完成一次。
- [ ] CPU 回退始终可用且可观测。
- [ ] Compute Budget 独立于 Index/Data 页池。
- [ ] Flat 扫描基准诚实反映物理读路径。
- [ ] PQ 小 code 不逐条写 64 B header record。

## 19. 待定问题

1. Provider 动态加载策略：`dlopen` 插件目录、签名校验、版本目录。
2. CPU compute pool 的线程数与 shard 数关系。
3. 小批量内联阈值与 p99 预算。
4. 是否允许 Provider 分配 output buffer；v1 建议调用方预分配。
5. 远程计算 transport 的序列化协议与隐私边界。
6. 专用向量 record stream 的持久化格式与 GC 策略。
