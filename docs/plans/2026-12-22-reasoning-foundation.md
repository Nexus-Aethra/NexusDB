# 推理数据库地基（P0–P4 路线与取舍）

> 日期：2026-12-22
> 状态：P0、P1 已完成并验收；P2–P4 待实施
> 范围：为「具备简单推理能力的数据库」铺地基，不改变既有 KV/SQL 语义

## 1. 目标定位：只做单调推理

「简单推理」在本项目定义为**单调 Datalog 闭包**，这是工程上唯一能做到可控、可解释、可验收的形态：

| 要素 | 定义 |
|---|---|
| 事实 | `(主语, 谓词, 宾语)` 三元组，带来源与时间 |
| 规则 | `父(x,y) ∧ 父(y,z) → 祖父(x,z)`，仅合取，无否定、无聚合 |
| 查询 | 递归求闭包，即「推出所有能推出的结论」 |
| 保证 | 单调（只增不减）、有界（规则集有限）、可解释（每条结论可回溯到规则与前提） |

**明确排除**：否定、概率推理、时序推理、聚合推理。这些会让终止性与可解释性同时失效。

## 2. 现状核查（2026-12-22 实测）

### 2.1 支撑推理的现有能力

| 能力 | 位置 | 说明 |
|---|---|---|
| 单 shard 内天然串行 | share-nothing 架构 | 推导无需任何锁 |
| 低优先级后台通道 | `crates/shard_manager/src/shard_thread.rs` `spawn_on_low` | 增量推导可挂这里，不抢前台延迟 |
| 单 shard 原子批 | `BatchOp::TxnApply` | 事实+索引+结论可一次提交 |
| 有序前缀命名空间 | `crates/storage/src/keyspace.rs` | `[kind][klen][key]`，前缀扫描精确 |
| JOIN 与谓词基础设施 | `crates/network/src/worker/sql_join.rs`、`sql/optimizer.rs` | 规则体→JOIN 计划可复用 |
| append-only segment | `crates/storage/src/segment_store.rs` | 事实流追加写，写放大已治理 |

### 2.2 必须补齐的缺口

| 缺口 | 影响 | 对应阶段 |
|---|---|---|
| 哈希分片打散邻接 | 递归每跳一次跨 shard 往返 | **P0（已完成）** |
| 无稳定读视图 | 迭代途中数据变化，闭包不可复现 | **P1（已完成）** |
| 无 CTE / 视图 / 触发器 | 递归查询在语法层不可表达 | P2（不依赖 SQL 语法） |
| 无规则存储与求值器 | 推理内核缺失 | P2 |
| 无推导结果物化与增量维护 | 每次全量重算 | P3 |
| 无解释链 | 结论无法溯源 | P4 |

## 3. P0：路由地基（已完成）

### 3.1 为什么路由是推理的第一前提

原路由是 `hash(db, table, key) % N`。`父(张三,李四)` 与 `父(李四,王五)` 会落到**不同 shard**，于是递归闭包的每一跳都是一次跨 shard 往返，代价随 shard 数线性增长，且无法在单线程内保证一致性。

**结论：递归语义与纯哈希分片不兼容，必须在最早期解决。**

### 3.2 路由哈希的稳定性问题（本轮修复）

原实现用标准库 `DefaultHasher`（SipHash-1-3）。标准库在 `library/std/src/hash/random.rs` 中明确声明：

> The internal algorithm is not specified, and so it and its hashes should **not be relied upon over releases**.

路由结果**不落盘**，因此标准库一旦换实现，所有既有行的路由会静默改变——行还在原 shard，新路由指向别处，表现为「数据还在但查不到」。这是最难排查的一类故障。

附带隐患：旧实现末尾 `finish() as usize` 在 32 位目标上只保留低 32 位，同一数据在 64/32 位平台会落到不同 shard。

**修复**：改用自制的 **FNV-1a 64 位**，全程 `u64`，仅最后一步 `% num_shards`。用公开测试向量钉住算法，任何实现漂移都会在测试中失败。

### 3.3 两种路由模式

| 模式 | 行为 | 用途 |
|---|---|---|
| `hash`（默认） | `(db, table, key)` 全量哈希 | 点查均匀分布；默认算法已改为 FNV-1a64，旧数据目录需显式 legacy |
| `affinity` | 按 key 的**域前缀**选 shard | 同域邻接共位，递归负载前提 |

域 = key 的前 `domain_depth` 个分隔段。`depth=2` 时 `person:1000:name` 与 `person:1000:age` 同域。

**已知陷阱（已用测试钉住）**：若 key 形如 `person:{id}:attr`，`depth=1` 的域恒为 `person`，所有实体会塌进同一 shard。因此默认值是 `depth=2`。

### 3.4 路由身份守卫

data 根目录写入 `route.mode`：

```text
v1
hash=fnv1a64
policy=hash
domain_depth=2
separator=58
num_shards=4
```

任一字段（算法 / 模式 / 域深度 / 分隔符 / shard 数）与既有标记不一致时，**拒绝启动**并给出可操作错误，而不是让旧数据变成孤儿。旧版标记缺少 `hash=` 行时按 `legacy-siphash13` 解释，保证老数据目录仍可读取。

Legacy 兼容边界：旧实现在 32 位平台上是先 `finish() as usize` 再取模，而当前 legacy 路径全程使用 `u64`。两者在 64 位平台等价，但 32 位旧数据目录需要固定旧 SipHash-1-3 实现或离线迁移；标准库 `DefaultHasher` 本身也不保证跨 Rust 版本稳定。

**完成度审计发现并修复的严重缺陷**：旧版本的数据目录没有 `route.mode`，但其中已有 `shard_N/` 数据。初版守卫会把这种目录当成全新目录，静默写入 `hash=fnv1a64`；可磁盘上的行实际是按旧 SipHash 路由写入的，于是所有既有数据立即变成孤儿且没有任何告警——这正是守卫本应防止的故障。

修复后明确区分两种情况：

| 目录状态 | 行为 |
|---|---|
| 全新目录（无 `shard_N/`） | 按当前配置写入标记 |
| 旧目录（有 `shard_N/`、无标记）+ 新算法 | **拒绝启动**，指引设置 `hash_algorithm = "legacy-siphash13"` |
| 旧目录 + 显式 legacy 算法 | 放行并写入 legacy 标记 |
| 拒绝启动 | **不写入标记**，避免下次被误认为已确认 |

四个场景均已用真实 release 二进制端到端验证。

### 3.5 进程级单一事实源

路由决策分散在两处：`ShardManager`（服务端读写）与 `network` worker（协议层预路由，35 个调用点）。两边各自持配置会导致写读分叉。因此生效配置只在 `router::ACTIVE_ROUTING` 登记一次，两侧都读它：

- `route_active()` —— worker 侧统一入口
- `route_with(cfg, ...)` —— 服务端显式入口

未登记时等价于 `hash` + FNV。注意：FNV 与旧 `DefaultHasher` 的路由结果不同，因此旧版本数据目录必须显式使用 `legacy-siphash13`，否则守卫会拒绝启动。

### 3.6 配置项

```toml
[storage]
hash_algorithm = "fnv1a64"      # fnv1a64 (默认) | legacy-siphash13 (旧数据兼容)
routing = "hash"               # hash (默认) | affinity
routing_domain_depth = 2
routing_separator = 58         # ':' 的字节值
```

未知值显式报错，不静默降级。

## 4. P1：稳定读视图（已完成）

**问题**：推理过程需要「在一份稳定视图上迭代到收敛」。若迭代途中数据在变，闭包可能不收敛或结果不可复现。

**为什么不做完整 MVCC**：完整 MVCC 需要保留历史版本、维护可见性映射，与现有 COW 页模型和单版本 handle table 冲突，代价远超收益。推理真正需要的只是一个**弱保证**：

> 告诉我迭代开始时数据处于哪个提交代际；结束时再告诉我现在到哪个代际。两者相同 = 这轮推导基于稳定视图，结论可复现；不同 = 重算。

**实现**（`crates/storage/src/snapshot.rs`）：

| 组件 | 说明 |
|---|---|
| `CommitEpoch` | 单调递增计数，每次逻辑变更 +1 |
| `SnapshotToken` | 取某一时刻代际的轻量句柄 |
| `SnapshotStatus` | `Stable` / `Stale { token_epoch, current_epoch }` |

**代际推进点**（覆盖单条、批量、事务和 DDL 逻辑变更）：

- `put_physical_impl`（`engine_io.rs`）—— String / 复合结构 / SQL 行 / 索引行都经此
- `put_physical_many` / `table_put_many`（`engine_io.rs`）—— 每条成功发布的记录推进一次
- `delete_physical`（`engine_io.rs`）—— 仅当真正删掉行（`existed`）才推进
- `apply_segment_txn`（`segment_txn.rs`）—— 每个成功发布的操作推进一次
- `create_db` / `create_table` / `drop_db` / `drop_table`（`engine.rs`）—— 在可能修改可见状态前保守推进；失败也推进，避免 MetaPage 写失败造成“假稳定”
- 代际推进位于逻辑变更点，而不是 WAL/root 回写之后，避免“已变更但返回失败”的漏报

**语义边界（已写死）**：

- 代际是**进程内**计数，重启从 0 开始；不用于跨重启的版本比较
- 不区分哪个表/哪个 key 变了，任何写入都推进全局代际（粗粒度重算可接受）
- 不持久化，不参与崩溃恢复
- 只读操作**不推进**代际（否则推导永远无法判定稳定）
- 空删除**不推进**代际（否则重复 DEL 会让推导反复判定「视图已变」，永不收敛）

**实测发现的缺口**：初版只在 `put_physical_impl` 埋点，测试立刻暴露出「删除不推进代际」——若推理依赖删除，闭包会在陈旧视图上运行。已修复并加测试钉住。

### 集群级快照

单 shard 的 `commit_epoch` 只解决片内问题。推理面对的是整个集群视图，因此另加一层聚合：

| 组件 | 说明 |
|---|---|
| `BatchOp::CommitEpoch` | 广播只读 op，采集单 shard 代际 |
| `BatchResult::CommitEpochValue` | 单 shard 代际返回值 |
| `ClusterSnapshot` | 逐 shard 代际明细 + 稳定性判定 |

**为什么保存逐 shard 明细而非单个全局数**：各 shard 代际独立推进，只记最大值无法判断「某个 shard 在迭代期间是否变过」。逐 shard 明细才能用 `changed_shards()` 精确定位是哪一片数据变了。

**关键安全语义**：任一 shard 采集失败时 `epochs = None`，`is_stable_until()` 一律返回 `false`。**采集失败绝不等于稳定**——否则推理会在未知视图上产出不可复现的结论。

典型用法：

```rust
let before = mgr.cluster_snapshot();
// ... 在集群视图上迭代推导 ...
let after = mgr.cluster_snapshot();
if before.is_stable_until(&after) {
    // 结论可复现
} else {
    // 数据变了; before.changed_shards(&after) 可定位是哪片变了
}
```

**实测发现的缺口**：`CommitEpoch` 的 `locator()` 返回空 db/table，而 shard 端惰性建表会对它调 `ensure_table("", "")` 并必然失败——所有快照采集都返回 `None`。已在惰性建表分支显式跳过（与 `SegmentStats` 同处理）。

## 5. P2：规则存储与求值

- 规则存表（`rule:{name}`），而非硬编码为 DDL —— 支持热更新，但需版本化推导结果
- 求值算法：**半朴素（semi-naive）**，每轮只推新结论，避免全量重算
- 执行位置：shard 内 `spawn_on_low` 低优先级协程
- 主入口不是 SQL 语法，而是「断言事实 + 声明规则 + 查询结论」；SQL 只作查询端

**为什么不先做 `WITH RECURSIVE`**：那要求先有 CTE 与递归执行器，且会把推理绑死在 SQL 语义上。推理应是存储层能力，SQL 是其中一个入口。

## 6. P3：推导结果物化与增量维护

- 结论写入物化表，带 `derived_from`（规则名 + 前提指纹）
- 事实插入时只推新增结论（增量），不重算全量
- 事实删除：单调推理下需级联失效——这是最复杂的部分，建议先只支持「事实只增」

## 7. P4：解释链

每条结论记录所用规则与前提。这是「推理数据库」区别于「缓存」的关键：能回答「为什么会有这条结论」。

## 8. 一致性边界（必须写死）

- 推导是**最终一致**的，异步收敛
- 查询结论时不保证「刚写入的事实已推导完」
- 跨 shard 事务是 best-effort，因此推导不得依赖跨 shard 原子性
- 单调推理下，删除事实的结论失效需显式设计，v1 建议不支持删除事实

## 9. 与既有约束的关系

- 嵌入式 SQL 执行器不支持 SERIALIZABLE / REPEATABLE READ（`src/sql.rs`）
- 服务端 SQL 的 SERIALIZABLE 是行级 OCC，不防幻读（`docs/SQL-FEATURES.md`）
- 普通 UNIQUE 是 shard 本地约束
- 因此推理的原子性只能依赖**单 shard 原子批**，不能依赖跨 shard 事务

## 10. 验收记录

### P0（路由地基）

- `cargo fmt --all -- --check` 干净
- `cargo clippy --workspace --all-targets -- -D warnings` 0 warning
- 新增测试：路由 23 个 + 守卫 14 个 + 配置 2 个 + 路由集成 2 个
- 端到端实测（真实 release 二进制）：
  - 首次启动正确写入 `route.mode`
  - 改用 `affinity` 启动被拒绝，错误信息可操作，标记文件未被篡改
  - 亲和模式在全新目录正常启动
- FNV-1a 实现通过公开测试向量（`empty` / `a` / `b` / `c` / `foobar`）

### P1（稳定读视图）

- 新增测试：`crates/storage/tests/snapshot_epoch_tests.rs` 14 个（空库为 0 / 写入 +1 / 单调递增 / 只读不失效 / 写入后失效 / 删除失效 / 空删除不推进 / 批量写 / DDL / DDL 失败保守推进 / 事务 Put / 事务 Delete / 令牌代际）
- 新增测试：`crates/shard_manager/tests/cluster_snapshot_tests.rs` 6 个（覆盖全部 shard / 无写入稳定 / 写入失效并定位 shard / 只读不失效 / 无效快照不判稳定 / 长度不一致不判稳定）
- 单元测试：`snapshot.rs` 内 4 个
- 测试驱动发现的真实缺口（两个）：
  1. 初版只覆盖 put，删除不推进代际 → 已修复
  2. `CommitEpoch` 广播被惰性建表拦截，所有采集返回 None → 已修复

### 汇总（P0 + P1）

- `cargo test --workspace --no-fail-fast`：**1472 passed / 0 failed**
- `cargo clippy --workspace --all-targets -- -D warnings`：0 warning
- `cargo fmt --all -- --check`：干净
