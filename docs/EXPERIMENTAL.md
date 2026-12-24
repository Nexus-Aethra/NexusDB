# 实验特性登记册 (Experimental Features)

> 状态快照: 2026-12-23。本文件登记所有**非默认、未定级或带回退开关**的特性。
> 实验特性不纳入默认兼容性/持久性承诺，行为与磁盘格式可能在无通知的情况下调整。

## 登记与晋升规则

1. **登记先于合并**: 新增实验特性必须在本文件登记（开关、默认值、作用域、
   测试证据、退出判据），否则不进入任何分支的合并流程。
2. **晋升默认**需同时满足：
   - 单测 + 集成测试 + 崩溃/恢复窗口覆盖；
   - 同机背靠背 A/B 或长稳压测，收益可复现；
   - 有文档与回退开关；
   - 开关从环境变量转为 `[storage]` / `[server]` 正式配置字段。
3. **退役**: 删除开关、代码与该登记项；不得留下"已死"的环境变量。
4. **磁盘格式**: 实验特性不得悄悄改变默认磁盘格式；格式变化必须带显式版本
   与迁移路径。

---

## 1. 实验特性（默认关闭，显式开启）

### 1.1 Windows port (Beta)

- **状态**: Beta；`std::net` + 每连接一线程；无 io_uring/epoll；
  MySQL/PostgreSQL/HTTP/TLS 面为 Linux-only。
- **文档**: README "Windows (Beta)" 章节 +
  `docs/plans/2026-08-13-windows-portability.md`、`2026-08-13-windows-iocp.md`
- **退出判据**: IOCP/RIO 运行时 + 完整测试矩阵。

---

## 2. 默认开启但保留回退开关

这些不是实验特性，但允许运维/压测一键回退；登记以便排查。

| 开关 | 默认 | 作用 | 代码 |
|---|---|---|---|
| `NEXUS_LEAF_CACHE=0` | 开 | BTree leaf guide 缓存；0 = 回退对比 | `crates/storage/src/btree.rs` |
| `NEXUS_ADAPTIVE_TASK_WINDOW=0` | 开 | shard 自适应前台任务窗口 | `crates/shard_manager/src/shard_thread.rs` |
| `NEXUS_EPOLL_WRITE_BUFFER=0` | 开 | epoll worker 连接写缓冲 | `crates/network/src/worker/worker_epoll.rs` |

---

## 3. 调优参数（默认值已可用）

| 环境变量 | 默认 | 作用 |
|---|---|---|
| `NEXUS_PAGE_CACHE_PAGES` | `2048`（32MiB/shard） | chunk LRU 容量；`0` = 关闭 |
| `NEXUS_CHUNK_PROMOTE_MISSES` | `4`（2..16） | chunk 预读晋升所需 miss 页数 |
| `NEXUS_CHUNK_PROMOTE_MISS_GAP` | `512` | 晋升候选 miss 间隔上限 |
| `NEXUS_CHUNK_PROMOTE_MIN_INTERVAL_MS` | `25` | 晋升最小间隔 |
| `NEXUS_TASK_WINDOW_TARGET_US` | `2000` | 自适应窗口目标轮时长 |
| `NEXUS_FAIR_TURN_BUDGET_US` | 关闭 | 前台公平轮预算（50..10000μs） |
| `NEXUSDB_SHARD_REPLY_TIMEOUT_SECS` | `30`；`0` = 不限 | shard reply 等待超时 |

---

## 4. 诊断开关（不影响默认行为）

| 开关 | 作用 |
|---|---|
| `NLOG_PROBE=1` | 启用延迟直方图，SIGTERM 时 dump |
| `NLOG_GC_DEBUG=1` | GC 判活/搬移差异日志 |
| `NLOG_NO_FLUSH=1` | 禁用异步落盘（定位数据丢失根因） |
| `DEBUG_PAGE` / `DEBUG_PAGE_PROBE` | 编译期页面探针（零运行时开销） |
| `NEXUSDB_BIN` | 仅压测脚本：指定被测二进制 |

---

## 5. 版本记录

- **2026-10-23**: 创建登记册；登记 Meta log（实验，分支 `Feat/meta-log`）、
  协程 worker、Put 微批、Windows Beta；补全回退/调优/诊断开关清单。
- **2026-12-23**: 退役并移除未达收益门槛的实验：Meta log 追加日志、
  协程网络 worker、Put 微批（删除实现、测试、环境变量与压测脚本参数）。
