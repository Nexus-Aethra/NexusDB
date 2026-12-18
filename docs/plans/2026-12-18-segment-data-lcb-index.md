# 改进文档：索引 B+Tree + Segment 追加数据存储

> 日期：2026-12-18
> 状态：Phase 1、Phase 2、顶层配置接入、离线工具链与 Phase 3 动态页大小均已完成
> 范围：NexusDB 存储层（storage/page/wal/scanner）写放大治理

## 1. 背景与问题

当前 LCB-Tree 的页大小固定 16 KiB，leaf 页内联 `key + value`。一次单 key 覆盖写：

1. 读 leaf 页（16 KiB）；
2. 修改页缓冲（变长时 `copy_within` 移位 + checkpoint 重写）；
3. 整页 16 KiB 拷入 nowchunks 并重算整页校验和；
4. 满 1 MiB chunk（64 页）触发整块写盘；显式 flush 会整块重写所有驻留 chunk；
5. COW 旧页变死页，需 chunk compact / block drain 二次搬运；
6. WAL 是附加逻辑日志，不替代页写。

估算：小 KV 单次更新磁盘写约 20–35 KiB，对 64 B payload 约 300–500× 写放大。

## 2. 目标与非目标

### 目标

- 普通 value 覆盖写不再触碰 B+Tree 索引页；
- 保留 B+Tree 作为持久有序索引（范围扫描、SQL 二级索引、事务兼容）；
- 数据本体以不可变记录追加到 segment，按记录粒度回收；
- 保持现有 WAL 持久性档位（strict/periodic/off）与事务语义；
- Phase 1 先打通 KV 单表路径、恢复、GC、离线工具基础。

### 非目标

- 不做 Lavik 式全量内存索引；
- 不替换 B+Tree 索引页结构；
- v1 不实现快照读/MVCC（预留 `seq`/版本字段）；
- 不改变网络协议与跨 shard 事务边界。

## 3. 核心架构

```
B+Tree 索引页（LCB-Tree，COW 页）
  leaf item: key ──► data_id (8B，稳定)
                         │
                         ▼
                 Handle Table（data_id → RecordLoc）
                         │
                         ▼
          Data Segment（append-only 记录：header | payload | crc）
```

- `data_id`：稳定逻辑 ID（handle），key 创建时分配、生命周期内不变；
- `RecordLoc`：物理位置 `(segment_id, offset, len, seq, flags)`；
- 覆盖写：追加新记录 + 更新 handle 映射，不写 B+Tree 叶页；
- 新 key 插入 / 删除 / split：仍走 B+Tree 索引页 COW；
- 大 value（>64 KiB）走 extent manifest。

## 4. 已敲定决策（12 项）

| # | 决策项 | 结论 |
|---|---|---|
| 1 | Handle 表物理形态 | 分页基表（4 KiB 页，16 B entry）+ 追加 delta 日志（~32 B/条）+ 热缓存，不全量常驻内存 |
| 2 | 删除策略 | 懒墓碑 + 后台清理；删除不重写 16 KiB B+Tree 叶页 |
| 3 | 记录是否内嵌 key | v1 不内嵌 key，key 只在 B+Tree；恢复靠索引/WAL |
| 4 | WAL 策略 | WAL v2 携带 data_id/txn_id/seq，保留 WAL 做恢复兜底 |
| 5 | handle 作用域 | per (shard, db) |
| 6 | data_id 复用 | free-list 复用；删除持久化 + 无引用水位 + generation/seq 递增 |
| 7 | 索引页大小 | 创建 DB 时选定、之后不可变；可选 4/8/16/32 KiB，默认 16 KiB（见 §9 阶段说明） |
| 8 | v1 范围 | 先 KV，再 SQL/事务（Phase 1 / Phase 2） |
| 9 | Segment/记录参数 | segment 8 MiB、inline 记录 ≤64 KiB、超限 extent、handle entry 16 B |
| 10 | 记录 CRC | header CRC 必选，payload CRC 可选（按记录持久化策略位控制） |
| 11 | drop table/db 清理 | v1 表级标记 + 后台清理 handle/segment |
| 12 | 离线工具链 | v1 支持新格式 export / verify / rescue / scanner |

## 5. Handle Table 格式

### 5.1 基表（Base）

- 4 KiB 页：32 B 页头（magic `NXHT`、version、page_id、CRC32）+ 254 个 16 B entry；
- entry 16 B：打包 `loc u64`（`segment_id 20b | offset 24b | len 16b | flags 4b`）+ `seq u64`（单调逻辑序号，兼作 generation）；
- flags：`0=free, 1=alive, 2=tombstone`；
- 稀疏页文件 + 热页缓存；全空页可回收；
- `handle.meta` 记录高水位 `next_id`（合并时持久化）。

### 5.2 Delta 日志（Log）

- 固定 32 B/条：`handle_id u64 | entry 16 B | reserved u32 | crc32 u32`；
- 追加写，后写覆盖先写，重放幂等；尾部 torn record 截断；
- 合并：按阈值或 flush/close 触发 → 按页聚合批量写回基表 → fsync 基表 → 写 meta → 截断日志；
- 崩溃恢复 = 基表 + 日志重放；打开时重建 free-list 与高水位。

### 5.3 删除与复用

状态机：`alive → tombstone →（B+Tree key 清理持久化）→ free → reusable`

- 删除：追加 Tombstone 记录 + handle 置 tombstone（不写 B+Tree 叶页）；
- 同 key 重插：复活现有 handle，更新为新记录；
- 复用前校验删除持久化、无活跃读/事务 pin；`seq` 单调递增防悬空引用；
- 后台清理：批量从 B+Tree 删除墓碑 key，释放 data_id 入 free-list。

## 6. Segment 格式

- 每 (shard, db) 独立目录，segment 文件 `seg_XXXXXXXX.dat`，固定 8 MiB；
- 段头 A/B 两个 4 KiB slot（offset 0 / 4096），payload 从 8192 开始；
  - 字段：magic `NXSEG001`、version、allocation_epoch、writer_id、committed_bytes、record_count、max_lsn、header_sequence、CRC32；
  - 顺序：写记录数据 → fsync → 写 header slot（按 sequence 交替 A/B）→ fsync；
  - 恢复：取合法 slot 中最高 sequence/epoch，读取到 committed_bytes，尾部 torn 截断。
- 记录格式（64 B header，8 字节对齐）：
  - magic `NXR1`、version、kind、flags、header_len、total_len、data_id、txn_id、seq、epoch、payload_len、header_crc、payload_crc、reserved；
  - kind：`Value / Tombstone / ExtentManifest / ExtentData / TxnCommit`；
  - header CRC 强制；payload CRC 由 flags bit0 控制（默认关闭，可按表/配置开启）；
  - inline payload ≤60 KiB（记录总长 ≤65535，匹配 RecordLoc len u16）；超限拆 extent 记录 + manifest；
  - manifest payload：`total_len u32 | count u32 | RecordLoc*count`（单层，无递归）。

## 7. 读写/事务/恢复

### 7.1 写路径顺序

```
追加 segment 记录 → 刷 segment 数据 → 写 segment header(A/B) 提交
→ 追加 handle delta 日志 → 追加 WAL v2 → 更新索引/meta → ack 前按持久性模式 barrier
```

- 覆盖写：B+Tree 查 `key → data_id` → 追加记录 → 更新 handle 映射；不碰叶页；
- 新 key：分配 data_id → 追加记录 → B+Tree 插入 `key → data_id`（PageWriteBatch，遵守 `MAX_BATCH_PAGES=16` 分块）；
- 删除：追加 Tombstone 记录 + handle tombstone；不写叶页；
- 批量写：同 key 排序后逐条追加，复用现有批处理入口。

### 7.2 扫描

两阶段有界批量扫描：

1. 索引扫描阶段：按批（如 256 条）收集 `(key, data_id)`；
2. 解析阶段：批量查 handle 表 → 按 `(segment_id, offset)` 排序预读 → 跳过 tombstone / 展开 extent → 回调，支持 `Break` 早停。

### 7.3 WAL v2

- 新 opcode：`OP_PUT_V2`、`OP_DEL_V2`，payload 在 v1 基础上增加 `data_id u64 | txn_id u64 | seq u64`；
- 兼容旧 v1 记录解码；WAL 重放按 `(data_id, seq)` 幂等：已有映射 seq ≥ 记录 seq 则跳过；缺失数据记录用 WAL value 重建；修复 handle/索引；
- `wal_drop_sealed_if_meta_flushed` 判据纳入 segment/handle 未持久化状态；
- 单 shard 事务：保留 TxnApply 预检/OCC/RYOW；提交决策由 WAL v2 `TxnCommit`（Phase 2 完善）。

### 7.4 崩溃一致性不变量

1. 数据记录先于 segment header/commit 决策落盘；
2. handle/索引绝不指向未落盘数据；
3. B+Tree 删除持久化前不复用 data_id；
4. segment 释放晚于活记录迁移完成 + 映射持久化 + pin 排空；
5. handle 基表 fsync 后才删除已合并日志段；
6. 索引页/meta 的既有 data-before-meta 顺序不变。

## 8. GC 与 drop 清理

- 每 segment 统计 live/dead；不可变、非 active、无 pin 且活记录 ≤50%（可配）时 compact：
  1. 顺序扫描源 segment，按 handle 映射判断记录是否最新（extent 由 live manifest 引用判活）；
  2. 活记录复制到 active segment；
  3. CAS 校验 handle 仍指向旧 loc 后更新映射（追加日志）；
  4. 映射持久化且 pin 排空后释放源 segment。
- 全死 segment 直接回收；
- extent 由 manifest 引用，manifest 搬迁时重写 extent 列表；
- drop table：捕获旧 root_vpid，遍历旧 B+Tree 收集 data_id → 释放 handle → segment GC 回收；drop db：清理该 db segment/handle 目录。

## 9. 页大小决策与阶段说明

- 决策：页大小在**创建 DB 时选定**，可选 **4 / 8 / 16 / 32 KiB**，默认 16 KiB，创建后不可改；旧 DB 保持原页大小。
- **运行时实现（Phase 3 已完成）**：`crates/page` 的布局/checkpoint/分裂按 slice 长度工作；`page_pool::PageBuf` 由 MemoryManager 分配 4/8/16/32 KiB 变长缓冲；BTree 分裂与新 root 继承当前页长。
- **DB 元数据**：MetaPage 的 db 值升级为 16 B `DbEntry`（root_vpid 8 B + page_size 2 B + reserved 6 B）；加载仍兼容旧 8 B 值并默认 16 KiB。`DbHandle` / `TableDirectory` 记录并校验所属 DB 的不可变页大小。
- **同 shard 混用**：同一 engine 的多个 DB 共享 Pager/MetaCache/chunk 空间，但每个 1 MiB chunk 固定一种页大小；`PidLocation.flags` bit4..5 编码页大小（0=16 KiB，1=4 KiB，2=8 KiB，3=32 KiB），旧 pid 的零值天然兼容。pager/nowchunks/LRU/liveness/compact/recover 均按 pid 携带的页长寻址。
- **兼容与工具链**：recover 与 scanner 按 4 KiB 公共粒度扫描自描述页头；旧 16 KiB 目录保持可读。SQL `CREATE DATABASE name PAGE_SIZE=n`、`ShardManager::create_db_with_page_size` 与 Embedded 默认页大小均可选 4/8/16/32 KiB；表级 `PAGE_SIZE` 必须与 DB 一致。

## 10. 分阶段计划

- **Phase 1（本次）**：HandleTable（分页基表+日志+free-list+恢复）、SegmentStore（记录/8 MiB 段/A-B 头/extent/恢复/GC）、TableDirectory 新表格式元数据、WAL v2、StorageEngine KV 路径（put/get/delete/exists/batch/scan）、drop table 清理、单元与 e2e 测试。
- **Phase 2（已完成）**：
  - SQL row/二级索引/UNIQUE 检查全部走 segment 表；`sql_rows.rs`、`collections.rs`、`collections_list.rs` 的扫描统一改走 `table_scan_prefix_engine` / `table_scan_range_engine`（由豆包 CLI 批量改造，本地 diff 复核 + 测试验证）。
  - 事务 TxnApply 增加 segment 暂存式应用：按物理 key 生成 overlay（RowPut/RowDelete/RowUpdate/Put/Delete），先追加 segment 记录与 WAL v2 记录 + `TxnCommit` 决策并 fsync，再发布 handle 映射与 B+Tree 索引；恢复只重放有 `TxnCommit` 的事务，未提交 tagged 记录忽略。
  - 事务内唯一约束/批内冲突检查、索引 bloom 喂养、行数近似统计维护。
  - 后台维护：`maybe_segment_maintenance`（1s 节流）在 tombstone 累计 ≥64 时批量 purge，segment 数 ≥3 时触发 compact；已接入 shard 主循环。
  - drop_db 清理 per-db segment 目录与 backend；drop_table 释放该表 handle。
  - 说明：暂存式事务路径支持 Put/Delete/RowPut/RowDelete/RowUpdate；其他 BatchOp 或含旧格式表的混合事务回退既有顺序 TxnApply 路径（v1 语义不变）；跨 shard 事务仍沿用既有 best-effort 边界。
- **顶层接口对齐（已完成，Stage 1-3）**：
  - 每表存储格式选择：SQL `CREATE TABLE ... STORAGE_FORMAT=segment_v2`（亦接受 `FORMAT=`/`TABLE_FORMAT=`/`ENGINE=segment_v2`，并兼容忽略 `ENGINE=InnoDB`/`DEFAULT CHARSET=`），Embedded `Database::create_table_with_format` / `create_table_with_options`，`ShardManager::create_table_with_format` / `create_table_with_options`（含异步版本）；`SetSchemaOp` 与 2PC 建表请求携带可选格式/页大小。
  - 元数据暴露：`SHOW CREATE TABLE` 追加 `STORAGE_FORMAT=<fmt> PAGE_SIZE=<n>`；`information_schema.tables` 新增 `engine`、`table_format`、`page_size` 列；SQL 解析支持读取/回放这些选项。
  - 可观测性：`information_schema.segment_stats` 与 `SHOW SEGMENT STATUS/STATS` 广播聚合各 shard 的 `db/segments/committed_bytes/records/alive_handles/tombstone_handles/free_handles/pending_tombstones/clean`；观测读取不会为 legacy-only db 创建 segment store。
  - 暂存式事务增强：`TxnWriteOp` 新增 `RowUnset`、`RowSetNx`、`RowPatchUpsert`、`RowIncr`；唯一约束校验基于暂存视图（同一事务内删除后复用唯一值可通过、跨行提交冲突仍拒绝），`exec_txn_apply` 对可暂存的事务先执行暂存式应用，legacy/混合表才回退旧预检+顺序路径。
  - 页大小接口：`storage.page_size` / `ShardManagerOptions.page_size` / `EmbeddedOptions.page_size` / `StorageEngine::default_page_size` / SQL `PAGE_SIZE=` 已打通；`SUPPORTED_PAGE_SIZES = [4096, 8192, 16384, 32768]`。
- **顶层配置与离线工具链（已完成）**：
  - 配置 `storage.table_format = "legacy" | "segment_v2"`（默认 legacy）经 `Config::table_format()` 传入 `ShardManagerOptions.table_format` 与 `EmbeddedOptions.table_format`，最终落到 `StorageEngine::set_default_table_format`；`create_table` / `ensure_table` 按默认格式建表，并继承所属 DB 的页大小。
  - 端到端测试覆盖 SQL（建表/INSERT/主键与二级索引范围查询/UPDATE 索引移动/DELETE/事务 COMMIT+RYOW、ROLLBACK）、RESP（String/Hash/List/Set/ZSet 及 MSET/MGET/DEL）、Embedded（读写删、reopen）。
  - `nexusdb-scanner` 工具链：`segments`（段文件与头汇总）、`segment-dump`（记录级 dump）、`handle-dump`（data_id → loc）、`segment-verify`（段/句柄/引用/CRC 校验，`--strict` 非零退出）、`export-table`（新旧格式按表导出，legacy 展开 overflow，新格式走 data_id → handle → segment/extent）、`migrate`（离线复制目录到 `--out-dir`，将指定 legacy 表转为 segment_v2：写 segment store/handle 表、重写数据叶页 value 为 8B data_id、TableDirectory 表项升级为 16B；要求目标 db 无既有 segment store，leaf 放不下 8B data_id 时返回明确错误）。
  - `dbs` 命令解析 16B `DbEntry` / `TableEntry`，输出 `db_page_size`、`format` 与 `page_size`（兼容 8B legacy 条目）。
- **Phase 3（动态页大小已完成）**：
  - 4/8/16/32 KiB page crate 构造、查找、分裂测试；变长 PageBuf 与 MemoryManager 4 KiB base unit 组合分配。
  - DB 级 `page_size` 元数据、同 shard 多 DB 混用、legacy/segment_v2 表、分裂、重开恢复、跨页大小 free chunk 复用、4 KiB 大值 overflow、动态 compact 均有回归测试。
  - scanner 的定位/读取/decode/export/fix-mate 支持动态页长；`PageIndex` 段定位改为无分配 O(log segments) 查找。
  - WAL 仍复用既有记录格式；pid 的页大小位随 MetaCache/meta log 原样持久化，旧 16 KiB 目录无需迁移。

## 11. 验收

- 现有全量测试零回归；
- 新增测试覆盖：handle 复用/墓碑/日志合并/崩溃恢复、segment A/B 头与 torn tail 恢复、大 value extent、覆盖写不重写 B+Tree 叶页、WAL v2 崩溃重放、范围扫描与 tombstone 过滤、drop 清理、GC 回收；
- 动态页大小验收：4/8/16/32 KiB 全量测试、同 shard 混用、旧 8 B DB 条目兼容、reopen/compact/scanner 回归通过；
- 写放大基准对比（Phase 1 收尾补充）。
