// Shard batch 操作枚举（从 request.rs 拆出）。
// 枚举变体字段使用 OpStr 别名保持 API 与存储类型不变；为保持数据枚举紧凑使用 rustfmt skip.

use super::{OpStr, ReadCheck};
use storage::sql_rows::ScanPred;

/// 单个 batch 操作 (不带 reply, batch 整体回复).
///
/// ⭐ 热路径优化: db/table 用 `Arc<str>` — worker 每 op 仅引用计数,
/// 不再每请求两次 String 堆分配 (275K ops/s 下省 550K allocs/s).
#[derive(Debug, Clone)]
#[rustfmt::skip]
pub enum BatchOp {
    Put { db: OpStr, table: OpStr, key: Vec<u8>, val: Vec<u8> },
    Get { db: OpStr, table: OpStr, key: Vec<u8> },
    Delete { db: OpStr, table: OpStr, key: Vec<u8> },
/// Canonical vector upsert. `val` is a `storage::vector` payload without
/// the legacy TAG_VEC prefix.
    PutVec { db: OpStr, table: OpStr, scope: String, key: Vec<u8>, val: Vec<u8> },
/// Canonical vector point read.
    GetVec { db: OpStr, table: OpStr, scope: String, key: Vec<u8> },
/// Exact flat search. `prefix` is the complete search prefix (for
/// example `vec:docs:`) and is also the affinity routing key.
    VecSearch { db: OpStr, table: OpStr, scope: String, prefix: Vec<u8>, query: Vec<f32>, metric: storage::VectorMetric, k: usize },
/// Delete a canonical vector ref and its arena tombstone.
    DeleteVec { db: OpStr, table: OpStr, scope: String, key: Vec<u8> },
/// ⭐ MGET (单 shard 分片): worker 已按 key 路由分好组,
/// shard 内走 LeafGuide 区间复用批量读.
    MultiGet { db: OpStr, table: OpStr, keys: Vec<Vec<u8>> },
/// ⭐ MSET (单 shard 分片): shard 内批量写 (同 leaf 一次提交).
    MultiPut { db: OpStr, table: OpStr, pairs: Vec<(Vec<u8>, Vec<u8>)> },
/// ⭐ MSETNX (单 shard 分片): 本组全部 key 不存在才写, 返回是否写入
/// (Integer 1/0). 跨 shard 非原子 (已记为 gap).
    MultiPutNx { db: OpStr, table: OpStr, pairs: Vec<(Vec<u8>, Vec<u8>)> },
/// ⭐ INCR/DECR/INCRBY: shard 端 RMW (单线程 shard 内天然原子).
/// stored value 按 `[type_tag][payload]` 约定 (tag 见 VALUE_TAG_RAW).
/// ⭐ 数值原生存储: 结果写回 TAG_I64 8B LE 二进制 (非十进制字符串).
    Incr { db: OpStr, table: OpStr, key: Vec<u8>, delta: i64 },
/// ⭐ INCRBYFLOAT: shard 端 RMW, 结果写回 TAG_F64 8B LE 二进制.
    IncrFloat { db: OpStr, table: OpStr, key: Vec<u8>, delta: f64 },
/// ⭐ APPEND: shard 端 RMW, 返回追加后长度.
    Append { db: OpStr, table: OpStr, key: Vec<u8>, suffix: Vec<u8> },
/// ⭐ SETNX: 不存在才写 (val 已带 tag). 返回是否写入.
    SetNx { db: OpStr, table: OpStr, key: Vec<u8>, val: Vec<u8> },
/// ⭐ GETDEL: 读旧值 + 删除, 返回旧值 (GetValue). 旧值是溢出链则释放.
    GetDel { db: OpStr, table: OpStr, key: Vec<u8> },
/// ⭐ GETSET: 写新值 (val 已带 tag) + 返回旧值 (GetValue).
    GetSet { db: OpStr, table: OpStr, key: Vec<u8>, val: Vec<u8> },
/// ⭐ SETRANGE: 从 offset 覆盖写 data (零扩展), 结果存 TAG_RAW,
/// 返回新长度 (Integer).
    SetRange { db: OpStr, table: OpStr, key: Vec<u8>, offset: u32, data: Vec<u8> },
/// ⭐ M3-2 (CBO): 估算表近似行数 (内存增量统计, 未统计=0). 返回 RowCount.
    EstimateRowCount { db: OpStr, table: OpStr },
/// ⭐ 推理地基 P1: 读取本 shard 当前提交代际 (广播 op, 不走路由).
/// 返回 `CommitEpochValue`. 集群视图由 ShardManager 聚合为 `ClusterEpoch`.
    CommitEpoch,
/// ⭐ M3-4 (CBO): 索引列近似 distinct 基数 (worker 已算好 iid 列表; 免 shard 查 schema).
/// 返回 DistinctCounts (与 iids 同序).
    EstimateDistinct { db: OpStr, table: OpStr, iids: Vec<u32> },
/// ⭐ M3-5 (CBO): 索引列 (min, max) 有序字节 (范围选择度; 未统计 = (None, None)).
/// 返回 RangeBounds (与 iids 同序).
    EstimateRanges { db: OpStr, table: OpStr, iids: Vec<u32> },
/// ⭐ Phase Scan: 列出表中 String 类型 keys — 仅 STRING 前缀, 不跨复合结构.
///
/// **范围语义** (BTree 有序字节序, 闭开区间 `[start, end)`):
/// - `start` 空 = 从头扫; 非空 = 从 `start` 之后第一个 key 开始 (`start` 本身可能命中).
/// - `end` 空 = 一直扫到表尾; 非空 = 命中 `end` 即 `Break` 早停 (exclusive).
/// - `prefix` 空 = 不做前缀过滤; 非空 = user_key 必须以此开头 (首遇非 prefix 即 `Break`,
///   配合 range 用法可实现"p 开头到 q 之前"的开闭区间).
/// - 三者可任意组合: `(start=, end=)` = 全表; `(start=b, end=d)` = b..d;
///   `(prefix=use, end=usr)` = use..usr 闭开 (BTree 序保证).
///
/// `limit` = 0 = 不限; 否则本地 limit 条 (跨 shard 各自 limit, 合并后截断).
/// `with_values` = true: 同时取回每个 key 的 stored value (含 type tag).
///
/// 故意只扫 STRING 区域, 与 HKEYS / SMEMBERS / LRANGE / ZRANGE 互不重叠,
/// 嵌入式 list 场景下不会把 hash 字段、set 成员误报为顶级 key.
    ScanKeys { db: OpStr, table: OpStr, start: Vec<u8>, end: Vec<u8>, prefix: Vec<u8>, limit: u32, with_values: bool },
// ---- ⭐ Phase H: Hash (全部单 key 路由, 一个 hash 的所有 field 同 shard) ----
/// HSET 多 field: 返回新增 field 数 (Integer). value 带 tag.
    HSet { db: OpStr, table: OpStr, key: Vec<u8>, pairs: Vec<(Vec<u8>, Vec<u8>)> },
/// HSETNX: field 不存在才写, 返回 1/0 (Integer).
    HSetNx { db: OpStr, table: OpStr, key: Vec<u8>, field: Vec<u8>, val: Vec<u8> },
/// HGET: 返回 field 值 (GetValue).
    HGet { db: OpStr, table: OpStr, key: Vec<u8>, field: Vec<u8> },
/// HMGET: 多 field 读, 按输入序 (Values).
    HMGet { db: OpStr, table: OpStr, key: Vec<u8>, fields: Vec<Vec<u8>> },
/// HDEL: 删多 field, 返回实删数 (Integer).
    HDel { db: OpStr, table: OpStr, key: Vec<u8>, fields: Vec<Vec<u8>> },
/// HLEN: field 数 (Integer).
    HLen { db: OpStr, table: OpStr, key: Vec<u8> },
/// HGETALL: 全部 (field, value) 对 (Pairs); HKEYS/HVALS/HSCAN 复用.
    HGetAll { db: OpStr, table: OpStr, key: Vec<u8> },
/// HINCRBY: field 整数 RMW (结果 TAG_I64), 返回新值 (Integer).
    HIncrBy { db: OpStr, table: OpStr, key: Vec<u8>, field: Vec<u8>, delta: i64 },
/// HINCRBYFLOAT: field 浮点 RMW (结果 TAG_F64), 返回新值 (Double).
    HIncrByFloat { db: OpStr, table: OpStr, key: Vec<u8>, field: Vec<u8>, delta: f64 },
// ---- ⭐ Phase Set: Set (单 key 路由; 代数类跨 key 由 worker 分组聚合) ----
/// SADD: 返回新增成员数 (Integer).
    SAdd { db: OpStr, table: OpStr, key: Vec<u8>, members: Vec<Vec<u8>> },
/// SREM: 返回实删数 (Integer).
    SRem { db: OpStr, table: OpStr, key: Vec<u8>, members: Vec<Vec<u8>> },
/// SISMEMBER: 返回 1/0 (Integer).
    SIsMember { db: OpStr, table: OpStr, key: Vec<u8>, member: Vec<u8> },
/// SCARD: 成员数 (Integer).
    SCard { db: OpStr, table: OpStr, key: Vec<u8> },
/// SMEMBERS/SSCAN/代数类取成员: 返回全部成员 (Members).
    SMembers { db: OpStr, table: OpStr, key: Vec<u8> },
/// SPOP: 随机弹出一个成员 (Members 0/1 项).
    SPop { db: OpStr, table: OpStr, key: Vec<u8> },
/// SRANDMEMBER: 随机返回一个成员不删 (Members 0/1 项).
    SRandMember { db: OpStr, table: OpStr, key: Vec<u8> },
// ---- ⭐ Phase L: List (全部单 key 路由) ----
/// LPUSH(left=true)/RPUSH: 返回新长度 (Integer). val 带 tag.
    LPush { db: OpStr, table: OpStr, key: Vec<u8>, values: Vec<Vec<u8>>, left: bool },
/// LPOP(left=true)/RPOP: 弹出 count 个 (Members; count=1 时 worker 回单 bulk).
    LPop { db: OpStr, table: OpStr, key: Vec<u8>, left: bool, count: u32 },
/// LLEN: 长度 (Integer).
    LLen { db: OpStr, table: OpStr, key: Vec<u8> },
/// LRANGE start end: 区间元素 (Members).
    LRange { db: OpStr, table: OpStr, key: Vec<u8>, start: i64, end: i64 },
/// LINDEX: 单元素 (GetValue).
    LIndex { db: OpStr, table: OpStr, key: Vec<u8>, idx: i64 },
/// LSET idx val: 越界 → Error (Integer 1=ok; worker 回 +OK / 错误).
    LSet { db: OpStr, table: OpStr, key: Vec<u8>, idx: i64, val: Vec<u8> },
// ---- ⭐ Phase Z: ZSet (全部单 key 路由) ----
/// ZADD: 返回新增成员数 (Integer).
    ZAdd { db: OpStr, table: OpStr, key: Vec<u8>, pairs: Vec<(f64, Vec<u8>)> },
/// ZREM: 返回实删数 (Integer).
    ZRem { db: OpStr, table: OpStr, key: Vec<u8>, members: Vec<Vec<u8>> },
/// ZSCORE: bulk 渲染 score / nil (Members 0/1 项, 已渲染字符串).
    ZScore { db: OpStr, table: OpStr, key: Vec<u8>, member: Vec<u8> },
/// ZCARD: 成员数 (Integer).
    ZCard { db: OpStr, table: OpStr, key: Vec<u8> },
/// ZINCRBY: 新 score (Double).
    ZIncrBy { db: OpStr, table: OpStr, key: Vec<u8>, delta: f64, member: Vec<u8> },
/// ZRANGE/ZREVRANGE (按 rank). withscores 时 member/score 交替 (Members).
    ZRange { db: OpStr, table: OpStr, key: Vec<u8>, start: i64, end: i64, rev: bool, withscores: bool },
/// ZRANGEBYSCORE (含端). withscores 同上 (Members).
    ZRangeByScore { db: OpStr, table: OpStr, key: Vec<u8>, min: f64, max: f64, withscores: bool },
/// ZRANK/ZREVRANK: 排名 (Integer) / nil.
    ZRank { db: OpStr, table: OpStr, key: Vec<u8>, member: Vec<u8>, rev: bool },
// ---- ⭐ C1: ZSet/Set/Hash 命令空洞 ----
/// ZCOUNT key min max: 闭区间内成员数 (Integer).
    ZCount { db: OpStr, table: OpStr, key: Vec<u8>, min: f64, max: f64 },
/// ZMSCORE key m...: 逐 member score (Values, 已渲染字符串/nil).
    ZMScore { db: OpStr, table: OpStr, key: Vec<u8>, members: Vec<Vec<u8>> },
/// ZPOPMIN(rev=false)/ZPOPMAX(rev=true) key count: 弹出 (Members, member/score 交替).
    ZPop { db: OpStr, table: OpStr, key: Vec<u8>, rev: bool, count: u32 },
/// SMISMEMBER key m...: 逐 member 0/1 (IntList).
    SMisMember { db: OpStr, table: OpStr, key: Vec<u8>, members: Vec<Vec<u8>> },
/// SPOP key count: 弹出 N 成员 (Members).
    SPopN { db: OpStr, table: OpStr, key: Vec<u8>, count: u32 },
/// SRANDMEMBER key count: 取 N 成员不删 (Members).
    SRandCount { db: OpStr, table: OpStr, key: Vec<u8>, count: u32 },
/// HRANDFIELD key count [WITHVALUES]: 取 N field (Pairs; worker 按 withvalues 渲染).
    HRandField { db: OpStr, table: OpStr, key: Vec<u8>, count: u32, withvalues: bool },
// ---- ⭐ C2: List 中段操作 ----
/// LREM key count value: 删匹配行, 返回实删数 (Integer). val 带 tag.
    LRem { db: OpStr, table: OpStr, key: Vec<u8>, count: i64, val: Vec<u8> },
/// LTRIM key start stop: 保留区间 (Integer 1 → worker 回 +OK).
    LTrim { db: OpStr, table: OpStr, key: Vec<u8>, start: i64, stop: i64 },
/// LPOS key value [RANK r] [COUNT n]: count 缺省回首位 (Integer/nil), 否则 IntList.
    LPos { db: OpStr, table: OpStr, key: Vec<u8>, val: Vec<u8>, rank: i64, count: Option<u32> },
/// LINSERT key BEFORE|AFTER pivot value: 新长度 / -1 pivot 不存在 / 0 key 不存在.
    LInsert { db: OpStr, table: OpStr, key: Vec<u8>, before: bool, pivot: Vec<u8>, val: Vec<u8> },
// ---- ⭐ Phase B: Bitmap (String 字节 RMW) ----
/// SETBIT key offset 0|1: shard 端 RMW (零扩展), 返回旧 bit (Integer).
    SetBit { db: OpStr, table: OpStr, key: Vec<u8>, offset: u64, bit: bool },
// ---- ⭐ Q5: SQL row 表 (本地二级索引; 见 storage::sql_rows) ----
/// 插入/覆盖一行: 按 PK 路由, shard 端引擎内部维护索引行 (同 shard 原子).
    RowPut { db: OpStr, table: OpStr, pk: Vec<u8>, values: Vec<storage::row::ColValue> },
/// 仅当主键不存在时插入；检查与写入在 shard 内原子完成。
    RowInsert { db: OpStr, table: OpStr, pk: Vec<u8>, values: Vec<storage::row::ColValue> },
/// 主键点查: 回 GetValue (TAG_ROW 字节).
    RowGet { db: OpStr, table: OpStr, pk: Vec<u8> },
/// 删一行 (含全部索引行): 回 DeleteExisted.
    RowDelete { db: OpStr, table: OpStr, pk: Vec<u8> },
/// ⭐ S1: 部分列更新 — shard 端读-改-写 (单 shard 原子, UNIQUE/索引跟随).
/// sets = (列号, 值或表达式); 回 DeleteExisted (true = 行存在且已更新).
    RowUpdate { db: OpStr, table: OpStr, pk: Vec<u8>, sets: Vec<(u16, storage::row::SetVal)> },
/// RESP SQL adapter: 原子将可空字段设为 NULL，回 Integer (实际清空字段数).
    RowUnset { db: OpStr, table: OpStr, pk: Vec<u8>, cols: Vec<u16> },
/// RESP SQL adapter: 仅当列为 NULL 时写入，回 Integer (1=写入，0=已有字段).
    RowSetNx { db: OpStr, table: OpStr, pk: Vec<u8>, col: u16, val: storage::row::ColValue },
/// RESP SQL adapter: 原子 patch；缺行时以完整默认值行 UPSERT，回新增字段数.
    RowPatchUpsert { db: OpStr, table: OpStr, pk: Vec<u8>, sets: Vec<(u16, storage::row::SetVal)>, insert_values: Vec<storage::row::ColValue> },
/// SQL 行内原子数值更新，回 Integer/Double 新值。
    RowIncr { db: OpStr, table: OpStr, pk: Vec<u8>, col: u16, delta: storage::sql_rows::RowIncrDelta },
/// ⭐ S1: 广播 op — 数据面删表 (物理数据 + schema/bloom 派生状态). 回 PutOk.
    DropTableOp { db: OpStr, table: OpStr },
/// ⭐ S2: 广播 op — 全表扫 (`[S]` 前缀收 TAG_ROW 行, 跳过纯 KV 行).
/// 回 Rows ((空 val, pk, row)); limit 每 shard 本地生效 (0 = 不限).
    TableScan { db: OpStr, table: OpStr, limit: u32 },
/// ⭐ F67 (JOIN): 广播 op — 带谓词+投影下推的全表扫. shard 本地
/// decode 行 → preds AND 过滤 (NULL 恒 false) → 按 proj 取列 → 回 ProjRows.
/// 与 TableScan 同路广播; proj 空 = 不取列 (仅计数形态, 本版不用).
    ScanFiltered {
        db: OpStr,
        table: OpStr,
        preds: Vec<ScanPred>,
        proj: Vec<u16>,
/// ⭐ F68: 索引驱动提示 (Some 时先走索引范围扫缩候选).
        index_hint: Option<storage::sql_rows::IndexHint>,
/// ⭐ F70 (JOIN): 键集合点查提示 (Some 时只回 join 键 ∈ keys 的行; 优先于 index_hint).
        key_set_hint: Option<storage::sql_rows::KeySetHint>,
        limit: u32,
    },
/// ⭐ 修复 (2026-08): DML phase1 范围扫 — 与 ScanFiltered 同走索引/主键范围,
/// 但返回完整 `Rows` (索引原值, pk, row_bytes) 供 collect_dml_pks 提取 pk 执行 phase2.
    ScanFilteredRows { db: OpStr, table: OpStr, index_hint: Option<storage::sql_rows::IndexHint>, limit: u32 },
/// ⭐ 事务 v1 (F61): COMMIT 原子批 — worker 把 conn 层 write_set 按 shard
/// 分组后每 shard 一个; shard 单线程保证批内无并发穿插 (先验后写 +
/// wal_barrier 后回复). 组内 op 同 shard (worker 路由保证).
/// ⭐ v2 (F62): read_set = OCC backward validation 输入 (SERIALIZABLE 档
/// 事务内读过的行指纹, 预检阶段重读比对, 变了回 40001).
    TxnApply { ops: Vec<BatchOp>, read_set: Vec<ReadCheck> },
/// ⭐ F65: 全局 UNIQUE 占坑 — 路由键 = enc_val (落 email-shard).
/// 回 ReserveOk / ReserveConflict{state, holder_txn, holder_pk}.
    ReserveUnique { db: OpStr, table: OpStr, iid: u32, enc_val: Vec<u8>, pk: Vec<u8>, txn_id: u64 },
/// ⭐ F65: 强制抢占 (worker 回查确认 stale 后).
    StealUnique { db: OpStr, table: OpStr, iid: u32, enc_val: Vec<u8>, pk: Vec<u8>, txn_id: u64 },
/// ⭐ F65: PENDING→COMMITTED (写行成功后).
    ConfirmUnique { db: OpStr, table: OpStr, iid: u32, enc_val: Vec<u8>, pk: Vec<u8>, txn_id: u64 },
/// ⭐ F65: 删坑 (abort / DELETE 清坑; txn_id=0 无条件删).
    ReleaseUnique { db: OpStr, table: OpStr, iid: u32, enc_val: Vec<u8>, txn_id: u64 },
/// ⭐ F66: catalog 快照 — 列一个 db 的全部表名 + schema 字节 (任意单 shard,
/// schema 每 shard 全副本). 回 Catalog(Vec<(table, schema_bytes)>).
    CatalogDump { db: OpStr },
/// 广播 op: 读取本 shard 的 segment store 观测快照 (可选定 db).
    SegmentStats { db: Option<OpStr> },
/// ⭐ 广播 op: caller 对**每个 shard** 各发一份 (不走 hash 路由),
/// shard 内闭环 "本地索引扫 → 本地回表", 回 Rows; 界为闭区间,
/// limit 每 shard 本地生效 (0 = 不限), 聚合方归并后截断.
    IndexScan { db: OpStr, table: OpStr, iid: u32, lo: Option<storage::row::ColValue>, hi: Option<storage::row::ColValue>, limit: u32, with_rows: bool },
/// ⭐ X2 (SQL 落地): 数据面 schema 分发 — worker 逐 shard 广播
/// (shard 端 ensure_table + set_schema, 幂等; worker 不持控制面). 回 PutOk.
    SetSchemaOp {
        db: OpStr,
        table: OpStr,
        bytes: Vec<u8>,
/// CREATE TABLE 可显式指定页大小；None = 继承所属 DB 的页大小。
        page_size: Option<u16>,
    },
/// ⭐ X2: 读表 schema 字节 (worker 缓存 miss 时定向 shard 0). 回 GetValue.
    GetSchemaOp { db: OpStr, table: OpStr },
}
