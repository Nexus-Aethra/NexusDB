// SQL 语句 AST.
use super::expr::SelectItem;
use super::pred::{Cond, JoinClause, JoinCond, JoinItem, Pred, QualCol, TableRef};
use super::value::SqlValue;
use storage::schema::{Column, TableSchema};

/// 解析结果 AST.
#[derive(Debug, Clone, PartialEq)]
pub enum SqlStmt {
    /// CREATE TABLE: schema 已构建完成 (含 pk / 索引 iid 分配).
    /// `if_not_exists=true` → 表已存在时静默跳过 (不报错).
    CreateTable {
        table: String,
        schema: TableSchema,
        if_not_exists: bool,
        /// Optional explicit page size (`PAGE_SIZE=4096|8192|16384|32768`). `None` = inherit the DB page size.
        page_size: Option<u16>,
    },
    /// INSERT: cols 为空 = 全列序; ⭐ S1: rows 支持多行 VALUES.
    Insert {
        table: String,
        cols: Vec<String>,
        rows: Vec<Vec<SqlValue>>,
    },
    /// SELECT: items 空 = `*` 全列 (⭐ O1 投影; ⭐ G1/F63 列+聚合混合).
    /// group_by/having 见 G1; order = (列名或聚合 label, desc); offset 排序后截断.
    Select {
        table: String,
        items: Vec<SelectItem>,
        conds: Pred<Cond>,
        limit: Option<u32>,
        order: Vec<(String, bool)>,
        offset: Option<u32>,
        group_by: Vec<String>,
        having: Pred<Cond>,
        /// ⭐ PG 兼容: LIMIT $n / OFFSET $n 的参数索引 (bind_params 时填字面量).
        limit_param: Option<u16>,
        offset_param: Option<u16>,
    },
    /// ⭐ S1: DELETE FROM t WHERE ... (WHERE 必带 — 全删由全表扫路径支撑).
    Delete { table: String, conds: Pred<Cond> },
    /// ⭐ S1: UPDATE t SET c=v[, ...] WHERE ... (禁改 pk 列, 规划层拦).
    Update {
        table: String,
        sets: Vec<(String, SqlValue)>,
        conds: Pred<Cond>,
    },
    /// ⭐ S1: DROP TABLE t.
    DropTable { table: String },
    /// ⭐ compat: CREATE INDEX [IF NOT EXISTS] name ON t (col[, col]) [WHERE ...] — v1 吞/建索引.
    CreateIndex {
        table: String,
        cols: Vec<String>,
        if_not_exists: bool,
    },
    /// ⭐ compat: 纯 PG 专有 DDL 吞掉 (EXTENSION / FUNCTION / TRIGGER / SEQUENCE ...) — 无副作用.
    DdlStub,
    /// ⭐ F79: ALTER TABLE t ADD COLUMN c TYPE (v1 仅追加可空列);
    /// ⭐ compat: DROP COLUMN c (标记删除, 物理保留).
    AlterTable {
        table: String,
        add: Option<Column>,
        drop: Option<String>,
        if_not_exists: bool,
    },
    /// 显式打开/关闭 SQL 表的 RESP 行适配。
    /// 语法: `ALTER TABLE t SET RESP ADAPTER ON|OFF`.
    SetRespRowAdapter { table: String, enabled: bool },
    /// ⭐ S3: USE db — 连接级切库 (worker 校验存在).
    Use { db: String },
    /// ⭐ S3: DESCRIBE t / DESC t — schema 渲染 (worker 本地).
    Describe { table: String },
    /// ⭐ S3: psql/工具兼容 stub — `SET ...` 忽略回 OK.
    SetStub,
    /// ⭐ S3: `SELECT version()` — 单行版本串.
    VersionStub,
    /// ⭐ S5: `SELECT DATABASE()` — 单行当前库名 (mysql cli USE 后探测).
    DatabaseStub,
    /// ⭐ compat: 无 FROM 的标量函数投影 (`SELECT NOW()`) — worker 渲染常量单行.
    ScalarSelect { items: Vec<SelectItem> },
    /// ⭐ F66: 系统表查询 (information_schema.* / pg_catalog.*) — 虚拟表,
    /// worker 从活元数据合成结果集. cols 空 = `*`.
    SystemQuery {
        catalog: String,
        table: String,
        cols: Vec<String>,
        conds: Pred<Cond>,
        order: Vec<(String, bool)>,
        limit: Option<u32>,
        offset: Option<u32>,
        limit_param: Option<u16>,
        offset_param: Option<u16>,
    },
    /// ⭐ F66: `SELECT @@var [, @@var2]` 系统变量 (SQLAlchemy/驱动初始化探测).
    /// vars = 去 @@ 的变量名列表; worker 回合理值单行.
    SystemVarStub { vars: Vec<String> },
    /// ⭐ PG 兼容: `SELECT EXISTS (SELECT ...)` — 内层非空 → 单行布尔 t/f.
    /// v1: 内层仅支持 SystemQuery (pg_database / information_schema 探测).
    ExistsStub { inner: Box<SqlStmt> },
    /// ⭐ PG 兼容: `CREATE DATABASE name [PAGE_SIZE=n]` — worker 走 shard 2PC 建库.
    CreateDb {
        name: String,
        page_size: Option<u16>,
    },
    /// ⭐ F72 (子查询): FROM 派生表 `(SELECT ...) alias`. inner 先物化成
    /// 虚拟表 (worker 内存), 外层在其上过滤/投影/排序/截断.
    /// v1: 派生表为唯一数据源 (不参与 JOIN); 外层无 GROUP BY/HAVING/聚合
    /// 投影 (COUNT(*) worker 特判除外); 外层 WHERE 不含子查询.
    SelectDerived {
        inner: Box<SqlStmt>,
        alias: String,
        items: Vec<SelectItem>,
        conds: Pred<Cond>,
        order: Vec<(String, bool)>,
        limit: Option<u32>,
        offset: Option<u32>,
        limit_param: Option<u16>,
        offset_param: Option<u16>,
    },
    /// ⭐ F67/F68 (JOIN): N 表左深 hash join — worker 侧执行.
    /// 别名无时 = 表名; items 空 = `*` 展开各表全列; joins 为左深链.
    /// ⭐ F75: from_inner=Some 时 from 为派生表 (from.table=别名), 内层先物化预填 tables[0].
    SelectJoin {
        from: TableRef,
        from_inner: Option<Box<SqlStmt>>,
        joins: Vec<JoinClause>,
        items: Vec<JoinItem>,
        conds: Pred<JoinCond>,
        order: Vec<(QualCol, bool)>,
        limit: Option<u32>,
        offset: Option<u32>,
        limit_param: Option<u16>,
        offset_param: Option<u16>,
    },
    /// ⭐ 事务 v1 (F61): BEGIN / START TRANSACTION.
    /// ⭐ v2 (F62): 可选隔离级别与读写属性尾缀.
    Begin {
        iso: Option<TxnIso>,
        read_only: Option<bool>,
    },
    /// ⭐ 事务 v1 (F61): COMMIT.
    Commit,
    /// ⭐ 事务 v1 (F61): ROLLBACK.
    Rollback,
    /// ⭐ v2 (F62): SET [SESSION] TRANSACTION ... (session=连接默认 / 否则当前事务).
    SetTransaction {
        iso: Option<TxnIso>,
        read_only: Option<bool>,
        session: bool,
    },
    /// ⭐ v2 (F62): SAVEPOINT name.
    Savepoint { name: String },
    /// ⭐ v2 (F62): ROLLBACK TO [SAVEPOINT] name.
    RollbackTo { name: String },
    /// ⭐ v2 (F62): RELEASE [SAVEPOINT] name.
    Release { name: String },
}

/// ⭐ v2 (F62): 隔离级别 (四级归并两档: RU→RC, RR→Serializable —
/// 行级 OCC backward validation, 不防幻读, 文档化).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxnIso {
    #[default]
    ReadCommitted,
    Serializable,
}
