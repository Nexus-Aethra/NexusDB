use crate::row::ColValue;

/// 列数据类型.
///
/// I64/F64 为定长 8B (row 编码不记偏移, 索引值编码复用保序数值编码);
/// Str/Bytes 为变长 (row 记偏移, 索引值用转义终结符编码).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColType {
    I64,
    F64,
    Str,
    Bytes,
    Bool,
    Date,
    Time,
    Timestamp,
    Json,
    Uuid,
    /// ⭐ F81: 定点小数. precision=总位数(仅回显), scale=小数位.
    /// 值以 i128 承载 (变长区 16B LE); scale 随类型 → 转换/渲染/比较全程可得.
    Decimal {
        precision: u8,
        scale: u8,
    },
}

impl ColType {
    pub(super) fn to_byte(self) -> u8 {
        match self {
            ColType::I64 => 1,
            ColType::F64 => 2,
            ColType::Str => 3,
            ColType::Bytes => 4,
            ColType::Bool => 5,
            ColType::Date => 6,
            ColType::Time => 7,
            ColType::Timestamp => 8,
            ColType::Json => 9,
            ColType::Uuid => 10,
            ColType::Decimal { .. } => 11,
        }
    }

    pub(super) fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(ColType::I64),
            2 => Some(ColType::F64),
            3 => Some(ColType::Str),
            4 => Some(ColType::Bytes),
            5 => Some(ColType::Bool),
            6 => Some(ColType::Date),
            7 => Some(ColType::Time),
            8 => Some(ColType::Timestamp),
            9 => Some(ColType::Json),
            10 => Some(ColType::Uuid),
            // 11 (Decimal) 需读取额外 precision/scale 字节, 由 decode 特判处理.
            _ => None,
        }
    }

    /// 定长列 (row 编码不记偏移, 8B 槽). ⭐ F80: Bool/Date/Time/Timestamp 以 i64 承载也定长.
    /// ⭐ F81: Decimal 走变长区 (16B i128), 非定长.
    pub fn is_fixed(self) -> bool {
        matches!(
            self,
            ColType::I64
                | ColType::F64
                | ColType::Bool
                | ColType::Date
                | ColType::Time
                | ColType::Timestamp
        )
    }
}

/// 列定义.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub ty: ColType,
    pub nullable: bool,
    /// ⭐ PG 兼容: 列默认值 (DEFAULT 表达式; v1: 字面量 / NOW / uuid_generate_v4).
    pub default: Option<ColDefault>,
}

/// ⭐ PG 兼容 (FMT_VER 6): 列 DEFAULT 表达式.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColDefault {
    /// 字面量 — 已按列类型编码 (parser 构造时用列类型转换).
    Lit(ColValue),
    /// NOW() / CURRENT_TIMESTAMP — 当前时间戳 (i64 微秒).
    Now,
    /// uuid_generate_v4() — 随机 UUID (16B).
    UuidGenV4,
    /// ⭐ PG 兼容 (portal): SERIAL/BIGSERIAL — 进程级单调递增 I64.
    Serial,
}

/// ⭐ PG 兼容 (FMT_VER 8): 外键 ON DELETE 动作.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FkAction {
    /// 无动作 (默认; 仅语法兼容, v1 不做 RESTRICT 检查).
    NoAction,
    /// ON DELETE CASCADE — 删除父行时级联删引用行.
    Cascade,
    /// ON DELETE SET NULL — 删除父行时引用列置 NULL (要求列可空).
    SetNull,
}

/// SQL 表是否将 RESP Hash 命令适配为行操作。
///
/// 没有 schema 的表始终是原生 KV 表；有 schema 的表始终是 SQL 表。
/// 此标志只决定 SQL 表是否显式开放 RESP 行适配，默认关闭以避免 `HSET`
/// 意外绕过原有的 WRONGTYPE 隔离。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum RespRowAdapter {
    #[default]
    Disabled = 0,
    Enabled = 1,
}

impl RespRowAdapter {
    pub(super) fn from_byte(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Disabled),
            1 => Some(Self::Enabled),
            _ => None,
        }
    }
}

/// ⭐ PG 兼容 (FMT_VER 8): 外键定义 — 本表 `col` 引用 `ref_table(ref_col)`.
/// v1: 单列外键; ref_table/ref_col 按名存储 (跨表引用, 位置在引用表 schema).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FkDef {
    pub col: u16,
    pub ref_table: String,
    pub ref_col: String,
    pub on_delete: FkAction,
}

/// 二级索引定义 (iid 表内唯一, 由 schema 内 next_iid 单调分配).
/// ⭐ O3: `unique` = 唯一索引 (写入强制唯一 + 等值查询可早停).
/// ⭐ F65: `global` = 跨 shard 全局唯一 (email-shard 占坑; 仅 unique 时有意义).
/// ⭐ PG 兼容 (FMT_VER 7): `cols` = 复合索引列集 (单列 = [col]).
/// `col` 保留 = cols[0] (兼容既有单列引用/诊断).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDef {
    pub iid: u32,
    pub col: u16,
    /// ⭐ PG 兼容: 索引列集 (复合唯一索引 >1 列; 单列 = vec![col]).
    pub cols: Vec<u16>,
    pub unique: bool,
    pub global: bool,
}

/// 表 schema.
///
/// `version` 是 schema 演进版本 (row 编码首部携带, 为将来 ALTER TABLE 预留);
/// `pk_col` 指向主键列 (PK 即存储 key, 唯一性由用户层保证).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    pub version: u8,
    pub columns: Vec<Column>,
    pub pk_col: u16,
    pub indexes: Vec<IndexDef>,
    /// 下一个可分配的 iid (只增; 删索引不回收 iid, 防旧索引行误匹配).
    pub next_iid: u32,
    /// ⭐ F79 (ALTER): 各版本的列数 (index=version-1 → 该版本写入时的列数).
    /// ADD COLUMN 只追加列 → 旧行 (版本较小) 按其版本列数解码, 超出列补 NULL.
    pub version_ncols: Vec<u16>,
    /// ⭐ compat (DROP COLUMN): 已删除列的列号集合 (被删列仍占 columns 位置,
    /// 行布局/版本机制不变 → 存量行零重写; 新行该列写 NULL). 索引 on 该列一并移除.
    pub dropped: Vec<u16>,
    /// ⭐ PG 兼容 (FMT_VER 8): 外键列表 (本表引用其他表; 反向查询在 worker 聚合).
    pub fks: Vec<FkDef>,
    /// ⭐ RESP-SQL adapter (FMT_VER 9): 显式开放 `HGET/HSET` 到 SQL 行的适配.
    pub resp_row_adapter: RespRowAdapter,
}

/// 序列化格式版本 (与 schema.version 无关, 是编码布局版本).
/// ⭐ F65: 1→2 索引项加 1B global 标志; decode 兼容 v1 (global=false).
/// ⭐ F79: 2→3 尾部加 version_ncols; decode 兼容 v1/v2 (version_ncols=[当前列数]).
/// ⭐ F81: 3→4 Decimal 列在类型字节后追加 precision+scale; decode 兼容 v1-3 (无 Decimal 列).
/// ⭐ compat: 4→5 尾部加 dropped 列号列表; decode 兼容 v1-4 (dropped=[]).
/// ⭐ PG 兼容: 5→6 每列追加 default 段; decode 兼容 v1-5 (default=None).
/// ⭐ PG 兼容: 6→7 索引项追加 cols 列集; decode 兼容 v1-6 (cols=[col]).
/// ⭐ PG 兼容: 7→8 表尾追加 fks 外键列表; decode 兼容 v1-7 (fks=[]).
/// ⭐ RESP-SQL adapter: 8→9 表尾追加 RESP 行适配开关; v1-8 默认关闭.
pub(super) const FMT_VER: u8 = 9;

/// schema 反序列化错误.
#[derive(Debug, PartialEq, Eq)]
pub enum SchemaError {
    /// 字节流截断或字段越界.
    Truncated,
    /// 未知的编码格式版本 / 列类型字节.
    BadFormat,
    /// 列/索引引用越界 (pk_col / IndexDef.col 超出列数).
    BadRef,
}

impl std::fmt::Display for SchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchemaError::Truncated => write!(f, "schema bytes truncated"),
            SchemaError::BadFormat => write!(f, "schema bad format"),
            SchemaError::BadRef => write!(f, "schema column ref out of range"),
        }
    }
}

impl std::error::Error for SchemaError {}
