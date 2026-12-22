/// row 值 tag (0x01-0x06 已被 shard_manager::value_num 占用/预留).
pub const TAG_ROW: u8 = 0x07;

/// 单列值.
#[derive(Debug, Clone, PartialEq)]
pub enum ColValue {
    Null,
    I64(i64),
    F64(f64),
    /// Str 与 Bytes 共用字节载体 (类型由 schema 决定).
    Bytes(Vec<u8>),
    /// ⭐ F81: 定点小数 (i128 定标整数 + scale). 变长区 16B i128 LE 承载;
    /// scale 随值携带 (读取时由 schema 列 scale 恢复) → 渲染/比较自描述.
    Decimal(i128, u8),
}

/// ⭐ PG 兼容 (FMT_VER 6): ColDefault::Lit 需要 Eq (schema 比较/测试).
/// f64 语义上 NaN 破坏 Eq 定律, 但仅作 trait bound 满足 (无 HashMap key 用途).
impl Eq for ColValue {}

/// ⭐ PG 兼容 (UPDATE SET 表达式): 更新集 — 值 或 表达式 (对旧行求值).
/// 由 worker 把 SQL 表达式翻译成此结构; `row_update` 读旧行后对旧行值求值
/// (引擎单线程天然原子 = CAS 读改写语义).
#[derive(Debug, Clone, PartialEq)]
pub enum SetVal {
    /// 直接赋值.
    Val(ColValue),
    /// 表达式 (旧行上下文求值).
    Expr(RowExpr),
}

/// ⭐ PG 兼容 (UPDATE SET): 行更新表达式树 (v1: 数值算术 + 一元 NOT + 列引用 + 字面量).
#[derive(Debug, Clone, PartialEq)]
pub enum RowExpr {
    /// 字面量.
    Lit(ColValue),
    /// 列引用 (同表当前旧行, 按列号).
    Col(u16),
    /// 一元 NOT (布尔取反: 0→1, 非0→0, NULL→NULL).
    Not(Box<RowExpr>),
    /// 二元算术 (+ - * / %; 数值). Div 除零 → Null; 全整且非 Div → I64, 否则 F64.
    Bin {
        op: RowArith,
        l: Box<RowExpr>,
        r: Box<RowExpr>,
    },
}

/// 二元算术操作符.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowArith {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

/// row 编解码错误.
#[derive(Debug, PartialEq)]
pub enum RowError {
    /// 值个数与列数不符.
    ArityMismatch,
    /// 值类型与列类型不符.
    TypeMismatch(u16),
    /// NOT NULL 列传了 Null.
    NullViolation(u16),
    /// 字节流截断 / tag 或版本不符.
    Corrupt,
    /// 变长列总长超 u16 偏移表示范围.
    TooLarge,
}

impl std::fmt::Display for RowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RowError::ArityMismatch => write!(f, "row arity mismatch"),
            RowError::TypeMismatch(c) => write!(f, "row col {c} type mismatch"),
            RowError::NullViolation(c) => write!(f, "row col {c} is NOT NULL"),
            RowError::Corrupt => write!(f, "row bytes corrupt"),
            RowError::TooLarge => write!(f, "row varlen data too large"),
        }
    }
}

impl std::error::Error for RowError {}
