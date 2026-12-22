//! 系统表查询规格与通用列值/类型名辅助.

use super::super::*;

pub(crate) struct SysQuerySpec {
    pub(crate) catalog: String,
    pub(crate) table: String,
    pub(crate) cols: Vec<String>,
    pub(crate) conds: Pred<Cond>,
    pub(crate) order: Vec<(String, bool)>,
    pub(crate) limit: Option<u32>,
    pub(crate) offset: Option<u32>,
    pub(crate) exists: bool,
}

impl SysQuerySpec {
    /// 需要表/列元数据 (发 CatalogDump); 否则仅 db 列表.
    pub(crate) fn needs_catalog(&self) -> bool {
        !matches!(
            (self.catalog.as_str(), self.table.as_str()),
            ("information_schema", "schemata")
                | ("pg_catalog", "pg_namespace")
                | ("pg_catalog", "pg_database")
                | ("__show__", "databases")
                | ("__show__", "__empty__")
        )
    }
}

/// ⭐ F66: ColType → information_schema.columns 的 data_type 字符串.
pub(crate) fn coltype_sql_name(ty: ColType) -> &'static str {
    match ty {
        ColType::I64 => "bigint",
        ColType::F64 => "double",
        ColType::Str => "text",
        ColType::Bytes => "blob",
        ColType::Bool => "boolean",
        ColType::Date => "date",
        ColType::Time => "time",
        ColType::Timestamp => "timestamp",
        ColType::Json => "json",
        ColType::Uuid => "uuid",
        ColType::Decimal { .. } => "decimal",
    }
}

pub(crate) fn sbytes(s: &str) -> ColValue {
    ColValue::Bytes(s.as_bytes().to_vec())
}
