//! ⭐ Q1 (SQL 索引基建): table schema 定义 + 二进制序列化.
//!
//! schema 是 SQL 表的元数据: 列定义 (类型/可空) + 主键列 + 二级索引定义.
//! 持久化为表内保留物理行 `[$]` (见 `keyspace::encode_schema_row`),
//! 并在 `StorageEngine` 常驻内存镜像 (write-through, lazy load).
//! 无 schema 行的表 = 纯 KV 表, 走原路径零回归.

mod decode;
mod encode;
mod methods;
mod types;

#[cfg(test)]
mod tests;

pub use types::{
    ColDefault, ColType, Column, FkAction, FkDef, IndexDef, RespRowAdapter, SchemaError,
    TableSchema,
};
