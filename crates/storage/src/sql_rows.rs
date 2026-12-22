//! ⭐ Q4 (SQL 索引基建): row 表操作 + 本地二级索引维护 / 扫描.
//!
//! ## 设计不变量
//! - **row 行复用 String 命名空间** `[S][klen][pk]` → `[TAG_ROW]...`
//!   (主键点查 = 既有 table_get 热路径; 溢出页/COW/GC 全部正交复用)
//! - **索引行与 row 同 shard** (本地二级索引): 本模块只在单 shard 引擎内
//!   维护 `[I][iid][保序值][PK]` → 空值; 路由由上层按 PK 决定, 索引行
//!   永不独立路由 — 写入原子性 = 单 shard 批内一致
//! - **NULL 列不入索引** (无索引行; IS NULL 查询走全表扫, 文档记录)
//! - crash 窗口 (row 已落、索引行未落) 与复合结构 meta count 同级 gap
//!
//! ## 与既有类型体系互斥
//! 有 schema 的表视为 row 表: 复合命令 (HSET...) 在 `ensure_kind` 处
//! 报 WRONGTYPE (见 collections.rs); row op 反向要求 schema 存在.

mod index_scan;
mod row_ops;
mod row_write;
mod scan;
mod schema;
mod types;
mod unique;

pub use types::{
    IndexEntry, IndexHint, KeySetHint, PredOp, RowIncrDelta, ScanPred, index_val_bytes,
    index_vals_bytes,
};
