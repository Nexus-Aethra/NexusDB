//! ⭐ Q2 (SQL 索引基建): row 值编码 — 纯函数.
//!
//! value 格式 (定长列不记偏移, 变长列偏移表定位, NULL 不占数据区):
//! ```text
//! [TAG_ROW][schema_ver u8][null bitmap ⌈n/8⌉B]
//! [定长列区: 非 NULL 的 I64/F64 各 8B LE, 按列序]
//! [变长偏移表: u16 LE × m (m = 变长列数, 相对变长数据区起点的起始偏移)]
//! [变长数据区]
//! ```
//! - 定长列偏移 = 8 × (它之前非 NULL 定长列数), 由 bitmap 推导
//! - 变长列长度 = 下一条目起点 (或区末) − 本条目起点; NULL 变长列
//!   起点与下一条相同 (零长), 与空串靠 bitmap 区分
//! - `schema_ver` 为 ALTER TABLE 预留 (本轮读写校验一致即可)

mod codec;
mod expr;
mod types;

#[cfg(test)]
mod tests;

pub use codec::*;
pub use expr::*;
pub use types::*;
