//! ⭐ WAL (F60): per-shard 预写日志 — 填补周期刷盘 (256 写/10s) 的丢失窗口.
//!
//! ## 设计
//! - **插入点**: `put_physical` / `put_physical_many` / `delete_physical`
//!   成功路径 append — 全部写路径 (String KV / SQL row / Redis 复合) 的唯一
//!   收敛点; 非幂等 RMW (INCR/APPEND/..) 在 shard 层已算成结果态才落 KV,
//!   故记录 (db, table, pkey, value/del) 按序重放天然幂等 (last-writer-wins).
//! - **段文件**: `{block_root}/shard_{N}.wal.{seq:06}` — cur 段 append,
//!   刷盘快照触发时 seal (cur 进 sealed 列表, 开新段), meta flush 完成后删
//!   sealed 段 (其覆盖的记录已由 chunk+meta 持久化). crash 时现存全部段重放.
//! - **三档**:
//!   - `Off`: 不建 WalWriter, 零开销
//!   - `Periodic` (默认): append 进内存 buf 即返回, shard 主循环每 1s
//!     flush+fsync (丢失窗口 10s → ~1s)
//!   - `Strict`: 回复客户端前 flush+fsync (组提交: 一轮 drain 的多个写共享
//!     一次 fsync) — reply 到达 ⇒ 已持久化, crash 零丢失
//! - **torn write**: 记录带 len + crc32, 尾部损坏记录即截断点, 静默丢弃其后
//!   (periodic 档丢尾属于窗口语义; strict 档回复前已 fsync, 已回复记录必完整)

mod record;
mod types;
mod writer;

#[cfg(test)]
mod tests;

pub use record::{crc32, decode_records};
pub use types::{WAL_SEALED_RETAIN_CAP_BYTES, WalMode, WalRecord, WalRecordKind};
pub use writer::WalWriter;
