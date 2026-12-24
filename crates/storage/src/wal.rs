//! ⭐ WAL (F60): per-shard 预写日志 — 填补周期刷盘 (256 写/10s) 的丢失窗口.
//!
//! ## 文件与生命周期
//! - 段文件: `{wal_dir}/shard_{shard_id}.wal.{seq:06}`，seq 单调递增.
//! - `cur`: 当前追加段；`rolled`: 仅因大小上限滚动的旧段 (仍需重放)；
//!   `sealed`: 刷盘快照边界前的段 (meta 持久化且无驻留页后可删).
//! - 新段统一使用 **v3 格式**: 32B 段头 (magic/version/shard_id/seq/CRC)，
//!   记录带单调 LSN，段关闭时写 32B 段尾 (记录数/max_lsn/txn 标记/CRC).
//!   旧 v2 段仍可只读重放并在成功后清理.
//! - 持久化水位文件 `shard_{id}.wal-manifest` 记录已 checkpoint 的 LSN；
//!   `drop_sealed` 先原子写水位再按前缀回收 max_lsn ≤ 水位的 sealed/rolled 段.
//! - 段号必须连续；段创建/删除后对目录 fsync；失败均返回错误并保留证据段.
//! - 写入按显式偏移 (seek + write)，部分写失败可从已提交偏移重试.
//!
//! ## 三档
//! - `Off`: 不建 WalWriter, 零开销
//! - `Periodic` (默认): append 进内存 buf 即返回, shard 主循环每 1s flush+fsync
//! - `Strict`: 回复客户端前 flush+fsync (批内组提交) — crash 零丢失
//!
//! ## 重放完整性
//! - `WalRecordStream` 区分 `CleanEof` / `Complete` / `TornTail` / `Corrupt`.
//! - 仅最后一段允许 `TornTail`；v3 非最后段必须带有效 footer；任意完整帧或
//!   footer 校验失败都是 `Corrupt`: 重放报错并保留全部段供重试.
//! - 事务记录仅应用存在 `TxnCommit` 的记录；v3 footer 的 txn 标记让无事务段
//!   跳过第一遍提交扫描 (单趟重放).

use std::path::Path;

mod format;
mod manifest;
mod record;
mod record_v3;
mod segment_fs;
mod segment_reader;
mod stream;
mod stream_types;
mod types;
mod writer;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_phase_a;
#[cfg(test)]
mod tests_phase_b;

pub(crate) use format::inspect_has_txn_records;
pub(crate) use manifest::persist as persist_checkpoint_lsn;

/// Load the durable per-shard checkpoint watermark (0 when no manifest exists).
pub(crate) fn load_checkpoint_lsn(dir: &Path, shard_id: u32) -> std::io::Result<u64> {
    manifest::load(dir, shard_id)
}
pub use record::{WalRecordIter, crc32, decode_records, decode_records_iter};
pub use stream::{
    WalFormat, WalReadOutcome, WalRecordStream, WalSegmentEnd, WalSegmentSummary, scan_txn_commits,
};
pub use types::{
    WAL_SEALED_RETAIN_CAP_BYTES, WAL_SEGMENT_MAX_BYTES, WalMode, WalRecord, WalRecordKind, WalStats,
};
pub use writer::WalWriter;
