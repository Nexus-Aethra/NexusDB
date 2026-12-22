use std::io;

use crate::registry::RegistryError;

use super::types::{PutPathTrace, StorageEngine, StorageError};

impl StorageEngine {
    pub fn take_last_put_trace(&mut self) -> Option<PutPathTrace> {
        self.last_put_trace.take()
    }

    /// ⭐ WAL (F60): 按段序逐条重放 (幂等: 结果态 put / delete).
    /// db/table 已不存在 (drop 后残留记录) → warn 跳过不 panic.
    pub(super) async fn replay_wal_segments(
        &mut self,
        segs: &[std::path::PathBuf],
    ) -> Result<(), StorageError> {
        let mut applied = 0u64;
        let mut skipped = 0u64;
        let mut errors = 0u64;
        let mut all: Vec<crate::wal::WalRecord> = Vec::new();
        for seg in segs {
            // ⭐ 2026-10-17 (审计新 P1-2): 段文件读失败必须显式记录.
            let data = match std::fs::read(seg) {
                Ok(d) => d,
                Err(e) => {
                    errors += 1;
                    eprintln!(
                        "[storage] WAL replay ERROR: segment {} unreadable: {e} (records lost)",
                        seg.display()
                    );
                    continue;
                }
            };
            all.extend(crate::wal::decode_records(&data));
        }
        // Phase 2: only transactions with a durable TxnCommit decision are
        // replayed; uncommitted tagged records are ignored.
        let committed: std::collections::HashSet<u64> = all
            .iter()
            .filter(|r| r.txn_commit)
            .map(|r| r.txn_id)
            .collect();
        for rec in all {
            if rec.txn_commit {
                applied += 1;
                continue;
            }
            if !crate::segment_txn::wal_record_committed(&rec, &committed) {
                skipped += 1;
                continue;
            }
            // 惰性建表窗口: 表未持久化时重建 (db 必须存在 —
            // create_db 路径已强制落盘; 不存在 = 已 drop, 跳过).
            // 向量记录由 replay_vector_wal_record 自行确保 vector table，
            // 不能先按普通 KV 建成 segment_v2。
            let is_vector = matches!(
                rec.kind,
                crate::wal::WalRecordKind::VectorPut | crate::wal::WalRecordKind::VectorDelete
            );
            if !is_vector && self.ensure_table(&rec.db, &rec.table).await.is_err() {
                skipped += 1;
                continue;
            }
            let r = match rec.kind {
                crate::wal::WalRecordKind::VectorPut | crate::wal::WalRecordKind::VectorDelete => {
                    self.replay_vector_wal_record(&rec).await.map(|_| ())
                }
                _ => self.replay_segment_wal_record(&rec).await.map(|_| ()),
            };
            match r {
                Ok(()) => applied += 1,
                // db/table 已删等陈旧记录 — 预期内, 计次不刷屏
                Err(e) if is_stale_replay_err(&e) => {
                    skipped += 1;
                }
                // ⭐ 2026-10-17 (审计新 P1-2): 其他错误 (IO/页损坏/解码失败)
                // 必须显式记录. 旧实现全部计入 skipped 并归因 "stale db/table",
                // 真实故障被静默吞掉 → 数据丢失且无日志无指标.
                Err(e) => {
                    errors += 1;
                    if errors <= 10 {
                        eprintln!(
                            "[storage] WAL replay ERROR: db={} table={} data_id={} txn_id={} seq={} pkey_len={} : {e}",
                            rec.db,
                            rec.table,
                            rec.data_id,
                            rec.txn_id,
                            rec.seq,
                            rec.pkey.len()
                        );
                    }
                    // Stop at the first failed record: later records must not
                    // advance vector wal_seq beyond a record that failed, or
                    // the retry would skip the failed record and purge the
                    // segment. Successful prefix state is flushed by open().
                    break;
                }
            }
        }
        if applied + skipped + errors > 0 {
            eprintln!(
                "[storage] WAL replay: {applied} applied, {skipped} skipped (stale/uncommitted), {errors} ERRORS"
            );
        }
        if errors == 0 {
            Ok(())
        } else {
            Err(StorageError::Io(io::Error::other(format!(
                "WAL replay failed with {errors} error(s); segments retained for retry"
            ))))
        }
    }
}

/// WAL replay 错误分类 (审计新 P1-2): db/table 已删的陈旧记录 → true
/// (预期内, 静默计次); 其他错误 (IO/页损坏/解码失败) → false (必须显式
/// 记录 — 旧实现把它们全部吞进 "stale" 计数, 数据丢失且无迹可查).
pub(super) fn is_stale_replay_err(e: &RegistryError) -> bool {
    matches!(
        e,
        RegistryError::DbNotFound(_) | RegistryError::TableNotFound(..)
    )
}
