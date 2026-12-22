// ConnState 方法子模块：resp。
use super::super::*;
use super::RESP_PENDING_MAX;

impl ConnState {
    /// 暂存 RESP 单 key 任务，直到本次输入解析结束再按 shard 批量投递。
    ///
    /// 同一 shard 的 Vec 保持 parser 输入顺序；跨 shard 仍沿用既有并行语义。
    pub(crate) fn defer_resp_task(&mut self, shard_id: usize, task: ShardTask, shard_count: usize) {
        if self.resp_task_batches.len() != shard_count {
            debug_assert!(self.resp_task_batches.is_empty());
            self.resp_task_batches.resize_with(shard_count, Vec::new);
        }
        self.resp_task_batches[shard_id].push(task);
    }

    /// 将暂存的 RESP 单任务批量交给各 shard。
    ///
    /// 聚合命令会在直接投递自己的 group task 前调用此函数，作为严格的 shard
    /// 顺序屏障；因此 deferred task 不会越过 MGET/MSET 等多任务命令。
    pub(crate) fn flush_resp_tasks(&mut self, shard_inboxes: &[SharedTaskInbox]) {
        debug_assert!(
            self.resp_task_batches.is_empty()
                || self.resp_task_batches.len() == shard_inboxes.len()
        );
        for (inbox, tasks) in shard_inboxes.iter().zip(&mut self.resp_task_batches) {
            inbox.push_batch_spin(std::mem::take(tasks));
        }
    }

    /// RESP: 回复字节进重排缓冲, 然后把从 next_to_send 起的连续段发出.
    pub(crate) fn resp_complete(&mut self, seq: u64, bytes: Vec<u8>) {
        // ⭐ PG 兼容 (FMT_VER 8): 级联伪 seq 的回包不发给客户端 (完成/推进
        // 由 DmlAgg/Fire 拦截点经 cascade_job_done 处理; 此处兜底防泄漏).
        if is_cascade_seq(seq) {
            return;
        }
        // ⭐ PG 兼容 (multi-statement): 多语句子 seq 的回包由 multi_step 推进,
        // 不直接发给客户端 (兜底防泄漏). 同步语句 (DdlStub 等) 直接 resp_complete
        // 到这里 → 此处推进下一条.
        if self.multi_sub_seq.contains_key(&seq) {
            let orig = self.multi_sub_seq.get(&seq).cloned().unwrap_or(seq);
            let conn_id = self.multi_stmt.get(&orig).map(|m| m.conn_id).unwrap_or(0);
            let worker_id = self.reply_worker_id;
            let num_shards = self.reply_num_shards;
            let default_db = self.reply_default_db.clone();
            let db_view = self.reply_db_view.clone();
            let shard_inboxes = self.reply_shard_inboxes.clone();
            self.multi_step(
                seq,
                conn_id,
                worker_id,
                &default_db,
                &db_view,
                &shard_inboxes,
                num_shards,
            );
            return;
        }
        // ⭐ P3: PG 扩展查询批次 — 响应前拼 [ParseComplete][BindComplete]... 前缀
        // (单点侵入; 非 Pg conn 恒空查零开销)
        let mut bytes = match self.pg_ext.remove(&seq) {
            Some(mut prefix) => {
                prefix.extend_from_slice(&bytes);
                prefix
            }
            None => bytes,
        };
        // ⭐ 事务 v1 (F61): 协议级事务状态单点注入 (免渲染函数签名扩散)
        match self.proto {
            ProtocolKind::Pg => {
                // 事务内遇 ErrorResponse → 置 failed (后续语句 25P02 拦截)
                if self.txn.is_some() && !self.txn_failed && pg_frames_contain_error(&bytes) {
                    self.txn_failed = true;
                }
                // 尾部 ReadyForQuery 状态字节: I idle / T in-txn / E failed
                let n = bytes.len();
                if n >= 6 && bytes[n - 6] == b'Z' && bytes[n - 5..n - 1] == [0, 0, 0, 5] {
                    bytes[n - 1] = if self.txn_failed {
                        b'E'
                    } else if self.txn.is_some() {
                        b'T'
                    } else {
                        b'I'
                    };
                }
            }
            ProtocolKind::Sql if self.txn.is_some() => {
                // 纯 OK 包 (单包且 payload 首字节 0x00) → status |= IN_TRANS
                let n = bytes.len();
                if n >= 11
                    && bytes[4] == 0x00
                    && u32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]) as usize + 4 == n
                {
                    bytes[n - 4] |= 0x01; // SERVER_STATUS_IN_TRANS
                }
            }
            _ => {}
        }
        self.pending.insert(seq, bytes);
        // ⭐ 审计 P3-8 (2026-10-17): 重排缓冲护栏 — 某个 seq 的分片回复永不到达
        // 时, 后续回复会一直卡在 pending 里 (连接事实上已永久停摆), 旧实现无
        // 上限无淘汰 → 内存随请求数无限增长. 超限即断连 (唯一合理恢复:
        // 该连接的 in-flight 请求已不可能完成).
        if self.pending.len() > RESP_PENDING_MAX {
            crate::metrics::RESP_REORDER_OVERFLOW
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            nlog::warn!(
                "worker",
                "conn {} reorder buffer overflow ({} > {RESP_PENDING_MAX}), closing",
                self.fd,
                self.pending.len()
            );
            self.close_after_flush = true;
        }
        self.resp_flush_ready();
    }

    pub(crate) fn resp_flush_ready(&mut self) {
        let mut out: Vec<u8> = Vec::new();
        while let Some(bytes) = self.pending.remove(&self.next_to_send) {
            out.extend_from_slice(&bytes);
            self.next_to_send += 1;
        }
        if !out.is_empty() {
            self.send_bytes(&out);
        }
    }

    /// RESP: 是否可以关闭 (QUIT/协议错误 且回复已全部发出).
    pub(crate) fn resp_should_close(&self) -> bool {
        self.close_after_flush
            && self.pending.is_empty()
            && self.next_seq == self.next_to_send
            && !self.has_pending_output()
    }

    /// ⭐ 巨型 INSERT 防死锁 (2026-08): 批量 push 超过 inbox/reply_bus 容量时,
    /// 在 push 循环内 drain reply_bus 并处理回包, 释放 reply_bus 空间让 shard
    /// 继续消费 inbox — 打破 worker(等 inbox)↔shard(等 reply_bus) 循环等待.
    pub(crate) fn drain_replies(&mut self, conn_id: u64) {
        // 只取本连接回包；其他连接的由 TaskReplyBus 暂存保留，下一轮
        // 正常 drain 继续交付，避免在死锁打破路径上丢弃其他连接的回包。
        let results = self.reply_bus.drain_for_conn(conn_id);
        if results.is_empty() {
            return;
        }
        for r in results {
            let worker_id = self.reply_worker_id;
            let num_shards = self.reply_num_shards;
            let default_db = self.reply_default_db.clone();
            let db_view = self.reply_db_view.clone();
            let shard_inboxes = self.reply_shard_inboxes.clone();
            handle_resp_shard_result(
                self,
                r.conn_id,
                r.req_id,
                r.group,
                &r.result,
                worker_id,
                &default_db,
                &db_view,
                &shard_inboxes,
                num_shards,
            );
        }
    }
}
