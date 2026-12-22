// ConnState 方法子模块：session。
use super::super::*;

impl ConnState {
    /// ⭐ PG 兼容 (multi-statement): 顺序执行一条语句. 解析后 dispatch,
    /// 记录类型 (DDL/DML/同步) 供完成推进. 子 seq = base + dispatched.
    // Multi-statement execution forwards the same explicit SQL dispatch resources.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn dispatch_multi_one(
        &mut self,
        conn_id: u64,
        worker_id: u32,
        sub_seq: u64,
        text: &str,
        default_db: &std::sync::Arc<str>,
        db_view: &std::sync::Arc<shard_manager::DbDirView>,
        shard_inboxes: &[SharedTaskInbox],
        num_shards: usize,
    ) {
        let cur_db = self.current_db.clone();
        match sql::parse(text.as_bytes()) {
            Err(e) => {
                // 解析失败 → 整条多语句报错
                if let Some(orig) = self.multi_sub_seq.get(&sub_seq).cloned() {
                    self.multi_sub_seq.remove(&sub_seq);
                    if let Some(m) = self.multi_stmt.get_mut(&orig) {
                        m.error = Some(e);
                        m.stmts.clear();
                    }
                    self.multi_finish(orig);
                }
            }
            Ok(stmt) => {
                // 记录类型
                let kind = match &stmt {
                    SqlStmt::CreateTable { .. }
                    | SqlStmt::AlterTable { .. }
                    | SqlStmt::SetRespRowAdapter { .. } => 1u8, // DDL
                    SqlStmt::DropTable { .. } => 1u8, // DDL (DROP 走 dml_agg? 见下)
                    _ => 0u8,                         // 同步/其他 (SELECT/SET/USE 等同步回包)
                };
                if let Some(orig) = self.multi_sub_seq.get(&sub_seq).cloned()
                    && let Some(m) = self.multi_stmt.get_mut(&orig)
                {
                    m.cur_kind = kind;
                }
                sql_dispatch_stmt(
                    self,
                    conn_id,
                    sub_seq,
                    worker_id,
                    &cur_db,
                    default_db,
                    db_view,
                    shard_inboxes,
                    num_shards,
                    stmt,
                );
            }
        }
    }

    /// ⭐ PG 兼容 (multi-statement): 完成处理 — 推进下一条或全部完成回原 seq.
    // Advancing a multi-statement sequence needs the original routing context.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn multi_step(
        &mut self,
        sub_seq: u64,
        conn_id: u64,
        worker_id: u32,
        default_db: &std::sync::Arc<str>,
        db_view: &std::sync::Arc<shard_manager::DbDirView>,
        shard_inboxes: &[SharedTaskInbox],
        num_shards: usize,
    ) {
        let Some(orig) = self.multi_sub_seq.get(&sub_seq).cloned() else {
            return;
        };
        let mut done = false;
        let mut next: Option<String> = None;
        let mut error: Option<String> = None;
        {
            // ⭐ 防御: 同 sub_seq 可能被 DDL agg 完成 + resp_complete 守卫双触发,
            // multi 状态可能已移除 → 安全返回 (防 worker panic / 连接关闭)
            let Some(m) = self.multi_stmt.get_mut(&orig) else {
                return;
            };
            // ⭐ PG 兼容: 每条语句回一个 CommandComplete (multi-statement 需逐条
            // 响应, 否则 pgx 等不足 N 个 CommandComplete 而挂起)
            m.cmd_bytes
                .extend_from_slice(&crate::protocol::pg::build_command_complete("SELECT 1"));
            m.dispatched += 1;
            if m.error.is_some() {
                error = m.error.clone();
                m.stmts.clear();
            }
            if let Some(nxt) = m.stmts.pop_front() {
                next = Some(nxt);
            } else {
                done = true;
            }
        }
        if let Some(_e) = error {
            self.multi_sub_seq.remove(&sub_seq);
            self.multi_finish(orig);
            return;
        }
        if let Some(nxt) = next {
            // 续跑下一条: 新子 seq = orig? 不, 用 base + dispatched
            let m = self.multi_stmt.get_mut(&orig).unwrap();
            let next_sub_seq = m.base_sub_seq + m.dispatched as u64;
            self.multi_sub_seq.insert(next_sub_seq, orig);
            let text = nxt;
            self.dispatch_multi_one(
                conn_id,
                worker_id,
                next_sub_seq,
                &text,
                default_db,
                db_view,
                shard_inboxes,
                num_shards,
            );
        } else if done {
            self.multi_sub_seq.remove(&sub_seq);
            self.multi_finish(orig);
        }
    }

    /// ⭐ PG 兼容 (multi-statement): 全部完成 → 用原 seq 回逐条 CommandComplete
    /// + ReadyForQuery (PG 协议要求每条语句一个 CommandComplete).
    pub(crate) fn multi_finish(&mut self, orig: u64) {
        let Some(m) = self.multi_stmt.remove(&orig) else {
            return;
        };
        // ⭐ 修复 (2026-08): multi 子语句占用了客户端 seq 区间 [base, base+N),
        // 但回包只发 orig 一个 seq. resp_complete(orig) 后 next_to_send 停在
        // orig+1(=base), 而 base..base+N-1 的子 seq 无单独 pending 包 → 顺序
        // 推进的 resp_flush_ready 永久等空洞, 导致 multi 完成后同一连接的后续
        // 任何请求 (如 portal 迁移的 INSERT INTO schema_migrations) 全部挂起.
        // 解决: 完成后把 next_to_send / next_seq 直接推进到 span_end(=base+N),
        // 跳过空洞子 seq, 使后续请求恢复可派发.
        let span_end = m.base_sub_seq + m.dispatched as u64;
        if let Some(e) = m.error {
            self.resp_complete(orig, sql_err_bytes(ProtocolKind::Pg, &e));
            if self.next_to_send < span_end {
                self.next_to_send = span_end;
            }
            if self.next_seq < span_end {
                self.next_seq = span_end;
            }
            return;
        }
        let mut out = m.cmd_bytes;
        out.extend_from_slice(&crate::protocol::pg::build_ready());
        self.resp_complete(orig, out);
        if self.next_to_send < span_end {
            self.next_to_send = span_end;
        }
        if self.next_seq < span_end {
            self.next_seq = span_end;
        }
    }

    /// ⭐ P3 (portal): 清理挂起批次的残留状态 (清空 pg_batch, 复位等待标志).
    #[allow(dead_code)]
    pub(crate) fn clear_pg_waiting_schema(&mut self) {
        self.pg_waiting_schema = false;
        self.pg_waiting_schema_seq = 0;
        self.pg_pending_prepares.clear();
        std::mem::take(&mut self.pg_batch);
    }

    /// ⭐ P3 (portal): 续跑挂起的 PG Parse — GetSchemaOp 回包到达后, 用 schema
    /// 推断参数 OID, 插入 pg_stmts, 回 ParseComplete+ParameterDescription+NoData
    /// +ReadyForQuery (pgx 的 Prepare 是独立往返 Parse+Describe+Sync, 此时回包即可).
    pub(crate) fn resume_pg_pending_parse(
        &mut self,
        schema: std::sync::Arc<storage::schema::TableSchema>,
    ) {
        // 填入 worker schema 缓存 (供 infer_param_oids 重推)
        let prepares = std::mem::take(&mut self.pg_pending_prepares);
        for (name, p) in prepares {
            // 从 p.stmt 提取目标表名填 schema 缓存 (Insert/Select/SystemQuery/SelectJoin)
            let table = match &p.stmt {
                crate::protocol::sql::SqlStmt::Insert { table, .. }
                | crate::protocol::sql::SqlStmt::Select { table, .. }
                | crate::protocol::sql::SqlStmt::SystemQuery { table, .. } => Some(table.clone()),
                crate::protocol::sql::SqlStmt::SelectJoin { from, .. } => Some(from.table.clone()),
                _ => None,
            };
            if let Some(table) = table {
                let key = (self.current_db.as_ref().to_string(), table);
                self.sql_cache
                    .borrow_mut()
                    .schemas
                    .insert(key, schema.clone());
            }
            // 重推参数 OID (schema 已缓存)
            let (inferred, _) =
                crate::worker::protocol_io::infer_param_oids(self, &p.stmt, p.params);
            let mut oids = p.oids;
            for (i, o) in inferred.iter().enumerate() {
                if i < oids.len() && oids[i] == 0 {
                    oids[i] = *o;
                }
            }
            // 回 ParseComplete + ParameterDescription + NoData + ReadyForQuery
            // (先用 &oids 构造响应, 再 move 进 pg_stmts)
            // ⭐ seq 用 next_to_send: 挂起批次经 GetSchemaOp 续跑, 期间未产生普通
            // pending 包, next_to_send 停在挂起前; 用 next_seq 会无法 flush (等
            // next_to_send 追上来而卡死). 直接用 next_to_send 保证立即发出.
            let mut out = Vec::with_capacity(64);
            out.extend_from_slice(&crate::protocol::pg::build_parse_complete());
            out.extend_from_slice(&crate::protocol::pg::build_param_description(
                &oids, p.params,
            ));
            out.extend_from_slice(&crate::protocol::pg::build_no_data());
            out.extend_from_slice(&crate::protocol::pg::build_ready());
            // ⭐ 用 next_to_send 作为 seq: resp_complete 内部 resp_flush_ready 从
            // next_to_send 起 flush 挂起的包. 不能手动 +1 (会跳过导致不 flush).
            let seq = self.next_to_send;
            if self.next_seq <= seq {
                self.next_seq = seq + 1;
            }
            self.resp_complete(seq, out);
            self.pg_stmts.insert(
                name,
                PgPrepared {
                    stmt: p.stmt,
                    params: p.params,
                    oids,
                },
            );
        }
        // 复位等待标志并清空残留批次 (挂起时未 take 的 pg_batch)
        self.pg_waiting_schema = false;
        self.pg_waiting_schema_seq = 0;
        std::mem::take(&mut self.pg_batch);
    }
}
