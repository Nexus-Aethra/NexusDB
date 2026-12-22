// ConnState 方法子模块：io。
use super::super::*;
use super::MAX_OUTPUT_BUFFER;
use std::os::fd::AsRawFd;

impl ConnState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        fd: RawFd,
        proto: ProtocolKind,
        auth_required: bool,
        default_db: std::sync::Arc<str>,
        default_table: std::sync::Arc<str>,
        sql_cache: SharedSqlCache,
        sql_shared: std::sync::Arc<SqlSharedRoutes>,
        reply_bus: SharedTaskReplyBus,
        db_view: std::sync::Arc<shard_manager::DbDirView>,
        worker_id: u32,
        num_shards: usize,
        shard_inboxes: Vec<SharedTaskInbox>,
        limits: crate::protocol::KvLimits,
        auth_password: Option<String>,
        tls_config: Option<std::sync::Arc<rustls::ServerConfig>>,
    ) -> Self {
        let stream = unsafe { TcpStream::from_raw_fd(fd) };
        stream.set_nonblocking(true).ok();
        // ⭐ 关闭 Nagle: 小回复立即发送, 避免与 delayed-ACK 交互导致 40ms 延迟
        stream.set_nodelay(true).ok();
        Self {
            fd,
            stream,
            last_activity: std::time::Instant::now(),
            tls: None,
            default_table,
            limits,
            auth_password,
            tls_config,
            read_buf: Vec::with_capacity(4096),
            write_buf: Vec::new(),
            write_pos: 0,
            epoll_write_buffering: false,
            epoll_write_armed: false,
            output_overflowed: false,
            proto,
            authenticated: !auth_required,
            auth_failures: 0,
            next_seq: 0,
            next_to_send: 0,
            pending: BTreeMap::new(),
            resp_task_batches: Vec::new(),
            del_agg: HashMap::new(),
            mget_agg: HashMap::new(),
            mset_agg: HashMap::new(),
            exists_agg: HashMap::new(),
            get_kind: HashMap::new(),
            getrange_ctx: HashMap::new(),
            msetnx_agg: HashMap::new(),
            pairs_kind: HashMap::new(),
            hmset_ok: std::collections::HashSet::new(),
            members_kind: HashMap::new(),
            setalg_agg: HashMap::new(),
            values_raw: std::collections::HashSet::new(),
            store_agg: HashMap::new(),
            zstore_agg: HashMap::new(),
            geo_ctx: HashMap::new(),
            bit_ctx: HashMap::new(),
            current_db: default_db.clone(),
            table_cache: HashMap::new(),
            sql_cache,
            sql_shared,
            sql_ddl_agg: HashMap::new(),
            sql_dml_agg: HashMap::new(),
            cascade_pending: HashMap::new(),
            cascade_jobs: HashMap::new(),
            cascade_roots: HashMap::new(),
            cascade_seq_ctr: 0,
            sql_fk_ins: HashMap::new(),
            fk_restr: HashMap::new(),
            fk_catalog_done: std::collections::HashSet::new(),
            multi_stmt: HashMap::new(),
            multi_sub_seq: HashMap::new(),
            reply_bus,
            reply_db_view: db_view,
            reply_worker_id: worker_id,
            reply_num_shards: num_shards,
            reply_default_db: default_db,
            reply_shard_inboxes: shard_inboxes,
            txn: None,
            txn_failed: false,
            sql_txn_agg: HashMap::new(),
            sql_unique_ins: HashMap::new(),
            sql_sysq: HashMap::new(),
            sql_seg_stats: HashMap::new(),
            sql_join: HashMap::new(),
            sql_subq: HashMap::new(),
            sql_derived: HashMap::new(),
            default_iso: sql::TxnIso::default(),
            default_ro: false,
            sql_select_agg: HashMap::new(),
            sql_row_ctx: HashMap::new(),
            sql_pending: HashMap::new(),
            resp_sql_pending_hget: HashMap::new(),
            resp_sql_pending_hset: HashMap::new(),
            resp_sql_pending_hdel: HashMap::new(),
            resp_sql_pending_hsetnx: HashMap::new(),
            resp_sql_pending_delete: HashMap::new(),
            resp_sql_pending_incr: HashMap::new(),
            resp_sql_hget: HashMap::new(),
            resp_sql_hset: HashMap::new(),
            resp_hquery: HashMap::new(),
            mysql: None,
            pg_phase: 0,
            pg_scram: None,
            http_ctx: HashMap::new(),
            mysql_stmts: HashMap::new(),
            next_stmt_id: 1,
            mysql_binary: std::collections::HashSet::new(),
            pg_stmts: HashMap::new(),
            pg_pending_prepares: HashMap::new(),
            pg_waiting_schema: false,
            pg_waiting_schema_seq: 0,
            pg_batch: PgBatch::default(),
            pg_ext: HashMap::new(),
            close_after_flush: false,
            coro_worker: false,
        }
    }

    /// epoll worker 启用 EPOLLOUT 驱动的输出缓冲；协程 worker 不调用此方法。
    pub(crate) fn enable_epoll_write_buffering(&mut self) {
        self.epoll_write_buffering = true;
    }

    pub(crate) fn has_pending_output(&self) -> bool {
        self.write_pos < self.write_buf.len()
    }

    /// EPOLLOUT 到达 (epoll) 或协程可写等待唤醒 (coro) 时续写缓存。
    /// 返回 false 表示连接已不可用。
    pub(crate) fn flush_pending_output(&mut self) -> bool {
        if self.tls.is_some() || (!self.epoll_write_buffering && !self.coro_worker) {
            return true;
        }
        while self.write_pos < self.write_buf.len() {
            match self.stream.write(&self.write_buf[self.write_pos..]) {
                Ok(0) => return false,
                Ok(n) => self.write_pos += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => return true,
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        self.write_buf.clear();
        self.write_pos = 0;
        true
    }

    pub(super) fn queue_output(&mut self, bytes: &[u8]) {
        // 过大的慢客户端积压不再无限吃掉 worker 内存。关闭该连接是比丢弃
        // 任意中间回复更可预测的背压策略；worker 发现标志后立即回收连接。
        let pending = self.write_buf.len().saturating_sub(self.write_pos);
        if pending.saturating_add(bytes.len()) > MAX_OUTPUT_BUFFER {
            self.output_overflowed = true;
            return;
        }
        if self.write_pos == self.write_buf.len() {
            self.write_buf.clear();
            self.write_pos = 0;
        } else if self.write_pos > 0
            && (self.write_pos >= 64 * 1024
                || self.write_buf.len().saturating_add(bytes.len()) > MAX_OUTPUT_BUFFER)
        {
            // 回收已写前缀, 否则 write_buf.len() 会随 write_pos 一起单调增长
            // (只按未发送字节数判断上限会漏掉已写前缀, 导致内存不受 4MiB 约束).
            let pending = self.write_buf.len() - self.write_pos;
            self.write_buf.copy_within(self.write_pos.., 0);
            self.write_buf.truncate(pending);
            self.write_pos = 0;
        }
        self.write_buf.extend_from_slice(bytes);
    }

    /// 从连接 recv 数据, 追加到 read_buf. (epoll worker 用, 同步)
    /// 返回 Ok(true) = 有数据, Ok(false) = 连接关闭, Err = 错误.
    /// TLS 路径读密文喂 rustls → 冲刷握手 → 读明文入 read_buf; 明文路径直接读.
    pub(crate) fn recv(&mut self) -> std::io::Result<bool> {
        // ⭐ F83: TLS 路径
        if let Some(tls) = self.tls.as_mut() {
            let mut eof = false;
            loop {
                match tls.read_tls(&mut self.stream) {
                    Ok(0) => {
                        eof = true;
                        break;
                    }
                    Ok(_) => {
                        if let Err(e) = tls.process_new_packets() {
                            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e));
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
            while tls.wants_write() {
                match tls.write_tls(&mut self.stream) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::yield_now();
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            let before = self.read_buf.len();
            let mut tmp = [0u8; 4096];
            loop {
                match tls.reader().read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => {
                        self.last_activity = std::time::Instant::now();
                        self.read_buf.extend_from_slice(&tmp[..n]);
                        // ⭐ 审计新 P1-6: 同明文路径的单轮 recv 上限.
                        if self.read_buf.len()
                            >= crate::protocol::mysql::MAX_PACKET_TOTAL + 64 * 1024
                        {
                            break;
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(_) => break,
                }
            }
            let got_plain = self.read_buf.len() > before;
            return Ok(!(eof && !got_plain));
        }
        // 明文路径
        let mut tmp = [0u8; 4096];
        loop {
            match self.stream.read(&mut tmp) {
                Ok(0) => return Ok(false), // EOF
                Ok(n) => {
                    self.last_activity = std::time::Instant::now();
                    self.read_buf.extend_from_slice(&tmp[..n]);
                    // ⭐ 2026-10-17 (审计新 P1-6): 单轮 recv 上限 — 防客户端
                    // 持续灌数据使 read_buf 在一轮事件内无界增长 (OOM).
                    // 超出部分留给后续事件轮次 (process 会先消费);
                    // 单逻辑包超限由 read_packet_full 拒绝并断连.
                    if self.read_buf.len() >= crate::protocol::mysql::MAX_PACKET_TOTAL + 64 * 1024 {
                        return Ok(true);
                    }
                    if n < tmp.len() {
                        return Ok(true); // 读完了本次可用数据
                    }
                    // 可能还有更多, 继续 read
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(true),
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// 协程 worker 用: 从连接 recv 数据 (io_uring async), 追加到 read_buf.
    /// 返回 Ok(true) = 有数据, Ok(false) = 连接关闭, Err = 错误.
    /// ⭐ 协程化 (2026-08): 用 scheduler::io_ops::read 替代同步 read + WouldBlock 自旋.
    /// 仅在协程上下文 (Scheduler 线程) 中调用. 暂只支持非 TLS 明文路径
    /// (测试未启用 TLS, TLS 协程化独立后续).
    pub(crate) async fn recv_async(&mut self) -> std::io::Result<bool> {
        let mut tmp = [0u8; 4096];
        loop {
            let n = match scheduler::io_ops::read(self.stream.as_raw_fd(), &mut tmp, u64::MAX).await
            {
                Ok(n) => n,
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(true),
                Err(e) => return Err(e),
            };
            if n == 0 {
                return Ok(false); // EOF
            }
            // ⭐ 审计 P2 (2026-10-17): 读到数据 = 连接活跃 (idle 回收依据)
            self.last_activity = std::time::Instant::now();
            self.read_buf.extend_from_slice(&tmp[..n]);
            // 单次 read 即返回: 剩余数据由 level-triggered POLLIN 再次唤醒读取,
            // 避免满 4096 字节时在 recv_async 内连续 await 新 read 而错过
            // shutdown 检查点 (conn_coro 每轮顶部都会检查 stop/stop_efd).
            return Ok(true);
        }
    }

    /// ⭐ F83: 就地把明文连接升级为 TLS (STARTTLS). 握手在后续 recv 泵中完成.
    pub(crate) fn start_tls(&mut self, config: std::sync::Arc<rustls::ServerConfig>) -> bool {
        match rustls::ServerConnection::new(config) {
            Ok(c) => {
                self.tls = Some(Box::new(c));
                true
            }
            Err(_) => false,
        }
    }

    /// 发送原始字节。epoll worker 在 WouldBlock 时将剩余字节放进有界缓冲，
    /// 等 EPOLLOUT 续写；协程 worker 使用同一有界缓冲但由 conn_coro 通过
    /// io_uring 可写等待异步 flush（绝不在调度线程 sleep/spin）；TLS 保留既有路径。
    pub(crate) fn send_bytes(&mut self, bytes: &[u8]) {
        // ⭐ F83: TLS 路径 — 明文写入 rustls writer, 再泵密文到 socket.
        if let Some(tls) = self.tls.as_mut() {
            if tls.writer().write_all(bytes).is_err() {
                return;
            }
            // ⭐ 2026-10-17 (审计新 P1-5): **有界**泵送. 旧实现 WouldBlock
            // 时无限 yield_now 自旋 — 慢客户端 (不读 socket) 会把 worker
            // 线程 100% CPU 钉死在此, 同 worker 上所有连接一起停摆.
            // 现在: 短自旋 → 100µs 退避 (CPU 归零) → 30s 总上限, 超限
            // 断开该慢客户端, 其余连接恢复.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let mut spins = 0u32;
            let mut timed_out = false;
            while tls.wants_write() {
                match tls.write_tls(&mut self.stream) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        spins += 1;
                        if spins <= 64 {
                            std::thread::yield_now();
                        } else {
                            if std::time::Instant::now() >= deadline {
                                timed_out = true;
                                break;
                            }
                            std::thread::sleep(std::time::Duration::from_micros(100));
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            if timed_out {
                self.close_after_flush = true;
            }
            return;
        }
        if self.epoll_write_buffering || self.coro_worker {
            if self.output_overflowed {
                return;
            }
            if self.has_pending_output() {
                self.queue_output(bytes);
                return;
            }
            let mut written = 0usize;
            while written < bytes.len() {
                match self.stream.write(&bytes[written..]) {
                    Ok(0) => return,
                    Ok(n) => written += n,
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        self.queue_output(&bytes[written..]);
                        return;
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => return,
                }
            }
            return;
        }
        // ⭐ 2026-10-17 (审计新 P1-5): 同 TLS 路径的有界化 — 旧实现
        // WouldBlock 无限自旋, 慢客户端拖死同 worker 全部连接.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut spins = 0u32;
        let mut written = 0usize;
        while written < bytes.len() {
            match self.stream.write(&bytes[written..]) {
                Ok(0) => break, // 对端关闭
                Ok(n) => written += n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    spins += 1;
                    if spins <= 64 {
                        std::thread::yield_now();
                    } else {
                        if std::time::Instant::now() >= deadline {
                            self.close_after_flush = true;
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_micros(100));
                    }
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    }

    /// Binary: 直发回复 (req_id 乱序语义, 无重排).
    pub(crate) fn send_binary_response(&mut self, req_id: u64, resp: &Response) {
        let bytes = BinaryProtocol::new().encode_response(req_id, resp);
        self.send_bytes(&bytes);
    }
}
