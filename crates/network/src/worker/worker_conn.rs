//! ConnState 核心方法 (拆自 mod.rs).
//!
//! 连接状态管理: 构造/收发/TLS/响应序列化, multi-statement 编排,
//! PG 扩展协议 schema 恢复, 分表路由辅助.
//! 2026-12: impl 方法按职责拆分为 worker_conn/* 子模块.

mod io;
mod resp;
mod routing;
mod session;

/// ⭐ 审计 P3-8 (2026-10-17): RESP 重排缓冲上限 (防"分片永不回复"时无限增长).
pub(crate) const RESP_PENDING_MAX: usize = 4096;
/// 每连接未发送字节上限 (慢客户端背压 / 内存保护).
pub(crate) const MAX_OUTPUT_BUFFER: usize = 4 * 1024 * 1024;

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::io::Read;
    use std::net::{TcpListener, TcpStream};
    use std::os::fd::{IntoRawFd, RawFd};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use shard_manager::{
        BatchResult, DbDirView, SharedTaskReplyBus, TaskInbox, TaskReplyBus, TaskResult,
    };

    use crate::protocol::KvLimits;
    use crate::worker::ConnState;
    use crate::worker::{ProtocolKind, SqlWorkerCache, new_sql_shared};

    fn make_conn(bus: SharedTaskReplyBus, proto: ProtocolKind) -> (ConnState, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        let conn = ConnState::new(
            server.into_raw_fd(),
            proto,
            false,
            Arc::from("app"),
            Arc::from("kv"),
            Rc::new(RefCell::new(SqlWorkerCache::default())),
            new_sql_shared(),
            bus,
            Arc::new(DbDirView::default()),
            0,
            1,
            vec![Arc::new(TaskInbox::new())],
            KvLimits::default(),
            None,
            None,
        );
        (conn, client)
    }

    fn set_small_sndbuf(fd: RawFd) {
        let sz: libc::c_int = 4096;
        let rc = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                std::ptr::from_ref(&sz).cast(),
                std::mem::size_of_val(&sz) as libc::socklen_t,
            )
        };
        assert_eq!(rc, 0, "setsockopt SO_SNDBUF failed");
    }

    #[test]
    fn drain_replies_does_not_lose_other_connection_reply() {
        let bus = Arc::new(TaskReplyBus::with_capacity(16));
        let (mut conn_a, mut client_a) = make_conn(bus.clone(), ProtocolKind::Resp);
        let (mut conn_b, mut client_b) = make_conn(bus.clone(), ProtocolKind::Resp);
        client_a
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client_b
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();

        bus.push(TaskResult {
            conn_id: 0,
            req_id: 0,
            group: 0,
            result: BatchResult::PutOk,
        });
        bus.push(TaskResult {
            conn_id: 1,
            req_id: 0,
            group: 0,
            result: BatchResult::PutOk,
        });

        // 连接 A 在死锁打破路径上 drain: 只处理自己的回包, 不得丢失 B 的回包.
        conn_a.drain_replies(0);
        let mut buf = [0u8; 16];
        let n = client_a.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"+OK\r\n");
        assert_eq!(bus.len(), 1, "连接 B 的回包必须保留");

        // B 随后正常取回并回复.
        conn_b.drain_replies(1);
        let n = client_b.read(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"+OK\r\n");
        assert!(bus.is_empty());
    }

    #[test]
    fn coro_send_bytes_buffers_without_blocking_and_flushes_in_order() {
        let bus = Arc::new(TaskReplyBus::with_capacity(4));
        let (mut conn, mut client) = make_conn(bus, ProtocolKind::Resp);
        conn.coro_worker = true;
        set_small_sndbuf(conn.fd);

        let payload: Vec<u8> = (0..512 * 1024).map(|i| (i % 251) as u8).collect();
        let t0 = Instant::now();
        conn.send_bytes(&payload);
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "coro send_bytes 不得在调度线程阻塞"
        );
        assert!(conn.has_pending_output(), "小 sndbuf 下应留下待写缓冲");
        assert!(!conn.output_overflowed);

        let expect = payload.clone();
        let reader = std::thread::spawn(move || {
            client
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut got = vec![0u8; expect.len()];
            client.read_exact(&mut got).unwrap();
            got
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while conn.has_pending_output() && Instant::now() < deadline {
            assert!(conn.flush_pending_output());
            if conn.has_pending_output() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        assert!(!conn.has_pending_output(), "异步 flush 应完成");
        let got = reader.join().unwrap();
        assert_eq!(got, payload, "缓冲发送不得改变字节顺序");
    }

    #[test]
    fn coro_send_bytes_overflow_marks_connection_for_close() {
        let bus = Arc::new(TaskReplyBus::with_capacity(4));
        let (mut conn, _client) = make_conn(bus, ProtocolKind::Resp);
        conn.coro_worker = true;
        set_small_sndbuf(conn.fd);

        let payload = vec![b'x'; 8 * 1024 * 1024];
        let t0 = Instant::now();
        conn.send_bytes(&payload);
        assert!(
            t0.elapsed() < Duration::from_millis(500),
            "超限时也必须立即返回, 不能 sleep/spin"
        );
        assert!(conn.output_overflowed, "超过有界输出缓冲必须标记连接关闭");
    }

    #[test]
    fn queue_output_compacts_written_prefix_bounds_growth() {
        let bus = Arc::new(TaskReplyBus::with_capacity(4));
        let (mut conn, _client) = make_conn(bus, ProtocolKind::Resp);
        conn.coro_worker = true;

        // 2MiB 缓冲中已有 1.5MiB 写入 socket; 再追加 1MiB 仍在上限内.
        // 旧实现不清已写前缀, write_buf.len() 会长到 3MiB 并随写入量无界增长.
        conn.write_buf = vec![b'a'; 2 * 1024 * 1024];
        conn.write_pos = 1536 * 1024;
        conn.queue_output(&vec![b'b'; 1024 * 1024]);
        assert_eq!(conn.write_pos, 0, "已写前缀必须被回收");
        assert_eq!(conn.write_buf.len(), 1536 * 1024);
        assert!(!conn.output_overflowed);

        // 接近上限时压缩后总长度仍不得超过 4MiB.
        conn.write_buf = vec![b'a'; 3 * 1024 * 1024 + 512 * 1024];
        conn.write_pos = 3 * 1024 * 1024;
        conn.queue_output(&vec![b'b'; 1024 * 1024]);
        assert!(conn.write_buf.len() <= 4 * 1024 * 1024);
        assert_eq!(conn.write_pos, 0);
        assert!(!conn.output_overflowed);
    }
}
