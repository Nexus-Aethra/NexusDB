//! 协程 worker 生命周期回归: 空闲连接存在时 shutdown 必须能唤醒阻塞驱动并退出.
//!
//! 需在 WorkerPool::start 前设置 NEXUS_CORO_WORKER=1; 本文件只有一个测试用例,
//! 独立测试二进制进程内设置环境变量不会影响其他测试.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

#[test]
fn coro_worker_idle_connection_shutdown_does_not_hang() {
    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        // SAFETY: 本测试二进制仅此一个用例, 启动 server 前设置.
        unsafe { std::env::set_var("NEXUS_CORO_WORKER", "1") };

        let tmp = tempfile::tempdir().unwrap();
        let opts = ShardManagerOptions {
            num_shards: 1,
            block_root: tmp.path().to_path_buf(),
            create_if_missing: true,
            io_backend: IoBackend::StdFs,
            io_config: IoBackendConfig::default(),
            chunk_cache_size: 4,
            reply_bus_count: None,
            wal_mode: Default::default(),
            page_size: 16384,
        };
        let mgr = Arc::new(ShardManager::open(opts).unwrap());
        mgr.create_db("app").unwrap();
        mgr.create_table("app", "kv").unwrap();

        let cfg = NetworkServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            shard_manager: mgr.clone(),
            worker_count: 1,
            default_db: "app".into(),
            default_table: "kv".into(),
            inbox_capacity: 64,
            protocol: ProtocolKind::Resp,
            limits: KvLimits::default(),
            auth_password: None,
            worker_id_base: 0,
            sql_shared: network::new_sql_shared(),
            tls_config: None,
            shared_workers: None,
        };
        let server = NetworkServer::start(cfg).unwrap();
        let addr = server.local_addr();

        let mut c1 = TcpStream::connect(addr).unwrap();
        let mut c2 = TcpStream::connect(addr).unwrap();
        for c in [&mut c1, &mut c2] {
            c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            c.write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
                .unwrap();
            let mut buf = [0u8; 64];
            let n = c.read(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"+OK\r\n");
        }

        // 额外连接只发送半条 RESP 命令 (读入部分字节后停在 ConnWait 等待后续输入),
        // shutdown 同样必须及时唤醒退出.
        let mut c3 = TcpStream::connect(addr).unwrap();
        c3.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        c3.write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk").unwrap();
        std::thread::sleep(Duration::from_millis(20));

        // 保留空闲/半输入连接 (协程停在 ConnWait) 调用 shutdown: 必须能 unpark/stop_efd
        // 唤醒所有连接协程与阻塞的 drive_blocking, 在超时内退出.
        server.shutdown().unwrap();

        drop(c3);
        drop(c2);
        drop(c1);
        tx.send(()).unwrap();
        drop(mgr);
        drop(tmp);
    });

    rx.recv_timeout(Duration::from_secs(10))
        .expect("coro worker shutdown 挂死 (阻塞驱动未被唤醒)");
    handle.join().unwrap();
}
