//! WorkerManager 动态扩缩容测试 (epoll / 协程 worker 两条路径).
//!
//! 覆盖:
//! - SharedWorkerPool 手动 scale_up / scale_down_idle 与线程数变化
//! - least-loaded 新连接分发到多个 worker
//! - 自动 scaler 按连接水位扩容、空闲回收缩容
//! - scale down 后服务仍正常, shutdown 后 worker 线程全部退出

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use network::{
    KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind, SharedWorkerPool, WorkerScaleConfig,
};
use shard_manager::{ShardManager, ShardManagerOptions};
use storage::{IoBackend, IoBackendConfig};

static TEST_LOCK: Mutex<()> = Mutex::new(());

fn lock() -> MutexGuard<'static, ()> {
    TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

struct ModeEnv {
    coro: bool,
}

impl ModeEnv {
    fn set(coro: bool) -> Self {
        // SAFETY: 本测试二进制内由 TEST_LOCK 串行化, 且只在建池之前设置.
        unsafe {
            if coro {
                std::env::set_var("NEXUS_CORO_WORKER", "1");
            } else {
                std::env::remove_var("NEXUS_CORO_WORKER");
            }
        }
        Self { coro }
    }
}

impl Drop for ModeEnv {
    fn drop(&mut self) {
        if self.coro {
            unsafe { std::env::remove_var("NEXUS_CORO_WORKER") };
        }
    }
}

fn open_mgr() -> (Arc<ShardManager>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let opts = ShardManagerOptions {
        num_shards: 3,
        block_root: tmp.path().to_path_buf(),
        create_if_missing: true,
        io_backend: IoBackend::StdFs,
        io_config: IoBackendConfig::default(),
        chunk_cache_size: 4,
        reply_bus_count: None,
        wal_mode: Default::default(),
        page_size: 16384,
    };
    let mgr = Arc::new(ShardManager::open(opts).expect("open mgr"));
    mgr.create_db("app").expect("create db");
    mgr.create_table("app", "kv").expect("create table");
    (mgr, tmp)
}

fn base_cfg(mgr: &Arc<ShardManager>) -> NetworkServerConfig {
    NetworkServerConfig {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        shard_manager: mgr.clone(),
        worker_count: 1,
        default_db: "app".to_string(),
        default_table: "kv".to_string(),
        inbox_capacity: 64,
        protocol: ProtocolKind::Resp,
        limits: KvLimits::default(),
        auth_password: None,
        worker_id_base: 0,
        sql_shared: network::new_sql_shared(),
        tls_config: None,
        shared_workers: None,
    }
}

struct PoolEnv {
    servers: Vec<NetworkServer>,
    pool: Option<Arc<SharedWorkerPool>>,
    mgr: Option<Arc<ShardManager>>,
    tmp: Option<tempfile::TempDir>,
}

impl PoolEnv {
    fn new(
        servers: Vec<NetworkServer>,
        pool: Arc<SharedWorkerPool>,
        mgr: Arc<ShardManager>,
        tmp: tempfile::TempDir,
    ) -> Self {
        Self {
            servers,
            pool: Some(pool),
            mgr: Some(mgr),
            tmp: Some(tmp),
        }
    }
}

impl Drop for PoolEnv {
    fn drop(&mut self) {
        for s in self.servers.drain(..) {
            let _ = s.shutdown();
        }
        drop(self.pool.take());
        drop(self.mgr.take());
        drop(self.tmp.take());
    }
}

fn worker_thread_count() -> usize {
    let mut count = 0;
    if let Ok(entries) = std::fs::read_dir("/proc/self/task") {
        for e in entries.flatten() {
            let tid = e.file_name().to_string_lossy().into_owned();
            let name_path = format!("/proc/self/task/{tid}/comm");
            if let Ok(name) = std::fs::read_to_string(name_path)
                && name.trim().starts_with("network-worker")
            {
                count += 1;
            }
        }
    }
    count
}

fn wait_worker_count(expected: usize, timeout_ms: u64) -> usize {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        let n = worker_thread_count();
        if n == expected || Instant::now() >= deadline {
            return n;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_until<F: FnMut() -> bool>(timeout_ms: u64, mut f: F) -> bool {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if f() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn resp_cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("\x24{}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn resp_set_get(addr: SocketAddr) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    resp_set_get_stream(&mut s, b"asmoke", b"v");
}

fn resp_set_get_stream(s: &mut TcpStream, key: &[u8], val: &[u8]) {
    s.write_all(&resp_cmd(&[b"SET", key, val])).unwrap();
    let mut buf = [0u8; 128];
    let n = s.read(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"+OK\r\n", "SET should OK");
    s.write_all(&resp_cmd(&[b"GET", key])).unwrap();
    let n = s.read(&mut buf).unwrap();
    let expected = format!("\x24{}\r\n{}\r\n", val.len(), String::from_utf8_lossy(val));
    assert_eq!(&buf[..n], expected.as_bytes(), "GET should return value");
}

#[path = "worker_autoscaling/auto.rs"]
mod auto;
#[path = "worker_autoscaling/config.rs"]
mod config;
#[path = "worker_autoscaling/manual.rs"]
mod manual;
#[path = "worker_autoscaling/self_owned.rs"]
mod self_owned;
