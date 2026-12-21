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

fn run_manual_scale() {
    let (mgr, tmp) = open_mgr();
    let cfg = base_cfg(&mgr);
    let scale = WorkerScaleConfig {
        auto: false,
        min_workers: 1,
        max_workers: 4,
        tick_ms: 10,
        adaptive_lb: true,
        ..Default::default()
    };
    let pool = SharedWorkerPool::new_with_scale(&cfg, 0, scale).expect("shared pool");
    drop(cfg);
    assert_eq!(pool.worker_count(), 1);
    assert_eq!(pool.metrics().active_workers, 1);
    assert_eq!(wait_worker_count(1, 2000), 1);

    let mut server_cfg = base_cfg(&mgr);
    server_cfg.shared_workers = Some(pool.clone());
    let server = NetworkServer::start(server_cfg).expect("start server");
    let addr = server.local_addr();
    let env = PoolEnv::new(vec![server], pool.clone(), mgr, tmp);

    // 初始可服务
    resp_set_get(addr);

    // 手动扩容 2 个
    assert_eq!(pool.scale_up(2).expect("scale up"), 2);
    assert_eq!(pool.worker_count(), 3);
    assert_eq!(wait_worker_count(3, 2000), 3);
    assert_eq!(pool.metrics().active_workers, 3);
    assert_eq!(pool.metrics().max_workers, 4);

    // 6 条长连接应经 least-loaded 分发到多个 worker
    let mut conns = Vec::new();
    for _ in 0..6 {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        conns.push(s);
    }
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 6),
        "6 connections should be accepted, metrics={:?}",
        pool.metrics()
    );
    let m = pool.metrics();
    let used = m.workers.iter().filter(|w| w.accepted_total > 0).count();
    assert!(
        used >= 2,
        "least-loaded dispatch should use multiple workers, metrics={m:?}"
    );
    for (i, s) in conns.iter_mut().enumerate() {
        let key = format!("mk{i}");
        let val = format!("mv{i}");
        resp_set_get_stream(s, key.as_bytes(), val.as_bytes());
    }

    // 关闭所有连接 → 回收空闲 worker
    drop(conns);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "connections should close, metrics={:?}",
        pool.metrics()
    );
    assert!(pool.scale_down_idle(), "should stop one idle worker");
    assert_eq!(wait_worker_count(2, 2000), 2);
    assert_eq!(pool.worker_count(), 2);
    assert!(pool.scale_down_idle(), "should stop second idle worker");
    assert_eq!(wait_worker_count(1, 2000), 1);
    assert_eq!(pool.worker_count(), 1);
    assert!(
        !pool.scale_down_idle(),
        "must not scale below min_workers=1"
    );
    let m = pool.metrics();
    assert_eq!(m.scale_ups, 2, "manual scale up count");
    assert_eq!(m.scale_downs, 2, "manual scale down count");
    let mgr = env.mgr.as_ref().unwrap();
    assert!(
        mgr.reply_bus_set.get(1).is_retired(),
        "stopped worker reply bus must be retired"
    );
    assert!(
        !mgr.reply_bus_set.get(0).is_retired(),
        "active worker reply bus stays active"
    );

    // 缩容后服务仍正常
    resp_set_get(addr);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "smoke conn should close, metrics={:?}",
        pool.metrics()
    );

    // 槽位复用: 再次扩容复用 worker-1, generation 递增, 仍可正常服务
    assert_eq!(pool.scale_up(1).expect("scale up reused slot"), 1);
    assert_eq!(wait_worker_count(2, 2000), 2);
    let m = pool.metrics();
    assert!(
        m.workers
            .iter()
            .any(|w| w.worker_id == 1 && w.generation == 2),
        "reused slot should bump generation, metrics={m:?}"
    );
    assert!(
        !env.mgr.as_ref().unwrap().reply_bus_set.get(1).is_retired(),
        "reused slot reply bus must be reactivated"
    );
    resp_set_get(addr);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "smoke conn should close, metrics={:?}",
        pool.metrics()
    );
    assert!(pool.scale_down_idle(), "reused idle worker should stop");
    assert_eq!(wait_worker_count(1, 2000), 1);
    let m = pool.metrics();
    assert_eq!(m.scale_ups, 3, "manual scale up count");
    assert_eq!(m.scale_downs, 3, "manual scale down count");

    drop(pool);
    drop(env);
    assert_eq!(
        wait_worker_count(0, 2000),
        0,
        "workers should terminate after pool drop"
    );
}

fn run_auto_scale() {
    let (mgr, tmp) = open_mgr();
    let cfg = base_cfg(&mgr);
    let scale = WorkerScaleConfig {
        auto: true,
        min_workers: 1,
        max_workers: 3,
        high_watermark: 2,
        low_watermark: 0,
        pending_high_watermark: 0,
        scale_up_window_ms: 20,
        scale_down_idle_ms: 40,
        cooldown_ms: 20,
        tick_ms: 10,
        adaptive_lb: true,
    };
    let pool = SharedWorkerPool::new_with_scale(&cfg, 0, scale).expect("shared pool");
    drop(cfg);
    assert_eq!(pool.metrics().active_workers, 1);

    let mut server_cfg = base_cfg(&mgr);
    server_cfg.shared_workers = Some(pool.clone());
    let server = NetworkServer::start(server_cfg).expect("start server");
    let addr = server.local_addr();
    let env = PoolEnv::new(vec![server], pool.clone(), mgr, tmp);

    // 2 条连接落在 1 个 worker 上达到高水位 (2/1) → 自动扩到 2
    let mut conns = Vec::new();
    for _ in 0..2 {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        conns.push(s);
    }
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 2),
        "2 connections should be accepted, metrics={:?}",
        pool.metrics()
    );
    assert!(
        wait_until(3000, || pool.metrics().active_workers >= 2),
        "auto scaler should scale up to 2, metrics={:?}",
        pool.metrics()
    );
    assert_eq!(wait_worker_count(2, 2000), 2);

    // 再开 4 条 → 6/2 = 3 >= 高水位 2 → 扩到 max=3
    for _ in 0..4 {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        conns.push(s);
    }
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 6),
        "6 connections should be accepted, metrics={:?}",
        pool.metrics()
    );
    assert!(
        wait_until(3000, || pool.metrics().active_workers == 3),
        "auto scaler should scale to max 3, metrics={:?}",
        pool.metrics()
    );
    assert_eq!(wait_worker_count(3, 2000), 3);
    assert_eq!(
        pool.metrics().active_workers,
        3,
        "must not exceed max_workers"
    );

    resp_set_get_stream(&mut conns[0], b"auto", b"ok");

    // 断开全部连接 → 空闲 worker 自动缩回 min=1
    drop(conns);
    assert!(
        wait_until(2000, || pool.metrics().total_conns == 0),
        "connections should close, metrics={:?}",
        pool.metrics()
    );
    assert!(
        wait_until(4000, || pool.metrics().active_workers == 1),
        "auto scaler should scale idle workers down to 1, metrics={:?}",
        pool.metrics()
    );
    assert_eq!(wait_worker_count(1, 2000), 1);
    let m = pool.metrics();
    assert!(m.scale_ups >= 2, "expected >=2 scale ups, metrics={m:?}");
    assert!(
        m.scale_downs >= 2,
        "expected >=2 scale downs, metrics={m:?}"
    );

    // 缩容后仍可服务
    resp_set_get(addr);

    drop(pool);
    drop(env);
    assert_eq!(
        wait_worker_count(0, 2000),
        0,
        "workers should terminate after pool drop"
    );
}

#[test]
fn worker_scale_rejects_excessive_max_workers() {
    let def = WorkerScaleConfig::default();
    assert!(def.auto, "auto scaling must be enabled by default");
    assert_eq!(def.effective_min(2), 2);
    assert_eq!(def.effective_max(2), 8, "auto default max derives min*4");
    let fixed = WorkerScaleConfig {
        auto: false,
        ..Default::default()
    };
    assert_eq!(fixed.effective_max(2), 2, "auto=false falls back to min");
    let cfg = WorkerScaleConfig {
        auto: true,
        min_workers: 1,
        max_workers: usize::MAX,
        ..Default::default()
    };
    let err = cfg.validate(2).unwrap_err();
    assert!(err.contains("max_workers"), "{err}");
    let cfg = WorkerScaleConfig {
        max_workers: 100_000,
        ..Default::default()
    };
    assert!(cfg.validate(2).is_err());
}

fn run_self_owned_manual_scale() {
    let (mgr, tmp) = open_mgr();
    let cfg = base_cfg(&mgr);
    let scale = WorkerScaleConfig {
        auto: false,
        min_workers: 1,
        max_workers: 3,
        tick_ms: 10,
        adaptive_lb: true,
        ..Default::default()
    };
    let server = NetworkServer::start_with_scale(cfg, scale).expect("start self-owned server");
    let addr = server.local_addr();
    resp_set_get(addr);
    assert_eq!(server.scale_up_workers(1).expect("scale up"), 1);
    assert_eq!(server.worker_metrics().active_workers, 2);
    assert_eq!(wait_worker_count(2, 2000), 2);
    resp_set_get(addr);
    assert!(
        wait_until(2000, || server.worker_metrics().total_conns == 0),
        "smoke conn should close, metrics={:?}",
        server.worker_metrics()
    );
    assert!(server.scale_down_idle_worker(), "should stop idle worker");
    assert_eq!(server.worker_metrics().active_workers, 1);
    assert_eq!(wait_worker_count(1, 2000), 1);
    server.shutdown().expect("shutdown server");
    assert_eq!(wait_worker_count(0, 2000), 0);
    drop(mgr);
    drop(tmp);
}

#[test]
fn self_owned_server_scaling_epoll_and_coro() {
    let _guard = lock();
    let _mode = ModeEnv::set(false);
    run_self_owned_manual_scale();
    drop(_mode);
    let _mode = ModeEnv::set(true);
    run_self_owned_manual_scale();
}

#[test]
fn manual_scaling_epoll_and_coro() {
    let _guard = lock();
    let _mode = ModeEnv::set(false);
    run_manual_scale();
    drop(_mode);
    let _mode = ModeEnv::set(true);
    run_manual_scale();
}

#[test]
fn auto_scaling_epoll_and_coro() {
    let _guard = lock();
    let _mode = ModeEnv::set(false);
    run_auto_scale();
    drop(_mode);
    let _mode = ModeEnv::set(true);
    run_auto_scale();
}
