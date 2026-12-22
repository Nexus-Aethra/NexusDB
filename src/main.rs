//! NexusDB 服务器入口.
//!
//! 用法: `nexusdb [--config <path>] [--version]`
//!
//! 流程: 读配置 → 初始化日志 → 拉起 ShardManager + NetworkServer → 信号优雅退出.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(target_os = "linux")]
use std::time::Duration;

#[cfg(target_os = "linux")]
use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::ShardManager;
#[cfg(target_os = "linux")]
use shard_manager::ShardManagerOptions;

/// 信号标志 (SIGINT/SIGTERM → true).
#[cfg(any(target_os = "linux", target_os = "windows"))]
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

#[cfg(target_os = "linux")]
extern "C" fn on_signal(_sig: libc::c_int) {
    SHUTDOWN.store(true, Ordering::Release);
}

#[cfg(target_os = "windows")]
unsafe extern "system" fn console_handler(_ctrl_type: u32) -> i32 {
    SHUTDOWN.store(true, Ordering::Release);
    1
}

/// ⚠️ 安全告警: 监听非回环地址 且 对应门面未配置口令 = 对外裸奔.
/// 启动时显式打印, 避免"开箱即用即无认证"被静默忽略.
#[cfg(target_os = "linux")]
fn warn_if_insecure_defaults(cfg: &config::NexusConfig) {
    let s = &cfg.server;
    // ⭐ 审计 P0-4 (2026-10-17): 旧实现只对通配地址 (0.0.0.0/::) 告警 —
    // 绑定**具体外网 IP** (如 192.168.1.5) 同样对外暴露却一声不响.
    // 现在: 只要不是回环地址就视为"对外可达".
    let is_loopback = |addr: &str| {
        let host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or(addr);
        let host = host.trim_start_matches('[').trim_end_matches(']');
        host == "127.0.0.1" || host == "::1" || host == "localhost"
    };
    let exposed = |addr: &str| !addr.is_empty() && !is_loopback(addr);

    let mut open: Vec<&str> = Vec::new();
    let no_resp_auth = s.redis_password.is_empty();
    if exposed(&s.listen_addr) && no_resp_auth {
        open.push("Binary(5433)");
    }
    if exposed(&s.redis_addr) && no_resp_auth {
        open.push("RESP");
    }
    let sql_no_auth = s.sql_password.is_empty();
    if exposed(&s.sql_addr) && sql_no_auth {
        open.push("MySQL(5434)");
    }
    if exposed(&s.pg_addr) && sql_no_auth {
        open.push("PostgreSQL(5435)");
    }
    let http_no_auth = s.http_token.is_empty() && s.tls_key.is_empty();
    if exposed(&s.http_addr) && http_no_auth {
        open.push("HTTP/REST(6778)");
    }
    if open.is_empty() {
        return;
    }
    nlog::warn!(
        "main",
        "SECURITY: {} 监听所有网卡且未配置口令 — 当前对外免鉴权",
        open.join(", ")
    );
    nlog::warn!(
        "main",
        "SECURITY: 建议绑定 127.0.0.1, 或配置 redis_password / sql_password / http_token 与 TLS"
    );
    // ⭐ 审计 P0-4③: Binary(5433) 是内部/基准协议, **不实现认证**
    // (auth_password 恒 None) — 绝不绑到非回环地址.
    nlog::warn!(
        "main",
        "SECURITY: Binary(5433) 协议无认证实现, 只应绑 127.0.0.1"
    );
}

#[cfg(target_os = "linux")]
fn map_worker_scale(cfg: &config::WorkerScaleConfig) -> network::WorkerScaleConfig {
    network::WorkerScaleConfig {
        auto: cfg.auto,
        min_workers: cfg.min_workers,
        max_workers: cfg.max_workers,
        high_watermark: cfg.high_watermark,
        low_watermark: cfg.low_watermark,
        pending_high_watermark: cfg.pending_high_watermark,
        scale_up_window_ms: cfg.scale_up_window_ms,
        scale_down_idle_ms: cfg.scale_down_idle_ms,
        cooldown_ms: cfg.cooldown_ms,
        tick_ms: cfg.tick_ms,
        adaptive_lb: cfg.adaptive_lb,
    }
}

#[cfg(target_os = "linux")]
fn main() {
    // 默认查找: ./nexusdb.toml → 找不到则 ./config/nexusdb.toml (新结构)
    // 用户显式 --config 时, 严格用指定路径 (不静默回退; 找不到就报错)
    let legacy_default = PathBuf::from("./nexusdb.toml");
    let mut config_path = legacy_default.clone();
    let mut args = std::env::args().skip(1);
    let mut user_explicit = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                config_path = PathBuf::from(args.next().unwrap_or_else(|| {
                    eprintln!("--config requires a path");
                    std::process::exit(2);
                }));
                user_explicit = true;
            }
            "--version" | "-V" => {
                println!("NexusDB {}", env!("CARGO_PKG_VERSION"));
                return;
            }
            other => {
                eprintln!("unknown argument: {other}");
                eprintln!("usage: nexusdb [--config <path>] [--version]");
                std::process::exit(2);
            }
        }
    }

    // 1. 加载配置 (文件不存在 → 默认值)
    //    仅在默认路径时回退: ./nexusdb.toml 不在则查 ./config/nexusdb.toml
    if !user_explicit && config_path == legacy_default && !config_path.exists() {
        let candidate = PathBuf::from("./config/nexusdb.toml");
        if candidate.exists() {
            config_path = candidate;
        }
    }
    let (cfg, from_file) = match config::NexusConfig::load_or_default(&config_path) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("[nexusdb] config error: {e}");
            std::process::exit(1);
        }
    };

    // 2. 初始化日志 (io_uring 累积批量后端)
    let level = nlog::Level::parse(&cfg.log.level).expect("validated level");
    let settings = nlog::LogSettings {
        level,
        dir: if cfg.log.dir.is_empty() {
            None
        } else {
            Some(PathBuf::from(&cfg.log.dir))
        },
        buffer_bytes: cfg.log.buffer_kb * 1024,
        flush_interval: Duration::from_millis(cfg.log.flush_interval_ms),
        stderr: cfg.log.stderr,
    };
    if let Err(e) = nlog::init(&settings) {
        eprintln!("[nexusdb] log init failed: {e}");
        std::process::exit(1);
    }
    if from_file {
        nlog::info!("main", "config loaded from {}", config_path.display());
    } else {
        nlog::warn!(
            "main",
            "config file {} not found, using defaults",
            config_path.display()
        );
    }

    // 3. 注册信号处理 (SIGINT/SIGTERM → 优雅退出)
    unsafe {
        let handler = on_signal as extern "C" fn(libc::c_int) as usize;
        libc::signal(libc::SIGINT, handler as libc::sighandler_t);
        libc::signal(libc::SIGTERM, handler as libc::sighandler_t);
    }

    // 3.5 安全告警: 非回环监听 + 空口令
    warn_if_insecure_defaults(&cfg);

    // 3.6 ⭐ 推理地基 P0: 登记进程级路由配置 (必须早于 ShardManager::open).
    //
    // 路由是 "哪一行在哪个 shard" 的唯一决定因素; 服务端与 worker 必须共用
    // 同一份配置, 否则写与读会分叉. 未配置时为 hash —— 历史行为逐位不变.
    {
        let algorithm = shard_manager::HashAlgorithm::parse(&cfg.storage.hash_algorithm)
            .expect("validated storage.hash_algorithm");
        let policy = shard_manager::RoutingPolicy::parse(&cfg.storage.routing)
            .expect("validated storage.routing");
        let routing = shard_manager::RoutingConfig {
            algorithm,
            policy,
            domain_depth: cfg.storage.routing_domain_depth,
            separator: cfg.storage.routing_separator,
        };
        if let Err(e) = shard_manager::set_active_routing(routing) {
            nlog::error!("main", "routing config rejected: {e}");
            nlog::shutdown();
            std::process::exit(1);
        }
        if policy != shard_manager::RoutingPolicy::Hash
            || algorithm != shard_manager::HashAlgorithm::Fnv1a64
        {
            nlog::info!(
                "main",
                "routing = hash:{} policy:{} (domain_depth={}, separator={})",
                algorithm.as_str(),
                policy.as_str(),
                routing.domain_depth,
                routing.separator
            );
        }
    }

    // 4. 启动 ShardManager
    let io_backend = cfg.storage.io_backend().expect("validated backend");
    // ⭐ 解耦 (Phase 3/T3): 全局共享 worker 池 — 多协议 server 共享同一批 worker,
    // 线程数 = 用户配置的 worker_count (不再随协议数/各协议独立 worker 数膨胀).
    // sql_worker_count 在共享池下仅作参考, 实际取 worker_count.
    let resp_enabled = !cfg.server.redis_addr.is_empty();
    let total_workers = cfg.server.worker_count.max(1);
    let worker_scale = map_worker_scale(&cfg.server.worker_scale);
    let max_workers = worker_scale.effective_max(total_workers);
    let opts = ShardManagerOptions {
        num_shards: cfg.storage.num_shards,
        block_root: cfg.storage.block_root.clone(),
        create_if_missing: cfg.storage.create_if_missing,
        io_backend,
        io_config: storage::IoBackendConfig {
            backend: io_backend,
            ..Default::default()
        },
        chunk_cache_size: cfg.storage.chunk_cache_size,
        // reply_bus 按 worker_id 懒创建; 保留初始计数 = max(min, shards).
        reply_bus_count: Some(max_workers.max(cfg.storage.num_shards)),
        // ⭐ WAL (F60): off | periodic (默认) | strict (validate 已挡非法值)
        wal_mode: storage::wal::WalMode::parse(&cfg.storage.wal_mode).unwrap_or_default(),
        page_size: cfg.storage.page_size().expect("validated page_size"),
    };
    let mgr = match ShardManager::open(opts) {
        Ok(m) => Arc::new(m),
        Err(e) => {
            nlog::error!("main", "shard manager open failed: {e}");
            nlog::shutdown();
            std::process::exit(1);
        }
    };

    // 5. 幂等确保默认 db/table 存在 (已存在的错误容忍)
    ensure_catalog(&mgr, &cfg.storage.default_db, &cfg.storage.default_table);
    // ⭐ D3 (分库): 预建 db1..dbN (id 1..N) + 各自的 default_table,
    // 供 RESP `SELECT n` 直接使用 (幂等; 建库 2PC 仅启动时一次)
    for n in 1..=cfg.storage.precreate_dbs {
        ensure_catalog(&mgr, &format!("db{n}"), &cfg.storage.default_table);
    }

    // 6. 启动网络层 (Binary + 可选 RESP)
    let limits = KvLimits {
        max_key_bytes: cfg.server.max_key_bytes,
        max_value_bytes: cfg.server.max_value_bytes,
        // 单连接 prepared 语句注册表上限 (审计 P2: 防单连接 OOM 拖死 worker)
        max_prepared_stmts: 1024,
        // 单 worker 连接数上限 + 空闲连接回收 (审计 P2: 防连接无限堆积)
        max_connections_per_worker: 4096,
        idle_timeout_secs: 300,
    };
    // ⭐ ORM-B2: 进程级共享 SQL 路由缓存 (五门面同集群共用一个)
    let sql_shared = network::new_sql_shared();
    // ⭐ PG 兼容: 注入集群控制面 (CREATE DATABASE 走 shard 2PC)
    sql_shared.set_cluster_ctl(mgr.clone());
    // ⭐ F83: TLS 配置 (SQL/PG 门面共用; 两路径均非空才启用, 否则明文)
    let tls_config = if !cfg.server.tls_cert.is_empty() && !cfg.server.tls_key.is_empty() {
        match network::tls::load_server_config(&cfg.server.tls_cert, &cfg.server.tls_key) {
            Ok(c) => {
                nlog::info!("main", "TLS enabled for SQL/PG facades");
                Some(c)
            }
            Err(e) => {
                nlog::error!("main", "TLS config load failed: {e}");
                nlog::shutdown();
                std::process::exit(1);
            }
        }
    } else {
        None
    };
    let listen_addr = cfg.server.listen_addr.parse().expect("validated addr");
    // ⭐ 解耦 (Phase 3/T3): 全局共享 worker 池 — 多协议 server 共享同一批 worker,
    // 线程数 = 用户配置的 worker_count (不再随协议数/各协议独立 worker 数膨胀).
    // ⭐ 注意: sql_worker_count 在共享池下仅作为"至少 worker 数"参考, 实际取 worker_count.
    let total_workers = cfg.server.worker_count.max(1);
    let shared_pool = network::SharedWorkerPool::new_with_scale(
        &NetworkServerConfig {
            listen_addr,
            shard_manager: mgr.clone(),
            worker_count: total_workers,
            default_db: cfg.storage.default_db.clone(),
            default_table: cfg.storage.default_table.clone(),
            inbox_capacity: 1024,
            protocol: ProtocolKind::Binary,
            limits,
            auth_password: None,
            worker_id_base: 0,
            sql_shared: sql_shared.clone(),
            tls_config: tls_config.clone(),
            shared_workers: None,
        },
        0,
        worker_scale.clone(),
    );
    let shared_pool = match shared_pool {
        Ok(p) => p,
        Err(e) => {
            nlog::error!("main", "shared worker pool create failed: {e}");
            nlog::shutdown();
            std::process::exit(1);
        }
    };
    let server = match NetworkServer::start(NetworkServerConfig {
        listen_addr,
        shard_manager: mgr.clone(),
        worker_count: total_workers,
        default_db: cfg.storage.default_db.clone(),
        default_table: cfg.storage.default_table.clone(),
        inbox_capacity: 1024,
        protocol: ProtocolKind::Binary,
        limits,
        auth_password: None,
        worker_id_base: 0,
        sql_shared: sql_shared.clone(),
        tls_config: None,
        shared_workers: Some(shared_pool.clone()),
    }) {
        Ok(s) => s,
        Err(e) => {
            nlog::error!("main", "network server start failed: {e}");
            nlog::shutdown();
            std::process::exit(1);
        }
    };

    // 6b. RESP (Redis 兼容) 门面
    let resp_server = if resp_enabled {
        let redis_addr = cfg.server.redis_addr.parse().expect("validated redis addr");
        let auth_password = if cfg.server.redis_password.is_empty() {
            None
        } else {
            Some(cfg.server.redis_password.clone())
        };
        match NetworkServer::start(NetworkServerConfig {
            listen_addr: redis_addr,
            shard_manager: mgr.clone(),
            worker_count: total_workers,
            default_db: cfg.storage.default_db.clone(),
            default_table: cfg.storage.default_table.clone(),
            inbox_capacity: 1024,
            protocol: ProtocolKind::Resp,
            limits,
            auth_password,
            worker_id_base: 0,
            sql_shared: sql_shared.clone(),
            tls_config: None,
            shared_workers: Some(shared_pool.clone()),
        }) {
            Ok(s) => {
                nlog::info!("main", "RESP (Redis) listening on {}", s.local_addr());
                Some(s)
            }
            Err(e) => {
                nlog::error!("main", "RESP server start failed: {e}");
                nlog::shutdown();
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    // 6c. ⭐ Z2: SQL 门面 (MySQL wire protocol, mysql cli 直连)
    // Windows P1 currently exposes the Binary + RESP facades through the
    // portable socket runtime. SQL/PG/HTTP remain on the Linux reactor until
    // the IOCP worker lands, so do not let default config make Windows exit.
    let sql_enabled = cfg!(target_os = "linux") && !cfg.server.sql_addr.is_empty();
    let sql_server = if sql_enabled {
        let sql_addr = cfg.server.sql_addr.parse().expect("validated sql addr");
        // 空密码 = 免密登录
        let sql_password = if cfg.server.sql_password.is_empty() {
            None
        } else {
            Some(cfg.server.sql_password.clone())
        };
        match NetworkServer::start(NetworkServerConfig {
            listen_addr: sql_addr,
            shard_manager: mgr.clone(),
            worker_count: total_workers,
            default_db: cfg.storage.default_db.clone(),
            default_table: cfg.storage.default_table.clone(),
            inbox_capacity: 1024,
            protocol: ProtocolKind::Sql,
            limits,
            auth_password: sql_password,
            worker_id_base: 0,
            sql_shared: sql_shared.clone(),
            tls_config: tls_config.clone(),
            shared_workers: Some(shared_pool.clone()),
        }) {
            Ok(s) => {
                nlog::info!("main", "SQL (MySQL wire) listening on {}", s.local_addr());
                Some(s)
            }
            Err(e) => {
                nlog::error!("main", "SQL server start failed: {e}");
                nlog::shutdown();
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    // 6d. ⭐ S4: PostgreSQL wire 门面 (psql 直连; 密码复用 sql_password)
    let pg_enabled = cfg!(target_os = "linux") && !cfg.server.pg_addr.is_empty();
    let pg_server = if pg_enabled {
        let pg_addr = cfg.server.pg_addr.parse().expect("validated pg addr");
        let pg_password = if cfg.server.sql_password.is_empty() {
            None
        } else {
            Some(cfg.server.sql_password.clone())
        };
        match NetworkServer::start(NetworkServerConfig {
            listen_addr: pg_addr,
            shard_manager: mgr.clone(),
            worker_count: total_workers,
            default_db: cfg.storage.default_db.clone(),
            default_table: cfg.storage.default_table.clone(),
            inbox_capacity: 1024,
            protocol: ProtocolKind::Pg,
            limits,
            auth_password: pg_password,
            worker_id_base: 0,
            sql_shared: sql_shared.clone(),
            tls_config: tls_config.clone(),
            shared_workers: Some(shared_pool.clone()),
        }) {
            Ok(s) => {
                nlog::info!(
                    "main",
                    "SQL (PostgreSQL wire) listening on {}",
                    s.local_addr()
                );
                Some(s)
            }
            Err(e) => {
                nlog::error!("main", "PG server start failed: {e}");
                nlog::shutdown();
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    // 6e. ⭐ H1: HTTP REST 门面 (JSON + CORS + /metrics)
    network::metrics::init_start_time();
    let http_enabled = cfg!(target_os = "linux") && !cfg.server.http_addr.is_empty();
    let http_server = if http_enabled {
        let http_addr = cfg.server.http_addr.parse().expect("validated http addr");
        network::http_config::set_cors_origin(Some(cfg.server.http_cors_origin.clone()));
        let http_token = if cfg.server.http_token.is_empty() {
            None
        } else {
            Some(cfg.server.http_token.clone())
        };
        match NetworkServer::start(NetworkServerConfig {
            listen_addr: http_addr,
            shard_manager: mgr.clone(),
            worker_count: total_workers,
            default_db: cfg.storage.default_db.clone(),
            default_table: cfg.storage.default_table.clone(),
            inbox_capacity: 1024,
            protocol: ProtocolKind::Http,
            limits,
            auth_password: http_token, // = Bearer token
            worker_id_base: 0,
            sql_shared: sql_shared.clone(),
            tls_config: None,
            shared_workers: Some(shared_pool.clone()),
        }) {
            Ok(s) => {
                nlog::info!("main", "REST (HTTP) listening on {}", s.local_addr());
                Some(s)
            }
            Err(e) => {
                nlog::error!("main", "HTTP server start failed: {e}");
                nlog::shutdown();
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    nlog::info!(
        "main",
        "NexusDB listening on {} | shards={} workers={}..{} auto={} io={:?} data={}",
        server.local_addr(),
        cfg.storage.num_shards,
        worker_scale.effective_min(total_workers),
        worker_scale.effective_max(total_workers),
        worker_scale.auto,
        io_backend,
        cfg.storage.block_root.display()
    );

    // 7. 等信号
    while !SHUTDOWN.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(100));
    }
    nlog::info!("main", "shutdown signal received, stopping...");

    // 8. 优雅退出: network (五协议) → shards → log
    if let Some(hs) = http_server
        && let Err(e) = hs.shutdown()
    {
        nlog::warn!("main", "HTTP server shutdown error: {e}");
    }
    if let Some(ps) = pg_server
        && let Err(e) = ps.shutdown()
    {
        nlog::warn!("main", "PG server shutdown error: {e}");
    }
    if let Some(ss) = sql_server
        && let Err(e) = ss.shutdown()
    {
        nlog::warn!("main", "SQL server shutdown error: {e}");
    }
    if let Some(rs) = resp_server
        && let Err(e) = rs.shutdown()
    {
        nlog::warn!("main", "RESP server shutdown error: {e}");
    }
    if let Err(e) = server.shutdown() {
        nlog::warn!("main", "network shutdown error: {e}");
    }
    // ⭐ 2026-10-17 (审计新 P1-18): 先经 &self 关闭 — flush 全部 shard
    // (nowchunks dirty data 落盘) + Shutdown 握手. 旧实现用
    // Arc::try_unwrap(mgr) 拿独占引用再 close(): sql_shared.cluster_ctl
    // 持有 Arc → try_unwrap 必失败 → close 被跳过 → shard 被进程退出硬杀,
    // 每次关机都丢最近写入窗口的数据.
    if let Err(e) = mgr.shutdown() {
        nlog::warn!("main", "shard manager shutdown error: {e}");
    }
    // 线程 join 仅在确能独占所有权时进行 (进程退出前的清理;
    // flush 已完成, join 失败不影响 durability).
    match Arc::try_unwrap(mgr) {
        Ok(m) => {
            if let Err(e) = m.close() {
                nlog::warn!("main", "shard manager close error: {e}");
            }
        }
        Err(_) => nlog::info!(
            "main",
            "shard manager still referenced; flush+shutdown done, skipping thread join"
        ),
    }
    // ⭐ 探针 dump: NLOG_PROBE=1 时各阶段耗时直方图输出到 stderr.
    // 客户端可直接 `2>probe.log` 捕获, 用于长尾定位.
    // (放在 nlog shutdown 之前, 避免被日志 flush 干扰; 进程退出前自动 flush.)
    let dump = shard_manager::PROBE.dump_all();
    if dump.trim() != "(probes disabled, set NLOG_PROBE=1 to enable)" {
        eprintln!("{dump}");
    }
    nlog::info!("main", "NexusDB stopped");

    nlog::shutdown();
}

/// 启动时确保默认 db/table 存在. "already exists" 类错误视为成功 (幂等).
fn ensure_catalog(mgr: &ShardManager, db: &str, table: &str) {
    match mgr.create_db(db) {
        Ok(()) => nlog::info!("main", "created db {db:?}"),
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("already exists") {
                nlog::debug!("main", "db {db:?} already exists");
            } else {
                nlog::warn!("main", "create_db({db:?}) failed: {msg}");
            }
        }
    }
    match mgr.create_table(db, table) {
        Ok(_) => nlog::info!("main", "created table {db:?}.{table:?}"),
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("already exists") {
                nlog::debug!("main", "table {db:?}.{table:?} already exists");
            } else {
                nlog::warn!("main", "create_table({db:?}.{table:?}) failed: {msg}");
            }
        }
    }
}

#[cfg(target_os = "windows")]
fn main() {
    use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
    use shard_manager::{ShardManager, ShardManagerOptions};
    use std::time::Duration;
    use windows_sys::Win32::System::Console::SetConsoleCtrlHandler;

    // Keep the same CLI contract as Linux.  A missing config is still usable
    // on Windows by selecting the portable stdfs default below.
    // 默认查找顺序: ./config/nexusdb.toml; 找不到就用内置默认 (stdfs + 全 facade 关闭)
    // 用户显式 --config 时, 严格用指定路径 (不静默回退; 找不到就报错)
    let default_path = PathBuf::from("./config/nexusdb.toml");
    let mut config_path = default_path.clone();
    let mut args = std::env::args().skip(1);
    let mut user_explicit = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                config_path = PathBuf::from(args.next().unwrap_or_else(|| {
                    eprintln!("--config requires a path");
                    std::process::exit(2);
                }));
                user_explicit = true;
            }
            "--version" | "-V" => {
                println!("NexusDB {}", env!("CARGO_PKG_VERSION"));
                return;
            }
            other => {
                eprintln!("unknown argument: {other}");
                eprintln!("usage: nexusdb [--config <path>] [--version]");
                std::process::exit(2);
            }
        }
    }
    // 仅在默认路径时回退: ./config/nexusdb.toml 不存在 → ./nexusdb-test.toml (老 M2 验证)
    // 都不在就用内置默认 (stdfs + 全 facade 关闭)
    if !user_explicit && config_path == default_path && !config_path.exists() {
        let legacy = PathBuf::from("./nexusdb-test.toml");
        if legacy.exists() {
            eprintln!(
                "[nexusdb] WARN: {} not found, falling back to legacy {}",
                config_path.display(),
                legacy.display()
            );
            config_path = legacy;
        }
    }
    let (mut cfg, from_file) = match config::NexusConfig::load_or_default(&config_path) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("[nexusdb] config error: {e}");
            std::process::exit(1);
        }
    };
    eprintln!(
        "[nexusdb] Windows M2: config {} (from_file={from_file}, data={})",
        config_path.display(),
        cfg.storage.block_root.display()
    );
    if !from_file {
        // Linux defaults to io_uring.  Windows has no such backend, so the
        // absence of a config means the portable storage default rather than
        // an immediately rejected Linux-only default.
        cfg.storage.io_backend = "stdfs".to_string();
    }

    // 1.5 登记进程级路由配置 (与 Linux 相同; 否则 affinity/legacy 在 Windows 被静默忽略).
    {
        let policy = shard_manager::RoutingPolicy::parse(&cfg.storage.routing)
            .expect("validated storage.routing");
        let algorithm = shard_manager::HashAlgorithm::parse(&cfg.storage.hash_algorithm)
            .expect("validated storage.hash_algorithm");
        let routing = shard_manager::RoutingConfig {
            algorithm,
            policy,
            domain_depth: cfg.storage.routing_domain_depth,
            separator: cfg.storage.routing_separator,
        };
        if let Err(e) = shard_manager::set_active_routing(routing) {
            eprintln!("[nexusdb] routing config rejected: {e}");
            std::process::exit(1);
        }
    }

    // 2. 启动 ShardManager (io_backend = "stdfs" 走 std fs, 不依赖 io_uring)
    let io_backend = cfg.storage.io_backend().expect("validated backend");
    let total_workers = cfg.server.worker_count.max(1);
    let opts = ShardManagerOptions {
        num_shards: cfg.storage.num_shards,
        block_root: cfg.storage.block_root.clone(),
        create_if_missing: cfg.storage.create_if_missing,
        io_backend,
        io_config: storage::IoBackendConfig {
            backend: io_backend,
            ..Default::default()
        },
        chunk_cache_size: cfg.storage.chunk_cache_size,
        reply_bus_count: Some(total_workers.max(cfg.storage.num_shards)),
        wal_mode: storage::wal::WalMode::parse(&cfg.storage.wal_mode).unwrap_or_default(),
        page_size: cfg.storage.page_size().expect("validated page_size"),
    };
    let mgr = match ShardManager::open(opts) {
        Ok(m) => Arc::new(m),
        Err(e) => {
            eprintln!("[nexusdb] shard manager open failed: {e}");
            std::process::exit(1);
        }
    };

    // 3. 确保默认 db/table 存在
    ensure_catalog(&mgr, &cfg.storage.default_db, &cfg.storage.default_table);

    // 4. 启动 Binary 端口 (M2)
    let limits = KvLimits {
        max_key_bytes: cfg.server.max_key_bytes,
        max_value_bytes: cfg.server.max_value_bytes,
        // 单连接 prepared 语句注册表上限 (审计 P2: 防单连接 OOM 拖死 worker)
        max_prepared_stmts: 1024,
        // 单 worker 连接数上限 + 空闲连接回收 (审计 P2: 防连接无限堆积)
        max_connections_per_worker: 4096,
        idle_timeout_secs: 300,
    };
    let listen_addr: std::net::SocketAddr = cfg.server.listen_addr.parse().expect("validated addr");
    let binary_server = match NetworkServer::start(NetworkServerConfig {
        listen_addr,
        protocol: ProtocolKind::Binary,
        worker_count: total_workers,
        limits,
        shard_manager: mgr.clone(),
        default_db: cfg.storage.default_db.clone(),
        default_table: cfg.storage.default_table.clone(),
        auth_password: None,
    }) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[nexusdb] Binary server start failed: {e}");
            std::process::exit(1);
        }
    };
    eprintln!(
        "[nexusdb] Binary listening on {}",
        binary_server.local_addr()
    );

    // 5. 启动 RESP 端口 (M2)
    let resp_server = if !cfg.server.redis_addr.is_empty() {
        let resp_addr: std::net::SocketAddr =
            cfg.server.redis_addr.parse().expect("validated redis addr");
        let auth_password = if cfg.server.redis_password.is_empty() {
            None
        } else {
            Some(cfg.server.redis_password.clone())
        };
        match NetworkServer::start(NetworkServerConfig {
            listen_addr: resp_addr,
            protocol: ProtocolKind::Resp,
            worker_count: total_workers,
            limits,
            shard_manager: mgr.clone(),
            default_db: cfg.storage.default_db.clone(),
            default_table: cfg.storage.default_table.clone(),
            auth_password,
        }) {
            Ok(s) => {
                eprintln!("[nexusdb] RESP listening on {}", s.local_addr());
                Some(s)
            }
            Err(e) => {
                eprintln!("[nexusdb] RESP server start failed: {e}");
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    // 6. 等 Ctrl-C
    unsafe {
        let _ = SetConsoleCtrlHandler(Some(console_handler), 1);
    }
    eprintln!("[nexusdb] running (Ctrl-C to quit)");
    while !SHUTDOWN.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(200));
    }
    eprintln!("[nexusdb] shutdown requested");

    let _ = binary_server.shutdown();
    if let Some(s) = resp_server {
        let _ = s.shutdown();
    }
    match Arc::try_unwrap(mgr) {
        Ok(m) => {
            if let Err(e) = m.close() {
                eprintln!("[nexusdb] shard manager close failed: {e}");
            }
        }
        Err(_) => eprintln!("[nexusdb] shard manager still referenced after network shutdown"),
    }
    eprintln!("[nexusdb] shutdown complete");
}
