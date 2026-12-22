// Linux 服务器入口实现（从 main.rs 拆出）。
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use network::{KvLimits, NetworkServer, NetworkServerConfig, ProtocolKind};
use shard_manager::ShardManager;
use shard_manager::ShardManagerOptions;

use crate::cli_helpers::{ensure_catalog, map_worker_scale, warn_if_insecure_defaults};
use crate::{SHUTDOWN, on_signal};

pub(crate) fn run() {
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
