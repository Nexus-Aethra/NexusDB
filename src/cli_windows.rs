// Windows 服务器入口实现（从 main.rs 拆出）。
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::cli_helpers::ensure_catalog;
use crate::{SHUTDOWN, console_handler};

pub(crate) fn run() {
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
