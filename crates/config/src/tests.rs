use std::path::Path;

use super::*;

#[test]
fn full_toml_parses() {
    let text = r#"
[server]
listen_addr = "127.0.0.1:9999"
worker_count = 4

[storage]
block_root = "/tmp/nx"
num_shards = 8
io_backend = "stdfs"
chunk_cache_size = 32
create_if_missing = false
default_db = "app"
default_table = "kv"

[log]
level = "debug"
dir = ""
buffer_kb = 128
flush_interval_ms = 100
stderr = false
"#;
    let cfg: NexusConfig = toml::from_str(text).unwrap();
    cfg.validate().unwrap();
    assert_eq!(cfg.server.listen_addr, "127.0.0.1:9999");
    assert_eq!(cfg.server.worker_count, 4);
    assert_eq!(cfg.storage.num_shards, 8);
    assert!(matches!(
        cfg.storage.io_backend().unwrap(),
        storage::IoBackend::StdFs
    ));
    assert!(!cfg.storage.create_if_missing);
    assert_eq!(cfg.log.level, "debug");
    assert_eq!(cfg.log.buffer_kb, 128);
    assert!(!cfg.log.stderr);
}

#[test]
fn partial_toml_falls_back_to_defaults() {
    let text = r#"
[storage]
num_shards = 2
"#;
    let cfg: NexusConfig = toml::from_str(text).unwrap();
    cfg.validate().unwrap();
    assert_eq!(cfg.storage.num_shards, 2);
    // 其余字段用默认值 —— 监听地址缺省绑回环 (安全默认, 见 ServerConfig::default)
    assert_eq!(cfg.server.listen_addr, "127.0.0.1:5433");
    assert_eq!(cfg.storage.io_backend, "io_uring");
    assert_eq!(cfg.log.level, "info");
}

#[test]
fn page_size_default_and_validation() {
    let cfg = NexusConfig::default();
    assert_eq!(cfg.storage.page_size, 16384);
    assert_eq!(cfg.storage.page_size().unwrap(), 16384);
    cfg.validate().unwrap();

    for page_size in storage::SUPPORTED_PAGE_SIZES {
        let mut valid = cfg.clone();
        valid.storage.page_size = *page_size;
        valid.validate().unwrap();
    }

    let mut bad = cfg.clone();
    bad.storage.page_size = 12 * 1024;
    let err = bad.validate().unwrap_err();
    assert!(err.contains("unsupported"), "{err}");
}

#[test]
fn routing_defaults_and_validation() {
    let cfg = NexusConfig::default();
    assert_eq!(cfg.storage.hash_algorithm, "fnv1a64");
    assert_eq!(cfg.storage.routing, "hash");
    assert_eq!(cfg.storage.routing_domain_depth, 2);
    assert_eq!(cfg.storage.routing_separator, b':');
    cfg.validate().unwrap();

    // affinity 合法
    let mut aff = cfg.clone();
    aff.storage.routing = "affinity".to_string();
    aff.validate().unwrap();

    // legacy 算法合法 (旧数据目录用)
    let mut legacy = cfg.clone();
    legacy.storage.hash_algorithm = "legacy-siphash13".to_string();
    legacy.validate().unwrap();

    // 未知模式显式报错, 不静默降级为 hash
    let mut bad_mode = cfg.clone();
    bad_mode.storage.routing = "consistent".to_string();
    let err = bad_mode.validate().unwrap_err();
    assert!(err.contains("storage.routing invalid"), "{err}");

    // 未知算法同样显式报错
    let mut bad_algo = cfg.clone();
    bad_algo.storage.hash_algorithm = "murmur".to_string();
    let err = bad_algo.validate().unwrap_err();
    assert!(err.contains("storage.hash_algorithm invalid"), "{err}");

    // 域深度 0 非法
    let mut bad_depth = cfg.clone();
    bad_depth.storage.routing_domain_depth = 0;
    let err = bad_depth.validate().unwrap_err();
    assert!(err.contains("routing_domain_depth"), "{err}");
}

#[test]
fn routing_parses_from_toml() {
    let text = r#"
[storage]
routing = "affinity"
routing_domain_depth = 3
routing_separator = 47
hash_algorithm = "fnv1a64"
"#;
    let cfg: NexusConfig = toml::from_str(text).unwrap();
    assert_eq!(cfg.storage.routing, "affinity");
    assert_eq!(cfg.storage.routing_domain_depth, 3);
    assert_eq!(cfg.storage.routing_separator, b'/');
    cfg.validate().unwrap();
}

#[test]
fn invalid_io_backend_rejected() {
    let text = r#"
[storage]
io_backend = "epoll"
"#;
    let cfg: NexusConfig = toml::from_str(text).unwrap();
    assert!(cfg.validate().is_err());
}

#[test]
fn invalid_level_rejected() {
    let text = r#"
[log]
level = "verbose"
"#;
    let cfg: NexusConfig = toml::from_str(text).unwrap();
    assert!(cfg.validate().is_err());
}

#[test]
fn worker_scale_toml_and_validation() {
    let text = r#"
[server]
worker_count = 2

[server.worker_scale]
auto = true
min_workers = 2
max_workers = 8
high_watermark = 32
low_watermark = 8
pending_high_watermark = 512
scale_up_window_ms = 500
scale_down_idle_ms = 5000
cooldown_ms = 250
tick_ms = 50
adaptive_lb = false
"#;
    let cfg: NexusConfig = toml::from_str(text).unwrap();
    cfg.validate().unwrap();
    let ws = &cfg.server.worker_scale;
    assert!(ws.auto);
    assert_eq!(ws.min_workers, 2);
    assert_eq!(ws.max_workers, 8);
    assert_eq!(ws.high_watermark, 32);
    assert_eq!(ws.low_watermark, 8);
    assert_eq!(ws.pending_high_watermark, 512);
    assert_eq!(ws.scale_up_window_ms, 500);
    assert_eq!(ws.scale_down_idle_ms, 5000);
    assert_eq!(ws.cooldown_ms, 250);
    assert_eq!(ws.tick_ms, 50);
    assert!(!ws.adaptive_lb);

    // 缺省: 自动扩缩容开启; min 回落 worker_count, max 自动推导为 min*4
    let def = NexusConfig::default();
    assert!(def.server.worker_scale.auto);
    assert_eq!(
        def.server
            .worker_scale
            .effective_min(def.server.worker_count),
        2
    );
    assert_eq!(
        def.server
            .worker_scale
            .effective_max(def.server.worker_count),
        8
    );
    // 关闭 auto 时 max 回落到 min (固定池)
    let mut fixed = def.clone();
    fixed.server.worker_scale.auto = false;
    assert_eq!(
        fixed
            .server
            .worker_scale
            .effective_max(fixed.server.worker_count),
        2
    );
    // 旧键名 enabled 仍兼容解析
    let legacy: NexusConfig = toml::from_str("[server.worker_scale]\nenabled = false\n").unwrap();
    assert!(!legacy.server.worker_scale.auto);

    let mut bad = cfg.clone();
    bad.server.worker_scale.max_workers = 1;
    let err = bad.validate().unwrap_err();
    assert!(err.contains("max_workers"), "{err}");

    let mut bad_tick = cfg.clone();
    bad_tick.server.worker_scale.tick_ms = 0;
    assert!(bad_tick.validate().is_err());

    let mut too_many = cfg.clone();
    too_many.server.worker_scale.max_workers = 100_000;
    let err = too_many.validate().unwrap_err();
    assert!(err.contains("1024"), "{err}");
}

#[test]
fn missing_file_returns_default() {
    let (cfg, from_file) =
        NexusConfig::load_or_default(Path::new("/nonexistent/nexusdb.toml")).unwrap();
    assert!(!from_file);
    assert_eq!(cfg.storage.num_shards, 6);
}

#[test]
fn load_from_real_file() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("n.toml");
    std::fs::write(&path, "[server]\nlisten_addr = \"127.0.0.1:0\"\n").unwrap();
    let (cfg, from_file) = NexusConfig::load_or_default(&path).unwrap();
    assert!(from_file);
    assert_eq!(cfg.server.listen_addr, "127.0.0.1:0");
}
