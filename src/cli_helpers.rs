// 服务器入口辅助函数（从 main.rs 拆出）。
use shard_manager::ShardManager;

/// ⚠️ 安全告警: 监听非回环地址 且 对应门面未配置口令 = 对外裸奔.
/// 启动时显式打印, 避免"开箱即用即无认证"被静默忽略.
#[cfg(target_os = "linux")]
pub(crate) fn warn_if_insecure_defaults(cfg: &config::NexusConfig) {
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
pub(crate) fn map_worker_scale(cfg: &config::WorkerScaleConfig) -> network::WorkerScaleConfig {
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

/// 启动时确保默认 db/table 存在. "already exists" 类错误视为成功 (幂等).
pub(crate) fn ensure_catalog(mgr: &ShardManager, db: &str, table: &str) {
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
