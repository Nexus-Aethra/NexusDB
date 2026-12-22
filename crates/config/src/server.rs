use serde::Deserialize;

/// ⭐ S4: pg_addr 缺省 (旧配置文件无此字段时兼容).
fn default_pg_addr() -> String {
    "127.0.0.1:5435".to_string()
}

/// ⭐ H1: http_addr 缺省 (用户拍板 6778, 避开 8080).
fn default_http_addr() -> String {
    "127.0.0.1:6778".to_string()
}

/// ⭐ ORM-B3: SQL 门面 worker 数缺省.
fn default_sql_worker_count() -> usize {
    1
}

/// worker_scale.max_workers 硬上限 (防止配置错误导致槽位/线程巨量分配).
pub const MAX_WORKERS_LIMIT: usize = 1024;

/// `[server.worker_scale]` worker 自动扩缩容配置.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct WorkerScaleConfig {
    /// 是否自动扩缩容. false 时 worker 数固定为 min (默认使用 worker_count).
    /// 兼容旧键名 enabled.
    #[serde(default = "default_auto", alias = "enabled")]
    pub auto: bool,
    /// 最小 worker 数; 0 = 使用 server.worker_count.
    pub min_workers: usize,
    /// 最大 worker 数; 0 = auto 时 min*4 (上限 1024), auto=false 时等于 min_workers.
    pub max_workers: usize,
    /// 每 worker 平均活跃连接高水位.
    pub high_watermark: usize,
    /// 每 worker 平均活跃连接低水位.
    pub low_watermark: usize,
    /// 每 worker 平均待回复队列高水位; 0 = 关闭该信号.
    pub pending_high_watermark: usize,
    pub scale_up_window_ms: u64,
    pub scale_down_idle_ms: u64,
    pub cooldown_ms: u64,
    pub tick_ms: u64,
    /// 新连接是否用 least-loaded 自适应分发.
    pub adaptive_lb: bool,
}

fn default_auto() -> bool {
    true
}

impl Default for WorkerScaleConfig {
    fn default() -> Self {
        Self {
            auto: true,
            min_workers: 0,
            max_workers: 0,
            high_watermark: 64,
            low_watermark: 16,
            pending_high_watermark: 1024,
            scale_up_window_ms: 1000,
            scale_down_idle_ms: 30_000,
            cooldown_ms: 1000,
            tick_ms: 200,
            adaptive_lb: true,
        }
    }
}

impl WorkerScaleConfig {
    /// 有效最小/最大 worker 数与合法性校验.
    pub fn effective_min(&self, worker_count: usize) -> usize {
        if self.min_workers == 0 {
            worker_count.max(1)
        } else {
            self.min_workers.max(1)
        }
    }

    pub fn effective_max(&self, worker_count: usize) -> usize {
        let min = self.effective_min(worker_count);
        if self.max_workers == 0 {
            if self.auto {
                min.saturating_mul(4).max(min).min(MAX_WORKERS_LIMIT)
            } else {
                min
            }
        } else {
            self.max_workers.max(1)
        }
    }

    pub fn validate(&self, worker_count: usize) -> Result<(), String> {
        let min = self.effective_min(worker_count);
        let max = self.effective_max(worker_count);
        if min > MAX_WORKERS_LIMIT {
            return Err(format!(
                "server.worker_scale.min_workers ({min}) must be <= {MAX_WORKERS_LIMIT}"
            ));
        }
        if self.max_workers > 0 && max < min {
            return Err(format!(
                "server.worker_scale.max_workers ({max}) must be >= min_workers ({min})"
            ));
        }
        if max > MAX_WORKERS_LIMIT {
            return Err(format!(
                "server.worker_scale.max_workers ({max}) must be <= {MAX_WORKERS_LIMIT}"
            ));
        }
        if self.tick_ms == 0 {
            return Err("server.worker_scale.tick_ms must be >= 1".to_string());
        }
        if self.high_watermark == 0 {
            return Err("server.worker_scale.high_watermark must be >= 1".to_string());
        }
        Ok(())
    }
}

/// `[server]` 网络服务配置.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// TCP 监听地址.
    pub listen_addr: String,
    /// epoll worker 线程数.
    /// auto=false 时为固定 worker 数; auto=true 且 min_workers=0 时作为最小 worker 数.
    pub worker_count: usize,
    /// worker 自动扩缩容配置 (缺省关闭, 固定 worker_count 个 worker).
    #[serde(default)]
    pub worker_scale: WorkerScaleConfig,
    /// RESP (Redis 兼容) 监听地址. 空字符串 = 禁用 RESP 门面.
    pub redis_addr: String,
    /// RESP AUTH 密码. 空字符串 = 不启用认证.
    pub redis_password: String,
    /// ⭐ Y2: SQL 门面监听地址 (MySQL wire protocol).
    /// 空字符串 = 禁用 SQL 门面.
    pub sql_addr: String,
    /// ⭐ S4: PostgreSQL wire 门面监听地址 (psql 直连).
    /// 空字符串 = 禁用; 默认 5435 (5432 留给系统 PG, 可改).
    #[serde(default = "default_pg_addr")]
    pub pg_addr: String,
    /// ⭐ Z2: SQL 门面登录密码 (mysql_native_password).
    /// 空字符串 = 免密 (任意用户名放行).
    pub sql_password: String,
    /// ⭐ ORM-B3: MySQL/PG 门面 worker 数 (默认 1; ORM 连接池并发场景可调
    /// 2-8 — 路由缓存已进程级共享, 多 worker 正确性成立).
    #[serde(default = "default_sql_worker_count")]
    pub sql_worker_count: usize,
    /// ⭐ H1: HTTP REST 门面监听地址. 空 = 禁用; 默认 6778 (避开 8080 撞车区).
    #[serde(default = "default_http_addr")]
    pub http_addr: String,
    /// ⭐ H1: CORS Access-Control-Allow-Origin (`*` 或具体 origin; 空 = 不发 CORS 头).
    #[serde(default)]
    pub http_cors_origin: String,
    /// ⭐ H1: REST Bearer token (空 = 免鉴权; /metrics 与 /v1/status 恒免).
    #[serde(default)]
    pub http_token: String,
    /// ⭐ F83: SQL 门面 TLS 证书 PEM 路径 (空 = 不启用 TLS, 明文). 两门面共用.
    #[serde(default)]
    pub tls_cert: String,
    /// ⭐ F83: SQL 门面 TLS 私钥 PEM 路径 (PKCS8/PKCS1/SEC1; 空 = 不启用).
    #[serde(default)]
    pub tls_key: String,
    /// key 长度上限 (字节). 超限请求在协议层拦截.
    pub max_key_bytes: usize,
    /// value 长度上限 (字节). ⭐ 大 value: 超过 inline 阈值 (~4000B) 的
    /// value 由存储层自动切溢出页 (单层间接), 上限 1MB.
    pub max_value_bytes: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        // ⚠️ 安全默认: 缺省只绑回环地址. 暴露到外网必须显式写 "0.0.0.0:PORT",
        // 且自行配置 redis_password / sql_password / http_token (缺省为空 = 免鉴权).
        Self {
            listen_addr: "127.0.0.1:5433".to_string(),
            worker_count: 2,
            worker_scale: WorkerScaleConfig::default(),
            redis_addr: "127.0.0.1:6379".to_string(),
            redis_password: String::new(),
            sql_addr: "127.0.0.1:5434".to_string(),
            pg_addr: default_pg_addr(),
            sql_password: String::new(),
            sql_worker_count: 1,
            http_addr: default_http_addr(),
            http_cors_origin: String::new(),
            http_token: String::new(),
            tls_cert: String::new(),
            tls_key: String::new(),
            max_key_bytes: 1024,
            max_value_bytes: 1024 * 1024,
        }
    }
}
