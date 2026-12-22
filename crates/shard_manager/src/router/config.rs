// =====================================================================
// 路由配置
// =====================================================================

/// 哈希算法标识: 写进路由标记文件, 算法变更时必须能被守卫发现.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HashAlgorithm {
    /// 自制 FNV-1a 64 位 (当前默认).
    #[default]
    Fnv1a64,
    /// 历史实现: 标准库 `DefaultHasher` (SipHash-1-3).
    ///
    /// **仅供读取旧数据目录** —— 该算法标准库明确不保证跨版本稳定,
    /// 因此新数据不得再用它.
    LegacySipHash13,
}

impl HashAlgorithm {
    /// 配置字符串 → 算法.
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "fnv1a64" | "fnv1a" => Some(Self::Fnv1a64),
            "legacy-siphash13" | "siphash13" => Some(Self::LegacySipHash13),
            _ => None,
        }
    }

    /// 稳定的持久化名.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fnv1a64 => "fnv1a64",
            Self::LegacySipHash13 => "legacy-siphash13",
        }
    }
}

/// 路由模式: 决定 key 如何映射到 shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RoutingPolicy {
    /// 全量哈希 (默认). 点查均匀分布, 无域内局部性.
    #[default]
    Hash,
    /// 域亲和: 按 key 前缀选 shard, 同域 key 共位.
    ///
    /// 域 = key 的前 domain_depth 个分隔段 (默认 ':' 分隔).
    /// 例 depth=2: `person:1000:name` 与 `person:1000:age` 同域.
    Affinity,
}

impl RoutingPolicy {
    /// 配置字符串 → 策略. 未知值返回 None (调用方须显式报错, 不静默降级).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "hash" => Some(Self::Hash),
            "affinity" => Some(Self::Affinity),
            _ => None,
        }
    }

    /// 稳定的持久化名 (写入路由标记文件用).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hash => "hash",
            Self::Affinity => "affinity",
        }
    }
}

/// 完整路由配置: 算法 + 模式 + 域切分参数.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoutingConfig {
    /// 哈希算法. 变更会让所有既有行不可达, 由守卫挡住.
    pub algorithm: HashAlgorithm,
    pub policy: RoutingPolicy,
    /// 域前缀段数 (仅 Affinity 生效). 1 = 第一段, 2 = 前两段.
    pub domain_depth: u8,
    /// 域分隔字节 (仅 Affinity 生效).
    pub separator: u8,
}

impl Default for RoutingConfig {
    fn default() -> Self {
        Self {
            algorithm: HashAlgorithm::Fnv1a64,
            policy: RoutingPolicy::Hash,
            domain_depth: 2,
            separator: b':',
        }
    }
}

impl RoutingConfig {
    /// 构造哈希配置 (当前默认算法).
    pub fn hash() -> Self {
        Self::default()
    }

    /// 构造亲和配置.
    pub fn affinity(domain_depth: u8) -> Self {
        Self {
            policy: RoutingPolicy::Affinity,
            domain_depth: domain_depth.max(1),
            ..Self::default()
        }
    }

    /// 读取旧数据目录用的历史配置 (标准库 SipHash-1-3).
    pub fn legacy() -> Self {
        Self {
            algorithm: HashAlgorithm::LegacySipHash13,
            ..Self::default()
        }
    }

    /// 提取 key 的域前缀字节 (不含结尾分隔符).
    ///
    /// 段数不足 domain_depth 时返回整条 key —— 短 key 自成一域, 不会与
    /// 更长的同前缀 key 混在一起, 也不会 panic.
    pub fn domain_of<'a>(&self, key: &'a [u8]) -> &'a [u8] {
        let want = self.domain_depth as usize;
        let mut seen = 0usize;
        for (i, &b) in key.iter().enumerate() {
            if b == self.separator {
                seen += 1;
                if seen == want {
                    return &key[..i];
                }
            }
        }
        key
    }
}
