use crate::router::{HashAlgorithm, RoutingConfig, RoutingPolicy};

const FORMAT_VERSION: &str = "v1";

/// 已持久化的路由身份: 决定"哪些行在哪个 shard"的全部输入.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteIdentity {
    pub config: RoutingConfig,
    pub num_shards: usize,
}

impl RouteIdentity {
    pub fn new(config: RoutingConfig, num_shards: usize) -> Self {
        Self { config, num_shards }
    }

    /// 稳定的单行摘要 (用于错误信息与标记文件).
    pub fn describe(&self) -> String {
        format!(
            "hash={}, policy={}, domain_depth={}, separator={}, num_shards={}",
            self.config.algorithm.as_str(),
            self.config.policy.as_str(),
            self.config.domain_depth,
            self.config.separator,
            self.num_shards
        )
    }

    pub(super) fn to_file_text(self) -> String {
        format!(
            "{FORMAT_VERSION}\nhash={}\npolicy={}\ndomain_depth={}\nseparator={}\nnum_shards={}\n",
            self.config.algorithm.as_str(),
            self.config.policy.as_str(),
            self.config.domain_depth,
            self.config.separator,
            self.num_shards
        )
    }

    pub(super) fn parse(text: &str) -> Result<Self, String> {
        let mut algorithm: Option<HashAlgorithm> = None;
        let mut policy: Option<RoutingPolicy> = None;
        let mut domain_depth: Option<u8> = None;
        let mut separator: Option<u8> = None;
        let mut num_shards: Option<usize> = None;
        let mut saw_version = false;

        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            if line == FORMAT_VERSION {
                saw_version = true;
                continue;
            }
            let Some((k, v)) = line.split_once('=') else {
                return Err(format!("malformed line {line:?}"));
            };
            let v = v.trim();
            match k.trim() {
                "hash" => {
                    if algorithm.is_some() {
                        return Err("duplicate field hash".to_string());
                    }
                    algorithm =
                        Some(HashAlgorithm::parse(v).ok_or_else(|| format!("unknown hash {v:?}"))?);
                }
                "policy" => {
                    if policy.is_some() {
                        return Err("duplicate field policy".to_string());
                    }
                    policy = Some(
                        RoutingPolicy::parse(v).ok_or_else(|| format!("unknown policy {v:?}"))?,
                    );
                }
                "domain_depth" => {
                    if domain_depth.is_some() {
                        return Err("duplicate field domain_depth".to_string());
                    }
                    domain_depth = Some(
                        v.parse::<u8>()
                            .map_err(|e| format!("domain_depth {v:?}: {e}"))?,
                    );
                }
                "separator" => {
                    if separator.is_some() {
                        return Err("duplicate field separator".to_string());
                    }
                    separator = Some(
                        v.parse::<u8>()
                            .map_err(|e| format!("separator {v:?}: {e}"))?,
                    );
                }
                "num_shards" => {
                    if num_shards.is_some() {
                        return Err("duplicate field num_shards".to_string());
                    }
                    num_shards = Some(
                        v.parse::<usize>()
                            .map_err(|e| format!("num_shards {v:?}: {e}"))?,
                    );
                }
                other => return Err(format!("unknown field {other:?}")),
            }
        }

        if !saw_version {
            return Err(format!("missing format version line {FORMAT_VERSION:?}"));
        }
        Ok(Self {
            config: RoutingConfig {
                // 旧版标记文件没有 hash 行: 那时用的是标准库 SipHash-1-3.
                // 缺失时按 Legacy 解释, 保证老数据目录仍能被正确识别.
                algorithm: algorithm.unwrap_or(HashAlgorithm::LegacySipHash13),
                policy: policy.ok_or("missing policy")?,
                domain_depth: domain_depth.ok_or("missing domain_depth")?,
                separator: separator.ok_or("missing separator")?,
            },
            num_shards: num_shards.ok_or("missing num_shards")?,
        })
    }
}
