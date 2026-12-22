//! 路由模式守卫: 防止切换路由配置后既有数据变成孤儿.
//!
//! ## 为什么需要守卫
//!
//! 路由是纯函数 `(db, table, key, num_shards, cfg) → shard_id`, **不落盘**.
//! 同一行数据始终留在它最初写入的 shard 上; 一旦 `num_shards` 或 `RoutingConfig`
//! 改变, 新路由会指向别的 shard, 于是旧行变成"查不到但还占空间"的孤儿.
//!
//! 这不能靠"切换后自动迁移"解决 —— 迁移需要全量扫描 + 逐行重写, 是独立的
//! 离线任务. 因此这里的选择是:**显式拒绝启动**, 而不是让用户面对"数据丢了"
//! 这种最难排查的故障.
//!
//! ## 标记文件
//!
//! 数据根目录下写 `route.mode`, 内容是稳定文本:
//! ```text
//! v1
//! hash=fnv1a64
//! policy=affinity
//! domain_depth=2
//! separator=58
//! num_shards=6
//! ```
//! 首次启动 (无标记) 时按当前配置写入; 后续启动比对, 不一致则返回明确错误.

use std::path::Path;

use crate::router::{HashAlgorithm, RoutingConfig, RoutingPolicy};

/// 标记文件名 (放在 block_root 下).
pub const ROUTE_MODE_FILE: &str = "route.mode";

/// 标记格式版本. 变更格式时递增, 旧版本按"无法识别"显式报错.
const FORMAT_VERSION: &str = "v1";

/// 守卫错误: 全部是显式拒绝, 无静默降级.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RouteGuardError {
    /// 标记文件与当前配置不一致 (模式 / 域参数 / shard 数).
    #[error(
        "routing configuration mismatch: existing data was written with {existing}; \
         current config is {current}. Refusing to start: changing routing makes existing \
         rows unreachable (they stay on their original shards). Either restore the previous \
         configuration, or point block_root at a fresh directory."
    )]
    Mismatch { existing: String, current: String },
    /// 标记文件存在但内容无法解析.
    #[error("route mode file {path} is unreadable or corrupt: {reason}")]
    Corrupt { path: String, reason: String },
    /// 旧版本遗留目录 (有分片数据但无标记文件) 用新算法启动.
    ///
    /// 旧数据是按标准库 SipHash-1-3 路由写入的. 若按新算法启动, 磁盘上的行
    /// 仍留在原 shard, 而路由指向别处 —— 所有既有数据变成孤儿.
    #[error(
        "directory {path} already contains shard data but has no route.mode marker. \
         This looks like a data directory written by an older version, which routed with \
         legacy SipHash-1-3. Current config is {current}. Refusing to start: routing with \
         a different algorithm would make every existing row unreachable. \
         Set storage.hash_algorithm = \"legacy-siphash13\" to keep reading this directory, \
         or point block_root at a fresh directory."
    )]
    LegacyDirectory { path: String, current: String },
    /// 文件 IO 失败.
    #[error("route mode file {path} io error: {reason}")]
    Io { path: String, reason: String },
}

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

    fn to_file_text(self) -> String {
        format!(
            "{FORMAT_VERSION}\nhash={}\npolicy={}\ndomain_depth={}\nseparator={}\nnum_shards={}\n",
            self.config.algorithm.as_str(),
            self.config.policy.as_str(),
            self.config.domain_depth,
            self.config.separator,
            self.num_shards
        )
    }

    fn parse(text: &str) -> Result<Self, String> {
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

/// 判定目录中是否已有分片数据 (即"旧版本遗留目录").
///
/// 按现有布局, 每个 shard 一个 `shard_{N}/` 子目录. 只要出现任意一个,
/// 就说明这个目录已被写入过数据, 不能当作全新目录处理.
fn has_existing_shard_data(block_root: &Path) -> Result<bool, RouteGuardError> {
    match std::fs::read_dir(block_root) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|e| RouteGuardError::Io {
                    path: block_root.display().to_string(),
                    reason: e.to_string(),
                })?;
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with("shard_"))
                {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(RouteGuardError::Io {
            path: block_root.display().to_string(),
            reason: e.to_string(),
        }),
    }
}

/// 写入标记文件 (含目录创建).
fn write_marker(
    block_root: &Path,
    path: &Path,
    identity: RouteIdentity,
) -> Result<(), RouteGuardError> {
    std::fs::create_dir_all(block_root).map_err(|e| RouteGuardError::Io {
        path: block_root.display().to_string(),
        reason: e.to_string(),
    })?;
    let tmp = block_root.join(format!(".route.mode.{}.tmp", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let write_result = (|| {
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp)
            .map_err(|e| RouteGuardError::Io {
                path: tmp.display().to_string(),
                reason: e.to_string(),
            })?;
        file.write_all(identity.to_file_text().as_bytes())
            .map_err(|e| RouteGuardError::Io {
                path: tmp.display().to_string(),
                reason: e.to_string(),
            })?;
        file.sync_all().map_err(|e| RouteGuardError::Io {
            path: tmp.display().to_string(),
            reason: e.to_string(),
        })?;
        std::fs::rename(&tmp, path).map_err(|e| RouteGuardError::Io {
            path: path.display().to_string(),
            reason: e.to_string(),
        })
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    write_result
}

/// 校验 (或首次写入) 数据目录的路由身份.
///
/// - 目录无标记: 写入当前身份并返回 `Ok(())` (全新数据目录).
/// - 标记与当前一致: 返回 `Ok(())`.
/// - 标记不一致: 返回 [`RouteGuardError::Mismatch`] — 调用方必须中止启动.
///
/// `create` 为 false 时不会创建目录 (测试 / 只读检查用); 目录不存在且不创建时
/// 视为全新目录, 不写标记.
pub fn guard_route_identity(
    block_root: &Path,
    identity: RouteIdentity,
    create: bool,
) -> Result<(), RouteGuardError> {
    let path = block_root.join(ROUTE_MODE_FILE);
    let path_str = path.display().to_string();

    match std::fs::read_to_string(&path) {
        Ok(text) => {
            let existing =
                RouteIdentity::parse(&text).map_err(|reason| RouteGuardError::Corrupt {
                    path: path_str.clone(),
                    reason,
                })?;
            if existing == identity {
                Ok(())
            } else {
                Err(RouteGuardError::Mismatch {
                    existing: existing.describe(),
                    current: identity.describe(),
                })
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // ⚠️ 无标记文件有两种截然不同的情况, 必须区分:
            //
            //  1. 全新目录 (无数据)      → 按当前配置写入标记
            //  2. 旧版本遗留目录 (有数据) → 数据是按 legacy SipHash-1-3 路由写入的
            //
            // 若把第 2 种也当成全新目录写入当前算法, 磁盘上的行仍按旧算法分布,
            // 而新路由指向别处 —— **所有既有数据立即变成孤儿且没有任何告警**.
            // 这正是本守卫要防止的故障, 因此这里必须显式拒绝.
            // create 只控制"是否允许建目录/写标记", 不能绕过旧数据检测.
            // 否则 create_if_missing=false 会让旧目录静默按新算法启动.
            let has_data = has_existing_shard_data(block_root)?;
            if has_data {
                // 旧目录: 只有显式声明 legacy 算法才放行
                if identity.config.algorithm == HashAlgorithm::LegacySipHash13 {
                    if create {
                        write_marker(block_root, &path, identity)?;
                    }
                    return Ok(());
                }
                return Err(RouteGuardError::LegacyDirectory {
                    path: block_root.display().to_string(),
                    current: identity.describe(),
                });
            }
            if !create {
                return Ok(());
            }
            write_marker(block_root, &path, identity)
        }
        Err(e) => Err(RouteGuardError::Io {
            path: path_str,
            reason: e.to_string(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "nx-route-guard-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&p);
        p
    }

    #[test]
    fn first_start_writes_marker_then_accepts_same_identity() {
        let dir = tmpdir("same");
        let id = RouteIdentity::new(RoutingConfig::affinity(2), 6);
        guard_route_identity(&dir, id, true).expect("首次应写入标记");
        guard_route_identity(&dir, id, true).expect("相同配置应放行");
        let text = std::fs::read_to_string(dir.join(ROUTE_MODE_FILE)).unwrap();
        assert!(text.contains("policy=affinity"));
        assert!(text.contains("num_shards=6"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn policy_change_is_rejected() {
        let dir = tmpdir("policy");
        guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true).unwrap();
        let err = guard_route_identity(
            &dir,
            RouteIdentity::new(RoutingConfig::affinity(2), 6),
            true,
        )
        .expect_err("切换模式必须被拒绝");
        match err {
            RouteGuardError::Mismatch { existing, current } => {
                assert!(existing.contains("policy=hash"));
                assert!(current.contains("policy=affinity"));
            }
            other => panic!("期望 Mismatch, 实际 {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shard_count_change_is_rejected() {
        let dir = tmpdir("shards");
        let id = RouteIdentity::new(RoutingConfig::hash(), 6);
        guard_route_identity(&dir, id, true).unwrap();
        let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 8), true)
            .expect_err("改 shard 数必须被拒绝");
        assert!(matches!(err, RouteGuardError::Mismatch { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn domain_depth_change_is_rejected() {
        let dir = tmpdir("depth");
        guard_route_identity(
            &dir,
            RouteIdentity::new(RoutingConfig::affinity(2), 6),
            true,
        )
        .unwrap();
        let err = guard_route_identity(
            &dir,
            RouteIdentity::new(RoutingConfig::affinity(1), 6),
            true,
        )
        .expect_err("改域深度必须被拒绝");
        assert!(matches!(err, RouteGuardError::Mismatch { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hash_algorithm_change_is_rejected() {
        // 算法变更会让所有既有行不可达 —— 必须被挡住, 与改 shard 数同级.
        let dir = tmpdir("algo");
        guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::legacy(), 6), true).unwrap();
        let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true)
            .expect_err("切换哈希算法必须被拒绝");
        match err {
            RouteGuardError::Mismatch { existing, current } => {
                assert!(existing.contains("hash=legacy-siphash13"), "{existing}");
                assert!(current.contains("hash=fnv1a64"), "{current}");
            }
            other => panic!("期望 Mismatch, 实际 {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_marker_without_hash_line_is_read_as_legacy() {
        // 旧版标记文件没有 hash= 行, 那时用的是 SipHash-1-3.
        // 缺失时应解释为 Legacy, 而不是默认成 fnv1a64 (否则老数据全变孤儿).
        let dir = tmpdir("legacy-marker");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(ROUTE_MODE_FILE),
            "v1\npolicy=hash\ndomain_depth=2\nseparator=58\nnum_shards=6\n",
        )
        .unwrap();
        // 以 Legacy 身份启动应被接受
        guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::legacy(), 6), true)
            .expect("旧标记应被识别为 legacy");
        // 以 fnv1a64 身份启动应被拒绝
        let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true)
            .expect_err("旧数据目录不能直接用新算法启动");
        assert!(matches!(err, RouteGuardError::Mismatch { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_directory_without_marker_is_rejected_for_new_algorithm() {
        // 最关键的安全场景: 旧版本目录 (有 shard_N 但无标记) 用新算法启动
        // 必须被拒绝 —— 否则所有既有行静默变成孤儿.
        let dir = tmpdir("legacy-dir");
        std::fs::create_dir_all(dir.join("shard_0")).unwrap();
        std::fs::write(dir.join("shard_0").join("page.mate"), b"x").unwrap();

        let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), true)
            .expect_err("旧目录用新算法必须被拒绝");
        match err {
            RouteGuardError::LegacyDirectory { path, current } => {
                assert!(path.contains("legacy-dir"), "{path}");
                assert!(current.contains("hash=fnv1a64"), "{current}");
            }
            other => panic!("期望 LegacyDirectory, 实际 {other:?}"),
        }
        // 拒绝时不得写入标记 (否则下次启动会被误认为已确认)
        assert!(
            !dir.join(ROUTE_MODE_FILE).exists(),
            "拒绝时不应写入标记文件"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_directory_is_rejected_even_when_create_is_false() {
        // create_if_missing=false 不能绕过旧数据目录保护.
        let dir = tmpdir("legacy-nocreate");
        std::fs::create_dir_all(dir.join("shard_0")).unwrap();
        let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), false)
            .expect_err("只读打开旧目录也必须拒绝新算法");
        assert!(matches!(err, RouteGuardError::LegacyDirectory { .. }));
        assert!(!dir.join(ROUTE_MODE_FILE).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_directory_is_accepted_with_legacy_algorithm() {
        // 显式声明 legacy 算法时应放行, 并写入标记.
        let dir = tmpdir("legacy-ok");
        std::fs::create_dir_all(dir.join("shard_0")).unwrap();

        guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::legacy(), 2), true)
            .expect("legacy 算法应能读旧目录");
        let text = std::fs::read_to_string(dir.join(ROUTE_MODE_FILE)).unwrap();
        assert!(text.contains("hash=legacy-siphash13"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn truly_empty_directory_accepts_current_algorithm() {
        // 全新目录 (连 shard_N 都没有) 应按当前算法写入标记.
        let dir = tmpdir("fresh");
        guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), true)
            .expect("全新目录应放行");
        let text = std::fs::read_to_string(dir.join(ROUTE_MODE_FILE)).unwrap();
        assert!(text.contains("hash=fnv1a64"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn duplicate_marker_fields_are_rejected() {
        let text = "v1\nhash=fnv1a64\nhash=legacy-siphash13\npolicy=hash\ndomain_depth=2\nseparator=58\nnum_shards=6\n";
        let err = RouteIdentity::parse(text).expect_err("重复字段必须报错");
        assert!(err.contains("duplicate field hash"), "{err}");
    }

    #[test]
    fn corrupt_marker_is_reported_not_ignored() {
        let dir = tmpdir("corrupt");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(ROUTE_MODE_FILE), "garbage without version\n").unwrap();
        let err = guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 6), true)
            .expect_err("损坏标记必须报错");
        assert!(matches!(err, RouteGuardError::Corrupt { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn no_marker_and_no_create_leaves_directory_untouched() {
        let dir = tmpdir("nocreate");
        guard_route_identity(&dir, RouteIdentity::new(RoutingConfig::hash(), 2), false)
            .expect("只读检查不应失败");
        assert!(!dir.exists(), "create=false 时不应建目录");
    }

    #[test]
    fn marker_roundtrips_through_text() {
        for cfg in [
            RoutingConfig::hash(),
            RoutingConfig::affinity(1),
            RoutingConfig::affinity(3),
        ] {
            let id = RouteIdentity::new(cfg, 5);
            let parsed = RouteIdentity::parse(&id.to_file_text()).unwrap();
            assert_eq!(parsed, id);
        }
    }
}
