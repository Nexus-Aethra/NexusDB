use std::path::Path;

use crate::router::HashAlgorithm;

use super::ROUTE_MODE_FILE;
use super::error::RouteGuardError;
use super::fs_ops::{has_existing_shard_data, write_marker};
use super::identity::RouteIdentity;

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
