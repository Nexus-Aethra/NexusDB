use std::path::Path;

use super::error::RouteGuardError;
use super::identity::RouteIdentity;

/// 判定目录中是否已有分片数据 (即"旧版本遗留目录").
///
/// 按现有布局, 每个 shard 一个 `shard_{N}/` 子目录. 只要出现任意一个,
/// 就说明这个目录已被写入过数据, 不能当作全新目录处理.
pub(super) fn has_existing_shard_data(block_root: &Path) -> Result<bool, RouteGuardError> {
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
pub(super) fn write_marker(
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
