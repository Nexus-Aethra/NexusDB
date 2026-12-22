use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) fn backup_sidecar(mate_path: &Path) -> PathBuf {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut s = mate_path.as_os_str().to_os_string();
    s.push(format!(".pre-fixup-{ts}.bak"));
    PathBuf::from(s)
}
