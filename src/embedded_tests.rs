use super::*;

fn has_segment_store(root: &std::path::Path) -> bool {
    fn walk(dir: &std::path::Path) -> bool {
        let Ok(rd) = std::fs::read_dir(dir) else {
            return false;
        };
        for ent in rd.flatten() {
            let path = ent.path();
            if !path.is_dir() {
                continue;
            }
            if ent.file_name() == "segments"
                && let Ok(sub) = std::fs::read_dir(&path)
            {
                for s in sub.flatten() {
                    if s.file_name().to_string_lossy().starts_with("db_")
                        && s.path().join("handles").join("handle.base").exists()
                    {
                        return true;
                    }
                }
            }
            if walk(&path) {
                return true;
            }
        }
        false
    }
    walk(root)
}

mod async_api;
mod kv_roundtrip;
mod page_size;
mod scan_basic;
mod scan_range;
mod typed_values;
