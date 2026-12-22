use crate::engine::StorageEngine;

impl StorageEngine {
    /// ⭐ M3-1: 近似行数估计 (CBO 连接顺序/访问路径用; None = 无记录, 视为未知/小表).
    pub fn estimate_row_count(&self, db: &str, table: &str) -> Option<u64> {
        self.row_counts
            .get(&(db.to_string(), table.to_string()))
            .copied()
    }

    /// ⭐ M3-4: 索引列近似 distinct 基数 (CBO 选择度; None = 无记录, 视为未知).
    pub fn estimate_distinct(&self, db: &str, table: &str, iid: u32) -> Option<u64> {
        self.distinct_counts
            .get(&(db.to_string(), table.to_string(), iid))
            .copied()
    }

    /// ⭐ M3-5: 索引列 (min, max) 有序字节 (值序比较; 范围选择度/直方图基础; None = 无记录).
    pub fn estimate_range(&self, db: &str, table: &str, iid: u32) -> Option<(Vec<u8>, Vec<u8>)> {
        self.range_counts
            .get(&(db.to_string(), table.to_string(), iid))
            .cloned()
    }

    /// ⭐ M3-1b: 持久化 CBO 统计 (row + distinct + range) 到 stats.bin (best-effort).
    pub(crate) fn save_stats(&self) {
        use std::io::Write;
        let Ok(mut f) = std::fs::File::create(&self.stats_path) else {
            return;
        };
        let _ = f.write_all(b"NXTST1");
        // row_counts
        let _ = f.write_all(&(self.row_counts.len() as u32).to_le_bytes());
        for ((db, table), n) in &self.row_counts {
            let _ = f.write_all(&(db.len() as u16).to_le_bytes());
            let _ = f.write_all(db.as_bytes());
            let _ = f.write_all(&(table.len() as u16).to_le_bytes());
            let _ = f.write_all(table.as_bytes());
            let _ = f.write_all(&n.to_le_bytes());
        }
        // distinct_counts
        let _ = f.write_all(&(self.distinct_counts.len() as u32).to_le_bytes());
        for ((db, table, iid), n) in &self.distinct_counts {
            let _ = f.write_all(&(db.len() as u16).to_le_bytes());
            let _ = f.write_all(db.as_bytes());
            let _ = f.write_all(&(table.len() as u16).to_le_bytes());
            let _ = f.write_all(table.as_bytes());
            let _ = f.write_all(&iid.to_le_bytes());
            let _ = f.write_all(&n.to_le_bytes());
        }
        // range_counts (min/max)
        let _ = f.write_all(&(self.range_counts.len() as u32).to_le_bytes());
        for ((db, table, iid), (lo, hi)) in &self.range_counts {
            let _ = f.write_all(&(db.len() as u16).to_le_bytes());
            let _ = f.write_all(db.as_bytes());
            let _ = f.write_all(&(table.len() as u16).to_le_bytes());
            let _ = f.write_all(table.as_bytes());
            let _ = f.write_all(&iid.to_le_bytes());
            let _ = f.write_all(&(lo.len() as u16).to_le_bytes());
            let _ = f.write_all(lo);
            let _ = f.write_all(&(hi.len() as u16).to_le_bytes());
            let _ = f.write_all(hi);
        }
    }

    /// ⭐ M3-1b: 加载 stats.bin (open 时; 缺失/损坏 → 空统计, 无碍).
    pub(crate) fn load_stats(&mut self) {
        use std::io::Read;
        let Ok(mut f) = std::fs::File::open(&self.stats_path) else {
            return;
        };
        let mut buf = Vec::new();
        if f.read_to_end(&mut buf).is_err() || buf.len() < 6 || &buf[..6] != b"NXTST1" {
            return;
        }
        let mut p = 6usize;
        // row_counts
        let Some(n) = st_u32(&buf, &mut p) else {
            return;
        };
        for _ in 0..n {
            let (Some(db), Some(table), Some(c)) = (
                st_str(&buf, &mut p),
                st_str(&buf, &mut p),
                st_u64(&buf, &mut p),
            ) else {
                return;
            };
            self.row_counts.insert((db, table), c);
        }
        // distinct_counts
        let Some(n) = st_u32(&buf, &mut p) else {
            return;
        };
        for _ in 0..n {
            let (Some(db), Some(table), Some(iid), Some(c)) = (
                st_str(&buf, &mut p),
                st_str(&buf, &mut p),
                st_u32(&buf, &mut p),
                st_u64(&buf, &mut p),
            ) else {
                return;
            };
            self.distinct_counts.insert((db, table, iid), c);
        }
        // range_counts
        let Some(n) = st_u32(&buf, &mut p) else {
            return;
        };
        for _ in 0..n {
            let (Some(db), Some(table), Some(iid), Some(lo), Some(hi)) = (
                st_str(&buf, &mut p),
                st_str(&buf, &mut p),
                st_u32(&buf, &mut p),
                st_bytes(&buf, &mut p),
                st_bytes(&buf, &mut p),
            ) else {
                return;
            };
            self.range_counts.insert((db, table, iid), (lo, hi));
        }
    }
}

fn st_u16(b: &[u8], p: &mut usize) -> Option<u16> {
    if *p + 2 > b.len() {
        return None;
    }
    let v = u16::from_le_bytes([b[*p], b[*p + 1]]);
    *p += 2;
    Some(v)
}
fn st_u32(b: &[u8], p: &mut usize) -> Option<u32> {
    if *p + 4 > b.len() {
        return None;
    }
    let v = u32::from_le_bytes([b[*p], b[*p + 1], b[*p + 2], b[*p + 3]]);
    *p += 4;
    Some(v)
}
fn st_u64(b: &[u8], p: &mut usize) -> Option<u64> {
    if *p + 8 > b.len() {
        return None;
    }
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[*p..*p + 8]);
    *p += 8;
    Some(u64::from_le_bytes(a))
}
fn st_str(b: &[u8], p: &mut usize) -> Option<String> {
    let n = st_u16(b, p)? as usize;
    if *p + n > b.len() {
        return None;
    }
    let s = String::from_utf8_lossy(&b[*p..*p + n]).to_string();
    *p += n;
    Some(s)
}
fn st_bytes(b: &[u8], p: &mut usize) -> Option<Vec<u8>> {
    let n = st_u16(b, p)? as usize;
    if *p + n > b.len() {
        return None;
    }
    let v = b[*p..*p + n].to_vec();
    *p += n;
    Some(v)
}
