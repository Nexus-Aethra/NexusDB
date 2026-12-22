use crate::row::ColValue;

use super::types::{ColDefault, ColType, FMT_VER, TableSchema};

fn encode_colvalue(v: &ColValue, out: &mut Vec<u8>) {
    match v {
        ColValue::Null => out.push(0),
        ColValue::I64(x) => {
            out.push(1);
            out.extend_from_slice(&x.to_le_bytes());
        }
        ColValue::F64(x) => {
            out.push(2);
            out.extend_from_slice(&x.to_le_bytes());
        }
        ColValue::Bytes(b) => {
            out.push(3);
            out.extend_from_slice(&(b.len() as u16).to_le_bytes());
            out.extend_from_slice(b);
        }
        ColValue::Decimal(x, sc) => {
            out.push(4);
            out.push(*sc);
            out.extend_from_slice(&x.to_le_bytes());
        }
    }
}

impl TableSchema {
    /// 序列化:
    /// `[FMT_VER][version][pk_col u16][n_cols u16]
    ///  {[name_len u8][name][ty u8][nullable u8]}×n
    ///  [n_idx u16] {[iid u32][col u16]}×m [next_iid u32]` (整数 LE).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        out.push(FMT_VER);
        out.push(self.version);
        out.extend_from_slice(&self.pk_col.to_le_bytes());
        out.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        for c in &self.columns {
            debug_assert!(c.name.len() <= u8::MAX as usize, "列名过长");
            out.push(c.name.len() as u8);
            out.extend_from_slice(c.name.as_bytes());
            out.push(c.ty.to_byte());
            // ⭐ F81 (FMT_VER 4): Decimal 列在类型字节后追加 precision + scale
            if let ColType::Decimal { precision, scale } = c.ty {
                out.push(precision);
                out.push(scale);
            }
            out.push(c.nullable as u8);
            // ⭐ PG 兼容 (FMT_VER 6): 列默认值 (0=无; 1=Lit; 2=Now; 3=UuidGenV4)
            match &c.default {
                None => out.push(0),
                Some(ColDefault::Lit(v)) => {
                    out.push(1);
                    encode_colvalue(v, &mut out);
                }
                Some(ColDefault::Now) => out.push(2),
                Some(ColDefault::UuidGenV4) => out.push(3),
                Some(ColDefault::Serial) => out.push(4),
            }
        }
        out.extend_from_slice(&(self.indexes.len() as u16).to_le_bytes());
        for i in &self.indexes {
            out.extend_from_slice(&i.iid.to_le_bytes());
            out.extend_from_slice(&i.col.to_le_bytes());
            // ⭐ PG 兼容 (FMT_VER 7): 索引列集 (单列 = len1)
            out.extend_from_slice(&(i.cols.len() as u16).to_le_bytes());
            for &c in &i.cols {
                out.extend_from_slice(&c.to_le_bytes());
            }
            out.push(i.unique as u8); // ⭐ O3
            out.push(i.global as u8); // ⭐ F65 (FMT_VER 2)
        }
        out.extend_from_slice(&self.next_iid.to_le_bytes());
        // ⭐ F79 (FMT_VER 3): version_ncols 尾部
        out.push(self.version_ncols.len() as u8);
        for &nc in &self.version_ncols {
            out.extend_from_slice(&nc.to_le_bytes());
        }
        // ⭐ compat (FMT_VER 5): dropped 列号列表
        out.push(self.dropped.len() as u8);
        for &d in &self.dropped {
            out.extend_from_slice(&d.to_le_bytes());
        }
        // ⭐ PG 兼容 (FMT_VER 8): fks 外键列表
        out.extend_from_slice(&(self.fks.len() as u16).to_le_bytes());
        for fk in &self.fks {
            out.extend_from_slice(&fk.col.to_le_bytes());
            let rt = fk.ref_table.as_bytes();
            out.extend_from_slice(&(rt.len() as u8).to_le_bytes());
            out.extend_from_slice(rt);
            let rc = fk.ref_col.as_bytes();
            out.extend_from_slice(&(rc.len() as u8).to_le_bytes());
            out.extend_from_slice(rc);
            out.push(fk.on_delete as u8);
        }
        // ⭐ RESP-SQL adapter (FMT_VER 9)
        out.push(self.resp_row_adapter as u8);
        out
    }
}
