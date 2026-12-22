use crate::row::ColValue;

use super::types::{
    ColDefault, ColType, Column, FMT_VER, FkAction, FkDef, IndexDef, RespRowAdapter, SchemaError,
    TableSchema,
};

fn decode_colvalue(r: &mut Reader) -> Result<ColValue, SchemaError> {
    Ok(match r.u8()? {
        0 => ColValue::Null,
        1 => ColValue::I64(r.i64()?),
        2 => ColValue::F64(r.f64()?),
        3 => {
            let len = r.u16()? as usize;
            ColValue::Bytes(r.bytes(len)?.to_vec())
        }
        4 => {
            let sc = r.u8()?;
            ColValue::Decimal(r.i128()?, sc)
        }
        _ => return Err(SchemaError::BadFormat),
    })
}

impl TableSchema {
    /// 反序列化 (逆 `encode`).
    pub fn decode(buf: &[u8]) -> Result<Self, SchemaError> {
        let mut r = Reader { buf, pos: 0 };
        let fmt = r.u8()?;
        if fmt != FMT_VER
            && fmt != 1
            && fmt != 2
            && fmt != 3
            && fmt != 4
            && fmt != 5
            && fmt != 6
            && fmt != 7
            && fmt != 8
        {
            return Err(SchemaError::BadFormat);
        }
        let version = r.u8()?;
        let pk_col = r.u16()?;
        let n_cols = r.u16()? as usize;
        let mut columns = Vec::with_capacity(n_cols);
        for _ in 0..n_cols {
            let nlen = r.u8()? as usize;
            let name = std::str::from_utf8(r.bytes(nlen)?)
                .map_err(|_| SchemaError::BadFormat)?
                .to_string();
            let tb = r.u8()?;
            // ⭐ F81: Decimal 类型字节后跟 precision + scale
            let ty = if tb == 11 {
                let precision = r.u8()?;
                let scale = r.u8()?;
                ColType::Decimal { precision, scale }
            } else {
                ColType::from_byte(tb).ok_or(SchemaError::BadFormat)?
            };
            let nullable = r.u8()? != 0;
            // ⭐ PG 兼容 (FMT_VER 6): 列默认值; v1-5 无此段 → None
            let default = if fmt >= 6 {
                match r.u8()? {
                    0 => None,
                    1 => Some(ColDefault::Lit(decode_colvalue(&mut r)?)),
                    2 => Some(ColDefault::Now),
                    3 => Some(ColDefault::UuidGenV4),
                    4 => Some(ColDefault::Serial),
                    _ => return Err(SchemaError::BadFormat),
                }
            } else {
                None
            };
            columns.push(Column {
                name,
                ty,
                nullable,
                default,
            });
        }
        let n_idx = r.u16()? as usize;
        let mut indexes = Vec::with_capacity(n_idx);
        for _ in 0..n_idx {
            let iid = r.u32()?;
            let col = r.u16()?;
            // ⭐ PG 兼容 (FMT_VER 7): 索引列集; v1-6 无此段 → 单列 [col]
            let cols = if fmt >= 7 {
                let n = r.u16()? as usize;
                if n == 0 {
                    return Err(SchemaError::BadFormat);
                }
                let mut cs = Vec::with_capacity(n);
                for _ in 0..n {
                    cs.push(r.u16()?);
                }
                cs
            } else {
                vec![col]
            };
            if col as usize >= columns.len() || cols.iter().any(|&c| c as usize >= columns.len()) {
                return Err(SchemaError::BadRef);
            }
            let unique = r.u8()? != 0; // ⭐ O3
            let global = if fmt >= 2 { r.u8()? != 0 } else { false }; // ⭐ F65 (v1 无此字段)
            indexes.push(IndexDef {
                iid,
                col,
                cols,
                unique,
                global,
            });
        }
        let next_iid = r.u32()?;
        if pk_col as usize >= columns.len() {
            return Err(SchemaError::BadRef);
        }
        // ⭐ F79 (FMT_VER 3): version_ncols; v1/v2 无此段 → 单版本=当前列数
        let version_ncols = if fmt >= 3 {
            let nv = r.u8()? as usize;
            let mut v = Vec::with_capacity(nv);
            for _ in 0..nv {
                v.push(r.u16()?);
            }
            if v.is_empty() {
                vec![columns.len() as u16]
            } else {
                v
            }
        } else {
            vec![columns.len() as u16]
        };
        // ⭐ compat (FMT_VER 5): dropped 列号列表; v1-4 无此段 → 空
        let dropped = if fmt >= 5 {
            let nd = r.u8()? as usize;
            let mut d = Vec::with_capacity(nd);
            for _ in 0..nd {
                d.push(r.u16()?);
            }
            d
        } else {
            Vec::new()
        };
        // ⭐ PG 兼容 (FMT_VER 8): fks 外键列表; v1-7 无此段 → 空
        let fks = if fmt >= 8 {
            let nf = r.u16()? as usize;
            let mut fs = Vec::with_capacity(nf);
            for _ in 0..nf {
                let col = r.u16()?;
                let rt_len = r.u8()? as usize;
                let ref_table = String::from_utf8_lossy(r.bytes(rt_len)?).into_owned();
                let rc_len = r.u8()? as usize;
                let ref_col = String::from_utf8_lossy(r.bytes(rc_len)?).into_owned();
                let action = match r.u8()? {
                    1 => FkAction::Cascade,
                    2 => FkAction::SetNull,
                    _ => FkAction::NoAction,
                };
                fs.push(FkDef {
                    col,
                    ref_table,
                    ref_col,
                    on_delete: action,
                });
            }
            fs
        } else {
            Vec::new()
        };
        // ⭐ RESP-SQL adapter (FMT_VER 9): 老 schema 默认不向 RESP 开放.
        let resp_row_adapter = if fmt >= 9 {
            RespRowAdapter::from_byte(r.u8()?).ok_or(SchemaError::BadFormat)?
        } else {
            RespRowAdapter::Disabled
        };
        Ok(Self {
            version,
            columns,
            pk_col,
            indexes,
            next_iid,
            version_ncols,
            dropped,
            fks,
            resp_row_adapter,
        })
    }
}

/// 最小顺序读取器 (schema 解码专用).
struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn bytes(&mut self, n: usize) -> Result<&'a [u8], SchemaError> {
        let end = self.pos.checked_add(n).ok_or(SchemaError::Truncated)?;
        if end > self.buf.len() {
            return Err(SchemaError::Truncated);
        }
        let s = &self.buf[self.pos..end];
        self.pos = end;
        Ok(s)
    }

    fn u8(&mut self) -> Result<u8, SchemaError> {
        Ok(self.bytes(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, SchemaError> {
        Ok(u16::from_le_bytes(self.bytes(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, SchemaError> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }

    fn i64(&mut self) -> Result<i64, SchemaError> {
        Ok(i64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    fn f64(&mut self) -> Result<f64, SchemaError> {
        Ok(f64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    fn i128(&mut self) -> Result<i128, SchemaError> {
        Ok(i128::from_le_bytes(self.bytes(16)?.try_into().unwrap()))
    }
}
