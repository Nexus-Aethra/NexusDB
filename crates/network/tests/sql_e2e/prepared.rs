use super::client::{MyConn, QueryResult};
use std::io::Write;

use network::protocol::mysql as my;

/// execute 参数 (客户端侧).
pub(super) enum MyParam {
    I64(i64),
    F64(f64),
    Str(Vec<u8>),
    Null,
}

impl MyConn {
    /// COM_STMT_PREPARE → (stmt_id, num_params).
    pub(super) fn stmt_prepare(&mut self, sql: &str) -> Result<(u32, u16), u16> {
        let mut p = vec![0x16u8];
        p.extend_from_slice(sql.as_bytes());
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        let (_, f) = self.read_frame();
        if f[0] == 0xFF {
            return Err(u16::from_le_bytes([f[1], f[2]]));
        }
        assert_eq!(f[0], 0x00);
        let stmt_id = u32::from_le_bytes([f[1], f[2], f[3], f[4]]);
        let num_cols = u16::from_le_bytes([f[5], f[6]]);
        let num_params = u16::from_le_bytes([f[7], f[8]]);
        assert_eq!(num_cols, 0, "prepare 报告 num_columns=0");
        // 参数定义包 × n + EOF
        if num_params > 0 {
            for _ in 0..num_params {
                self.read_frame();
            }
            let (_, eof) = self.read_frame();
            assert_eq!(eof[0], 0xFE);
        }
        Ok((stmt_id, num_params))
    }

    /// COM_STMT_EXECUTE → 二进制结果集解析 / OK affected / Err.
    pub(super) fn stmt_execute(&mut self, stmt_id: u32, params: &[MyParam]) -> QueryResult {
        let mut p = vec![0x17u8];
        p.extend_from_slice(&stmt_id.to_le_bytes());
        p.push(0); // flags
        p.extend_from_slice(&1u32.to_le_bytes()); // iteration
        if !params.is_empty() {
            let mut bitmap = vec![0u8; params.len().div_ceil(8)];
            for (i, v) in params.iter().enumerate() {
                if matches!(v, MyParam::Null) {
                    bitmap[i / 8] |= 1 << (i % 8);
                }
            }
            p.extend_from_slice(&bitmap);
            p.push(1); // new_params_bound
            for v in params {
                let ty: u8 = match v {
                    MyParam::I64(_) => 0x08,
                    MyParam::F64(_) => 0x05,
                    MyParam::Str(_) => 0xFD,
                    MyParam::Null => 0x06,
                };
                p.push(ty);
                p.push(0);
            }
            for v in params {
                match v {
                    MyParam::I64(x) => p.extend_from_slice(&x.to_le_bytes()),
                    MyParam::F64(x) => p.extend_from_slice(&x.to_le_bytes()),
                    MyParam::Str(s) => {
                        assert!(s.len() < 251);
                        p.push(s.len() as u8);
                        p.extend_from_slice(s);
                    }
                    MyParam::Null => {}
                }
            }
        }
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        // 响应: OK / ERR / 二进制结果集
        let (_, f) = self.read_frame();
        match f[0] {
            0x00 => QueryResult::Ok {
                affected: f[1] as u64,
            }, // lenenc 1B 快路径
            0xFF => QueryResult::Err {
                code: u16::from_le_bytes([f[1], f[2]]),
                msg: String::from_utf8_lossy(&f[9..]).into_owned(),
            },
            n => {
                let ncols = n as usize;
                // 列定义: 取每列 type 字节 (倒数第 5? 固定布局末尾: type,flags2,dec1,filler2)
                let mut types = Vec::with_capacity(ncols);
                for _ in 0..ncols {
                    let (_, c) = self.read_frame();
                    types.push(c[c.len() - 6]); // [type][flags u16][dec][filler u16]
                }
                let (_, eof) = self.read_frame();
                assert_eq!(eof[0], 0xFE);
                let mut rows = Vec::new();
                loop {
                    let (_, r) = self.read_frame();
                    if r[0] == 0xFE && r.len() < 9 {
                        break;
                    }
                    assert_eq!(r[0], 0x00, "binary row header");
                    let bl = (ncols + 7 + 2) / 8;
                    let bitmap = &r[1..1 + bl];
                    let mut pos = 1 + bl;
                    let mut row = Vec::with_capacity(ncols);
                    for (i, &ty) in types.iter().enumerate() {
                        let bit = i + 2;
                        if bitmap[bit / 8] & (1 << (bit % 8)) != 0 {
                            row.push(None);
                            continue;
                        }
                        match ty {
                            8 => {
                                let v = i64::from_le_bytes(r[pos..pos + 8].try_into().unwrap());
                                pos += 8;
                                row.push(Some(v.to_string()));
                            }
                            5 => {
                                let v = f64::from_le_bytes(r[pos..pos + 8].try_into().unwrap());
                                pos += 8;
                                row.push(Some(format!("{v}")));
                            }
                            _ => {
                                let l = r[pos] as usize; // 短串 lenenc 快路径
                                pos += 1;
                                row.push(Some(
                                    String::from_utf8_lossy(&r[pos..pos + l]).into_owned(),
                                ));
                                pos += l;
                            }
                        }
                    }
                    rows.push(row);
                }
                QueryResult::Rows(rows)
            }
        }
    }

    pub(super) fn stmt_close(&mut self, stmt_id: u32) {
        let mut p = vec![0x19u8];
        p.extend_from_slice(&stmt_id.to_le_bytes());
        self.stream.write_all(&my::write_packet(0, &p)).unwrap();
        // 无响应
    }
}
