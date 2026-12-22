// RESP 参数/整数行解析辅助.
/// ⭐ Phase Z: 解析 ZRANGEBYSCORE 的 min/max (支持 -inf/+inf/inf).
pub(crate) fn parse_score_bound(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    match s.to_ascii_lowercase().as_str() {
        "-inf" => Some(f64::NEG_INFINITY),
        "+inf" | "inf" => Some(f64::INFINITY),
        // 开区间 "(x" v1 不支持, 当作非法
        _ => s.parse::<f64>().ok().filter(|f| !f.is_nan()),
    }
}

/// ⭐ 把字节切片解析为十进制 i64 (命令参数用, 如 GETRANGE start/end).
pub(crate) fn parse_i64(bytes: &[u8]) -> Option<i64> {
    std::str::from_utf8(bytes).ok()?.parse::<i64>().ok()
}

/// ⭐ Phase G: 解析有限 f64 (经纬度/半径).
pub(crate) fn parse_f64(bytes: &[u8]) -> Option<f64> {
    std::str::from_utf8(bytes)
        .ok()?
        .parse::<f64>()
        .ok()
        .filter(|f| f.is_finite())
}

/// 从 `buf[start..]` 解析 `<digits>\r\n`, 返回 (值, \r\n 之后的位置).
/// 数据不足返回 Ok(None); 非法数字返回 Err.
pub(crate) fn parse_int_line(buf: &[u8], start: usize) -> Result<Option<(i64, usize)>, String> {
    let mut i = start;
    let mut val: i64 = 0;
    let mut neg = false;
    let mut digits = 0usize;
    if i < buf.len() && buf[i] == b'-' {
        neg = true;
        i += 1;
    }
    while i < buf.len() {
        match buf[i] {
            b'0'..=b'9' => {
                val = val
                    .checked_mul(10)
                    .and_then(|v| v.checked_add((buf[i] - b'0') as i64))
                    .ok_or_else(|| "protocol error: integer overflow".to_string())?;
                digits += 1;
                i += 1;
            }
            b'\r' => {
                if digits == 0 {
                    return Err("protocol error: empty integer".to_string());
                }
                if i + 1 >= buf.len() {
                    return Ok(None); // 还差 \n
                }
                if buf[i + 1] != b'\n' {
                    return Err("protocol error: expected LF after CR".to_string());
                }
                return Ok(Some((if neg { -val } else { val }, i + 2)));
            }
            other => {
                return Err(format!("protocol error: invalid digit {:?}", other as char));
            }
        }
        // 防超长数字行 (正常 len 不会超过 8 位数字)
        if digits > 10 {
            return Err("protocol error: integer line too long".to_string());
        }
    }
    Ok(None)
}
