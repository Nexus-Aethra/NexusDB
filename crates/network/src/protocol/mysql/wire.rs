// MySQL 帧与长度编码（从 mysql.rs 拆出）。
use super::*;

/// 解一帧: Some((seq, payload_range_end_offset, payload)) / None = 半包.
/// 返回 (seq, 整帧长度, payload owned).
pub fn read_packet(buf: &[u8]) -> Option<(u8, usize, Vec<u8>)> {
    if buf.len() < 4 {
        return None;
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], 0]) as usize;
    if buf.len() < 4 + len {
        return None;
    }
    Some((buf[3], 4 + len, buf[4..4 + len].to_vec()))
}

/// [`read_packet_full`] 的结果: 半包 (等更多数据) / 完成 / 超限.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketRead {
    /// 半包: 续包未到齐, 等待更多数据 (旧 `None` 语义).
    Incomplete,
    /// 逻辑包超过 [`MAX_PACKET_TOTAL`] (客户端违反 max_allowed_packet 宣告).
    TooLarge {
        /// 首包 seq (供调用方回 ERR 包定位).
        first_seq: u8,
    },
}

/// 解一个**逻辑包**: 若长度字段为 0xFFFFFF 则继续拼接后续包 (MySQL 续包机制),
/// 直到某个包长度 < 0xFFFFFF. 返回首包的 seq、消耗的总字节数、完整载荷.
///
/// ⚠️ 单用 [`read_packet`] 会把续包当成独立包处理 —— 服务端收到大请求时
/// (如 20MB 的 COM_QUERY) 会只看到第一段, 载荷被截断.
///
/// ⚠️ 累积总量以 [`MAX_PACKET_TOTAL`] 为上限: 超限返回
/// [`PacketRead::TooLarge`] (旧实现无限累积 → 远程 OOM).
pub fn read_packet_full(buf: &[u8]) -> Result<(u8, usize, Vec<u8>), PacketRead> {
    read_packet_full_impl(buf, MAX_PACKET_TOTAL, MAX_PAYLOAD)
}

/// 实现体 (cap/full 可注入 — 单测用小值验证累积/超限逻辑, 避免 64MB 分配).
pub(super) fn read_packet_full_impl(
    buf: &[u8],
    cap: usize,
    full: usize,
) -> Result<(u8, usize, Vec<u8>), PacketRead> {
    let (first_seq, n, first) = read_packet(buf).ok_or(PacketRead::Incomplete)?;
    if first.len() < full {
        return Ok((first_seq, n, first));
    }
    let mut acc = first;
    let mut consumed = n;
    let mut cursor = n;
    loop {
        let Some((_, n2, next)) = read_packet(&buf[cursor..]) else {
            return Err(PacketRead::Incomplete); // 半包: 等续包到齐
        };
        if acc.len() + next.len() > cap {
            return Err(PacketRead::TooLarge { first_seq });
        }
        consumed += n2;
        cursor += n2;
        let done = next.len() < full;
        acc.extend_from_slice(&next);
        if done {
            return Ok((first_seq, consumed, acc));
        }
    }
}

/// 封帧. 载荷 < 16MB 时单包; 达到上限则按 MySQL 协议拆成续包序列:
/// 首包长度写满 `0xFFFFFF`, seq 逐包 +1, 末包放余量.
///
/// ⚠️ 旧实现只写 3 字节长度且从不拆分 —— 载荷 ≥ 16MB 时长度被静默截断而载荷
/// 完整发出, 对端按截断长度解析, 结果集在线上直接非法 (大 SELECT 必中招).
pub fn write_packet(seq: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    let mut off = 0usize;
    let mut s = seq;
    loop {
        let remaining = payload.len() - off;
        let chunk = remaining.min(MAX_PAYLOAD);
        // 长度字段是 3 字节; 满包必须写 0xFFFFFF 而不是被截断的剩余量.
        out.extend_from_slice(&(chunk as u32).to_le_bytes()[..3]);
        out.push(s);
        out.extend_from_slice(&payload[off..off + chunk]);
        off += chunk;
        if chunk < MAX_PAYLOAD {
            return out;
        }
        s = s.wrapping_add(1);
    }
}

// ===== lenenc =====

pub fn lenenc_int(out: &mut Vec<u8>, v: u64) {
    match v {
        0..=250 => out.push(v as u8),
        251..=0xFFFF => {
            out.push(0xFC);
            out.extend_from_slice(&(v as u16).to_le_bytes());
        }
        0x1_0000..=0xFF_FFFF => {
            out.push(0xFD);
            out.extend_from_slice(&(v as u32).to_le_bytes()[..3]);
        }
        _ => {
            out.push(0xFE);
            out.extend_from_slice(&v.to_le_bytes());
        }
    }
}

pub fn lenenc_bytes(out: &mut Vec<u8>, b: &[u8]) {
    lenenc_int(out, b.len() as u64);
    out.extend_from_slice(b);
}
