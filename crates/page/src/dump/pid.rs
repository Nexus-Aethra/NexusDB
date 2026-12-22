// ============================================================================
// ⭐ dump_pid_location: 调试用, 把 PidLocation 格式化输出
// ============================================================================
///
/// 用于排查 storage crate 写错 pid 的问题: 把 vpid → pid 的映射打印,
/// 能快速看 file_id / chunk_idx / page_idx / flags 四字段.
pub fn dump_pid_location(pid: &crate::PidLocation) -> String {
    // PidLocation 是 packed, 不能直接 `pid.file_id` 等字段引用. 用 helper 方法.
    let file_id = pid.file_id();
    let chunk_idx = pid.chunk_idx();
    let page_idx = pid.page_idx();
    let flags = pid.flags();

    let flags_str = decode_flags(flags);
    format!(
        "PidLocation {{ file_id={:08x}, chunk_idx={:>3}, page_idx={:>3}, flags=0x{:02x} ({}) }}",
        file_id, chunk_idx, page_idx, flags, flags_str
    )
}

/// 把 PidLocation 8 字节打印成十六进制 (用于核对 layout).
pub fn dump_pid_location_bytes(bytes: &[u8; 8]) -> String {
    format!(
        "PidLocation[8B] = {:02x} {:02x} {:02x} {:02x} {:02x} {:02x} {:02x} {:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    )
}

/// 批量 dump (Vec<PidLocation>), 用于 recover scan 后查看.
pub fn dump_pid_locations(pids: &[crate::PidLocation]) -> String {
    let mut out = String::new();
    out.push_str(&format!("PidLocation[{}] {{\n", pids.len()));
    for (i, pid) in pids.iter().enumerate() {
        out.push_str(&format!("  [{}] {}\n", i, dump_pid_location(pid)));
    }
    out.push_str("}\n");
    out
}

// 解码 PidLocation::flags 位 (与 storage crate 的 PID_ALIVE / PID_IN_TXN 对应).
fn decode_flags(flags: u8) -> String {
    let mut parts = Vec::new();
    if flags & 0b0000_0001 != 0 {
        parts.push("ALIVE");
    }
    if flags & 0b0000_0010 != 0 {
        parts.push("IN_TXN");
    }
    if parts.is_empty() {
        return "none".to_string();
    }
    parts.join(" | ")
}
