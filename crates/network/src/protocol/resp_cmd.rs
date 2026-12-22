// ⭐ 解耦 2026-08: RESP 命令参数解析 (从 resp.rs 拆出).
// 职责: RESP2 数组参数 → RespCommand (按命令族分派到子模块).
use super::resp::RespCommand;

mod bitmap;
mod hash;
mod list;
mod set;
mod string;
mod vector;
mod zset;

pub(super) struct CmdArgs<'a> {
    pub(super) buf: &'a [u8],
    pub(super) args: &'a [(usize, usize)],
}

impl CmdArgs<'_> {
    fn arg(&self, i: usize) -> &[u8] {
        let (off, len) = self.args[i];
        &self.buf[off..off + len]
    }

    fn owned(&self, i: usize) -> Vec<u8> {
        self.arg(i).to_vec()
    }

    fn name(&self) -> String {
        String::from_utf8_lossy(self.arg(0)).to_ascii_uppercase()
    }

    fn arity(&self) -> usize {
        self.args.len()
    }
}

pub(crate) fn args_to_command(buf: &[u8], args: &[(usize, usize)]) -> RespCommand {
    let ctx = CmdArgs { buf, args };
    let name = ctx.name();
    if vector::matches(&name) {
        return vector::dispatch(&ctx, &name);
    }
    if string::matches(&name) {
        return string::dispatch(&ctx, &name);
    }
    if bitmap::matches(&name) {
        return bitmap::dispatch(&ctx, &name);
    }
    if hash::matches(&name) {
        return hash::dispatch(&ctx, &name);
    }
    if set::matches(&name) {
        return set::dispatch(&ctx, &name);
    }
    if list::matches(&name) {
        return list::dispatch(&ctx, &name);
    }
    if zset::matches(&name) {
        return zset::dispatch(&ctx, &name);
    }
    RespCommand::Unknown(name.to_ascii_lowercase())
}

fn parse_u32(value: &[u8]) -> Option<u32> {
    std::str::from_utf8(value).ok()?.parse::<u32>().ok()
}

fn parse_f32_values(buf: &[u8], args: &[(usize, usize)], start: usize) -> Option<Vec<f32>> {
    args[start..]
        .iter()
        .map(|&(offset, len)| {
            std::str::from_utf8(&buf[offset..offset + len])
                .ok()?
                .parse::<f32>()
                .ok()
                .filter(|value| value.is_finite())
        })
        .collect()
}

pub(crate) fn vector_point_parts(key: &[u8]) -> Result<(&[u8], &[u8]), String> {
    let rest = key.strip_prefix(b"vec:").ok_or("ERR_INVALID_KEY")?;
    let split = rest
        .iter()
        .position(|&byte| byte == b':')
        .ok_or("ERR_INVALID_KEY")?;
    let (scope, id) = rest.split_at(split);
    let id = &id[1..];
    if scope.is_empty() {
        return Err("ERR_EMPTY_SCOPE".into());
    }
    if id.is_empty() {
        return Err("ERR_INVALID_KEY".into());
    }
    Ok((scope, id))
}

pub(crate) fn vector_search_scope(prefix: &[u8]) -> Result<&[u8], String> {
    let rest = prefix
        .strip_prefix(b"vec:")
        .ok_or("ERR_VECSEARCH_SINGLE_SCOPE")?;
    let scope = rest
        .strip_suffix(b":")
        .ok_or("ERR_VECSEARCH_SINGLE_SCOPE")?;
    if scope.is_empty() {
        return Err("ERR_EMPTY_SCOPE".into());
    }
    if scope.contains(&b':') {
        return Err("ERR_VECSEARCH_SINGLE_SCOPE".into());
    }
    Ok(scope)
}

pub(crate) fn parse_vector_metric(metric: &[u8]) -> Result<storage::vector::VectorMetric, String> {
    if metric.eq_ignore_ascii_case(b"L2") {
        Ok(storage::vector::VectorMetric::L2)
    } else if metric.eq_ignore_ascii_case(b"IP") {
        Ok(storage::vector::VectorMetric::InnerProduct)
    } else if metric.eq_ignore_ascii_case(b"COSINE") {
        Ok(storage::vector::VectorMetric::Cosine)
    } else {
        Err("ERR_UNSUPPORTED_METRIC".into())
    }
}
