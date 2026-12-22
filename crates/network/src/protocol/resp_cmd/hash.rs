// RESP 命令解析子模块：hash 命令族。
use super::CmdArgs;
use crate::protocol::resp::{RespCommand, parse_i64};

pub(super) fn matches(name: &str) -> bool {
    matches!(
        name,
        "HSET"
            | "HMSET"
            | "HSETNX"
            | "HGET"
            | "HMGET"
            | "HDEL"
            | "HQUERY"
            | "HEXISTS"
            | "HLEN"
            | "HGETALL"
            | "HKEYS"
            | "HVALS"
            | "HSCAN"
            | "HINCRBY"
            | "HINCRBYFLOAT"
            | "HSTRLEN"
            | "HRANDFIELD"
            | "HELLO"
    )
}

pub(super) fn dispatch(ctx: &CmdArgs, name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    match name {
        "HSET" | "HMSET" => {
            if arity < 4 || !(arity - 2).is_multiple_of(2) {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let pairs = (2..arity)
                .step_by(2)
                .map(|i| {
                    let payload = arg(i + 1);
                    let mut value = Vec::with_capacity(1 + payload.len());
                    value.push(crate::value_codec::TAG_RAW);
                    value.extend_from_slice(payload);
                    (owned(i), value)
                })
                .collect();
            RespCommand::HSet {
                key: owned(1),
                pairs,
                reply_ok: name == "HMSET",
            }
        }
        "HSETNX" => {
            if arity != 4 {
                return RespCommand::WrongArity("hsetnx".into());
            }
            let payload = arg(3);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            RespCommand::HSetNx {
                key: owned(1),
                field: owned(2),
                value,
            }
        }
        "HGET" => {
            if arity != 3 {
                return RespCommand::WrongArity("hget".into());
            }
            RespCommand::HGet {
                key: owned(1),
                field: owned(2),
            }
        }
        "HMGET" => {
            if arity < 3 {
                return RespCommand::WrongArity("hmget".into());
            }
            RespCommand::HMGet {
                key: owned(1),
                fields: (2..arity).map(owned).collect(),
            }
        }
        "HDEL" => {
            if arity < 3 {
                return RespCommand::WrongArity("hdel".into());
            }
            RespCommand::HDel {
                key: owned(1),
                fields: (2..arity).map(owned).collect(),
            }
        }
        "HQUERY" => {
            // Strict grammar: HQUERY table WHERE c op v [AND c op v ...] FIELDS f... LIMIT n
            if arity < 8 || !arg(2).eq_ignore_ascii_case(b"WHERE") {
                return RespCommand::WrongArity("hquery".into());
            }
            let mut i = 3;
            let mut terms = Vec::new();
            loop {
                if i + 2 >= arity {
                    return RespCommand::WrongArity("hquery".into());
                }
                let op = arg(i + 1);
                if !matches!(op, b"=" | b">" | b">=" | b"<" | b"<=") {
                    return RespCommand::Unknown("HQUERY only supports =, >, >=, <, <=".into());
                }
                terms.push((owned(i), owned(i + 1), owned(i + 2)));
                i += 3;
                if i >= arity {
                    return RespCommand::WrongArity("hquery".into());
                }
                if arg(i).eq_ignore_ascii_case(b"AND") {
                    i += 1;
                    continue;
                }
                break;
            }
            if !arg(i).eq_ignore_ascii_case(b"FIELDS") {
                return RespCommand::WrongArity("hquery".into());
            }
            i += 1;
            let fields_start = i;
            while i < arity && !arg(i).eq_ignore_ascii_case(b"LIMIT") {
                i += 1;
            }
            if i == fields_start || i + 1 != arity - 1 || !arg(i).eq_ignore_ascii_case(b"LIMIT") {
                return RespCommand::WrongArity("hquery".into());
            }
            let Some(limit) = std::str::from_utf8(arg(i + 1))
                .ok()
                .and_then(|s| s.parse::<u32>().ok())
                .filter(|n| *n > 0 && *n <= 10_000)
            else {
                return RespCommand::InvalidInt("hquery limit".into());
            };
            RespCommand::HQuery {
                table: owned(1),
                terms,
                fields: (fields_start..i).map(owned).collect(),
                limit,
            }
        }
        "HEXISTS" => {
            if arity != 3 {
                return RespCommand::WrongArity("hexists".into());
            }
            RespCommand::HExists {
                key: owned(1),
                field: owned(2),
            }
        }
        "HLEN" => {
            if arity != 2 {
                return RespCommand::WrongArity("hlen".into());
            }
            RespCommand::HLen { key: owned(1) }
        }
        "HGETALL" => {
            if arity != 2 {
                return RespCommand::WrongArity("hgetall".into());
            }
            RespCommand::HGetAll { key: owned(1) }
        }
        "HKEYS" => {
            if arity != 2 {
                return RespCommand::WrongArity("hkeys".into());
            }
            RespCommand::HKeys { key: owned(1) }
        }
        "HVALS" => {
            if arity != 2 {
                return RespCommand::WrongArity("hvals".into());
            }
            RespCommand::HVals { key: owned(1) }
        }
        "HSCAN" => {
            // v1: 单次全量, cursor/MATCH/COUNT 参数接受但忽略
            if arity < 3 {
                return RespCommand::WrongArity("hscan".into());
            }
            RespCommand::HScan { key: owned(1) }
        }
        "HINCRBY" => {
            if arity != 4 {
                return RespCommand::WrongArity("hincrby".into());
            }
            let Some(n) = parse_i64(arg(3)) else {
                return RespCommand::InvalidInt("hincrby".into());
            };
            RespCommand::HIncrBy {
                key: owned(1),
                field: owned(2),
                delta: n,
            }
        }
        "HINCRBYFLOAT" => {
            if arity != 4 {
                return RespCommand::WrongArity("hincrbyfloat".into());
            }
            let Some(f) = std::str::from_utf8(arg(3))
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|f| f.is_finite())
            else {
                return RespCommand::InvalidFloat("hincrbyfloat".into());
            };
            RespCommand::HIncrByFloat {
                key: owned(1),
                field: owned(2),
                delta: f,
            }
        }
        "HSTRLEN" => {
            if arity != 3 {
                return RespCommand::WrongArity("hstrlen".into());
            }
            RespCommand::HStrlen {
                key: owned(1),
                field: owned(2),
            }
        }
        "HRANDFIELD" => {
            if !(2..=4).contains(&arity) {
                return RespCommand::WrongArity("hrandfield".into());
            }
            // 无 count → 单 bulk; 有 count → 数组 (负值 v1 按绝对值去重)
            let count = if arity >= 3 {
                match parse_i64(arg(2)) {
                    Some(c) => Some(c.unsigned_abs() as u32),
                    None => return RespCommand::InvalidInt("hrandfield".into()),
                }
            } else {
                None
            };
            let withvalues = arity == 4 && arg(3).eq_ignore_ascii_case(b"WITHVALUES");
            RespCommand::HRandField {
                key: owned(1),
                count,
                withvalues,
            }
        }
        "HELLO" => RespCommand::Hello(if arity >= 2 { Some(owned(1)) } else { None }),
        _ => unreachable!("command not handled by hash parser"),
    }
}
