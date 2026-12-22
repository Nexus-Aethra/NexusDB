// RESP 命令解析子模块：list 命令族。
use super::CmdArgs;
use crate::protocol::resp::{RespCommand, parse_i64};

pub(super) fn matches(name: &str) -> bool {
    matches!(
        name,
        "LPUSH"
            | "RPUSH"
            | "LPOP"
            | "RPOP"
            | "LLEN"
            | "LRANGE"
            | "LINDEX"
            | "LSET"
            | "LREM"
            | "LTRIM"
            | "LPOS"
            | "LINSERT"
    )
}

pub(super) fn dispatch(ctx: &CmdArgs, name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    match name {
        "LPUSH" | "RPUSH" => {
            if arity < 3 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let values = (2..arity)
                .map(|i| {
                    let payload = arg(i);
                    let mut v = Vec::with_capacity(1 + payload.len());
                    v.push(crate::value_codec::TAG_RAW);
                    v.extend_from_slice(payload);
                    v
                })
                .collect();
            RespCommand::LPush {
                key: owned(1),
                values,
                left: name == "LPUSH",
            }
        }
        "LPOP" | "RPOP" => {
            if arity != 2 && arity != 3 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let count = if arity == 3 {
                match parse_i64(arg(2)).filter(|&c| c >= 0) {
                    Some(c) => Some(c as u32),
                    None => return RespCommand::InvalidInt(name.to_ascii_lowercase()),
                }
            } else {
                None
            };
            RespCommand::LPop {
                key: owned(1),
                left: name == "LPOP",
                count,
            }
        }
        "LLEN" => {
            if arity != 2 {
                return RespCommand::WrongArity("llen".into());
            }
            RespCommand::LLen { key: owned(1) }
        }
        "LRANGE" => {
            if arity != 4 {
                return RespCommand::WrongArity("lrange".into());
            }
            let (Some(start), Some(end)) = (parse_i64(arg(2)), parse_i64(arg(3))) else {
                return RespCommand::InvalidInt("lrange".into());
            };
            RespCommand::LRange {
                key: owned(1),
                start,
                end,
            }
        }
        "LINDEX" => {
            if arity != 3 {
                return RespCommand::WrongArity("lindex".into());
            }
            let Some(idx) = parse_i64(arg(2)) else {
                return RespCommand::InvalidInt("lindex".into());
            };
            RespCommand::LIndex { key: owned(1), idx }
        }
        "LSET" => {
            if arity != 4 {
                return RespCommand::WrongArity("lset".into());
            }
            let Some(idx) = parse_i64(arg(2)) else {
                return RespCommand::InvalidInt("lset".into());
            };
            let payload = arg(3);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            RespCommand::LSet {
                key: owned(1),
                idx,
                value,
            }
        }
        "LREM" => {
            if arity != 4 {
                return RespCommand::WrongArity("lrem".into());
            }
            let Some(count) = parse_i64(arg(2)) else {
                return RespCommand::InvalidInt("lrem".into());
            };
            let payload = arg(3);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            RespCommand::LRem {
                key: owned(1),
                count,
                value,
            }
        }
        "LTRIM" => {
            if arity != 4 {
                return RespCommand::WrongArity("ltrim".into());
            }
            let (Some(start), Some(stop)) = (parse_i64(arg(2)), parse_i64(arg(3))) else {
                return RespCommand::InvalidInt("ltrim".into());
            };
            RespCommand::LTrim {
                key: owned(1),
                start,
                stop,
            }
        }
        "LPOS" => {
            // LPOS key element [RANK r] [COUNT n]
            if arity < 3 {
                return RespCommand::WrongArity("lpos".into());
            }
            let payload = arg(2);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            let mut rank = 1i64;
            let mut count: Option<u32> = None;
            let mut i = 3;
            while i + 1 < arity {
                if arg(i).eq_ignore_ascii_case(b"RANK") {
                    let Some(r) = parse_i64(arg(i + 1)).filter(|&r| r != 0) else {
                        return RespCommand::InvalidInt("lpos".into());
                    };
                    rank = r;
                } else if arg(i).eq_ignore_ascii_case(b"COUNT") {
                    let Some(c) = parse_i64(arg(i + 1)).filter(|&c| c >= 0) else {
                        return RespCommand::InvalidInt("lpos".into());
                    };
                    count = Some(c as u32);
                } else {
                    return RespCommand::WrongArity("lpos".into());
                }
                i += 2;
            }
            RespCommand::LPos {
                key: owned(1),
                value,
                rank,
                count,
            }
        }
        "LINSERT" => {
            if arity != 5 {
                return RespCommand::WrongArity("linsert".into());
            }
            let before = if arg(2).eq_ignore_ascii_case(b"BEFORE") {
                true
            } else if arg(2).eq_ignore_ascii_case(b"AFTER") {
                false
            } else {
                return RespCommand::WrongArity("linsert".into());
            };
            let mut pivot = Vec::with_capacity(1 + arg(3).len());
            pivot.push(crate::value_codec::TAG_RAW);
            pivot.extend_from_slice(arg(3));
            let mut value = Vec::with_capacity(1 + arg(4).len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(arg(4));
            RespCommand::LInsert {
                key: owned(1),
                before,
                pivot,
                value,
            }
        }
        _ => unreachable!("command not handled by list parser"),
    }
}
