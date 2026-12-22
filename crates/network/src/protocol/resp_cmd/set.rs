// RESP 命令解析子模块：set 命令族。
use super::CmdArgs;
use crate::protocol::resp::{RespCommand, SetAlgOp, parse_i64};

pub(super) fn matches(name: &str) -> bool {
    matches!(
        name,
        "SET"
            | "SETNX"
            | "STRLEN"
            | "SETRANGE"
            | "SADD"
            | "SREM"
            | "SISMEMBER"
            | "SCARD"
            | "SMEMBERS"
            | "SSCAN"
            | "SPOP"
            | "SRANDMEMBER"
            | "SMISMEMBER"
            | "SINTERCARD"
            | "SINTER"
            | "SUNION"
            | "SDIFF"
            | "SINTERSTORE"
            | "SUNIONSTORE"
            | "SDIFFSTORE"
            | "SELECT"
    )
}

pub(super) fn dispatch(ctx: &CmdArgs, name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    match name {
        "SET" => {
            if arity < 3 {
                return RespCommand::WrongArity("set".into());
            }
            // 忽略 SET 的扩展参数 (EX/PX/NX/XX...) — 后续版本支持
            let payload = arg(2);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            RespCommand::Set {
                key: owned(1),
                value,
            }
        }
        "SETNX" => {
            if arity != 3 {
                return RespCommand::WrongArity("setnx".into());
            }
            let payload = arg(2);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            RespCommand::SetNx {
                key: owned(1),
                value,
            }
        }
        "STRLEN" => {
            if arity != 2 {
                return RespCommand::WrongArity("strlen".into());
            }
            RespCommand::Strlen { key: owned(1) }
        }
        "SETRANGE" => {
            if arity != 4 {
                return RespCommand::WrongArity("setrange".into());
            }
            let Some(offset) = parse_i64(arg(2)).filter(|&o| o >= 0).map(|o| o as u32) else {
                return RespCommand::InvalidInt("setrange".into());
            };
            RespCommand::SetRange {
                key: owned(1),
                offset,
                data: owned(3),
            }
        }
        "SADD" => {
            if arity < 3 {
                return RespCommand::WrongArity("sadd".into());
            }
            RespCommand::SAdd {
                key: owned(1),
                members: (2..arity).map(owned).collect(),
            }
        }
        "SREM" => {
            if arity < 3 {
                return RespCommand::WrongArity("srem".into());
            }
            RespCommand::SRem {
                key: owned(1),
                members: (2..arity).map(owned).collect(),
            }
        }
        "SISMEMBER" => {
            if arity != 3 {
                return RespCommand::WrongArity("sismember".into());
            }
            RespCommand::SIsMember {
                key: owned(1),
                member: owned(2),
            }
        }
        "SCARD" => {
            if arity != 2 {
                return RespCommand::WrongArity("scard".into());
            }
            RespCommand::SCard { key: owned(1) }
        }
        "SMEMBERS" => {
            if arity != 2 {
                return RespCommand::WrongArity("smembers".into());
            }
            RespCommand::SMembers { key: owned(1) }
        }
        "SSCAN" => {
            if arity < 3 {
                return RespCommand::WrongArity("sscan".into());
            }
            RespCommand::SScan { key: owned(1) }
        }
        "SPOP" => {
            if arity != 2 && arity != 3 {
                return RespCommand::WrongArity("spop".into());
            }
            let count = if arity == 3 {
                match parse_i64(arg(2)).filter(|&c| c >= 0) {
                    Some(c) => Some(c as u32),
                    None => return RespCommand::InvalidInt("spop".into()),
                }
            } else {
                None
            };
            RespCommand::SPop {
                key: owned(1),
                count,
            }
        }
        "SRANDMEMBER" => {
            if arity != 2 && arity != 3 {
                return RespCommand::WrongArity("srandmember".into());
            }
            let count = if arity == 3 {
                match parse_i64(arg(2)) {
                    // 负 count (Redis 允许重复) v1 按绝对值去重处理
                    Some(c) => Some(c.unsigned_abs() as u32),
                    None => return RespCommand::InvalidInt("srandmember".into()),
                }
            } else {
                None
            };
            RespCommand::SRandMember {
                key: owned(1),
                count,
            }
        }
        "SMISMEMBER" => {
            if arity < 3 {
                return RespCommand::WrongArity("smismember".into());
            }
            RespCommand::SMisMember {
                key: owned(1),
                members: (2..arity).map(owned).collect(),
            }
        }
        "SINTERCARD" => {
            // SINTERCARD numkeys key... [LIMIT n]
            if arity < 3 {
                return RespCommand::WrongArity("sintercard".into());
            }
            let Some(numkeys) = parse_i64(arg(1)).filter(|&n| n > 0).map(|n| n as usize) else {
                return RespCommand::InvalidInt("sintercard".into());
            };
            if arity < 2 + numkeys {
                return RespCommand::WrongArity("sintercard".into());
            }
            let keys: Vec<Vec<u8>> = (2..2 + numkeys).map(owned).collect();
            // 可选 LIMIT n
            let mut limit = 0usize;
            if arity >= 2 + numkeys + 2 && arg(2 + numkeys).eq_ignore_ascii_case(b"LIMIT") {
                let Some(l) = parse_i64(arg(2 + numkeys + 1))
                    .filter(|&l| l >= 0)
                    .map(|l| l as usize)
                else {
                    return RespCommand::InvalidInt("sintercard".into());
                };
                limit = l;
            }
            RespCommand::SInterCard { keys, limit }
        }
        "SINTER" | "SUNION" | "SDIFF" => {
            if arity < 2 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let op = match name {
                "SINTER" => SetAlgOp::Inter,
                "SUNION" => SetAlgOp::Union,
                _ => SetAlgOp::Diff,
            };
            RespCommand::SetAlg {
                op,
                keys: (1..arity).map(owned).collect(),
            }
        }
        "SINTERSTORE" | "SUNIONSTORE" | "SDIFFSTORE" => {
            if arity < 3 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let op = match name {
                "SINTERSTORE" => SetAlgOp::Inter,
                "SUNIONSTORE" => SetAlgOp::Union,
                _ => SetAlgOp::Diff,
            };
            RespCommand::SetAlgStore {
                op,
                dst: owned(1),
                keys: (2..arity).map(owned).collect(),
            }
        }
        "SELECT" => {
            // ⭐ Y2: SQL 已迁独立端口, SELECT 回归纯 Redis 选库语义
            if arity != 2 {
                return RespCommand::WrongArity("select".into());
            }
            let Some(idx) = parse_i64(arg(1)) else {
                return RespCommand::InvalidInt("select".into());
            };
            RespCommand::Select { idx }
        }
        _ => unreachable!("command not handled by set parser"),
    }
}
