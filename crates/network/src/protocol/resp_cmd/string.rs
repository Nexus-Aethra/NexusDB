// RESP 命令解析子模块：string 命令族。
use super::CmdArgs;
use crate::protocol::resp::{RespCommand, parse_i64};

pub(super) fn matches(name: &str) -> bool {
    matches!(
        name,
        "GET"
            | "DEL"
            | "MGET"
            | "MSET"
            | "PING"
            | "INCR"
            | "DECR"
            | "INCRBY"
            | "DECRBY"
            | "INCRBYFLOAT"
            | "APPEND"
            | "EXISTS"
            | "TYPE"
            | "GETRANGE"
            | "SUBSTR"
            | "GETDEL"
            | "GETSET"
            | "MSETNX"
            | "ECHO"
            | "AUTH"
            | "QUIT"
            | "COMMAND"
    )
}

pub(super) fn dispatch(ctx: &CmdArgs, name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    match name {
        "GET" => {
            if arity != 2 {
                return RespCommand::WrongArity("get".into());
            }
            RespCommand::Get { key: owned(1) }
        }
        "DEL" => {
            if arity < 2 {
                return RespCommand::WrongArity("del".into());
            }
            RespCommand::Del {
                keys: (1..arity).map(owned).collect(),
            }
        }
        "MGET" => {
            if arity < 2 {
                return RespCommand::WrongArity("mget".into());
            }
            RespCommand::MGet {
                keys: (1..arity).map(owned).collect(),
            }
        }
        "MSET" => {
            if arity < 3 || !(arity - 1).is_multiple_of(2) {
                return RespCommand::WrongArity("mset".into());
            }
            let pairs = (1..arity)
                .step_by(2)
                .map(|i| {
                    let payload = arg(i + 1);
                    let mut value = Vec::with_capacity(1 + payload.len());
                    value.push(crate::value_codec::TAG_RAW);
                    value.extend_from_slice(payload);
                    (owned(i), value)
                })
                .collect();
            RespCommand::MSet { pairs }
        }
        "PING" => match arity {
            1 => RespCommand::Ping(None),
            2 => RespCommand::Ping(Some(owned(1))),
            _ => RespCommand::WrongArity("ping".into()),
        },
        "INCR" | "DECR" => {
            if arity != 2 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            RespCommand::Incr {
                key: owned(1),
                delta: if name == "INCR" { 1 } else { -1 },
            }
        }
        "INCRBY" | "DECRBY" => {
            if arity != 3 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let Some(n) = std::str::from_utf8(arg(2))
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
            else {
                // 非法数字参数 → -ERR value is not an integer
                return RespCommand::InvalidInt(name.to_ascii_lowercase());
            };
            RespCommand::Incr {
                key: owned(1),
                delta: if name == "INCRBY" {
                    n
                } else {
                    n.wrapping_neg()
                },
            }
        }
        "INCRBYFLOAT" => {
            if arity != 3 {
                return RespCommand::WrongArity("incrbyfloat".into());
            }
            let Some(f) = std::str::from_utf8(arg(2))
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|f| f.is_finite())
            else {
                return RespCommand::InvalidFloat("incrbyfloat".into());
            };
            RespCommand::IncrFloat {
                key: owned(1),
                delta: f,
            }
        }
        "APPEND" => {
            if arity != 3 {
                return RespCommand::WrongArity("append".into());
            }
            RespCommand::Append {
                key: owned(1),
                suffix: owned(2),
            }
        }
        "EXISTS" => {
            if arity < 2 {
                return RespCommand::WrongArity("exists".into());
            }
            RespCommand::Exists {
                keys: (1..arity).map(owned).collect(),
            }
        }
        "TYPE" => {
            if arity != 2 {
                return RespCommand::WrongArity("type".into());
            }
            RespCommand::TypeOf { key: owned(1) }
        }
        "GETRANGE" | "SUBSTR" => {
            if arity != 4 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let (Some(start), Some(end)) = (parse_i64(arg(2)), parse_i64(arg(3))) else {
                return RespCommand::InvalidInt(name.to_ascii_lowercase());
            };
            RespCommand::GetRange {
                key: owned(1),
                start,
                end,
            }
        }
        "GETDEL" => {
            if arity != 2 {
                return RespCommand::WrongArity("getdel".into());
            }
            RespCommand::GetDel { key: owned(1) }
        }
        "GETSET" => {
            if arity != 3 {
                return RespCommand::WrongArity("getset".into());
            }
            let payload = arg(2);
            let mut value = Vec::with_capacity(1 + payload.len());
            value.push(crate::value_codec::TAG_RAW);
            value.extend_from_slice(payload);
            RespCommand::GetSet {
                key: owned(1),
                value,
            }
        }
        "MSETNX" => {
            if arity < 3 || !(arity - 1).is_multiple_of(2) {
                return RespCommand::WrongArity("msetnx".into());
            }
            let pairs = (1..arity)
                .step_by(2)
                .map(|i| {
                    let payload = arg(i + 1);
                    let mut value = Vec::with_capacity(1 + payload.len());
                    value.push(crate::value_codec::TAG_RAW);
                    value.extend_from_slice(payload);
                    (owned(i), value)
                })
                .collect();
            RespCommand::MSetNx { pairs }
        }
        "ECHO" => {
            if arity != 2 {
                return RespCommand::WrongArity("echo".into());
            }
            RespCommand::Echo(owned(1))
        }
        "AUTH" => match arity {
            2 => RespCommand::Auth {
                user: None,
                pass: owned(1),
            },
            3 => RespCommand::Auth {
                user: Some(owned(1)),
                pass: owned(2),
            },
            _ => RespCommand::WrongArity("auth".into()),
        },
        "QUIT" => RespCommand::Quit,
        "COMMAND" => RespCommand::Command,
        _ => unreachable!("command not handled by string parser"),
    }
}
