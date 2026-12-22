// RESP 命令解析子模块：bitmap 命令族。
use super::CmdArgs;
use crate::protocol::resp::{RespCommand, parse_i64};

pub(super) fn matches(name: &str) -> bool {
    matches!(name, "SETBIT" | "GETBIT" | "BITCOUNT" | "BITPOS")
}

pub(super) fn dispatch(ctx: &CmdArgs, _name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    match _name {
        "SETBIT" => {
            if arity != 4 {
                return RespCommand::WrongArity("setbit".into());
            }
            let Some(offset) = parse_i64(arg(2)).filter(|&o| o >= 0).map(|o| o as u64) else {
                return RespCommand::InvalidInt("setbit".into());
            };
            let bit = match arg(3) {
                b"0" => false,
                b"1" => true,
                _ => return RespCommand::InvalidInt("setbit".into()),
            };
            RespCommand::SetBit {
                key: owned(1),
                offset,
                bit,
            }
        }
        "GETBIT" => {
            if arity != 3 {
                return RespCommand::WrongArity("getbit".into());
            }
            let Some(offset) = parse_i64(arg(2)).filter(|&o| o >= 0).map(|o| o as u64) else {
                return RespCommand::InvalidInt("getbit".into());
            };
            RespCommand::GetBit {
                key: owned(1),
                offset,
            }
        }
        "BITCOUNT" => {
            // BITCOUNT key [start end [BYTE]] (BIT 粒度本轮不支持)
            if arity != 2 && arity != 4 && arity != 5 {
                return RespCommand::WrongArity("bitcount".into());
            }
            if arity == 5 && !arg(4).eq_ignore_ascii_case(b"BYTE") {
                return RespCommand::WrongArity("bitcount".into());
            }
            let (start, end) = if arity >= 4 {
                match (parse_i64(arg(2)), parse_i64(arg(3))) {
                    (Some(s), Some(e)) => (s, e),
                    _ => return RespCommand::InvalidInt("bitcount".into()),
                }
            } else {
                (0, -1)
            };
            RespCommand::BitCount {
                key: owned(1),
                start,
                end,
            }
        }
        "BITPOS" => {
            // BITPOS key bit [start [end [BYTE]]]
            if !(3..=6).contains(&arity) {
                return RespCommand::WrongArity("bitpos".into());
            }
            if arity == 6 && !arg(5).eq_ignore_ascii_case(b"BYTE") {
                return RespCommand::WrongArity("bitpos".into());
            }
            let bit = match arg(2) {
                b"0" => false,
                b"1" => true,
                _ => return RespCommand::InvalidInt("bitpos".into()),
            };
            let start = if arity >= 4 {
                match parse_i64(arg(3)) {
                    Some(s) => s,
                    None => return RespCommand::InvalidInt("bitpos".into()),
                }
            } else {
                0
            };
            let end = if arity >= 5 {
                match parse_i64(arg(4)) {
                    Some(e) => Some(e),
                    None => return RespCommand::InvalidInt("bitpos".into()),
                }
            } else {
                None
            };
            RespCommand::BitPos {
                key: owned(1),
                bit,
                start,
                end,
            }
        }
        _ => unreachable!("command not handled by bitmap parser"),
    }
}
