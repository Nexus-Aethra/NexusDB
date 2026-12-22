// RESP 命令解析子模块：vector 命令族。
use super::{CmdArgs, parse_f32_values, parse_u32};
use crate::protocol::resp::RespCommand;

pub(super) fn matches(name: &str) -> bool {
    matches!(name, "PUTVEC" | "GETVEC" | "VECSEARCH" | "DELVEC")
}

pub(super) fn dispatch(ctx: &CmdArgs, _name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    let buf = ctx.buf;
    let args = ctx.args;
    match _name {
        "PUTVEC" => {
            if arity < 6 {
                return RespCommand::WrongArity("putvec".into());
            }
            let Some(dim) = parse_u32(arg(2)) else {
                return RespCommand::InvalidInt("putvec".into());
            };
            let Some(values) = parse_f32_values(buf, args, 6) else {
                return RespCommand::InvalidFloat("putvec".into());
            };
            RespCommand::PutVec {
                key: owned(1),
                dim,
                metric: owned(3),
                model_id: owned(4),
                model_version: owned(5),
                values,
            }
        }
        "GETVEC" => {
            if arity != 2 {
                return RespCommand::WrongArity("getvec".into());
            }
            RespCommand::GetVec { key: owned(1) }
        }
        "VECSEARCH" => {
            if arity < 6 {
                return RespCommand::WrongArity("vecsearch".into());
            }
            let (Some(dim), Some(k)) = (parse_u32(arg(2)), parse_u32(arg(4))) else {
                return RespCommand::InvalidInt("vecsearch".into());
            };
            let Some(query) = parse_f32_values(buf, args, 5) else {
                return RespCommand::InvalidFloat("vecsearch".into());
            };
            RespCommand::VecSearch {
                prefix: owned(1),
                dim,
                metric: owned(3),
                k,
                query,
            }
        }
        "DELVEC" => {
            if arity != 2 {
                return RespCommand::WrongArity("delvec".into());
            }
            RespCommand::DeleteVec { key: owned(1) }
        }
        _ => unreachable!("command not handled by vector parser"),
    }
}
