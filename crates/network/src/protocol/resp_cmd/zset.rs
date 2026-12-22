// RESP 命令解析子模块：zset 命令族。
use super::CmdArgs;
use crate::protocol::resp::{RespCommand, parse_f64, parse_i64, parse_score_bound};

pub(super) fn matches(name: &str) -> bool {
    matches!(
        name,
        "ZINTERSTORE"
            | "ZUNIONSTORE"
            | "ZADD"
            | "ZREM"
            | "ZSCORE"
            | "ZCARD"
            | "ZINCRBY"
            | "ZRANGE"
            | "ZREVRANGE"
            | "ZRANGEBYSCORE"
            | "ZRANK"
            | "ZREVRANK"
            | "GEOADD"
            | "GEOPOS"
            | "GEODIST"
            | "GEOSEARCH"
            | "ZCOUNT"
            | "ZMSCORE"
            | "ZPOPMIN"
            | "ZPOPMAX"
    )
}

pub(super) fn dispatch(ctx: &CmdArgs, name: &str) -> RespCommand {
    let arg = |i: usize| ctx.arg(i);
    let owned = |i: usize| ctx.owned(i);
    let arity = ctx.arity();
    match name {
        "ZINTERSTORE" | "ZUNIONSTORE" => {
            // ZINTERSTORE dst numkeys key... (WEIGHTS/AGGREGATE 本轮不支持)
            if arity < 4 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let Some(numkeys) = parse_i64(arg(2)).filter(|&n| n > 0).map(|n| n as usize) else {
                return RespCommand::InvalidInt(name.to_ascii_lowercase());
            };
            if arity != 3 + numkeys {
                // 含 WEIGHTS/AGGREGATE 或 numkeys 不匹配 → 本轮拒绝
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            RespCommand::ZSetStore {
                inter: name == "ZINTERSTORE",
                dst: owned(1),
                keys: (3..arity).map(owned).collect(),
            }
        }
        "ZADD" => {
            if arity < 4 || !(arity - 2).is_multiple_of(2) {
                return RespCommand::WrongArity("zadd".into());
            }
            let mut pairs = Vec::new();
            let mut i = 2;
            while i < arity {
                let Some(score) = std::str::from_utf8(arg(i))
                    .ok()
                    .and_then(|s| s.parse::<f64>().ok())
                    .filter(|f| !f.is_nan())
                else {
                    return RespCommand::InvalidFloat("zadd".into());
                };
                pairs.push((score, owned(i + 1)));
                i += 2;
            }
            RespCommand::ZAdd {
                key: owned(1),
                pairs,
            }
        }
        "ZREM" => {
            if arity < 3 {
                return RespCommand::WrongArity("zrem".into());
            }
            RespCommand::ZRem {
                key: owned(1),
                members: (2..arity).map(owned).collect(),
            }
        }
        "ZSCORE" => {
            if arity != 3 {
                return RespCommand::WrongArity("zscore".into());
            }
            RespCommand::ZScore {
                key: owned(1),
                member: owned(2),
            }
        }
        "ZCARD" => {
            if arity != 2 {
                return RespCommand::WrongArity("zcard".into());
            }
            RespCommand::ZCard { key: owned(1) }
        }
        "ZINCRBY" => {
            if arity != 4 {
                return RespCommand::WrongArity("zincrby".into());
            }
            let Some(delta) = std::str::from_utf8(arg(2))
                .ok()
                .and_then(|s| s.parse::<f64>().ok())
                .filter(|f| f.is_finite())
            else {
                return RespCommand::InvalidFloat("zincrby".into());
            };
            RespCommand::ZIncrBy {
                key: owned(1),
                delta,
                member: owned(3),
            }
        }
        "ZRANGE" | "ZREVRANGE" => {
            if arity != 4 && arity != 5 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let (Some(start), Some(end)) = (parse_i64(arg(2)), parse_i64(arg(3))) else {
                return RespCommand::InvalidInt(name.to_ascii_lowercase());
            };
            let withscores = arity == 5 && arg(4).eq_ignore_ascii_case(b"WITHSCORES");
            RespCommand::ZRange {
                key: owned(1),
                start,
                end,
                rev: name == "ZREVRANGE",
                withscores,
            }
        }
        "ZRANGEBYSCORE" => {
            if arity != 4 && arity != 5 {
                return RespCommand::WrongArity("zrangebyscore".into());
            }
            let (Some(min), Some(max)) = (parse_score_bound(arg(2)), parse_score_bound(arg(3)))
            else {
                return RespCommand::InvalidFloat("zrangebyscore".into());
            };
            let withscores = arity == 5 && arg(4).eq_ignore_ascii_case(b"WITHSCORES");
            RespCommand::ZRangeByScore {
                key: owned(1),
                min,
                max,
                withscores,
            }
        }
        "ZRANK" | "ZREVRANK" => {
            if arity != 3 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            RespCommand::ZRank {
                key: owned(1),
                member: owned(2),
                rev: name == "ZREVRANK",
            }
        }
        "GEOADD" => {
            // GEOADD key lon lat member ... (NX/XX/CH 本轮不支持)
            if arity < 5 || !(arity - 2).is_multiple_of(3) {
                return RespCommand::WrongArity("geoadd".into());
            }
            let mut pairs = Vec::new();
            let mut i = 2;
            while i < arity {
                let (Some(lon), Some(lat)) = (parse_f64(arg(i)), parse_f64(arg(i + 1))) else {
                    return RespCommand::InvalidFloat("geoadd".into());
                };
                let Some(bits) = crate::geo_bridge::encode(lon, lat) else {
                    return RespCommand::InvalidFloat("geoadd".into()); // 超经纬度范围
                };
                pairs.push((bits as f64, owned(i + 2)));
                i += 3;
            }
            // ⭐ 直接复用 ZAdd 全链路 (score = geohash), 回 :新增数 (Redis 同)
            RespCommand::ZAdd {
                key: owned(1),
                pairs,
            }
        }
        "GEOPOS" => {
            if arity < 3 {
                return RespCommand::WrongArity("geopos".into());
            }
            RespCommand::GeoPos {
                key: owned(1),
                members: (2..arity).map(owned).collect(),
            }
        }
        "GEODIST" => {
            if arity != 4 && arity != 5 {
                return RespCommand::WrongArity("geodist".into());
            }
            let factor = if arity == 5 {
                match crate::geo_bridge::unit_factor(arg(4)) {
                    Some(f) => f,
                    None => return RespCommand::InvalidFloat("geodist".into()),
                }
            } else {
                1.0
            };
            RespCommand::GeoDist {
                key: owned(1),
                m1: owned(2),
                m2: owned(3),
                factor,
            }
        }
        "GEOSEARCH" => {
            // GEOSEARCH key FROMLONLAT lon lat BYRADIUS r unit
            //           [ASC|DESC] [COUNT n] [WITHCOORD] [WITHDIST]
            // (FROMMEMBER / BYBOX 本轮不支持)
            if arity < 8 {
                return RespCommand::WrongArity("geosearch".into());
            }
            if !arg(2).eq_ignore_ascii_case(b"FROMLONLAT")
                || !arg(5).eq_ignore_ascii_case(b"BYRADIUS")
            {
                return RespCommand::WrongArity("geosearch".into());
            }
            let (Some(lon), Some(lat), Some(r)) =
                (parse_f64(arg(3)), parse_f64(arg(4)), parse_f64(arg(6)))
            else {
                return RespCommand::InvalidFloat("geosearch".into());
            };
            let Some(factor) = crate::geo_bridge::unit_factor(arg(7)) else {
                return RespCommand::InvalidFloat("geosearch".into());
            };
            let (mut asc, mut count, mut withcoord, mut withdist) = (true, 0usize, false, false);
            let mut i = 8;
            while i < arity {
                let a = arg(i);
                if a.eq_ignore_ascii_case(b"ASC") {
                    asc = true;
                } else if a.eq_ignore_ascii_case(b"DESC") {
                    asc = false;
                } else if a.eq_ignore_ascii_case(b"WITHCOORD") {
                    withcoord = true;
                } else if a.eq_ignore_ascii_case(b"WITHDIST") {
                    withdist = true;
                } else if a.eq_ignore_ascii_case(b"COUNT") && i + 1 < arity {
                    let Some(c) = parse_i64(arg(i + 1)).filter(|&c| c > 0) else {
                        return RespCommand::InvalidInt("geosearch".into());
                    };
                    count = c as usize;
                    i += 1;
                } else {
                    return RespCommand::WrongArity("geosearch".into());
                }
                i += 1;
            }
            RespCommand::GeoSearch {
                key: owned(1),
                lon,
                lat,
                radius_m: r * factor,
                asc,
                count,
                withcoord,
                withdist,
            }
        }
        "ZCOUNT" => {
            if arity != 4 {
                return RespCommand::WrongArity("zcount".into());
            }
            let (Some(min), Some(max)) = (parse_score_bound(arg(2)), parse_score_bound(arg(3)))
            else {
                return RespCommand::InvalidFloat("zcount".into());
            };
            RespCommand::ZCount {
                key: owned(1),
                min,
                max,
            }
        }
        "ZMSCORE" => {
            if arity < 3 {
                return RespCommand::WrongArity("zmscore".into());
            }
            RespCommand::ZMScore {
                key: owned(1),
                members: (2..arity).map(owned).collect(),
            }
        }
        "ZPOPMIN" | "ZPOPMAX" => {
            if arity != 2 && arity != 3 {
                return RespCommand::WrongArity(name.to_ascii_lowercase());
            }
            let count = if arity == 3 {
                match parse_i64(arg(2)).filter(|&c| c >= 0) {
                    Some(c) => c as u32,
                    None => return RespCommand::InvalidInt(name.to_ascii_lowercase()),
                }
            } else {
                1
            };
            RespCommand::ZPop {
                key: owned(1),
                rev: name == "ZPOPMAX",
                count,
            }
        }
        _ => unreachable!("command not handled by zset parser"),
    }
}
