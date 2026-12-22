// RESP 命令分发子模块：hash 命令族。
use super::super::*;

pub(super) fn matches(cmd: &RespCommand) -> bool {
    matches!(
        cmd,
        RespCommand::HSet { .. }
            | RespCommand::HSetNx { .. }
            | RespCommand::HGet { .. }
            | RespCommand::HMGet { .. }
            | RespCommand::HDel { .. }
            | RespCommand::HExists { .. }
            | RespCommand::HLen { .. }
            | RespCommand::HGetAll { .. }
            | RespCommand::HKeys { .. }
            | RespCommand::HVals { .. }
            | RespCommand::HScan { .. }
            | RespCommand::HIncrBy { .. }
            | RespCommand::HIncrByFloat { .. }
            | RespCommand::HStrlen { .. }
            | RespCommand::HRandField { .. }
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn dispatch(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    seq: u64,
    codec: &RespCodec,
    db: &std::sync::Arc<str>,
    table: &std::sync::Arc<str>,
    limits: &KvLimits,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    cmd: RespCommand,
) {
    match cmd {
        RespCommand::HSet {
            key,
            pairs,
            reply_ok,
        } => {
            for (f, v) in &pairs {
                if let Err(msg) = validate_kv(&key, 0, limits)
                    .and_then(|_| validate_kv(f, v.len().saturating_sub(1), limits))
                {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            }
            if try_dispatch_resp_sql_hset(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                table.clone(),
                key.clone(),
                pairs.clone(),
                reply_ok,
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            if reply_ok {
                conn.hmset_ok.insert(seq);
            } // HMSET 回 +OK (Integer 转换)
            let op = BatchOp::HSet {
                db: db.clone(),
                table: table.clone(),
                key,
                pairs,
            };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HSetNx { key, field, value } => {
            if let Err(msg) = validate_kv(&key, 0, limits)
                .and_then(|_| validate_kv(&field, value.len().saturating_sub(1), limits))
            {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            if try_dispatch_resp_sql_hsetnx(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                table.clone(),
                key.clone(),
                field.clone(),
                value.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = BatchOp::HSetNx {
                db: db.clone(),
                table: table.clone(),
                key,
                field,
                val: value,
            };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HGet { key, field } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            if try_dispatch_resp_sql_hget(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                table.clone(),
                key.clone(),
                field.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = BatchOp::HGet {
                db: db.clone(),
                table: table.clone(),
                key,
                field,
            };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HMGet { key, fields } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HMGet {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
                fields: fields.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                fields,
                RespSqlReadMode::Fields,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HDel { key, fields } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            if try_dispatch_resp_sql_hdel(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                table.clone(),
                key.clone(),
                fields.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = BatchOp::HDel {
                db: db.clone(),
                table: table.clone(),
                key,
                fields,
            };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HExists { key, field } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HGet {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
                field: field.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                vec![field],
                RespSqlReadMode::Exists,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            conn.get_kind.insert(seq, GetKind::HExists);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HLen { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HLen {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                Vec::new(),
                RespSqlReadMode::Length,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HGetAll { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HGetAll {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                Vec::new(),
                RespSqlReadMode::AllPairs,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            conn.pairs_kind.insert(seq, PairsKind::All);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HKeys { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HGetAll {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                Vec::new(),
                RespSqlReadMode::Keys,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            conn.pairs_kind.insert(seq, PairsKind::Keys);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HVals { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HGetAll {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                Vec::new(),
                RespSqlReadMode::Values,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            conn.pairs_kind.insert(seq, PairsKind::Vals);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HScan { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HGetAll {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                Vec::new(),
                RespSqlReadMode::Scan,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            conn.pairs_kind.insert(seq, PairsKind::Scan);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HIncrBy { key, field, delta } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            if try_dispatch_resp_sql_incr(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                table.clone(),
                key.clone(),
                field.clone(),
                RespSqlIncrDelta::Int(delta),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = BatchOp::HIncrBy {
                db: db.clone(),
                table: table.clone(),
                key,
                field,
                delta,
            };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HIncrByFloat { key, field, delta } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            if try_dispatch_resp_sql_incr(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                table.clone(),
                key.clone(),
                field.clone(),
                RespSqlIncrDelta::Float(delta),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let op = BatchOp::HIncrByFloat {
                db: db.clone(),
                table: table.clone(),
                key,
                field,
                delta,
            };
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        // ---- ⭐ Phase Set: Set (单 key 直推; 代数类跨 shard 聚合) ----
        RespCommand::HStrlen { key, field } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            // 复用 HGet + Strlen 语义转换 (miss → :0)
            let fallback = BatchOp::HGet {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
                field: field.clone(),
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                vec![field],
                RespSqlReadMode::Strlen,
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            conn.get_kind.insert(seq, GetKind::Strlen);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        RespCommand::HRandField {
            key,
            count,
            withvalues,
        } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let fallback = BatchOp::HRandField {
                db: db.clone(),
                table: table.clone(),
                key: key.clone(),
                count: count.unwrap_or(1),
                withvalues,
            };
            if try_dispatch_resp_sql_read(
                conn,
                conn_id,
                seq,
                worker_id,
                db.clone(),
                key,
                Vec::new(),
                RespSqlReadMode::Rand { count, withvalues },
                fallback.clone(),
                shard_inboxes,
                num_shards,
            ) {
                return;
            }
            let kind = match (count, withvalues) {
                (None, _) => PairsKind::OneKey,
                (Some(_), true) => PairsKind::All,
                (Some(_), false) => PairsKind::Keys,
            };
            conn.pairs_kind.insert(seq, kind);
            let op = fallback;
            push_task(conn, conn_id, seq, worker_id, op, shard_inboxes, num_shards);
        }
        // ---- ⭐ Phase G: Geo (复用 ZSet 链路 + 渲染钩子) ----
        _ => unreachable!("command not handled by hash dispatcher"),
    }
}
