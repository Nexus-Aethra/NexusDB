// RESP 命令分发子模块：vector 命令族。
use super::super::*;

pub(super) fn matches(cmd: &RespCommand) -> bool {
    matches!(
        cmd,
        RespCommand::PutVec { .. }
            | RespCommand::GetVec { .. }
            | RespCommand::VecSearch { .. }
            | RespCommand::DeleteVec { .. }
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
        RespCommand::PutVec {
            key,
            dim,
            metric,
            model_id,
            model_version,
            values,
        } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let (scope, id) = match crate::protocol::resp_cmd::vector_point_parts(&key) {
                Ok(parts) => parts,
                Err(msg) => {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            };
            let Ok(scope) = std::str::from_utf8(scope).map(str::to_owned) else {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_KEY"));
                return;
            };
            if dim == 0 {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_DIM"));
                return;
            }
            if values.len() != dim as usize {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_LENGTH"));
                return;
            }
            let metric = match crate::protocol::resp_cmd::parse_vector_metric(&metric) {
                Ok(metric) => metric,
                Err(msg) => {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            };
            let (Ok(model_id), Ok(model_version)) = (
                String::from_utf8(model_id),
                String::from_utf8(model_version),
            ) else {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_METADATA"));
                return;
            };
            let meta = storage::vector::VectorMeta {
                dim,
                dtype: storage::vector::VectorDtype::F32,
                normalized: false,
                metric: Some(metric),
                model_id,
                model_version,
            };
            let val = match storage::vector::try_encode(&meta, &values) {
                Ok(payload) => payload,
                Err(error) => {
                    conn.resp_complete(seq, codec.encode_error(&vector_codec_error(error)));
                    return;
                }
            };
            if let Err(msg) = validate_kv(&key, val.len(), limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let sid = hash_route_key(db.as_ref(), table.as_ref(), &key, num_shards);
            let op = BatchOp::PutVec {
                db: db.clone(),
                table: table.clone(),
                scope,
                key: id.to_vec(),
                val,
            };
            push_task_grouped(conn_id, seq, worker_id, 0, sid, op, shard_inboxes);
        }
        RespCommand::GetVec { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let (scope, id) = match crate::protocol::resp_cmd::vector_point_parts(&key) {
                Ok(parts) => parts,
                Err(msg) => {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            };
            let Ok(scope) = std::str::from_utf8(scope).map(str::to_owned) else {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_KEY"));
                return;
            };
            let sid = hash_route_key(db.as_ref(), table.as_ref(), &key, num_shards);
            let op = BatchOp::GetVec {
                db: db.clone(),
                table: table.clone(),
                scope,
                key: id.to_vec(),
            };
            push_task_grouped(conn_id, seq, worker_id, 0, sid, op, shard_inboxes);
        }
        RespCommand::VecSearch {
            prefix,
            dim,
            metric,
            k,
            query,
        } => {
            if let Err(msg) = validate_kv(&prefix, query.len().saturating_mul(4), limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let scope = match crate::protocol::resp_cmd::vector_search_scope(&prefix) {
                Ok(scope) => scope,
                Err(msg) => {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            };
            let Ok(scope) = std::str::from_utf8(scope).map(str::to_owned) else {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_KEY"));
                return;
            };
            if dim == 0 {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_DIM"));
                return;
            }
            if k == 0 {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_K"));
                return;
            }
            if query.len() != dim as usize {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_LENGTH"));
                return;
            }
            let metric = match crate::protocol::resp_cmd::parse_vector_metric(&metric) {
                Ok(metric) => metric,
                Err(msg) => {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            };
            let scope_bytes = scope.as_bytes();
            let sid =
                match vector_affinity_shard(db.as_ref(), table.as_ref(), scope_bytes, num_shards) {
                    Ok(sid) => sid,
                    Err(msg) => {
                        conn.resp_complete(seq, codec.encode_error(&msg));
                        return;
                    }
                };
            let op = BatchOp::VecSearch {
                db: db.clone(),
                table: table.clone(),
                scope,
                prefix,
                query,
                metric,
                k: k as usize,
            };
            push_task_grouped(conn_id, seq, worker_id, 0, sid, op, shard_inboxes);
        }
        RespCommand::DeleteVec { key } => {
            if let Err(msg) = validate_kv(&key, 0, limits) {
                conn.resp_complete(seq, codec.encode_error(&msg));
                return;
            }
            let (scope, id) = match crate::protocol::resp_cmd::vector_point_parts(&key) {
                Ok(parts) => parts,
                Err(msg) => {
                    conn.resp_complete(seq, codec.encode_error(&msg));
                    return;
                }
            };
            let Ok(scope) = std::str::from_utf8(scope).map(str::to_owned) else {
                conn.resp_complete(seq, codec.encode_error("ERR_INVALID_KEY"));
                return;
            };
            let sid = hash_route_key(db.as_ref(), table.as_ref(), &key, num_shards);
            let op = BatchOp::DeleteVec {
                db: db.clone(),
                table: table.clone(),
                scope,
                key: id.to_vec(),
            };
            push_task_grouped(conn_id, seq, worker_id, 0, sid, op, shard_inboxes);
        }
        _ => unreachable!("command not handled by vector dispatcher"),
    }
}

fn vector_affinity_shard(
    db: &str,
    table: &str,
    scope: &[u8],
    num_shards: usize,
) -> Result<usize, String> {
    let routing = shard_manager::active_routing();
    if routing.policy != shard_manager::RoutingPolicy::Affinity
        || routing.domain_depth != 2
        || routing.separator != b':'
    {
        return Err("ERR_VECSEARCH_REQUIRES_AFFINITY".into());
    }
    let mut domain = b"vec:".to_vec();
    domain.extend_from_slice(scope);
    let mut probe = domain.clone();
    probe.extend_from_slice(b":probe");
    if routing.domain_of(&probe) != domain.as_slice() {
        return Err("ERR_VECSEARCH_REQUIRES_AFFINITY".into());
    }
    Ok(shard_manager::route_with(
        routing, db, table, &domain, num_shards,
    ))
}

fn vector_codec_error(error: storage::vector::VectorError) -> String {
    match error {
        storage::vector::VectorError::ZeroDimension => "ERR_INVALID_DIM".into(),
        storage::vector::VectorError::ValueCountMismatch { .. }
        | storage::vector::VectorError::PayloadLengthMismatch { .. }
        | storage::vector::VectorError::DimensionTooLarge { .. } => "ERR_INVALID_LENGTH".into(),
        storage::vector::VectorError::MetadataTooLarge { .. } => "ERR_INVALID_METADATA".into(),
        other => format!("ERR_INVALID_VECTOR: {other}"),
    }
}
