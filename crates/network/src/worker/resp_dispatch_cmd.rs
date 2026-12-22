//! RESP 命令分发主函数 (拆自 resp_dispatch.rs).
//!
//! `dispatch_resp_command`: 单条 RESP 命令 → 本地命令直接回 (占 seq 进重排缓冲),
//! KV/SQL 命令构 BatchOp 进 shard inbox.

use super::*;

mod bitmap;
mod hash;
mod hquery;
mod list;
mod misc;
mod multi;
mod set;
mod single;
mod vector;
mod zset;

// RESP dispatch needs separate connection, auth, and shard-routing state.
#[allow(clippy::too_many_arguments)]
pub(crate) fn dispatch_resp_command(
    conn: &mut ConnState,
    conn_id: u64,
    worker_id: u32,
    db: &std::sync::Arc<str>,
    table: &std::sync::Arc<str>,
    limits: &KvLimits,
    auth_password: &Option<String>,
    db_view: &std::sync::Arc<shard_manager::DbDirView>,
    shard_inboxes: &[SharedTaskInbox],
    num_shards: usize,
    cmd: RespCommand,
) {
    // ⭐ H4: 命令计数 (relaxed 单次原子加, 热路径零锁)
    crate::metrics::KV_OPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let codec = RespCodec::new();
    let seq = conn.next_seq;
    conn.next_seq += 1;

    // AUTH 门禁: 未认证时只放行 AUTH/HELLO/QUIT
    if !conn.authenticated
        && !matches!(
            cmd,
            RespCommand::Auth { .. } | RespCommand::Hello(_) | RespCommand::Quit
        )
    {
        conn.resp_complete(seq, codec.encode_error("NOAUTH Authentication required."));
        return;
    }

    // These commands push their own shard-grouped tasks directly.  Drain any
    // preceding deferred single-key tasks first, otherwise a same-shard group
    // could overtake an earlier SET/GET from this RESP pipeline.
    if matches!(
        &cmd,
        RespCommand::MGet { .. }
            | RespCommand::MSet { .. }
            | RespCommand::MSetNx { .. }
            | RespCommand::SInterCard { .. }
            | RespCommand::SetAlg { .. }
            | RespCommand::SetAlgStore { .. }
            | RespCommand::ZSetStore { .. }
            | RespCommand::PutVec { .. }
            | RespCommand::GetVec { .. }
            | RespCommand::VecSearch { .. }
            | RespCommand::DeleteVec { .. }
    ) {
        conn.flush_resp_tasks(shard_inboxes);
    }

    if vector::matches(&cmd) {
        vector::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if single::matches(&cmd) {
        single::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if multi::matches(&cmd) {
        multi::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if misc::matches(&cmd) {
        misc::dispatch(conn, seq, &codec, auth_password, db_view, cmd);
        return;
    }
    if hash::matches(&cmd) {
        hash::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if hquery::matches(&cmd) {
        hquery::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            db_view,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if set::matches(&cmd) {
        set::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if list::matches(&cmd) {
        list::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if zset::matches(&cmd) {
        zset::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    if bitmap::matches(&cmd) {
        bitmap::dispatch(
            conn,
            conn_id,
            worker_id,
            seq,
            &codec,
            db,
            table,
            limits,
            shard_inboxes,
            num_shards,
            cmd,
        );
        return;
    }
    unreachable!("unhandled RESP command");
}
