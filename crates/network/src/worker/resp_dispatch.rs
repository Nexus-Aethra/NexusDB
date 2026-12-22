//! ⭐ 解耦 2026-08: RESP 命令分发 + 跨 shard 回包处理 (拆自 mod.rs).
//! dispatch_resp_command (RESP 命令 → 本地/KV/SQL 分派) +
//! handle_resp_shard_result (shard 回包 → 聚合/渲染/级联).
//! 2026-12: 按 SQL 适配命令族拆分子模块，根文件保留路由与投递入口.

use super::*;

mod pipeline;
mod range;
mod sql_delete;
mod sql_hdel;
mod sql_hget;
mod sql_hset;
mod sql_hsetnx;
mod sql_incr;

pub(crate) use pipeline::{hash_route_key, push_task, push_task_grouped};
pub(crate) use range::getrange_slice;
pub(crate) use sql_delete::{resp_sql_delete_with_schema, try_dispatch_resp_sql_delete};
pub(crate) use sql_hdel::{resp_sql_hdel_with_schema, try_dispatch_resp_sql_hdel};
pub(crate) use sql_hget::{
    resp_sql_hget_with_schema, try_dispatch_resp_sql_hget, try_dispatch_resp_sql_read,
};
pub(crate) use sql_hset::{resp_sql_hset_with_schema, try_dispatch_resp_sql_hset};
pub(crate) use sql_hsetnx::{resp_sql_hsetnx_with_schema, try_dispatch_resp_sql_hsetnx};
pub(crate) use sql_incr::{resp_sql_incr_with_schema, try_dispatch_resp_sql_incr};

#[cfg(test)]
mod tests {
    use super::*;

    /// ⭐ 审计 P2 (2026-10-17): worker 侧路由必须与 shard_manager 的规范实现
    /// (`router::route_hash`) 逐位相同 — 旧实现在三处复制 DefaultHasher 逻辑,
    /// 任一处漂移都会让同一 key 的写入路由与读集验证/索引查询落到不同 shard
    /// ("写成功却查不到"). 本测试把漂移直接变成红灯.
    #[test]
    fn hash_route_key_matches_shard_manager_single_source() {
        for (db, table, key) in [
            ("default", "users", &b"alice"[..]),
            ("app", "orders", b"o-123"),
            ("db", "t", b""),
            ("x", "y", &[0u8, 255, 1, 2, 3][..]),
        ] {
            for n in [1usize, 3, 8, 64] {
                assert_eq!(
                    hash_route_key(db, table, key, n),
                    shard_manager::router::route_hash(db, table, key, n),
                    "worker 路由与 shard_manager 规范实现漂移: {db}/{table}/{key:?} n={n}"
                );
            }
        }
    }
}
