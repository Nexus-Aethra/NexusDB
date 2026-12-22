//! ⭐ Phase K: 统一 key 命名空间编码.
//!
//! 所有进入 table BTree 的 user key 都编码为
//! `[kind u8][subkind u8?][varint klen][user_key][suffix?]`:
//! - **长度前缀**消除 key/field 拼接的分隔符歧义 (二进制安全, 可含 `\x00`)
//! - **kind 类型字节**隔离 String / Hash / List / Set / ZSet 命名空间, 无跨类型冲突
//! - 一个集合的所有子行共享精确前缀 `[kind][sub][klen][key]`, 在有序 BTree 里
//!   天然连续, 可被前缀范围扫描精确圈选 (`user:1` 不误扫 `user:10`, 因 klen 位先分叉)
//!
//! String 只有单行 `[S][klen][key]` (无 subkind); 复合结构有 meta 行 (subkind 0)
//! + data 行 (subkind 1), ZSet 额外有 score 索引行 (subkind 2).
//!
//! **编码只在存储边界**: 协议层 / 跨 shard 路由仍用裸 (db,table,key), 仅
//! `engine::table_*` 与复合结构 op 往 BTree 读写那层做 encode/decode.

mod index;
mod keys;
mod order;
mod primitives;

#[cfg(test)]
mod tests;

pub use index::*;
pub use keys::*;
pub use order::*;
pub use primitives::*;
