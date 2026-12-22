//! ⭐ Phase H: 复合数据结构操作 (Hash; Set/List/ZSet 后续同居此模块).
//!
//! 每个复合结构 = meta 行 (subkind 0, 存 `[kind 1B][count u64 LE]`) +
//! N 条 data 行 (subkind 1, 每 field/member 一行), 全部是普通 BTree 行,
//! 与 COW/GC/溢出页体系正交. 编码见 `keyspace`.
//!
//! ## WRONGTYPE 不变量 (v1)
//! - 复合 op 先查 String 行: 存在 → `RegistryError::WrongType`
//!   (SET 覆盖后旧复合行不可见, 与 Redis 可见语义一致; 孤儿行由 DEL 清理)
//! - String GET 的 **miss 路径**查 hash meta (`table_get_typed`):
//!   命中路径零开销, miss 时 +1 点查
//! - `key_delete_any`: 删 String 行 + 探测复合 meta → 范围删全部行
//!   (顺带清 SET 覆盖产生的孤儿行)
//!
//! ## 已知 gap (v1, 文档记录)
//! - SET 覆盖复合 key 后, 旧复合行占空间直到 DEL (不可见但未回收)

mod hash;
mod keys;
mod meta;
mod set;
mod zset_read;
mod zset_write;
