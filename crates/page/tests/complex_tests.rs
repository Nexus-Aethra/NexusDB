//! 复杂场景测试: 频繁增删 + 边界条件 + 特殊模式.
//!
//! 与 stress_tests.rs 互补, 重点测试:
//! - 反复 insert + delete 同一个 key
//! - 头部/尾部/中间连续插入
//! - 二进制 keys (非 UTF-8)
//! - 长前缀 / 短前缀混合
//! - 各种 value 长度 (空 / 极长)
//! - 多页 split 后的复杂路由
//! - 段边界附近插入
//! - 删除后立即重新插入

use page::{
    internal_child, internal_delete, internal_insert, internal_new, internal_split, leaf_delete,
    leaf_get, leaf_insert, leaf_new, leaf_split, page_free_off, page_free_space, page_key_count,
    page_set_vpid, read_checkpoint_header,
};

#[path = "complex_tests/internal.rs"]
mod internal;
#[path = "complex_tests/leaf_insert_patterns.rs"]
mod leaf_insert_patterns;
#[path = "complex_tests/leaf_keys_and_values.rs"]
mod leaf_keys_and_values;
#[path = "complex_tests/leaf_space_and_bulk.rs"]
mod leaf_space_and_bulk;
#[path = "complex_tests/leaf_split_lifecycle.rs"]
mod leaf_split_lifecycle;
