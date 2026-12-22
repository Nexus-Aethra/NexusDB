//! Page 层全面压力测试.
//!
//! 覆盖场景:
//! 1. 大量 key 插入 (>=500, 触发多次 checkpoint 分裂)
//! 2. 插入后全量查询
//! 3. 增量插入混合前缀
//! 4. 增量后查询 + 原有 key 验证仍在
//! 5. 强制 page split
//! 6. split 后增量插入
//! 7. split 后总量查询
//! 8. 删除穿插验证
//! 9. checkpoint 数组完整性校验
//! 10. Internal Page 大量 separator + 分裂 + 路由

use page::{
    ItemKind, PageIndex, internal_child, internal_insert, internal_new, internal_split,
    leaf_delete, leaf_get, leaf_insert, leaf_new, leaf_split, page_free_off, page_free_space,
    page_key_count, page_set_vpid, read_checkpoint_header,
};

#[path = "stress_tests/internal_stress.rs"]
mod internal_stress;
#[path = "stress_tests/leaf_boundary_and_chaos.rs"]
mod leaf_boundary_and_chaos;
#[path = "stress_tests/leaf_edge_cases.rs"]
mod leaf_edge_cases;
#[path = "stress_tests/leaf_growth.rs"]
mod leaf_growth;
#[path = "stress_tests/leaf_split_and_prefix.rs"]
mod leaf_split_and_prefix;
