// ⭐ 解耦 2026-08: StorageEngine 数据读写物理层 (从 engine.rs 拆出).
// 职责: table_put/get/delete、物理页读写 (put_physical/get_physical)、批量读写.

mod context;
mod meta_init;
mod physical;
mod stats;
mod table;

#[cfg(test)]
mod p1_3_tests;
#[cfg(test)]
mod vector_crc_tests;

pub(crate) use meta_init::init_meta_page;
