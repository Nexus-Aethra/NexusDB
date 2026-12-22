//! 核心类型与常量 (来自 DESIGN §4.3.1, §4.3.10, §4.3.11).
//!
//! ⭐ PidLocation 必须 8 字节固定 — MetaCache 一项 8B slot (1MB index = 128K slot).

mod ids;
mod layout;
mod pid;

#[cfg(test)]
mod types_tests;

pub use ids::*;
pub use layout::*;
pub use pid::*;
