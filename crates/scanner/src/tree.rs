// Tree 遍历子模块入口（从 tree.rs 拆分）。
// 原实现: walk_tree / walk_tree_in_order / bfs_travel_path / IO 读取.

#[cfg(test)]
mod tests;
mod types;
mod walk;

#[allow(unused_imports)]
pub use types::{bad_kind_name, BfsResult, NodeBad, TreeNode, WalkSummary};
pub use walk::{bfs_travel_path, walk_tree, walk_tree_in_order};
