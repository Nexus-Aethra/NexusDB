//! Leaf Page 集成测试.

use page::{
    Checkpoint, CheckpointHeader, ItemKind, PAGE_HEADER_SIZE, PAGE_SIZE, PageIndex, PageType,
    leaf_delete, leaf_get, leaf_insert, leaf_new, leaf_push_back, leaf_scan_from, leaf_split,
    leaf_update_with, page_free_off, page_free_space, page_key_count, page_set_free_off,
    page_set_key_count, page_type, write_checkpoint, write_checkpoint_header,
};
use page::{LeafItemPtr, decode_item, encode_leaf_item};

#[path = "leaf_tests/basic_crud.rs"]
mod basic_crud;
#[path = "leaf_tests/push_back.rs"]
mod push_back;
#[path = "leaf_tests/push_back_support.rs"]
mod push_back_support;
#[path = "leaf_tests/regressions.rs"]
mod regressions;
#[path = "leaf_tests/split_and_full.rs"]
mod split_and_full;
