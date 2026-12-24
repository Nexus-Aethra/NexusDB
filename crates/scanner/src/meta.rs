//! Decoders that emulate what `storage::meta_page::MetaPage::load` and
//! `storage::table_directory::TableDirectory::list_tables` do, but using only
//! the page bytes we read off disk — never invoking a live Pager.
//!
//! These decoders are **partial**: they trust that the page is well-formed
//! and refuse rather than repair. The scanner's `tolerant` mode encapsulates
//! them so that callers receive a `Bad` row on failure.

use page::{ItemKind, PAGE_HEADER_SIZE};

#[cfg(test)]
use crate::page_io::PAGE_SIZE;

/// MetaPage 的 resolver 段宽度 (引擎 `DbNameResolver::RESOLVER_HEADER_SIZE`).
/// item 区从 PAGE_HEADER_SIZE + 1024 开始; scanner 旧实现从 40 起跳, 把
/// resolver 段当成 item 解 → "shared_prefix_len exceeds prev_key" (修复前
/// dbs/export/lookup/verify 在现代引擎目录上全部不可用).
const RESOLVER_HEADER_SIZE: usize = 1024;
const META_ITEM_AREA_START: usize = PAGE_HEADER_SIZE + RESOLVER_HEADER_SIZE;

const TABLE_ENTRY_SEGMENT_V2_LEN: usize = 16;
const TABLE_FORMAT_SEGMENT_V2: u8 = 1;
const TABLE_FORMAT_VECTOR_FLAT: u8 = 2;
const TABLE_FORMAT_VECTOR_IVF: u8 = 3;
const TABLE_FORMAT_VECTOR_HNSW: u8 = 4;

/// One db entry decoded from the engine MetaPage. The 16-byte value carries
/// the db's immutable page size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbEntry {
    pub name: String,
    pub root_vpid: u64,
    pub page_size: u16,
}

/// Result of decoding a catalog leaf while preserving entries recovered
/// before a corrupt item.
#[derive(Debug)]
pub struct Decoded<T> {
    pub entries: T,
    /// Byte offset where decoding stopped. Meaningful when `error` is
    /// `None`; with an error it points at (or just past) the failing item.
    pub end: usize,
    /// `None` when every item decoded cleanly.
    pub error: Option<String>,
}

impl<T> Decoded<T> {
    fn failed(entries: T, end: usize, reason: String) -> Self {
        Self {
            entries,
            end,
            error: Some(reason),
        }
    }
}

/// Decode the `MetaPage` at vpid 0, preserving per-db page sizes.
pub fn decode_meta_entries(page: &[u8]) -> Result<Vec<DbEntry>, MetaError> {
    let decoded = scan_meta_entries(page);
    match decoded.error {
        None => Ok(decoded.entries),
        Some(reason) => Err(MetaError { reason }),
    }
}

/// Decode the `MetaPage` at vpid 0 without discarding entries recovered before
/// a corrupt item. Callers compare `end` with the page's `free_off` to detect
/// a `key_count` that disagrees with the item area.
pub fn scan_meta_entries(page: &[u8]) -> Decoded<Vec<DbEntry>> {
    walk_db_entries(page, META_ITEM_AREA_START)
}

/// Compatibility root-only view of the MetaPage.
pub fn decode_meta_page(page: &[u8]) -> Result<Vec<(String, u64)>, MetaError> {
    Ok(decode_meta_entries(page)?
        .into_iter()
        .map(|entry| (entry.name, entry.root_vpid))
        .collect())
}

/// Table storage format decoded by the offline scanner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableFormat {
    SegmentV2,
    VectorFlat,
    VectorIvf,
    VectorHnsw,
}

impl TableFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SegmentV2 => "segment_v2",
            Self::VectorFlat => "vector_flat",
            Self::VectorIvf => "vector_ivf",
            Self::VectorHnsw => "vector_hnsw",
        }
    }
}

/// TableDirectory entry decoded by the scanner. The 16-byte segment_v2
/// and vector_arena forms are accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDirEntry {
    pub name: String,
    pub root_vpid: u64,
    pub page_size: u16,
    pub format: TableFormat,
}

/// Open a single leaf page as a table directory and list every (table_name,
/// root_vpid) it contains. Entries must use a supported 16-byte form.
pub fn list_table_dir_leaf(page: &[u8]) -> Result<Vec<(String, u64)>, TableDirError> {
    list_table_dir_entries(page).map(|v| v.into_iter().map(|e| (e.name, e.root_vpid)).collect())
}

pub fn list_table_dir_entries(page: &[u8]) -> Result<Vec<TableDirEntry>, TableDirError> {
    let decoded = scan_table_dir_entries(page);
    match decoded.error {
        None => Ok(decoded.entries),
        Some(reason) => Err(TableDirError { reason }),
    }
}

/// Decode a table-directory leaf without discarding entries recovered before a
/// corrupt item. Callers compare `end` with the page's `free_off`.
pub fn scan_table_dir_entries(page: &[u8]) -> Decoded<Vec<TableDirEntry>> {
    // table_dir 页无 resolver 段, item 区从 PAGE_HEADER_SIZE 开始.
    walk_meta_entries(page, PAGE_HEADER_SIZE)
}

/// Walk a meta-like leaf (sentinel at item 0, then `(utf8 name, value)` pairs).
/// TableDirectory values must be supported 16-byte entries.
fn walk_meta_entries(page: &[u8], item_start: usize) -> Decoded<Vec<TableDirEntry>> {
    let key_count = page::page_key_count(page) as usize;
    let free_off = page::page_free_off(page) as usize;
    let mut out = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();
    let mut off = item_start;
    // An empty TableDirectory is created as `leaf_new_sized`: key_count = 0,
    // free_off = PAGE_HEADER_SIZE, no sentinel. A sentinel-only leaf (after
    // deleting the last table) has free_off past the sentinel.
    let total_items = if key_count == 0 && free_off == item_start {
        0
    } else {
        key_count + 1
    };
    for i in 0..total_items {
        let (item, n) = match page::decode_item(page, off, ItemKind::Leaf) {
            Ok(v) => v,
            Err(e) => {
                return Decoded::failed(out, off, format!("decode_item[{i}]: {e:?}"));
            }
        };
        let full_key = match item.full_key(&prev_key) {
            Ok(k) => k,
            Err(e) => return Decoded::failed(out, off, format!("corrupt item: {e}")),
        };
        off += n;
        if i == 0 {
            if !full_key.is_empty() {
                return Decoded::failed(out, off, "expected empty sentinel at item 0".into());
            }
        } else {
            let (root_vpid, page_size, format) = match decode_table_value(item.value, i) {
                Ok(v) => v,
                Err(e) => return Decoded::failed(out, off, e),
            };
            let name = match String::from_utf8(full_key.clone()) {
                Ok(name) => name,
                Err(_) => {
                    return Decoded::failed(
                        out,
                        off,
                        format!("non-utf8 name at item {i}: {full_key:?}"),
                    );
                }
            };
            out.push(TableDirEntry {
                name,
                root_vpid,
                page_size,
                format,
            });
        }
        prev_key = full_key;
    }
    Decoded {
        entries: out,
        end: off,
        error: None,
    }
}

fn decode_table_value(value: &[u8], item_idx: usize) -> Result<(u64, u16, TableFormat), String> {
    if value.len() != TABLE_ENTRY_SEGMENT_V2_LEN {
        return Err(format!(
            "table value at item {item_idx} should be 16 bytes, got {}",
            value.len()
        ));
    }
    let root_vpid = u64::from_le_bytes(value[0..8].try_into().expect("8B"));
    let format = match value[8] {
        TABLE_FORMAT_SEGMENT_V2 => TableFormat::SegmentV2,
        TABLE_FORMAT_VECTOR_FLAT => TableFormat::VectorFlat,
        TABLE_FORMAT_VECTOR_IVF => TableFormat::VectorIvf,
        TABLE_FORMAT_VECTOR_HNSW => TableFormat::VectorHnsw,
        format => {
            return Err(format!(
                "unsupported table format {format} at item {item_idx}"
            ));
        }
    };
    let page_size = u16::from_le_bytes(value[9..11].try_into().expect("2B"));
    if !page::SUPPORTED_PAGE_SIZES.contains(&(page_size as usize)) {
        return Err(format!(
            "unsupported table page size {page_size} at item {item_idx}"
        ));
    }
    Ok((root_vpid, page_size, format))
}

/// Walk a MetaPage leaf (sentinel at item 0, then db entries).
fn walk_db_entries(page: &[u8], item_start: usize) -> Decoded<Vec<DbEntry>> {
    let key_count = page::page_key_count(page) as usize;
    let mut out = Vec::new();
    let mut prev_key = Vec::new();
    let mut off = item_start;
    for i in 0..key_count + 1 {
        let (item, n) = match page::decode_item(page, off, ItemKind::Leaf) {
            Ok(v) => v,
            Err(e) => {
                return Decoded::failed(out, off, format!("decode_item[{i}]: {e:?}"));
            }
        };
        let full_key = match item.full_key(&prev_key) {
            Ok(k) => k,
            Err(e) => return Decoded::failed(out, off, format!("corrupt item: {e}")),
        };
        off += n;
        if i == 0 {
            if !full_key.is_empty() {
                return Decoded::failed(out, off, "expected empty sentinel at item 0".into());
            }
        } else {
            if item.value.len() != 16 {
                return Decoded::failed(
                    out,
                    off,
                    format!(
                        "db value at item {i} should be 16 bytes, got {}",
                        item.value.len()
                    ),
                );
            }
            let root_vpid = u64::from_le_bytes(item.value[0..8].try_into().expect("8B"));
            let page_size = u16::from_le_bytes(item.value[8..10].try_into().expect("2B"));
            if !page::SUPPORTED_PAGE_SIZES.contains(&(page_size as usize)) {
                return Decoded::failed(
                    out,
                    off,
                    format!("unsupported db page size {page_size} at item {i}"),
                );
            }
            let name = match String::from_utf8(full_key.clone()) {
                Ok(name) => name,
                Err(_) => return Decoded::failed(out, off, format!("non-utf8 name at item {i}")),
            };
            out.push(DbEntry {
                name,
                root_vpid,
                page_size,
            });
        }
        prev_key = full_key;
    }
    Decoded {
        entries: out,
        end: off,
        error: None,
    }
}

#[derive(Debug, Clone)]
pub struct MetaError {
    pub reason: String,
}

impl std::fmt::Display for MetaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for MetaError {}

#[derive(Debug, Clone)]
pub struct TableDirError {
    pub reason: String,
}

impl std::fmt::Display for TableDirError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for TableDirError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn table_entry(root_vpid: u64, page_size: u16) -> [u8; 16] {
        let mut value = [0u8; 16];
        value[0..8].copy_from_slice(&root_vpid.to_le_bytes());
        value[8] = TABLE_FORMAT_SEGMENT_V2;
        value[9..11].copy_from_slice(&page_size.to_le_bytes());
        value
    }

    fn db_entry(root_vpid: u64, page_size: u16) -> [u8; 16] {
        let mut value = [0u8; 16];
        value[0..8].copy_from_slice(&root_vpid.to_le_bytes());
        value[8..10].copy_from_slice(&page_size.to_le_bytes());
        value
    }

    /// Build a synthetic leaf page with one sentinel + N (key, value) items.
    fn synth_leaf_with(items: &[(&[u8], &[u8])]) -> [u8; PAGE_SIZE] {
        let mut page = page::leaf_new();
        for (k, v) in items {
            page::leaf_insert(&mut page, k, v).expect("leaf_insert in synth_leaf_with");
        }
        page
    }

    #[test]
    fn list_table_dir_roundtrips_three_tables() {
        let alpha = table_entry(7, 16 * 1024);
        let bravo = table_entry(42, 16 * 1024);
        let charlie = table_entry(u64::MAX, 16 * 1024);
        let page = synth_leaf_with(&[
            (b"alpha", &alpha),
            (b"bravo", &bravo),
            (b"charlie", &charlie),
        ]);
        let got = list_table_dir_leaf(&page).unwrap();
        assert_eq!(
            got,
            vec![
                ("alpha".to_string(), 7),
                ("bravo".to_string(), 42),
                ("charlie".to_string(), 0xFFFFFFFFFFFFFFFF),
            ]
        );
    }

    #[test]
    fn table_dir_rejects_unsupported_values() {
        let short = 7u64.to_le_bytes();
        let page = synth_leaf_with(&[(b"alpha", &short)]);
        let err = list_table_dir_leaf(&page).unwrap_err();
        assert!(err.to_string().contains("should be 16 bytes"), "{err}");

        let mut unknown = table_entry(7, 16 * 1024);
        unknown[8] = 0;
        let page = synth_leaf_with(&[(b"alpha", &unknown)]);
        let err = list_table_dir_leaf(&page).unwrap_err();
        assert!(
            err.to_string().contains("unsupported table format 0"),
            "{err}"
        );
    }

    #[test]
    fn table_dir_accepts_vector_format() {
        let vectors = table_entry(42, 16 * 1024);
        let mut value = vectors;
        value[8] = TABLE_FORMAT_VECTOR_FLAT;
        let page = synth_leaf_with(&[(b"vectors", &value)]);
        let entries = list_table_dir_entries(&page).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].format, TableFormat::VectorFlat);
        assert_eq!(entries[0].format.as_str(), "vector_flat");
    }

    #[test]
    fn empty_table_dir_returns_empty_vec() {
        let page = synth_leaf_with(&[]);
        let got = list_table_dir_leaf(&page).unwrap();
        assert!(got.is_empty());
    }

    #[test]
    fn malformed_page_is_an_error_not_a_panic() {
        // page with garbage item area
        let mut page = [0u8; PAGE_SIZE];
        page[..4].copy_from_slice(b"LCBP");
        page[4] = 3; // Leaf
        page::page_set_vpid(&mut page, 0);
        page::page_set_key_count(&mut page, 5); // claim 5 items but bytes are 0
        let r = list_table_dir_leaf(&page);
        assert!(r.is_err());
    }

    /// 合成带 resolver 段的 MetaPage (item 区从 104 开始, 结构对齐引擎
    /// `meta_page::leaf_new_with_vpid` + `init_meta_sentinel`).
    fn synth_meta_page(items: &[(&[u8], &[u8])]) -> [u8; PAGE_SIZE] {
        use page::{
            encode_leaf_item, page_init_header, page_set_free_off, write_checkpoint,
            write_checkpoint_header, Checkpoint, CheckpointHeader,
        };
        let mut page = [0u8; PAGE_SIZE];
        page_init_header(&mut page, page::PageType::Leaf);
        // resolver 段 [40..104]: 内容对解码无意义, 填非零模拟真实布局
        for b in &mut page[PAGE_HEADER_SIZE..META_ITEM_AREA_START] {
            *b = 0xAB;
        }
        // 哨兵写在 item 区起点 (复制引擎 init_meta_sentinel)
        let mut buf = [0u8; 4096];
        let n = encode_leaf_item(&mut buf, &[], b"", b"[]").expect("encode sentinel");
        page[META_ITEM_AREA_START..META_ITEM_AREA_START + n].copy_from_slice(&buf[..n]);
        page_set_free_off(&mut page, (META_ITEM_AREA_START + n) as u16);
        write_checkpoint_header(
            &mut page,
            CheckpointHeader {
                checkpoint_count: 1,
                ..Default::default()
            },
        );
        write_checkpoint(
            &mut page,
            0,
            Checkpoint {
                item_count: 1,
                first_item_off: META_ITEM_AREA_START as u16,
            },
        );
        for (k, v) in items {
            page::leaf_insert(&mut page, k, v).expect("leaf_insert in synth_meta_page");
        }
        page
    }

    /// ⭐ 审计 P2-新: MetaPage item 区从 104 起 (resolver 段占 [40..104]).
    /// 旧实现从 40 起跳 → 把 resolver 字节当 item 解, "shared_prefix_len
    /// exceeds prev_key" — 现代引擎目录上 dbs/export/lookup 全部不可用.
    #[test]
    fn decode_meta_page_skips_resolver_segment() {
        let app = db_entry(9, 16 * 1024);
        let study = db_entry(12, 16 * 1024);
        let page = synth_meta_page(&[(b"app", &app), (b"study", &study)]);
        let got = decode_meta_page(&page).unwrap();
        assert_eq!(got, vec![("app".to_string(), 9), ("study".to_string(), 12)]);
    }

    #[test]
    fn decode_meta_page_rejects_short_db_value() {
        let short = 9u64.to_le_bytes();
        let page = synth_meta_page(&[(b"app", &short)]);
        let err = decode_meta_page(&page).unwrap_err();
        assert!(err.to_string().contains("should be 16 bytes"), "{err}");
    }

    /// resolver 段在、item 区为空 → 空 vec (非错误).
    #[test]
    fn decode_meta_page_empty_dbs() {
        let page = synth_meta_page(&[]);
        let got = decode_meta_page(&page).unwrap();
        assert!(got.is_empty());
    }
}
