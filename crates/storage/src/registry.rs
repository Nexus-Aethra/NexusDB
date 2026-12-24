//! T11 DbRegistry: 多 db / 多表的内存缓存 + 写穿透 catalog 管理.
//!
//! ## 设计 (来自 plan §Task 11)
//!
//! - **三层目录**: MetaPage (db_name → table_dir_root_vpid) → TableDirectory
//!   (table_name → table_root_vpid) → Table BTree (用户数据)
//! - **Write-through 缓存**: `HashMap<db, HashMap<table, vpid>>` 与 BTree 同步
//! - **崩溃后自动 rebuild**: open 时从 MetaPage 读所有 db, 遍历每个 db 的
//!   TableDirectory 填 HashMap
//! - **PageWriteBatch 强制**: 所有 catalog 写 (create_db / drop_db / create_table
//!   / drop_table) 走 `Pager::write_page` (内部 PageWriteBatch)
//!
//! ## 单线程使用 + 借用约定
//!
//! 与 `Pager` 契约一致, per-shard thread 单线程使用, 无锁.
//!
//! ## **不持有 raw pointer** ⚠️ 关键 (修复 aliasing UB)
//!
//! 早期版本 DbRegistry 内部持 `pager: *mut Pager`, 然后用 `unsafe { &mut *self.pager }`
//! 解引用. 但 caller (e.g. `StorageEngine::create_db`) 同时借了 `&mut self`, 涵盖
//! 整个 StorageEngine, 等于 aliasing `&mut self.pager` (Pager) 和 `&mut self.pager`
//! (Pager) — 触发 `vec::pop` 内 `hint::assert_unchecked` UB.
//!
//! 修复: 移除 raw pointer, 每个方法接受 `&mut Pager` 作为参数. caller 显式传入,
//! borrow checker 静态保证 aliasing 安全.

use std::collections::HashMap;
use std::io;

use page::Vpid;

use crate::btree::BTreeError;
use crate::meta_page::{META_VPID, MetaError, MetaPage};
use crate::pager::Pager;
use crate::table_directory::{TableDirError, TableDirectory, TableEntry};
use crate::types::DbId;

// =====================================================================
// DbRegistryError
// =====================================================================

/// DbRegistry 操作错误类型. 统一 catalog 相关错误.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("meta page error: {0}")]
    Meta(#[from] MetaError),
    #[error("table directory error: {0}")]
    TableDir(#[from] TableDirError),
    #[error("btree error: {0}")]
    BTree(#[from] BTreeError),
    #[error("db not found: {0}")]
    DbNotFound(String),
    #[error("db already exists: {0}")]
    DbAlreadyExists(String),
    #[error("table not found: {0}.{1}")]
    TableNotFound(String, String),
    #[error("bad catalog value size: got {0}")]
    BadValueSize(usize),
    #[error("table operation error: {0}")]
    TableOp(String),
    #[error("non-utf8 name")]
    NonUtf8Name,
    /// ⭐ Phase H: key 已以另一种数据类型存在 (Redis WRONGTYPE 语义).
    /// 消息文本与 Redis 一致, 协议层 encode_error 直接透传.
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,
    /// ⭐ Q4 (SQL 索引): schema / row 编解码错误 (类型不符/截断/无 schema).
    #[error("schema error: {0}")]
    Schema(String),
    /// A staged transaction's TxnCommit record is already durable, but
    /// publishing its segment/index changes failed. Recovery replays the whole
    /// transaction, so callers must not treat this as an aborted commit.
    #[error("transaction {txn_id} committed but publish failed (replay will apply it): {detail}")]
    TxnCommittedButPublishFailed { txn_id: u64, detail: String },
}

impl From<page::PageError> for RegistryError {
    fn from(e: page::PageError) -> Self {
        RegistryError::TableOp(format!("{:?}", e))
    }
}

// =====================================================================
// DbHandle
// =====================================================================

/// 内存中一个 db 的句柄. 包含:
/// - `name`: db 名
/// - `table_dir`: TableDirectory BTree handle (单 leaf page)
/// - `tables`: `table_name → table_root_vpid` 的内存缓存 (write-through 镜像)
#[derive(Debug)]
pub struct DbHandle {
    pub name: String,
    /// Immutable page size selected when this db was created.
    pub page_size: u16,
    pub table_dir: TableDirectory,
    /// `table_name → table_root_vpid` 缓存镜像. 永远与 table_dir BTree 一致.
    pub(crate) tables: HashMap<String, Vpid>,
    /// `table_name → TableEntry`（格式/页大小/root）缓存镜像.
    pub(crate) table_entries: HashMap<String, TableEntry>,
}

impl DbHandle {
    /// 在 db 中创建一张新表. 返回新表的 root_vpid.
    ///
    /// **write-through 协议**:
    /// 1. 调 `table_dir.create_table(pager, name)` 写 TableDirectory BTree (走 PageWriteBatch)
    /// 2. 在 HashMap 中插入新 entry
    /// 3. 顺序很重要: BTree 是事实源, 缓存永不超前
    pub async fn create_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Vpid, RegistryError> {
        self.create_table_segment(pager, name, self.page_size).await
    }

    /// 创建一张 `segment_v2` 表.
    pub async fn create_table_segment(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
    ) -> Result<Vpid, RegistryError> {
        let vpid = self
            .table_dir
            .create_table_segment(pager, name, page_size)
            .await?;
        self.tables.insert(name.to_string(), vpid);
        self.table_entries
            .insert(name.to_string(), TableEntry::segment(vpid, page_size));
        Ok(vpid)
    }

    /// Create a dedicated vector table with a fixed index type.
    pub async fn create_table_vector(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
        index_type: crate::vector_table::VectorIndexType,
    ) -> Result<Vpid, RegistryError> {
        let vpid = self
            .table_dir
            .create_table_vector(pager, name, page_size, index_type)
            .await?;
        self.tables.insert(name.to_string(), vpid);
        self.table_entries.insert(
            name.to_string(),
            TableEntry::vector(vpid, page_size, index_type),
        );
        Ok(vpid)
    }

    /// Persist a replaced table descriptor and mirror it into the cache.
    pub async fn replace_table_entry(
        &mut self,
        pager: &mut Pager,
        name: &str,
        entry: TableEntry,
    ) -> Result<bool, RegistryError> {
        let updated = self
            .table_dir
            .update_table_entry(pager, name, entry)
            .await?;
        if updated {
            self.tables.insert(name.to_string(), entry.root_vpid);
            self.table_entries.insert(name.to_string(), entry);
        }
        Ok(updated)
    }

    /// 删除 db 中一张表. 返回 true 表示存在并删除.
    pub async fn drop_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<bool, RegistryError> {
        let existed = self.table_dir.drop_table(pager, name).await?;
        if existed {
            self.tables.remove(name);
            self.table_entries.remove(name);
        }
        Ok(existed)
    }

    /// ⭐ T15: 显式更新某个 table 的 root_vpid. 用于 table BTree root split 时
    /// 同步缓存镜像. caller (e.g. `engine::table_put`) 在 `btree_insert` 返回
    /// `Some(new_root)` 时调用本方法.
    ///
    /// **不变量**: `name` 必须已存在在 `tables` 中 (因为是从 BTree 已有 entry
    /// 触发的 root split). 防御性: 不存在时插入新 entry.
    pub fn update_table_root(&mut self, name: &str, new_root_vpid: Vpid) {
        self.tables.insert(name.to_string(), new_root_vpid);
        if let Some(e) = self.table_entries.get_mut(name) {
            e.root_vpid = new_root_vpid;
        } else {
            self.table_entries.insert(
                name.to_string(),
                TableEntry::segment(new_root_vpid, self.page_size),
            );
        }
    }

    /// 暴露 `&mut TableDirectory`, 用于 T15 高级操作 (e.g. `update_table` 持久化
    /// 新 root 到 TableDirectory BTree). 内部使用, caller 负责不违反 borrow 规则.
    pub fn table_dir_mut(&mut self) -> &mut TableDirectory {
        &mut self.table_dir
    }

    /// 查表. 返回 Some(vpid) 表示存在, None 表示不存在.
    /// 查表目录项（含格式/页大小），带缓存.
    pub async fn open_table_entry(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Option<TableEntry>, RegistryError> {
        if let Some(e) = self.table_entries.get(name) {
            return Ok(Some(*e));
        }
        if let Some(&v) = self.tables.get(name) {
            let e = TableEntry::segment(v, self.page_size);
            self.table_entries.insert(name.to_string(), e);
            return Ok(Some(e));
        }
        let entry = self.table_dir.get_table_entry(pager, name).await?;
        if let Some(e) = entry {
            self.tables.insert(name.to_string(), e.root_vpid);
            self.table_entries.insert(name.to_string(), e);
            return Ok(Some(e));
        }
        Ok(None)
    }

    pub async fn open_table(
        &mut self,
        pager: &mut Pager,
        name: &str,
    ) -> Result<Option<Vpid>, RegistryError> {
        Ok(self
            .open_table_entry(pager, name)
            .await?
            .map(|e| e.root_vpid))
    }

    /// 列出所有 table (按 name 升序). 直接走缓存镜像 (write-through 永不落后).
    pub fn list_tables(&self) -> Vec<String> {
        let mut names: Vec<String> = self.tables.keys().cloned().collect();
        names.sort();
        names
    }

    /// 当前 table 数 (走缓存).
    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    /// 强制同步缓存与 BTree (用于 cache miss 触发后).
    /// 当前实现: 重新从 BTree 读所有表填缓存.
    pub async fn refresh_table_cache(&mut self, pager: &mut Pager) -> Result<(), RegistryError> {
        let names = self.table_dir.list_tables(pager).await?;
        let mut new_cache = HashMap::new();
        let mut new_entries = HashMap::new();
        for name in names {
            if let Some(e) = self.table_dir.get_table_entry(pager, &name).await? {
                new_cache.insert(name.clone(), e.root_vpid);
                new_entries.insert(name, e);
            }
        }
        self.tables = new_cache;
        self.table_entries = new_entries;
        Ok(())
    }
}

// =====================================================================
// DbRegistry
// =====================================================================

/// 整个 StorageEngine 的 db + table 缓存.
///
/// **生命周期**:
/// - `load`: 从 MetaPage + 各 db TableDirectory 重建 HashMap
/// - `create_db / drop_db`: 调 MetaPage BTree + 各 TableDirectory
/// - `open_db`: 拿 DbHandle
/// - `flush`: 把 MetaPage 落盘 (其他 page 已经在 create/drop 时走 PageWriteBatch)
pub struct DbRegistry {
    /// `db_name → DbHandle` 缓存
    pub(crate) dbs: HashMap<String, DbHandle>,
    /// MetaPage 内存镜像 (BTree 写穿透时同时更新)
    pub(crate) meta: MetaPage,
}

impl DbRegistry {
    /// 从 MetaPage + Pager 构造 (recover 之后调用).
    ///
    /// **流程**:
    /// 1. 读 vpid 0 (MetaPage), parse 出所有 db
    /// 2. 对每个 db, 打开 TableDirectory (用 db 对应的 root_vpid)
    /// 3. 读 TableDirectory BTree, 填 tables 缓存
    /// 4. 返回 DbRegistry { dbs, meta }
    pub async fn load(pager: &mut Pager) -> Result<Self, RegistryError> {
        // 1. 读 MetaPage
        let meta_page_bytes = pager.read(META_VPID).await?;
        let meta = MetaPage::load(&meta_page_bytes)?;

        // 2. 对每个 db, 打开 TableDirectory
        let mut dbs = HashMap::new();
        for (db_name, db_entry) in meta.list_db_entries() {
            let table_dir = TableDirectory::open(db_entry.root_vpid, pager).await?;
            if table_dir.page_size != db_entry.page_size {
                return Err(RegistryError::TableOp(format!(
                    "db {db_name} metadata page_size {} differs from table directory page size {}",
                    db_entry.page_size, table_dir.page_size
                )));
            }
            // 3. 读 TableDirectory BTree, 填 tables 缓存
            let table_names = table_dir.list_tables(pager).await?;
            let mut tables = HashMap::new();
            let mut table_entries = HashMap::new();
            for t in &table_names {
                if let Some(e) = table_dir.get_table_entry(pager, t).await? {
                    tables.insert(t.clone(), e.root_vpid);
                    table_entries.insert(t.clone(), e);
                }
            }
            dbs.insert(
                db_name.clone(),
                DbHandle {
                    name: db_name,
                    page_size: db_entry.page_size,
                    table_dir,
                    tables,
                    table_entries,
                },
            );
        }

        Ok(Self { dbs, meta })
    }

    /// 创建一个新 db.
    ///
    /// **流程**:
    /// 1. 检查 db 名未占用
    /// 2. 创建新 TableDirectory (分配 vpid, 写空 leaf)
    /// 3. 写 MetaPage: db_name → table_dir_root_vpid
    /// 4. 写 HashMap: 插入新 DbHandle
    /// 5. flush MetaPage (走 PageWriteBatch)
    pub async fn create_db(&mut self, pager: &mut Pager, name: &str) -> Result<(), RegistryError> {
        self.create_db_with_page_size(pager, name, crate::types::PAGE_SIZE as u16)
            .await
    }

    /// Create a db with an explicit immutable index-page size.
    pub async fn create_db_with_page_size(
        &mut self,
        pager: &mut Pager,
        name: &str,
        page_size: u16,
    ) -> Result<(), RegistryError> {
        if self.dbs.contains_key(name) {
            return Err(RegistryError::DbAlreadyExists(name.to_string()));
        }

        // 1. 创建新 TableDirectory
        let table_dir = TableDirectory::create_new(pager, page_size).await?;
        let table_dir_root = table_dir.root_vpid;

        // 2. 先落盘 MetaPage, 成功后才提交内存镜像: 写失败可重试, 镜像不前移.
        let meta_page_bytes = self
            .meta
            .flush_with_db_added(name, table_dir_root, page_size)?;
        pager.write_page(META_VPID, meta_page_bytes).await?;
        self.meta
            .add_db_with_page_size(name, table_dir_root, page_size)?;

        // 3. 写 HashMap (BTree 已是事实源, 缓存永不超前)
        self.dbs.insert(
            name.to_string(),
            DbHandle {
                name: name.to_string(),
                page_size,
                table_dir,
                tables: HashMap::new(),
                table_entries: HashMap::new(),
            },
        );

        Ok(())
    }

    /// 删除一个 db. 不会清理 db 内 table 的 page (孤儿 vpid), 等 LRU 自然驱逐.
    pub async fn drop_db(&mut self, pager: &mut Pager, name: &str) -> Result<(), RegistryError> {
        if !self.dbs.contains_key(name) {
            return Err(RegistryError::DbNotFound(name.to_string()));
        }
        // 先落盘 MetaPage, 成功后才从内存镜像/DbHandle 移除 (写失败可重试).
        let Some(meta_page_bytes) = self.meta.flush_with_db_removed(name) else {
            return Err(RegistryError::DbNotFound(name.to_string()));
        };
        pager.write_page(META_VPID, meta_page_bytes).await?;
        self.meta.remove_db(name);
        self.dbs.remove(name);
        Ok(())
    }

    /// 拿 db 句柄. 不存在返回 DbNotFound.
    pub fn open_db(&mut self, name: &str) -> Result<&mut DbHandle, RegistryError> {
        self.dbs
            .get_mut(name)
            .ok_or_else(|| RegistryError::DbNotFound(name.to_string()))
    }

    /// Immutable page size for a db.
    pub fn db_page_size(&self, name: &str) -> Option<u16> {
        self.dbs.get(name).map(|db| db.page_size)
    }

    /// 列出所有 db (按 name 升序).
    pub fn list_dbs(&self) -> Vec<String> {
        let mut names: Vec<String> = self.dbs.keys().cloned().collect();
        names.sort();
        names
    }

    /// ⭐ D1 (分库): 列出所有 db 的 (id, name) — 走 resolver (持久化事实源),
    /// 供上层构建 KV 数字 id ↔ SQL name 双向翻译视图.
    /// 只含**真实已创建**的库 (resolver 内建的 "default" 条目若未 create 则过滤,
    /// 避免 SELECT 选到不存在的库).
    pub fn list_dbs_with_ids(&self) -> Vec<(u32, String)> {
        let mut out: Vec<(u32, String)> = self
            .meta
            .resolver()
            .list()
            .into_iter()
            .filter(|(_, name)| self.dbs.contains_key(*name))
            .map(|(id, name)| (id, name.to_string()))
            .collect();
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// db 总数.
    pub fn db_count(&self) -> usize {
        self.dbs.len()
    }

    /// ⭐ T12.16 解析 db name → DbId. 走 MetaPage 的 resolver (权威).
    ///
    /// **为什么不直接用 HashMap 映射**: resolver 是 MetaPage 持久化的, 反映
    /// "on-disk 状态"; HashMap 是 write-through 缓存, 写后立即一致. 这里用
    /// resolver 是为了保证语义清晰: 即使 HashMap 和 resolver 临时不一致 (理论上不会发生),
    /// resolver 是事实源.
    pub fn db_id(&self, name: &str) -> Option<DbId> {
        self.meta.resolver().resolve(name)
    }

    /// ⭐ T12.16 反向解析 DbId → db name. 走 resolver.
    ///
    /// **错误**: id 不在 resolver 中返回 None (这种情况 = bug, caller 持有非法 id).
    pub fn db_name(&self, id: DbId) -> Option<String> {
        self.meta.resolver().name(id).map(|s| s.to_string())
    }

    /// 强制 flush: 把 pager 缓冲写盘.
    ///
    /// **调用场景**: 用户调 `engine.flush()` 时.
    /// MetaPage + 各 TableDirectory BTree 已经在 create_db / create_table 时走
    /// PageWriteBatch, 这里主要是触发 nowchunks → disk 落盘.
    pub async fn flush(&mut self, pager: &mut Pager) -> Result<(), RegistryError> {
        self.persist_all_table_dir_roots(pager).await?;
        pager.flush().await?;
        Ok(())
    }

    /// 当前 MetaPage 镜像 (测试 / 调试用).
    pub fn meta(&self) -> &MetaPage {
        &self.meta
    }
}

// =====================================================================
// 单元测试
// =====================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// Replay treats only a missing db/table as a stale record and advances the
    /// checkpoint past it. A transaction whose TxnCommit record is already
    /// durable must never be classified that way, or replay would silently drop
    /// a committed transaction.
    #[test]
    fn txn_committed_but_publish_failed_is_not_a_stale_record() {
        let e = RegistryError::TxnCommittedButPublishFailed {
            txn_id: 7,
            detail: "pager write failed".into(),
        };
        assert!(
            !matches!(
                e,
                RegistryError::DbNotFound(_) | RegistryError::TableNotFound(..)
            ),
            "a committed-but-unpublished txn must not be treated as stale"
        );
        assert!(e.to_string().contains("committed but publish failed"));
    }

    #[test]
    fn registry_error_display_format() {
        let e = RegistryError::DbNotFound("users".to_string());
        assert!(format!("{}", e).contains("users"));
        let e = RegistryError::DbAlreadyExists("foo".to_string());
        assert!(format!("{}", e).contains("foo"));
        let e = RegistryError::TableNotFound("db".to_string(), "tbl".to_string());
        assert!(format!("{}", e).contains("db.tbl"));
    }
}
