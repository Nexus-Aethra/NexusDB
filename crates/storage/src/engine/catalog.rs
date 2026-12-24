use crate::registry::{DbHandle, RegistryError};
use crate::table_directory::{SUPPORTED_PAGE_SIZES, TableDirectory};

use super::types::StorageEngine;

/// Reject vector tables on ordinary KV/SQL segment paths with an explicit
/// format error instead of attempting B-tree traversal over a VectorMeta root.
pub(crate) fn ensure_segment_table_for_kv(
    db: &str,
    table: &str,
    entry: &crate::table_directory::TableEntry,
) -> Result<(), RegistryError> {
    if matches!(
        entry.table_format(),
        Some(crate::table_directory::TableFormat::Vector { .. })
    ) {
        return Err(RegistryError::TableOp(format!(
            "table {db}.{table} is a vector table; use vector commands"
        )));
    }
    Ok(())
}

impl StorageEngine {
    /// 用 engine 内部的 Pager 构造一个新的 TableDirectory BTree.
    ///
    /// **典型用法 (T11 DbRegistry)**:
    /// ```ignore
    /// let mut e = StorageEngine::open(opts).await?;
    /// let td = e.create_table_directory().await?;
    /// let users_vpid = td.create_table(&mut e.pager_mut(), "users").await?;
    /// e.flush().await?;
    /// ```
    ///
    /// **注意**: 分配一个新 vpid 作为 TableDirectory BTree 的 root. 调用方负责
    /// 把这个 vpid 写进 MetaPage (DbRegistry 在 T11 处理).
    pub async fn create_table_directory(
        &mut self,
    ) -> Result<TableDirectory, crate::table_directory::TableDirError> {
        if self.registry.replay_required {
            return Err(crate::table_directory::TableDirError::PageOp(
                "storage engine must be reopened: a committed write set needs replay or reconciliation"
                    .into(),
            ));
        }
        TableDirectory::create_new(&mut self.pager, self.default_page_size).await
    }

    /// 用已知的 root_vpid 打开 TableDirectory BTree.
    ///
    /// **典型用法 (T11 DbRegistry recover)**: open 时从 MetaPage 读 table_dir_root_vpid,
    /// 然后 `open_table_directory` 拿 TableDirectory handle.
    pub async fn open_table_directory(
        &mut self,
        root_vpid: u64,
    ) -> Result<TableDirectory, crate::table_directory::TableDirError> {
        TableDirectory::open(root_vpid, &mut self.pager).await
    }

    // =================================================================
    // T11 DbRegistry: 多 db / 多表管理 API
    // =================================================================

    /// 创建一个新 db. 自动创建对应的 TableDirectory BTree, 写入 MetaPage.
    /// Uses the engine's default page size.
    pub async fn create_db(&mut self, name: &str) -> Result<(), RegistryError> {
        self.create_db_with_page_size(name, self.default_page_size)
            .await
    }

    /// Create a db with an explicit immutable index-page size.
    pub async fn create_db_with_page_size(
        &mut self,
        name: &str,
        page_size: u16,
    ) -> Result<(), RegistryError> {
        self.ensure_writable()?;
        // DDL 在 registry 内部可能先改内存视图再写 MetaPage. 采用保守推进:
        // 即使后续写失败, 也不能让快照误判为稳定.
        self.commit_epoch.advance();
        self.registry
            .create_db_with_page_size(&mut self.pager, name, page_size)
            .await?;
        Ok(())
    }

    /// Immutable page size recorded for a db.
    pub fn db_page_size(&self, name: &str) -> Option<u16> {
        self.registry.db_page_size(name)
    }

    /// 删除一个 db，并同步清理 segment 数据目录。
    pub async fn drop_db(&mut self, name: &str) -> Result<(), RegistryError> {
        self.ensure_writable()?;
        self.checkpoint_wal_before_handle_reuse().await?;
        // registry 可能先移除内存视图再写 MetaPage; 写失败也必须视为视图可能已变.
        self.commit_epoch.advance();
        self.registry.drop_db(&mut self.pager, name).await?;
        // Persist db metadata deletion before removing segment/handle state.
        self.flush().await.map_err(RegistryError::Io)?;
        self.drop_segment_db_cleanup(name);
        Ok(())
    }

    /// 拿 db 句柄. 不存在返回 `DbNotFound`.
    pub fn open_db(&mut self, name: &str) -> Result<&mut DbHandle, RegistryError> {
        self.registry.open_db(name)
    }

    /// 列出所有 db (按 name 升序).
    pub fn list_dbs(&self) -> Vec<String> {
        self.registry.list_dbs()
    }

    /// ⭐ D1 (分库): 列出所有 db 的 (id, name) — resolver 持久化事实源.
    pub fn list_dbs_with_ids(&self) -> Vec<(u32, String)> {
        self.registry.list_dbs_with_ids()
    }

    /// db 总数.
    pub fn db_count(&self) -> usize {
        self.registry.db_count()
    }

    /// Set the default page size for tables created without an explicit page size.
    pub fn set_default_page_size(&mut self, page_size: u16) {
        self.default_page_size = page_size;
    }

    pub fn default_page_size(&self) -> u16 {
        self.default_page_size
    }

    /// 在指定 db 中创建一张新表. 返回新表的 root_vpid.
    /// Creates a `segment_v2` table.
    pub async fn create_table(&mut self, db: &str, table: &str) -> Result<u64, RegistryError> {
        let page_size = self
            .registry
            .db_page_size(db)
            .ok_or_else(|| RegistryError::DbNotFound(db.to_string()))?;
        self.create_table_with_options(db, table, page_size).await
    }

    /// 显式指定页大小；表格式固定为 `segment_v2`。
    ///
    /// 支持 4/8/16/32 KiB；显式页大小必须与所属 DB 的不可变页大小一致，
    /// 不静默回退。
    pub async fn create_table_with_options(
        &mut self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> Result<u64, RegistryError> {
        self.ensure_writable()?;
        if !SUPPORTED_PAGE_SIZES.contains(&page_size) {
            let supported = SUPPORTED_PAGE_SIZES
                .iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join(",");
            return Err(RegistryError::TableOp(format!(
                "unsupported page size: {page_size} (supported: {supported} bytes)"
            )));
        }
        let db_page_size = self
            .registry
            .db_page_size(db)
            .ok_or_else(|| RegistryError::DbNotFound(db.to_string()))?;
        if page_size != db_page_size {
            return Err(RegistryError::TableOp(format!(
                "table page_size {page_size} does not match db {db} page_size {db_page_size}"
            )));
        }
        self.commit_epoch.advance();
        let root = self
            .registry
            .create_table_segment(&mut self.pager, db, table, page_size)
            .await?;
        Ok(root)
    }

    /// 删除指定 db 中的一张表.
    pub async fn drop_table(&mut self, db: &str, table: &str) -> Result<bool, RegistryError> {
        self.ensure_writable()?;
        self.checkpoint_wal_before_handle_reuse().await?;
        let entry = self.table_entry(db, table).await?;
        let Some(entry) = entry else {
            return Ok(false);
        };
        let is_vector = matches!(
            entry.table_format(),
            Some(crate::table_directory::TableFormat::Vector { .. })
        );
        let root = entry.root_vpid;
        let db_handle = self.registry.open_db(db)?;
        self.commit_epoch.advance();
        let dropped = db_handle.drop_table(&mut self.pager, table).await?;
        debug_assert!(dropped);
        if dropped && is_vector {
            self.vector_tables
                .remove(&(db.to_string(), table.to_string()));
        }
        if dropped {
            self.purge_table_state(db, table);
        }
        // Directory deletion must be durable before handles can be recycled.
        self.flush().await.map_err(RegistryError::Io)?;
        if dropped && !is_vector {
            self.free_segment_table_handles(db, root).await?;
        }
        Ok(dropped)
    }

    /// 查表: 返回 Some(vpid) 表示存在, None 表示不存在.
    pub async fn open_table(
        &mut self,
        db: &str,
        table: &str,
    ) -> Result<Option<u64>, RegistryError> {
        let db_handle = self.registry.open_db(db)?;
        let entry = db_handle.open_table_entry(&mut self.pager, table).await?;
        if let Some(entry) = &entry {
            ensure_segment_table_for_kv(db, table, entry)?;
        }
        Ok(entry.map(|entry| entry.root_vpid))
    }
}

impl StorageEngine {
    /// ⭐ T1 (分表): 惰性建表 — 表已存在 (registry 缓存命中) 零 IO 返回;
    /// 不存在则本 shard 本地创建 (幂等; shard 间物理隔离, 无需 2PC 协调).
    /// RESP 冒号前缀路由的自动建表入口, 由 shard 数据面在 op 执行前调用.
    pub async fn ensure_table(&mut self, db: &str, table: &str) -> Result<(), RegistryError> {
        if self.table_entry(db, table).await?.is_some() {
            return Ok(());
        }
        match self.create_table(db, table).await {
            Ok(_) => Ok(()),
            // shard 单线程无并发窗口, 但保持幂等语义 (重复建表视为成功)
            Err(RegistryError::TableDir(crate::table_directory::TableDirError::AlreadyExists(
                _,
            ))) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// 惰性建表，但要求显式页大小；已存在且页大小不一致时显式报错。
    pub async fn ensure_table_with_options(
        &mut self,
        db: &str,
        table: &str,
        page_size: u16,
    ) -> Result<(), RegistryError> {
        if let Some(entry) = self.table_entry(db, table).await? {
            if entry.page_size != page_size {
                return Err(RegistryError::TableOp(format!(
                    "table {db}.{table} already exists with page_size {} (requested {page_size})",
                    entry.page_size
                )));
            }
            return Ok(());
        }
        self.create_table_with_options(db, table, page_size).await?;
        Ok(())
    }

    /// 列出指定 db 中所有表名 (按 name 升序).
    ///
    /// **注意**: 需要 `&mut self` 因为内部要查 DbHandle (拿 vpid 缓存).
    pub fn list_tables(&mut self, db: &str) -> Result<Vec<String>, RegistryError> {
        let db_handle = self.registry.open_db(db)?;
        Ok(db_handle.list_tables())
    }
}
