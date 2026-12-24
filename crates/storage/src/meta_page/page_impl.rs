use std::collections::BTreeMap;

use page::{
    Checkpoint, CheckpointHeader, ItemKind, PAGE_HEADER_SIZE, PAGE_SIZE, PageIndex, PageType,
    decode_item, encode_leaf_item, leaf_insert, page_check_magic, page_free_off, page_init_header,
    page_key_count, page_set_free_off, page_type, page_vpid, write_checkpoint,
    write_checkpoint_header,
};

use crate::db_name_resolver::{DbNameResolver, RESOLVER_HEADER_SIZE};

use crate::types::META_VPID;

use super::format::{DbEntry, META_ITEM_AREA_START, MetaError};

/// 内存中的 MetaPage 镜像.
///
/// - `dbs`: 事实源, 加载后即可查询
/// - `resolver`: db name ↔ DbId 映射 (T12.14)
/// - `page_buf`: 当前 page 字节副本, 用于 flush 时回写
///
/// 加载方式:
/// - `new_empty()` 创建一个空 MetaPage (b 树镜像空, page bytes 是初始空 leaf)
/// - `load(&page)` 从已存在的 page 字节 (从 disk / pager) 解析
pub struct MetaPage {
    /// db_name (UTF-8) → root vpid + immutable page size.
    pub dbs: BTreeMap<String, DbEntry>,
    /// ⭐ T12.14 db name ↔ DbId 双向映射, 持久化到 page 头部 [40..104]
    pub resolver: DbNameResolver,
    /// 底层 page 字节副本 (用于 flush 序列化)
    page_buf: crate::page_pool::PageBuf,
}

impl MetaPage {
    /// 创建一个新的空 MetaPage.
    ///
    /// 内部 page_buf 在 flush 时才真正构造 (清空 dbs 后一次性 insert).
    /// resolver 默认含 "default" → DbId 0.
    pub fn new_empty() -> Self {
        Self {
            dbs: BTreeMap::new(),
            resolver: DbNameResolver::new(),
            page_buf: crate::page_pool::alloc_zeroed(),
        }
    }

    /// 从 page 字节构造 MetaPage.
    ///
    /// 校验 magic + vpid + free_off, 解析 [40..104] resolver 段 + item 区 leaf items.
    /// 失败返回 `MetaError` (不抛 panic).
    pub fn load(page: &[u8]) -> Result<Self, MetaError> {
        // 1. 校验 magic
        page_check_magic(page).map_err(|_| MetaError::BadMagic)?;

        // 2. 校验 vpid
        let v = page_vpid(page);
        if v != META_VPID {
            return Err(MetaError::InvalidVpid {
                expected: META_VPID,
                got: v,
            });
        }

        // 3. 校验 page type (必须是 Leaf, 因为我们用 leaf item 编码)
        let pt = page_type(page);
        if pt != PageType::Leaf {
            return Err(MetaError::InvalidPageType {
                expected: PageType::Leaf,
                got: pt,
            });
        }

        // 4. 解析 [40..104] resolver 段
        let resolver_bytes: [u8; RESOLVER_HEADER_SIZE] = page
            [PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + RESOLVER_HEADER_SIZE]
            .try_into()
            .map_err(|_| MetaError::PageDecode("resolver header slice failed".into()))?;
        let resolver = DbNameResolver::deserialize(&resolver_bytes)
            .map_err(|e| MetaError::PageDecode(format!("resolver deserialize: {:?}", e)))?;

        // 5. 解析 item 区 leaf items 到 dbs 镜像
        //    item 区从 META_ITEM_AREA_START 开始, 终点 PAGE_SIZE - PAGE_FOOTER_SIZE
        //    free_off 应当 >= META_ITEM_AREA_START
        let key_count = page_key_count(page) as usize;
        let mut dbs = BTreeMap::new();
        if key_count > 0 {
            // 校验 free_off 是否对齐到 META_ITEM_AREA_START (item 区起点)
            let actual_free_off = page_free_off(page);
            if actual_free_off < META_ITEM_AREA_START as u16 {
                return Err(MetaError::PageDecode(format!(
                    "MetaPage free_off={} < META_ITEM_AREA_START={} (resolver 段未对齐)",
                    actual_free_off, META_ITEM_AREA_START
                )));
            }

            // 用 PageIndex 拿 cp array, 顺序遍历所有 item
            let _idx = PageIndex::load(page, ItemKind::Leaf)
                .map_err(|e| MetaError::PageDecode(format!("PageIndex::load: {:?}", e)))?;

            let mut prev_key: Vec<u8> = Vec::new();
            let mut off = META_ITEM_AREA_START;
            // 遍历所有 item (含哨兵, 所以是 key_count + 1)
            for i in 0..key_count + 1 {
                let (item, n) = decode_item(page, off, ItemKind::Leaf)
                    .map_err(|e| MetaError::PageDecode(format!("decode_item: {:?}", e)))?;
                let full_key = item.full_key(&prev_key)?;
                if i == 0 {
                    // 哨兵: shared=0, key_unshared_len=0
                    if !full_key.is_empty() {
                        return Err(MetaError::PageDecode(
                            "expected empty sentinel at item 0".into(),
                        ));
                    }
                } else {
                    let entry = DbEntry::decode(item.value)?;
                    let name =
                        String::from_utf8(full_key.clone()).map_err(|_| MetaError::NonUtf8Name)?;
                    dbs.insert(name, entry);
                }
                prev_key = full_key;
                off += n;
            }
        }

        // 6. 复制 page bytes
        let mut page_buf = crate::page_pool::alloc_zeroed();
        page_buf.copy_from_slice(page);
        Ok(Self {
            dbs,
            resolver,
            page_buf,
        })
    }

    /// 序列化为 page 字节 (返回 Box page, 减少栈占用).
    ///
    /// **整页重写**: 不在原 page 上增量修改, 而是新建一个空 leaf,
    /// 然后把 `dbs` 全部 insert 进去. db 数量少时性能可接受.
    ///
    /// ⭐ T12.14: 头部 [40..104] 写 resolver 序列化段.
    pub fn flush(&self) -> crate::page_pool::PageBuf {
        self.flush_snapshot(&self.dbs, &self.resolver)
    }

    /// Build a MetaPage image with `name`'s table-directory root overridden.
    ///
    /// Does not mutate the in-memory mirror, so the caller can write the page
    /// first and only commit `update_db_root` once the write succeeded (a
    /// failed write stays retryable). Returns `None` when `name` is absent.
    pub fn flush_with_db_root(
        &self,
        name: &str,
        root_vpid: u64,
    ) -> Option<crate::page_pool::PageBuf> {
        let mut dbs = self.dbs.clone();
        dbs.get_mut(name)?.root_vpid = root_vpid;
        Some(self.flush_snapshot(&dbs, &self.resolver))
    }

    /// Build a MetaPage image that also records a new db.
    ///
    /// The resolver entry is added to the serialized copy only, for the same
    /// retryability reason as [`Self::flush_with_db_root`]: a failed write must
    /// leave the in-memory mirror unchanged.
    pub fn flush_with_db_added(
        &self,
        name: &str,
        root_vpid: u64,
        page_size: u16,
    ) -> Result<crate::page_pool::PageBuf, MetaError> {
        if self.dbs.contains_key(name) {
            return Err(MetaError::AlreadyExists(name.to_string()));
        }
        let mut dbs = self.dbs.clone();
        dbs.insert(name.to_string(), DbEntry::new(root_vpid, page_size)?);
        let mut resolver = self.resolver.clone();
        resolver
            .get_or_create(name)
            .map_err(|e| MetaError::PageDecode(format!("resolver get_or_create: {e:?}")))?;
        Ok(self.flush_snapshot(&dbs, &resolver))
    }

    /// Build a MetaPage image without `name`; `None` when the db is absent.
    pub fn flush_with_db_removed(&self, name: &str) -> Option<crate::page_pool::PageBuf> {
        let mut dbs = self.dbs.clone();
        dbs.remove(name)?;
        Some(self.flush_snapshot(&dbs, &self.resolver))
    }

    fn flush_snapshot(
        &self,
        dbs: &BTreeMap<String, DbEntry>,
        resolver: &crate::db_name_resolver::DbNameResolver,
    ) -> crate::page_pool::PageBuf {
        let mut page = crate::page_pool::PageBuf::from_array(leaf_new_with_vpid(META_VPID));
        // 写 resolver 段 [PAGE_HEADER_SIZE..PAGE_HEADER_SIZE+RESOLVER_HEADER_SIZE]
        let resolver_bytes = resolver.serialize();
        page[PAGE_HEADER_SIZE..PAGE_HEADER_SIZE + RESOLVER_HEADER_SIZE]
            .copy_from_slice(&resolver_bytes);
        // 按 key 顺序插 (BTreeMap 已排序, 保证确定性)
        for (name, entry) in dbs {
            leaf_insert(&mut page, name.as_bytes(), &entry.encode())
                .expect("MetaPage flush: leaf_insert failed (page full?)");
        }
        page
    }

    /// 获取 db 对应的 table_dir_root_vpid.
    pub fn get_db(&self, name: &str) -> Option<u64> {
        self.dbs.get(name).map(|entry| entry.root_vpid)
    }

    /// Full per-db entry, including its immutable page size.
    pub fn get_db_entry(&self, name: &str) -> Option<DbEntry> {
        self.dbs.get(name).copied()
    }

    /// 添加一个 db. 重复添加返回 AlreadyExists.
    ///
    /// ⭐ T12.14: 同时在 resolver 注册 name → DbId 映射.
    pub fn add_db(&mut self, name: &str, table_dir_root_vpid: u64) -> Result<(), MetaError> {
        self.add_db_with_page_size(name, table_dir_root_vpid, PAGE_SIZE as u16)
    }

    /// Add a db with an explicit immutable page size.
    pub fn add_db_with_page_size(
        &mut self,
        name: &str,
        table_dir_root_vpid: u64,
        page_size: u16,
    ) -> Result<(), MetaError> {
        if self.dbs.contains_key(name) {
            return Err(MetaError::AlreadyExists(name.to_string()));
        }
        let entry = DbEntry::new(table_dir_root_vpid, page_size)?;
        // 同步注册到 resolver
        self.resolver
            .get_or_create(name)
            .map_err(|e| MetaError::PageDecode(format!("resolver get_or_create: {:?}", e)))?;
        self.dbs.insert(name.to_string(), entry);
        Ok(())
    }

    /// Update the recorded table-directory root for an existing db while
    /// keeping its immutable page size. Returns false when the db is absent.
    ///
    /// The directory is a btree: when its root leaf splits, the tree adopts a
    /// new internal root that lives only in `DbHandle::table_dir` until it is
    /// written back here. Without this write-back a reopen starts at the old
    /// (now left-half) leaf and silently loses the right half of the tables.
    pub fn update_db_root(&mut self, name: &str, root_vpid: u64) -> bool {
        match self.dbs.get_mut(name) {
            Some(entry) => {
                entry.root_vpid = root_vpid;
                true
            }
            None => false,
        }
    }

    /// 删除一个 db. 返回 true 表示存在并删除, false 表示不存在.
    ///
    /// ⭐ T12.14: 注意, 不从 resolver 删除 name (id 永不重用).
    pub fn remove_db(&mut self, name: &str) -> bool {
        self.dbs.remove(name).is_some()
    }

    /// 列出所有 db (按 name 升序, BTreeMap 顺序).
    pub fn list_dbs(&self) -> Vec<(String, u64)> {
        self.dbs
            .iter()
            .map(|(name, entry)| (name.clone(), entry.root_vpid))
            .collect()
    }

    /// Full entries in deterministic db-name order.
    pub fn list_db_entries(&self) -> Vec<(String, DbEntry)> {
        self.dbs
            .iter()
            .map(|(name, entry)| (name.clone(), *entry))
            .collect()
    }

    /// db 总数.
    pub fn db_count(&self) -> usize {
        self.dbs.len()
    }

    /// ⭐ T12.14: 根据 db name 查 DbId.
    pub fn db_id(&self, name: &str) -> Option<crate::types::DbId> {
        self.resolver.resolve(name)
    }

    /// ⭐ T12.14: 根据 DbId 查 db name.
    pub fn db_name(&self, id: crate::types::DbId) -> Option<&str> {
        self.resolver.name(id)
    }

    /// ⭐ T12.14: 获取 resolver 引用 (调试 / 高级用).
    pub fn resolver(&self) -> &DbNameResolver {
        &self.resolver
    }

    /// 当前持有的 page 字节 (调试 / 测试用).
    pub fn page_bytes(&self) -> &[u8] {
        self.page_buf.as_bytes()
    }
}

/// 创建一个带 META_VPID 标记的空 leaf page (用于 MetaPage flush).
///
/// ⭐ T12.14: free_off 起点设为 META_ITEM_AREA_START (= 104), 把 [40..104] 留给
/// DbNameResolver 段.
///
/// **为什么不能直接用 `leaf_new()`?**  `leaf_new()` 设 free_off = PAGE_HEADER_SIZE = 40,
/// 哨兵会写在 40 处, 覆盖我们预留给 resolver 段的位置. 因此我们手写 page header
/// + 哨兵 at 104 + cp[0] 指向 104, 复用 page crate 已暴露的低层 API.
pub(super) fn leaf_new_with_vpid(vpid: u64) -> [u8; PAGE_SIZE] {
    let mut page = [0u8; PAGE_SIZE];
    page_init_header(&mut page, PageType::Leaf);
    // 写 vpid 到 header [0x18..0x20]
    page[0x18..0x20].copy_from_slice(&vpid.to_le_bytes());
    // ⭐ T12.14: free_off 起点 = META_ITEM_AREA_START, 跳过 resolver 段
    page_set_free_off(&mut page, META_ITEM_AREA_START as u16);
    // 写哨兵到 META_ITEM_AREA_START 处
    init_meta_sentinel(&mut page);
    page
}

/// ⭐ T12.14: 在 MetaPage 的 item area 起点 (META_ITEM_AREA_START = 104) 写哨兵.
///
/// 哨兵编码: shared=0, key_unshared_len=0, key=空, value="[]" (空 value 占位).
/// 同时设置 cp[0] 指向哨兵 (item_count=1, first_item_off=104).
fn init_meta_sentinel(page: &mut [u8; PAGE_SIZE]) {
    let mut buf = [0u8; 4096];
    let n = encode_leaf_item(&mut buf, &[], b"", b"[]").expect("encode sentinel failed");
    let off = META_ITEM_AREA_START;
    page[off..off + n].copy_from_slice(&buf[..n]);
    page_set_free_off(page, (off + n) as u16);
    let hdr = CheckpointHeader {
        checkpoint_count: 1,
        ..Default::default()
    };
    write_checkpoint_header(page, hdr);
    write_checkpoint(
        page,
        0,
        Checkpoint {
            item_count: 1, // 哨兵
            first_item_off: off as u16,
        },
    );
}
