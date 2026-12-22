//! Key and typed scan operations.

use super::super::*;

impl Table {
    /// ⭐ Phase Scan: 列出表内全部 String 类型 user keys (升序, 无 type tag).
    ///
    /// 与 `Hash/Set/List/ZSet` 复合结构互不重叠 — 只扫 `[S][...]` 区域, 不会把
    /// hash 的 field 或 set 的 member 误报为顶级 key.
    ///
    /// `limit = 0` 表示不限. 当前 `Table` 上的数据均为 `set` 写入的 TAG_RAW
    /// (经 `tag_raw` 包装), 故对纯嵌入式用法, 列表 = 全部已写入 key.
    pub fn list(&self) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, &[], &[], &[], 0)
            .map_err(EmbeddedError::Scan)
    }

    /// 同 `list`, 但仅返回 user_key 字节序以 `prefix` 开头的 key (BTree 有序).
    /// `prefix` 与 user_key 字节级比较, 不做解码.
    pub fn list_prefix(&self, prefix: &[u8]) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, &[], &[], prefix, 0)
            .map_err(EmbeddedError::Scan)
    }

    /// 同 `list`, 但全局至多 `limit` 条 (`0` = 不限).
    pub fn list_limit(&self, limit: u32) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, &[], &[], &[], limit)
            .map_err(EmbeddedError::Scan)
    }

    /// ⭐ Phase Scan: 范围闭开 `[start, end)` 列出 (BTree 字节序).
    ///
    /// - `start` 空 = 从头; 非空 = 从 `start` 之后第一个 key 开始 (`start` 本身可能命中, 因为闭区间).
    /// - `end` 空 = 到表尾; 非空 = 命中 `end` 即停 (exclusive).
    /// - 可与 `prefix` 组合: `(start=b, end=d, prefix=)` 拿 b..d 之间所有 key.
    /// - 可用作"时间窗口"扫描: 时间戳 (BTree 序保证) 当 key, 拿 `[since, until)` 区间.
    /// - `limit = 0` 不限.
    ///
    /// ```ignore
    /// // 拿 id 在 1000..2000 之间的所有 user name
    /// let names = table.list_range(b"1000", b"2000", 0)?;
    /// // 或者用 prefix 拿 "user:1000xxx" 这种带前缀的 id
    /// let names = table.list_range(b"user:1000", b"user:2000", 0)?;
    /// ```
    pub fn list_range(&self, start: &[u8], end: &[u8], limit: u32) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, start, end, &[], limit)
            .map_err(EmbeddedError::Scan)
    }

    /// 范围 + 前缀 + limit 自由组合扫描 (高级 API). 行为见 `list_range` / `list_prefix`.
    pub fn list_range_prefix(
        &self,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<Vec<u8>>> {
        self.manager
            .scan(&self.database, &self.name, start, end, prefix, limit)
            .map_err(EmbeddedError::Scan)
    }

    /// ⭐ Phase Scan + 类型感知: 返回 `(user_key, typed_value)` 列表.
    ///
    /// `TypedValue` 已经在底层 boundary 解释过 type tag — 业务侧拿到的是
    /// 强类型 Rust 值, 不必关心 raw bytes. 同一张表内可混合存放 raw / int / float
    /// (e.g. 业务先用 `set` 写字符串, 后续用 INCR 改写为 int tag), 列表会按实际
    /// 存储的 tag 各自解释.
    ///
    /// 设计动机: "我有一组 name, 每个对应一个 id" 场景里, 业务侧直接:
    /// ```ignore
    /// for (name, typed) in table.list_typed()? {
    ///     let id: i64 = typed.as_i64().ok_or("not an int")?;
    ///     // ...
    /// }
    /// ```
    /// 无需先 `list()` 再 `get_many()`, 一次往返完成.
    pub fn list_typed(&self) -> EmbeddedResult<Vec<TypedEntry>> {
        self.list_typed_limit(0)
    }

    /// 同 `list_typed`, 带全局 limit.
    pub fn list_typed_limit(&self, limit: u32) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values(&self.database, &self.name, &[], &[], &[], limit)
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// 范围 + 类型感知: `[start, end)` 闭开区间, 一次往返拿 (key, typed_value).
    pub fn list_typed_range(
        &self,
        start: &[u8],
        end: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values(&self.database, &self.name, start, end, &[], limit)
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }

    /// 范围 + 前缀 + 类型感知 自由组合.
    pub fn list_typed_range_prefix(
        &self,
        start: &[u8],
        end: &[u8],
        prefix: &[u8],
        limit: u32,
    ) -> EmbeddedResult<Vec<TypedEntry>> {
        let pairs = self
            .manager
            .scan_with_values(&self.database, &self.name, start, end, prefix, limit)
            .map_err(EmbeddedError::Scan)?;
        Ok(pairs
            .into_iter()
            .map(|(k, v)| (k, decode_typed(v)))
            .collect())
    }
}
