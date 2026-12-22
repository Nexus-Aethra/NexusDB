use crate::engine::StorageEngine;
use crate::keyspace as ks;
use crate::registry::RegistryError;

pub(super) fn enc_meta_val(kind: u8, count: u64) -> Vec<u8> {
    let mut v = Vec::with_capacity(9);
    v.push(kind);
    v.extend_from_slice(&count.to_le_bytes());
    v
}

/// 解 meta 行 count (容错: 长度不足按 0).
pub(super) fn dec_meta_count(v: &[u8]) -> u64 {
    if v.len() < 9 {
        return 0;
    }
    u64::from_le_bytes(v[1..9].try_into().expect("8B"))
}

impl StorageEngine {
    /// key 当前的数据类型 (kind 字节): 先探 String 行, 否则探统一类型 meta 行
    /// `[#]key` 并读其 value 首字节 (kind). None = key 不存在. **2 次点查**.
    pub(crate) async fn kind_of(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<u8>, RegistryError> {
        // ⭐ O2: 先探 `[#]` meta (复合 op 大概率命中, 命中即返 —
        // meta 与 String 行互斥不变量保证正确), miss 再探 String 行.
        // 已存在复合 key 的类型检查 2 → 1 次点查.
        if let Some(v) = self
            .get_physical(db, table, &ks::encode_type_meta(key))
            .await?
        {
            return Ok(v.first().copied());
        }
        Ok(self
            .get_physical(db, table, &ks::encode_string(key))
            .await?
            .map(|_| ks::KIND_STRING))
    }

    /// 复合 op 的 WRONGTYPE 判据: key 以其他类型存在 → Err(WrongType).
    pub(crate) async fn ensure_kind(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
        want: u8,
    ) -> Result<(), RegistryError> {
        // ⭐ Q4 (SQL 索引): 有 schema 的表是 row 表, 复合命令一律 WRONGTYPE.
        // get_schema 镜像缓存后为纯内存查表, 不增热路径点查.
        if self.get_schema(db, table).await?.is_some() {
            return Err(RegistryError::WrongType);
        }
        match self.kind_of(db, table, key).await? {
            Some(k) if k != want => Err(RegistryError::WrongType),
            _ => Ok(()),
        }
    }

    /// hash count (统一类型 meta 行; caller 已 ensure_kind=HASH). None = 不存在.
    pub(crate) async fn hash_meta(
        &mut self,
        db: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<u64>, RegistryError> {
        Ok(self
            .get_physical(db, table, &ks::encode_type_meta(key))
            .await?
            .map(|v| dec_meta_count(&v)))
    }
}
