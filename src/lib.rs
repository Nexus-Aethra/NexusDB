//! Embedded NexusDB API.
//!
//! This library target starts the same shard/storage engine as the standalone
//! server, but exposes it directly instead of opening network listeners.

use std::path::PathBuf;
use std::sync::Arc;

use shard_manager::{ShardError, ShardManager, ShardManagerOptions};

pub mod orm;
pub mod page_space;
pub mod sql;
mod table;
pub mod vector;
pub mod vram_engine;

mod ple_support;
pub use page_space::{
    BatchOp, CheckpointInfo, ClassStats, CommitToken, DropReport, Durability, EpochGuard,
    NamespaceUsage, PageClass, PageError, PageId, PageLease, PageLeaseMode, PageSpace,
    PageSpaceStats, PageStore, PageStoreOptions, PageStoreStats, Quota, SavepointId, StoreMetrics,
};
pub use ple;
pub use ple::OpenOptions as PleOpenOptions;
pub use ple::{PleBuilder, PleError, PleHeader, PleImage, QuantId, RowLayout, Scalar};
pub use ple_support::{PleStats, PleTable};

pub type EmbeddedResult<T> = Result<T, EmbeddedError>;

/// ⭐ Phase Scan: 解释存储层 type tag 后的值类型.
///
/// 内部存储格式为 `[tag u8][payload]`, 多种 tag 共存 (raw / i64 / f64 / f32 / str / doc / vec);
/// 嵌入式 API 在 `list_typed` / `get_typed` 边界按 tag 解析为强类型 enum, 业务侧
/// 拿到的是已解释的 Rust 原生值, 不必关心内部 tag 字节.
///
/// `Unknown` 涵盖: 未知 tag (新版本引入) 或长度异常的 stored value, 业务侧可降级
/// 读取 `raw_bytes()` 自行解释.
#[derive(Debug, Clone, PartialEq)]
pub enum TypedValue {
    /// 原始字节 (TAG_RAW). RESP/Binary 透传, 也是 `Table::set` 的默认类型.
    Raw(Vec<u8>),
    /// i64 整数 (TAG_I64, 8B LE).
    Int(i64),
    /// f64 浮点 (TAG_F64, 8B LE).
    Float(f64),
    /// f32 浮点 (TAG_F32, 4B LE).
    Float32(f32),
    /// UTF-8 字符串 (TAG_STR). payload 已校验为合法 UTF-8, 非 UTF-8 落到 `Unknown`.
    Str(Vec<u8>),
    /// 文档 (TAG_DOC, BSON/tuple 之类, payload 透传).
    Doc(Vec<u8>),
    /// 完整 canonical vector payload (TAG_VEC, 不含外层 tag, 字节透传).
    Vector(Vec<u8>),
    /// 未知 tag 或长度异常, 业务侧可用 `raw_bytes()` 自行解释.
    Unknown { tag: u8, raw_bytes: Vec<u8> },
}

impl TypedValue {
    /// 返回值类别的人读名 (debug / 日志用).
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Raw(_) => "raw",
            Self::Int(_) => "int",
            Self::Float(_) => "float",
            Self::Float32(_) => "float32",
            Self::Str(_) => "str",
            Self::Doc(_) => "doc",
            Self::Vector(_) => "vector",
            Self::Unknown { .. } => "unknown",
        }
    }

    /// 原始 payload bytes (`Unknown` 保留完整 stored bytes), 业务侧可重新解释.
    pub fn raw_bytes(&self) -> &[u8] {
        match self {
            Self::Raw(v) | Self::Str(v) | Self::Doc(v) | Self::Vector(v) => v,
            // 数值变体没有"原始 stored bytes"概念, 返回空 — 业务侧应优先用
            // 强类型 `as_i64()` / `as_f64()`; 真要看原值, 重新 `Table::get` 再走 `Unknown` 路径.
            Self::Int(_) | Self::Float(_) | Self::Float32(_) => &[],
            Self::Unknown { raw_bytes, .. } => raw_bytes,
        }
    }

    /// 强类型 unwrap: i64. 非 Int 变体返回 `None` (业务侧可降级到 `as_f64`/`raw_bytes`).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(n) => Some(*n),
            _ => None,
        }
    }

    /// 强类型 unwrap: f64. 兼容 `Float` 与 `Float32` (后者无损提升).
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Float32(f) => Some(*f as f64),
            _ => None,
        }
    }

    /// 强类型 unwrap: 字符串 (Raw / Str). 非字符串变体返回 `None`.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Raw(v) | Self::Str(v) => Some(v),
            _ => None,
        }
    }

    /// 强类型 unwrap: 完整 canonical vector payload (不含外层 tag).
    pub fn as_vector_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Vector(v) => Some(v),
            _ => None,
        }
    }
}

/// 扫描结果中的一行: (user_key, typed_value). 沿用 `Table::set/get` 同样的值类型语义.
pub type TypedEntry = (Vec<u8>, TypedValue);

/// Storage I/O backend for an embedded instance.
///
/// `IoUring` is available on supported Linux kernels. `StdFs` is portable and
/// remains the default, including on Windows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EmbeddedIoBackend {
    #[default]
    StdFs,
    IoUring,
}

impl EmbeddedIoBackend {
    fn to_storage(self) -> storage::IoBackend {
        match self {
            Self::StdFs => storage::IoBackend::StdFs,
            Self::IoUring => storage::IoBackend::IoUring,
        }
    }
}

/// Errors exposed by the embedded API.
#[derive(Debug, thiserror::Error)]
pub enum EmbeddedError {
    #[error(transparent)]
    Engine(#[from] ShardError),
    #[error(transparent)]
    Sql(#[from] crate::sql::SqlError),
    #[error("database not found: {0}")]
    DatabaseNotFound(String),
    #[error("cannot close NexusDb while Database or Table handles are still alive")]
    ActiveHandles,
    /// ⭐ Phase Scan: shard 端扫描聚合失败 (跨 shard 任一报错即整体报错).
    #[error("scan failed: {0}")]
    Scan(String),
    /// Vector key, metadata, codec, or affinity validation failed.
    #[error(transparent)]
    Vector(#[from] crate::vector::VectorError),
}

/// Configuration for an embedded database instance.
#[derive(Debug, Clone)]
pub struct EmbeddedOptions {
    pub data_dir: PathBuf,
    /// One independent storage/scheduler thread is created per shard.
    pub num_shards: usize,
    pub chunk_cache_size: usize,
    pub wal_mode: storage::wal::WalMode,
    pub io_backend: EmbeddedIoBackend,
    /// Default immutable page size for new dbs/tables (4/8/16/32 KiB).
    pub page_size: u16,
}

impl EmbeddedOptions {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            ..Self::default()
        }
    }
}

impl Default for EmbeddedOptions {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./nexusdb-data"),
            num_shards: 1,
            chunk_cache_size: 4,
            wal_mode: storage::wal::WalMode::default(),
            io_backend: EmbeddedIoBackend::default(),
            page_size: storage::TABLE_DEFAULT_PAGE_SIZE,
        }
    }
}

/// An owned embedded engine.  Drop all selected [`Database`] and [`Table`]
/// handles before calling [`NexusDb::close`].
pub struct NexusDb {
    manager: Arc<ShardManager>,
}

/// A selected database namespace.
#[derive(Clone)]
pub struct Database {
    manager: Arc<ShardManager>,
    name: Arc<str>,
}

/// A selected KV table namespace.
#[derive(Clone)]
pub struct Table {
    manager: Arc<ShardManager>,
    database: Arc<str>,
    name: Arc<str>,
}

impl NexusDb {
    /// Opens the shard engine without starting any network listener.
    pub fn open(options: EmbeddedOptions) -> EmbeddedResult<Self> {
        let mut manager_options = ShardManagerOptions::new(options.num_shards, options.data_dir);
        manager_options.chunk_cache_size = options.chunk_cache_size;
        manager_options.wal_mode = options.wal_mode;
        manager_options.io_backend = options.io_backend.to_storage();
        manager_options.io_config = storage::IoBackendConfig::from(manager_options.io_backend);
        manager_options.page_size = options.page_size;
        let manager = Arc::new(ShardManager::open(manager_options)?);
        Ok(Self { manager })
    }

    /// Selects a database. It must already exist; use [`Self::create_database`]
    /// first when creating a new namespace.
    pub fn database(&self, name: impl Into<Arc<str>>) -> EmbeddedResult<Database> {
        let name = name.into();
        if self.manager.db_view().id_of(&name).is_none() {
            return Err(EmbeddedError::DatabaseNotFound(name.to_string()));
        }
        Ok(Database {
            manager: self.manager.clone(),
            name,
        })
    }

    /// Opens an in-process SQL session bound to an existing database.
    pub fn sql(&self, name: impl Into<Arc<str>>) -> EmbeddedResult<crate::sql::SqlSession> {
        let name = name.into();
        if self.manager.db_view().id_of(&name).is_none() {
            return Err(EmbeddedError::DatabaseNotFound(name.to_string()));
        }
        Ok(crate::sql::SqlSession::new(self.manager.clone(), name))
    }

    /// Creates a database across all shards, then returns its selected handle.
    pub fn create_database(&self, name: impl Into<Arc<str>>) -> EmbeddedResult<Database> {
        let name = name.into();
        self.manager.create_db(&name)?;
        self.database(name)
    }

    /// Creates a database across all shards with an explicit immutable page size.
    ///
    /// Supported page sizes are 4, 8, 16, and 32 KiB. This overrides
    /// [`EmbeddedOptions::page_size`] for the new database only.
    pub fn create_database_with_page_size(
        &self,
        name: impl Into<Arc<str>>,
        page_size: u16,
    ) -> EmbeddedResult<Database> {
        let name = name.into();
        self.manager.create_db_with_page_size(&name, page_size)?;
        self.database(name)
    }

    /// Creates the database only when it is absent, returning a selected
    /// handle in either case.
    pub fn ensure_database(&self, name: impl Into<Arc<str>>) -> EmbeddedResult<Database> {
        let name = name.into();
        if self.manager.db_view().id_of(&name).is_none() {
            self.manager.create_db(&name)?;
        }
        self.database(name)
    }

    /// Flushes all shards without closing the instance.
    pub fn flush(&self) -> EmbeddedResult<()> {
        Ok(self.manager.flush_all()?)
    }

    /// Performs a graceful shard shutdown.  This consumes the engine so a
    /// caller cannot accidentally issue an operation after close.
    pub fn close(self) -> EmbeddedResult<()> {
        Arc::try_unwrap(self.manager)
            .map_err(|_| EmbeddedError::ActiveHandles)?
            .close()?;
        Ok(())
    }
}

impl Database {
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Selects a table.  KV writes create its local table storage lazily.
    pub fn table(&self, name: impl Into<Arc<str>>) -> Table {
        Table {
            manager: self.manager.clone(),
            database: self.name.clone(),
            name: name.into(),
        }
    }

    /// Creates a table across all shards, then returns its selected handle.
    pub fn create_table(&self, name: impl Into<Arc<str>>) -> EmbeddedResult<Table> {
        let name = name.into();
        self.manager.create_table(&self.name, &name)?;
        Ok(self.table(name))
    }

    /// Creates a table with an explicit page size. All tables use `segment_v2`.
    pub fn create_table_with_options(
        &self,
        name: impl Into<Arc<str>>,
        page_size: u16,
    ) -> EmbeddedResult<Table> {
        let name = name.into();
        self.manager
            .create_table_with_options(&self.name, &name, page_size)?;
        Ok(self.table(name))
    }

    /// Creates a dedicated single-layer vector table with a fixed index family.
    pub fn create_vector_table(
        &self,
        name: impl Into<Arc<str>>,
        index_type: crate::vector::VectorIndexType,
    ) -> EmbeddedResult<Table> {
        let name = name.into();
        self.manager
            .create_vector_table(&self.name, &name, index_type)?;
        Ok(self.table(name))
    }
}

fn unexpected_vector_result() -> EmbeddedError {
    EmbeddedError::Engine(ShardError::StorageError(
        "unexpected vector batch result".into(),
    ))
}

fn tag_raw(value: &[u8]) -> Vec<u8> {
    let mut tagged = Vec::with_capacity(value.len() + 1);
    tagged.push(shard_manager::value_num::TAG_RAW);
    tagged.extend_from_slice(value);
    tagged
}

fn strip_tag(value: Vec<u8>) -> Vec<u8> {
    match value.first() {
        Some(tag) if shard_manager::value_num::is_known_tag(*tag) => value[1..].to_vec(),
        _ => value,
    }
}

/// 把 stored value (含 type tag, 长度可能为 0) 解释为 `TypedValue`.
///
/// 容错策略:
/// - 已知 tag 但 payload 长度异常 (e.g. 声称 TAG_I64 但只有 3 字节) → `Unknown { tag, raw_bytes }`
/// - 未知 tag → `Unknown { tag, raw_bytes }`
/// - 空 stored value (key 在并发路径被删, 扫到时已不在) → `Unknown { tag: 0, raw_bytes: vec![] }`
/// - TAG_STR 但 payload 非 UTF-8 → `Unknown { tag, raw_bytes }` (而非 silent 强转, 让业务侧感知)
fn decode_typed(stored: Vec<u8>) -> TypedValue {
    use shard_manager::value_num::{TAG_DOC, TAG_F32, TAG_F64, TAG_I64, TAG_RAW, TAG_STR, TAG_VEC};
    let Some((&tag, payload)) = stored.split_first() else {
        return TypedValue::Unknown {
            tag: 0,
            raw_bytes: stored,
        };
    };
    match tag {
        TAG_RAW => TypedValue::Raw(payload.to_vec()),
        TAG_I64 if stored.len() == 9 => {
            let n = i64::from_le_bytes(stored[1..9].try_into().expect("8B"));
            TypedValue::Int(n)
        }
        TAG_F64 if stored.len() == 9 => {
            let f = f64::from_le_bytes(stored[1..9].try_into().expect("8B"));
            TypedValue::Float(f)
        }
        TAG_F32 if stored.len() == 5 => {
            let f = f32::from_le_bytes(stored[1..5].try_into().expect("4B"));
            TypedValue::Float32(f)
        }
        TAG_STR if std::str::from_utf8(payload).is_ok() => TypedValue::Str(payload.to_vec()),
        TAG_DOC => TypedValue::Doc(payload.to_vec()),
        TAG_VEC => TypedValue::Vector(payload.to_vec()),
        _ => TypedValue::Unknown {
            tag,
            raw_bytes: stored,
        },
    }
}

#[cfg(test)]
mod embedded_tests;
