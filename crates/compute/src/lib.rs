//! 内部向量计算契约与 CPU 参考后端.
//!
//! 本 crate 不依赖具体硬件, 存储层或 Provider ABI. 所有批量输入都是连续的
//! `f32` 切片, 通过 `dim` 与 `count` 描述逻辑布局.

mod cpu;
mod device;

pub use cpu::{CPU_CAPABILITIES, CpuCompute};
pub use device::{DeviceBuffer, DeviceError, UnsupportedDevice};

/// 计算支持的数据类型.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComputeDtype {
    F32,
}

/// 距离度量.
///
/// - [`DistanceMetric::L2`]: 欧氏距离 `sqrt(sum((q - c)^2))`.
/// - [`DistanceMetric::InnerProduct`]: 负内积 `-dot(q, c)`, 值越小越相似.
/// - [`DistanceMetric::Cosine`]: `1 - cosine_similarity(q, c)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistanceMetric {
    L2,
    InnerProduct,
    Cosine,
}

/// 计算操作.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComputeOp {
    /// 为每个 query 计算到所有 candidate 的距离.
    DistanceBatch,
    /// 为每个 query 返回距离最小的候选.
    TopK,
}

/// 一批连续存储的向量视图.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VectorBatchView<'a> {
    pub data: &'a [f32],
    pub dim: usize,
    pub count: usize,
}

impl<'a> VectorBatchView<'a> {
    pub fn new(data: &'a [f32], dim: usize, count: usize) -> Self {
        Self { data, dim, count }
    }
}

/// 一次同步计算请求.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ComputeRequest<'a> {
    pub op: ComputeOp,
    pub queries: VectorBatchView<'a>,
    pub candidates: VectorBatchView<'a>,
    pub metric: DistanceMetric,
    /// 每个 query 返回的候选数; 0 返回空, 大于候选总数时返回全部候选.
    pub k: usize,
    pub budget: ComputeBudget,
}

/// 独立于存储 `memory_manager` 的计算预算.
///
/// `max_batch` 同时限制 queries 与 candidates 的数量. `max_host_bytes`
/// 限制输入切片与结果 payload 的总字节数, 不包含分配器元数据.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComputeBudget {
    pub max_batch: usize,
    pub max_host_bytes: usize,
}

/// 后端能力声明.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComputeCapabilities {
    pub dtype: ComputeDtype,
    pub metrics: &'static [DistanceMetric],
    pub ops: &'static [ComputeOp],
    pub max_dim: usize,
    pub max_batch: usize,
}

/// Top-K 中的一条匹配结果.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TopKMatch {
    pub query_index: usize,
    pub candidate_index: usize,
    pub distance: f32,
}

/// 计算结果.
///
/// [`ComputeResult::DistanceBatch`] 按 query-major 展平, 长度为
/// `queries.count * candidates.count`. [`ComputeResult::TopK`] 按 query
/// 连续排列, 每个 query 内按 `(distance, candidate_index)` 升序.
#[derive(Clone, Debug, PartialEq)]
pub enum ComputeResult {
    DistanceBatch(Vec<f32>),
    TopK(Vec<TopKMatch>),
}

/// 同步向量计算接口.
pub trait VectorCompute {
    fn capabilities(&self) -> ComputeCapabilities;
    fn compute(&self, req: &ComputeRequest<'_>) -> Result<ComputeResult, ComputeError>;
}

/// 计算请求或执行过程中的显式错误.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ComputeError {
    InvalidDimension,
    DimensionLimitExceeded {
        dim: usize,
        limit: usize,
    },
    DimensionMismatch {
        query_dim: usize,
        candidate_dim: usize,
    },
    BatchSizeOverflow,
    InvalidBatchLength {
        expected: usize,
        actual: usize,
    },
    BatchLimitExceeded {
        count: usize,
        limit: usize,
    },
    HostBudgetExceeded {
        required: usize,
        limit: usize,
    },
    NonFiniteInput,
    NonFiniteDistance,
    ZeroNormCosine,
}
