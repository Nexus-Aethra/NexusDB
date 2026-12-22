// RESP 命令枚举与集合代数操作类型.
/// RESP 命令 (worker 侧分发单元).
#[derive(Debug, Clone, PartialEq)] // 无 Eq: IncrFloat 含 f64
pub enum RespCommand {
    /// SET key value → BatchOp::Put
    Set { key: Vec<u8>, value: Vec<u8> },
    /// GET key → BatchOp::Get
    Get { key: Vec<u8> },
    /// DEL key [key ...] → 多个 BatchOp::Delete, 回复 :N
    Del { keys: Vec<Vec<u8>> },
    /// ⭐ MGET key [key ...] → 按 shard 分组 MultiGet, 聚合回 *N 数组
    MGet { keys: Vec<Vec<u8>> },
    /// ⭐ MSET key value [key value ...] → 按 shard 分组 MultiPut, 回 +OK
    /// (value 已预置 type tag, 与 Set 一致)
    MSet { pairs: Vec<(Vec<u8>, Vec<u8>)> },
    /// ⭐ INCR/DECR/INCRBY/DECRBY → BatchOp::Incr (shard 端 RMW), 回 :n
    Incr { key: Vec<u8>, delta: i64 },
    /// ⭐ INCRBYFLOAT → BatchOp::IncrFloat, 回 bulk string (Redis 语义)
    IncrFloat { key: Vec<u8>, delta: f64 },
    /// ⭐ APPEND key value → BatchOp::Append (suffix 不带 tag), 回 :len
    Append { key: Vec<u8>, suffix: Vec<u8> },
    /// ⭐ SETNX key value → BatchOp::SetNx (value 带 tag), 回 :0|:1
    SetNx { key: Vec<u8>, value: Vec<u8> },
    /// ⭐ EXISTS key [key ...] → N 个 Get 聚合计数, 回 :n
    Exists { keys: Vec<Vec<u8>> },
    /// ⭐ STRLEN key → Get 转长度, 回 :len (miss → :0)
    Strlen { key: Vec<u8> },
    /// ⭐ TYPE key → Get 转类型, 回 +string / +none
    TypeOf { key: Vec<u8> },
    /// ⭐ GETRANGE key start end → Get 后切片 (支持负索引), 回 bulk
    GetRange { key: Vec<u8>, start: i64, end: i64 },
    /// ⭐ SETRANGE key offset value → BatchOp::SetRange, 回 :len
    SetRange {
        key: Vec<u8>,
        offset: u32,
        data: Vec<u8>,
    },
    /// ⭐ GETDEL key → BatchOp::GetDel, 回旧值 bulk / nil
    GetDel { key: Vec<u8> },
    /// ⭐ GETSET key value → BatchOp::GetSet (value 带 tag), 回旧值 bulk / nil
    GetSet { key: Vec<u8>, value: Vec<u8> },
    /// PUTVEC key dim metric model_id model_version <f32...> → BatchOp::PutVec
    PutVec {
        key: Vec<u8>,
        dim: u32,
        metric: Vec<u8>,
        model_id: Vec<u8>,
        model_version: Vec<u8>,
        values: Vec<f32>,
    },
    /// GETVEC key → BatchOp::GetVec
    GetVec { key: Vec<u8> },
    /// VECSEARCH prefix dim metric k <f32...> → BatchOp::VecSearch
    VecSearch {
        prefix: Vec<u8>,
        dim: u32,
        metric: Vec<u8>,
        k: u32,
        query: Vec<f32>,
    },
    /// DELVEC key → BatchOp::DeleteVec
    DeleteVec { key: Vec<u8> },
    /// ⭐ MSETNX key value [key value ...] → 全不存在才批量写, 回 :0|:1
    MSetNx { pairs: Vec<(Vec<u8>, Vec<u8>)> },
    // ---- ⭐ Phase H: Hash ----
    /// HSET/HMSET key f v [f v ...] → BatchOp::HSet; HSET 回 :新增数, HMSET 回 +OK
    HSet {
        key: Vec<u8>,
        pairs: Vec<(Vec<u8>, Vec<u8>)>,
        reply_ok: bool,
    },
    /// HSETNX key field value → 回 :0|:1
    HSetNx {
        key: Vec<u8>,
        field: Vec<u8>,
        value: Vec<u8>,
    },
    /// HGET key field → 回 bulk / nil
    HGet { key: Vec<u8>, field: Vec<u8> },
    /// HMGET key f [f ...] → 回 *N 数组
    HMGet { key: Vec<u8>, fields: Vec<Vec<u8>> },
    /// HDEL key f [f ...] → 回 :实删数
    HDel { key: Vec<u8>, fields: Vec<Vec<u8>> },
    /// HEXISTS key field → 回 :0|:1 (HGet 语义转换)
    HExists { key: Vec<u8>, field: Vec<u8> },
    /// HLEN key → 回 :n
    HLen { key: Vec<u8> },
    /// HGETALL key → 回 *2N (field,value 交替)
    HGetAll { key: Vec<u8> },
    /// HKEYS key → 回 *N fields
    HKeys { key: Vec<u8> },
    /// HVALS key → 回 *N values
    HVals { key: Vec<u8> },
    /// HSCAN key cursor […] → v1 单次全量, 回 ["0", *2N]
    HScan { key: Vec<u8> },
    /// HINCRBY key field n → 回 :新值
    HIncrBy {
        key: Vec<u8>,
        field: Vec<u8>,
        delta: i64,
    },
    /// HINCRBYFLOAT key field f → 回 bulk 新值
    HIncrByFloat {
        key: Vec<u8>,
        field: Vec<u8>,
        delta: f64,
    },
    /// Nexus extension: HQUERY table WHERE col op value [AND ...] FIELDS col... LIMIT n.
    HQuery {
        table: Vec<u8>,
        terms: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)>,
        fields: Vec<Vec<u8>>,
        limit: u32,
    },
    // ---- ⭐ Phase Set: Set ----
    /// SADD key m [m ...] → 回 :新增数
    SAdd { key: Vec<u8>, members: Vec<Vec<u8>> },
    /// SREM key m [m ...] → 回 :实删数
    SRem { key: Vec<u8>, members: Vec<Vec<u8>> },
    /// SISMEMBER key m → 回 :0|:1
    SIsMember { key: Vec<u8>, member: Vec<u8> },
    /// SCARD key → 回 :n
    SCard { key: Vec<u8> },
    /// SMEMBERS key → 回 *N
    SMembers { key: Vec<u8> },
    /// SSCAN key cursor […] → v1 单次全量, 回 ["0", *N]
    SScan { key: Vec<u8> },
    /// SPOP key [count] → count 缺省回单 bulk/nil, 否则回 *N
    SPop { key: Vec<u8>, count: Option<u32> },
    /// SRANDMEMBER key [count] → count 缺省回单 bulk/nil, 否则回 *N
    SRandMember { key: Vec<u8>, count: Option<u32> },
    /// SMISMEMBER key m... → 回 *N 个 :0/:1
    SMisMember { key: Vec<u8>, members: Vec<Vec<u8>> },
    /// SINTERCARD numkeys key... [LIMIT n] → 回 :交集势 (worker 聚合)
    SInterCard { keys: Vec<Vec<u8>>, limit: usize },
    /// SINTER/SUNION/SDIFF key [key ...] → 跨 shard 取成员 + worker 端代数
    SetAlg { op: SetAlgOp, keys: Vec<Vec<u8>> },
    /// ⭐ C3: SINTERSTORE/SUNIONSTORE/SDIFFSTORE dst key... → :card (非原子)
    SetAlgStore {
        op: SetAlgOp,
        dst: Vec<u8>,
        keys: Vec<Vec<u8>>,
    },
    /// ⭐ C3: ZINTERSTORE/ZUNIONSTORE dst numkeys key... (无 weights, SUM) → :card
    ZSetStore {
        inter: bool,
        dst: Vec<u8>,
        keys: Vec<Vec<u8>>,
    },
    // ---- ⭐ Phase L: List ----
    /// LPUSH/RPUSH key v [v ...] → 回 :新长度
    LPush {
        key: Vec<u8>,
        values: Vec<Vec<u8>>,
        left: bool,
    },
    /// LPOP/RPOP key [count] → count 缺省回单 bulk/nil, 否则回 *N
    LPop {
        key: Vec<u8>,
        left: bool,
        count: Option<u32>,
    },
    /// LLEN key → :n
    LLen { key: Vec<u8> },
    /// LRANGE key start end → *N
    LRange { key: Vec<u8>, start: i64, end: i64 },
    /// LINDEX key idx → bulk / nil
    LIndex { key: Vec<u8>, idx: i64 },
    /// LSET key idx val → +OK / -ERR index out of range
    LSet {
        key: Vec<u8>,
        idx: i64,
        value: Vec<u8>,
    },
    // ---- ⭐ C2: List 中段操作 ----
    /// LREM key count element → :实删数
    LRem {
        key: Vec<u8>,
        count: i64,
        value: Vec<u8>,
    },
    /// LTRIM key start stop → +OK
    LTrim { key: Vec<u8>, start: i64, stop: i64 },
    /// LPOS key element [RANK r] [COUNT n] → :idx / nil / *N
    LPos {
        key: Vec<u8>,
        value: Vec<u8>,
        rank: i64,
        count: Option<u32>,
    },
    /// LINSERT key BEFORE|AFTER pivot element → :新长度 / :-1 / :0
    LInsert {
        key: Vec<u8>,
        before: bool,
        pivot: Vec<u8>,
        value: Vec<u8>,
    },
    // ---- ⭐ Phase Z: ZSet ----
    /// ZADD key score member [score member ...] → :新增数
    ZAdd {
        key: Vec<u8>,
        pairs: Vec<(f64, Vec<u8>)>,
    },
    /// ZREM key m [m ...] → :实删数
    ZRem { key: Vec<u8>, members: Vec<Vec<u8>> },
    /// ZSCORE key member → bulk / nil
    ZScore { key: Vec<u8>, member: Vec<u8> },
    /// ZCARD key → :n
    ZCard { key: Vec<u8> },
    /// ZINCRBY key delta member → bulk 新 score
    ZIncrBy {
        key: Vec<u8>,
        delta: f64,
        member: Vec<u8>,
    },
    /// ZRANGE/ZREVRANGE key start end [WITHSCORES] → *N
    ZRange {
        key: Vec<u8>,
        start: i64,
        end: i64,
        rev: bool,
        withscores: bool,
    },
    /// ZRANGEBYSCORE key min max [WITHSCORES] → *N
    ZRangeByScore {
        key: Vec<u8>,
        min: f64,
        max: f64,
        withscores: bool,
    },
    /// ZRANK/ZREVRANK key member → :rank / nil
    ZRank {
        key: Vec<u8>,
        member: Vec<u8>,
        rev: bool,
    },
    /// ZCOUNT key min max → :闭区间成员数
    ZCount { key: Vec<u8>, min: f64, max: f64 },
    /// ZMSCORE key m... → *N 个 bulk score / nil
    ZMScore { key: Vec<u8>, members: Vec<Vec<u8>> },
    /// ZPOPMIN(rev=false)/ZPOPMAX(rev=true) key [count] → *2N member/score
    ZPop { key: Vec<u8>, rev: bool, count: u32 },
    // ---- ⭐ C1: Hash 补齐 ----
    /// HSTRLEN key field → :len (HGet 转长度)
    HStrlen { key: Vec<u8>, field: Vec<u8> },
    /// HRANDFIELD key [count [WITHVALUES]] → 无 count 单 bulk; 有 count *N / *2N
    HRandField {
        key: Vec<u8>,
        count: Option<u32>,
        withvalues: bool,
    },
    // ---- ⭐ Phase G: Geo (复用 ZSet: score = 52-bit geohash) ----
    /// GEOPOS key m... → *N 个 [lon, lat] / nil (复用 ZMScore + 渲染钩子)
    GeoPos { key: Vec<u8>, members: Vec<Vec<u8>> },
    /// GEODIST key m1 m2 [unit] → bulk 距离 / nil (复用 ZMScore)
    GeoDist {
        key: Vec<u8>,
        m1: Vec<u8>,
        m2: Vec<u8>,
        factor: f64,
    },
    /// GEOSEARCH key FROMLONLAT lon lat BYRADIUS r unit [...] (复用 ZRange 全扫)
    GeoSearch {
        key: Vec<u8>,
        lon: f64,
        lat: f64,
        radius_m: f64,
        asc: bool,
        count: usize,
        withcoord: bool,
        withdist: bool,
    },
    // ---- ⭐ Phase B: Bitmap (String 字节) ----
    /// SETBIT key offset 0|1 → :旧bit (shard RMW)
    SetBit {
        key: Vec<u8>,
        offset: u64,
        bit: bool,
    },
    /// GETBIT key offset → :0|:1 (Get + worker 取位)
    GetBit { key: Vec<u8>, offset: u64 },
    /// BITCOUNT key [start end] (BYTE 语义) → :n
    BitCount { key: Vec<u8>, start: i64, end: i64 },
    /// BITPOS key bit [start [end]] (BYTE 语义) → :pos / :-1
    BitPos {
        key: Vec<u8>,
        bit: bool,
        start: i64,
        end: Option<i64>,
    },
    /// PING [msg] → 本地回 +PONG / $msg
    Ping(Option<Vec<u8>>),
    /// ECHO msg → 本地回 $msg
    Echo(Vec<u8>),
    /// AUTH [user] pass → 本地认证
    Auth {
        user: Option<Vec<u8>>,
        pass: Vec<u8>,
    },
    /// QUIT → 回 +OK 后关连接
    Quit,
    /// COMMAND [...] → 本地最小回复 (空数组)
    Command,
    /// HELLO [proto] → proto=2/缺省回最小 map; proto=3 回 -NOPROTO
    Hello(Option<Vec<u8>>),
    /// SELECT idx → per-connection 切库 (idx 经 DbDirView 翻译成 db name;
    /// 越界回 -ERR DB index is out of range)
    Select { idx: i64 },
    /// 未知命令 → -ERR unknown command
    Unknown(String),
    /// 命令参数个数错误 → -ERR wrong number of arguments
    WrongArity(String),
    /// ⭐ 整数参数非法 (INCRBY/DECRBY) → -ERR value is not an integer
    InvalidInt(String),
    /// ⭐ 浮点参数非法 (INCRBYFLOAT) → -ERR value is not a valid float
    InvalidFloat(String),
}

/// ⭐ Phase Set: 集合代数操作类型.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetAlgOp {
    Inter,
    Union,
    Diff,
}
