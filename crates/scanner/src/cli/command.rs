use clap::Subcommand;

/// Every subcommand the scanner supports in PR1 + PR2.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// List tables (the `dbs` command from the design doc).
    Dbs,

    /// Decode the 40-byte header of a single page (the `header` command).
    Header {
        /// vpid to inspect.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Also read and report on the neighbouring vpids (N-1, N+1, and
        /// the first/last page of the same chunk). Useful for diagnosing
        /// whether a bad page is isolated or part of a wider corruption.
        #[arg(long)]
        neighbors: bool,
    },

    /// Full decode of a single page (the `vpid` command).
    Vpid {
        /// vpid to inspect.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Skip item-area decoding; only print header + footer.
        #[arg(long)]
        raw: bool,
    },

    /// Walk every page reachable from a btree root and report per-page status.
    Verify {
        /// Root vpid of the btree to walk.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        root: u64,
    },

    /// Diagnose a bad page's context within a tree.
    Blame {
        /// vpid of the suspected bad page.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Optional: if provided, search only within this tree.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(0..))]
        tree: Option<u64>,
    },

    /// One-click rescue: run dbs + verify every tree + blame every bad page,
    /// producing a unified diagnosis report.
    Rescue,

    /// Export every reachable (key, value) pair from a btree as a stream.
    Export {
        /// Root vpid of the btree to export.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        root: u64,

        /// Output format: "kv" (hex_key \t hex_value) or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,

        /// Skip bad pages (default: true).
        #[arg(long, default_value_t = true)]
        skip_bad: bool,
    },

    /// List WAL segment files in the data directory.
    WalList,

    /// Decode WAL segment files byte-by-byte.
    WalDump {
        /// Sequence number of the segment to dump.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(0..))]
        seq: u64,

        /// Optional end sequence (inclusive).
        #[arg(short = 't', long)]
        to: Option<u64>,
    },

    /// Full rescue pipeline: export tree with optional WAL replay.
    Merge {
        /// Root vpid of the btree to export.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        root: u64,

        /// Output format: "kv" or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,

        /// Include WAL replay on top of the page-pool export.
        #[arg(long)]
        include_wal: bool,

        /// Database owning the exported tree; scopes WAL replay when
        /// `--include-wal` is used. Auto-resolved from the catalog when omitted.
        #[arg(long)]
        db: Option<String>,

        /// Table owning the exported tree; scopes WAL replay when
        /// `--include-wal` is used. Auto-resolved from the catalog when omitted.
        #[arg(long)]
        table: Option<String>,
    },

    /// Dump the vpid → (file_id, chunk_idx, page_idx) mapping.
    Map {
        /// Only use page.mate entries; skip arithmetic fallback.
        #[arg(long)]
        from_mate_only: bool,
    },

    /// Find a specific key inside a btree and report its value.
    Lookup {
        /// Root vpid of the btree to search.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        tree: u64,

        /// Hex-encoded key to find.
        #[arg(short, long)]
        key: String,
    },

    /// Per-page range scan: list items whose keys fall within [start, end].
    Range {
        /// vpid of the page to scan.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Inclusive start key (hex). Empty = page start.
        #[arg(short, long)]
        start: Option<String>,

        /// Inclusive end key (hex). Empty = page end.
        #[arg(short = 'e', long)]
        end: Option<String>,
    },

    /// Brute-force scan of every page in every block file, deduplicating KV
    /// pairs by later-writes-wins and emitting in key order.
    ExportForce {
        /// Output format: "kv" or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,
    },

    /// Repair specific slots in page.mate (the only scanner command that
    /// writes to disk). Refuses to write without `--apply`.
    FixMate {
        /// vpid whose slot should be rewritten.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(0..))]
        vpid: Option<u64>,

        /// File-wide page index for that slot. It is converted to
        /// `(chunk_idx, page_idx)` using the resolved physical page size.
        #[arg(short = 'p', long, value_parser = clap::value_parser!(u64).range(0..))]
        page_idx: Option<u64>,

        /// Physical page size in bytes: 4096, 8192, 16384, or 32768.
        /// Single-slot mode first infers this from dynamic slot flags or the
        /// target page header; this flag is the fallback when neither is reliable.
        #[arg(
            long,
            value_name = "BYTES",
            value_parser = parse_fix_mate_page_size
        )]
        page_size: Option<u32>,

        /// New file_id for that slot. Defaults to 1.
        #[arg(short = 'f', long)]
        file_id: Option<u32>,

        /// Mark the slot as FREED (0x08) instead of ALIVE.
        #[arg(long)]
        freed: bool,

        /// Scan every ALIVE slot and auto-repair: repoint to orphan copy if
        /// exactly one match exists, mark FREED if no copy exists, fix
        /// file_id=0 -> file_id=1 when the pointed page is alive. Mutually
        /// exclusive with --vpid / --page-idx / --page-size / --file-id / --freed.
        #[arg(
            long,
            conflicts_with_all = ["vpid", "page_idx", "page_size", "file_id", "freed"]
        )]
        auto: bool,

        /// Actually write the changes. Without this flag, the command runs in
        /// dry-run mode and only reports what it would do.
        #[arg(long)]
        apply: bool,

        /// ⭐ 审计 P2-新: 目标 shard id. page.mate 是 per-shard 的 — 多 shard
        /// 目录下必须显式指定修哪个, 不再默认 shard_0 (静默修错 shard).
        /// 单 shard 目录可省略.
        #[arg(short = 's', long)]
        shard: Option<u32>,
    },

    /// Decode all KV pairs into their original JSON form and write one
    /// `<table>.json` per table into `--out-dir`. Each row in a table file
    /// is a JSON object (decoded from the keyspace-encoded value's inner
    /// JSON, stripping the leading type byte).
    RescueJson {
        /// Directory to write `<table>.json` files into. Created if missing.
        #[arg(long)]
        out_dir: std::path::PathBuf,

        /// Emit one JSON object per line (ndjson) instead of a JSON array.
        #[arg(long)]
        ndjson: bool,
    },

    /// List every SegmentV2 segment file and its committed header.
    Segments,

    /// Dump records decoded from SegmentV2 segment files.
    SegmentDump {
        /// Only inspect this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Only inspect this shard id.
        #[arg(long)]
        shard: Option<u32>,
        /// Only dump this segment id.
        #[arg(long)]
        segment: Option<u32>,
        /// Print the full payload hex instead of truncating to 64 bytes.
        #[arg(long)]
        full_hex: bool,
    },

    /// Verify SegmentV2 segment records, handle tables and value references.
    SegmentVerify {
        /// Only inspect this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Only inspect this shard id.
        #[arg(long)]
        shard: Option<u32>,
    },

    /// Dump SegmentV2 handle table entries (data_id -> record location).
    HandleDump {
        /// Only inspect this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Only inspect this shard id.
        #[arg(long)]
        shard: Option<u32>,
    },

    /// Export one segment_v2 table across all shards.
    ExportTable {
        /// Table name to export.
        #[arg(long)]
        table: String,
        /// Only export from this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Output format: "kv" or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,
    },
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Command::Dbs => "dbs",
            Command::Header { .. } => "header",
            Command::Vpid { .. } => "vpid",
            Command::Verify { .. } => "verify",
            Command::Blame { .. } => "blame",
            Command::Rescue => "rescue",
            Command::Export { .. } => "export",
            Command::WalList => "wal-list",
            Command::WalDump { .. } => "wal-dump",
            Command::Merge { .. } => "merge",
            Command::Map { .. } => "map",
            Command::Lookup { .. } => "lookup",
            Command::Range { .. } => "range",
            Command::ExportForce { .. } => "export-force",
            Command::FixMate { .. } => "fix-mate",
            Command::RescueJson { .. } => "rescue-json",
            Command::Segments => "segments",
            Command::SegmentDump { .. } => "segment-dump",
            Command::SegmentVerify { .. } => "segment-verify",
            Command::HandleDump { .. } => "handle-dump",
            Command::ExportTable { .. } => "export-table",
        }
    }
}

fn parse_fix_mate_page_size(value: &str) -> std::result::Result<u32, String> {
    match value.parse::<u32>() {
        Ok(4096 | 8192 | 16384 | 32768) => Ok(value.parse().unwrap()),
        _ => Err("page size must be one of 4096, 8192, 16384, 32768".into()),
    }
}
