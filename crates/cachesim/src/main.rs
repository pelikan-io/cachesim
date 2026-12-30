use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};

use clap::{Args, Parser, Subcommand, ValueEnum};

use cachesim::annotate::annotate_next_access;
use cachesim::kv::expand_to_parquet;
use cachesim::kvtrace::bailian::{convert_bailian, BailianOptions};
use cachesim::kvtrace::format::{FORMAT_REQUESTS, KEY_FORMAT};
use cachesim::kvtrace::freeinference::{
    convert_freeinference, FreeInferenceOptions, SubagentSessions,
};
use cachesim::kvtrace::lcp::{convert_lcp, LcpOptions};
use cachesim::kvtrace::mooncake::{convert_mooncake, MooncakeOptions};
use cachesim::kvtrace::{
    filter_to_parquet, sha256_hex, FilterOptions, Geometry, ModelSizes, RouterKind, StateLayout,
    StateMode, TierConfig, DTYPE_NAMES, VLLM_KERNEL_ALIGNMENT,
};
use cachesim::oracle::OraclePolicy;
use cachesim::simulator::{
    check_cuckoo_config, check_segcache_heap, default_hash_power, simulate_cuckoo, simulate_oracle,
    simulate_segcache, CuckooConfig, SimConfig, SimResult, CUCKOO_DEFAULT_MAX_DISPLACE,
    CUCKOO_MAX_QUIET_DISPLACE,
};
use cachesim::synth::{generate, GenSpec, Pattern};
use cachesim::trace::{
    convert_bin_to_parquet, convert_cache_trace_to_parquet, convert_meta_kv_to_parquet, BinFormat,
    TraceReader,
};
use cachesim::{CuckooPolicy, SegcachePolicy};

// ---------------------------------------------------------------------------
// CLI definition
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(name = "cachesim")]
#[command(about = "Cache trace simulator for cache-rs crates")]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a cache simulation against a Parquet trace file.
    Simulate(SimulateCmd),

    /// Sweep cache sizes and print the miss-ratio curve.
    ///
    /// Runs one full simulation per size, one after another, so peak memory
    /// is one cache and its hash table. The table has an `insert_failures` column, and a size
    /// with failed inserts prints a warning on stderr that gives their cause.
    /// Without `--hash-power`, segcache derives the hash power for each size.
    Mrc(MrcCmd),

    /// Convert a trace file to Parquet.
    Convert {
        /// Input trace file.
        #[arg(short, long)]
        input: PathBuf,

        /// Output Parquet file.
        #[arg(short, long)]
        output: PathBuf,

        /// Format of the input file.
        #[arg(short, long, default_value = "oracle-general")]
        format: InputFormatArg,

        #[command(flatten)]
        mooncake: MooncakeArgs,

        #[command(flatten)]
        lmcache: LmcacheArgs,

        #[command(flatten)]
        lcp: LcpArgs,
    },

    /// Fill in `next_access_vtime` from the request sequence.
    ///
    /// The oracle engine needs it. A trace converted from CSV has -1 in every
    /// row; `simulate -t <TRACE> oracle` returns an error when such a trace
    /// requests an object that is still cached.
    Annotate {
        /// Input object-level trace (Parquet).
        #[arg(short, long)]
        input: PathBuf,

        /// Output trace. Every column and the file metadata are copied
        /// unchanged except `next_access_vtime`. The input file itself is
        /// refused.
        #[arg(short, long)]
        output: PathBuf,
    },

    /// Print statistics about a Parquet trace file.
    Info {
        /// Path to the trace file (Parquet format).
        #[arg(short, long)]
        trace: PathBuf,
    },

    /// KV-cache request traces (made by `convert -f mooncake`).
    #[command(subcommand)]
    Kv(KvCommand),

    /// Write a synthetic object-level trace from a pattern.
    #[command(subcommand)]
    Gen(GenCommand),
}

#[derive(Subcommand)]
enum GenCommand {
    /// Passes over an arithmetic range of object ids:
    /// start, start + stride, ..., start + (count - 1) * stride.
    Sequential {
        /// First object id.
        #[arg(long, default_value_t = 0)]
        start: u64,
        /// Ids per pass.
        #[arg(long)]
        count: u64,
        /// Step between ids; 2 from an odd start selects the odd ids.
        #[arg(long, default_value_t = 1)]
        stride: u64,
        /// Times the range is repeated.
        #[arg(long, default_value_t = 1)]
        passes: u64,
        #[command(flatten)]
        common: GenArgs,
    },
    /// Zipf-distributed draws over `--keys` objects; rank 1 (the most popular)
    /// is object id 0.
    Zipf {
        /// Objects in the key space.
        #[arg(long)]
        keys: u64,
        /// Zipf exponent (YCSB's theta).
        #[arg(long)]
        theta: f64,
        /// Rows to write.
        #[arg(long)]
        requests: u64,
        /// ChaCha8 seed; on one platform the same seed writes the same rows.
        #[arg(long, default_value_t = 0)]
        seed: u64,
        #[command(flatten)]
        common: GenArgs,
    },
}

/// Options every `gen` pattern takes.
#[derive(Args)]
struct GenArgs {
    /// Output object-level trace (Parquet).
    #[arg(short, long)]
    output: PathBuf,
    /// Every row's operation; `none` writes a null op, which `cachesim
    /// simulate` reads as a GET.
    #[arg(long, value_enum)]
    op: GenOpArg,
    /// Object size in bytes. Repeat to cycle sizes by object id
    /// (`id % number of sizes`), so every row of an object has one size.
    #[arg(long = "size", required = true, value_name = "BYTES")]
    sizes: Vec<u32>,
    /// Timestamp step between rows, in nanoseconds.
    #[arg(long, default_value_t = 1_000)]
    interval_ns: u64,
    /// Write -1 for every next_access_vtime. Computing it holds 8 bytes per
    /// row and a map entry per object.
    #[arg(long)]
    no_next_access: bool,
    /// Replace an existing regular file at the output path (a read-only file is
    /// still refused).
    #[arg(long)]
    force: bool,
}

#[derive(Clone, Copy, ValueEnum)]
enum GenOpArg {
    Get,
    Set,
    Del,
    None,
}

impl GenOpArg {
    fn op(self) -> Option<cachesim::trace::Op> {
        use cachesim::trace::Op;
        match self {
            Self::Get => Some(Op::Get),
            Self::Set => Some(Op::Set),
            Self::Del => Some(Op::Delete),
            Self::None => None,
        }
    }
}

#[derive(Subcommand)]
enum KvCommand {
    /// Expand a request trace into an object-level trace for one model
    /// geometry, readable by `simulate` and `info`.
    Expand {
        /// Request trace (Parquet).
        #[arg(short, long)]
        input: PathBuf,

        /// Output object-level trace (Parquet).
        #[arg(short, long)]
        output: PathBuf,

        #[command(flatten)]
        geometry: GeometryArgs,
    },

    /// Filter a request trace through each engine instance's local cache
    /// tiers (vLLM's GPU prefix cache, LMCache's CPU and disk backends) and
    /// write the requests as they reach the remote store, which all
    /// instances share.
    ///
    /// The output is a version 2 request trace: `chunks` holds the chunks
    /// after the local hit, with `local_chunks`, `gpu_skip_chunks` and
    /// `instance` per request. Requests take no time (each is served
    /// completely before the next) and the remote keeps every chunk ever
    /// stored. Dense and MLA models only. The model is specified in
    /// docs/design/local-tiers.md in the cachesim repository.
    Tiers(TiersCmd),
    // A KV simulation mode that replays request traces directly goes here.
}

/// `kv tiers`.
#[derive(Args)]
struct TiersCmd {
    /// Version 1 request trace (Parquet), from `convert -f mooncake` or
    /// `-f bailian`.
    #[arg(short, long)]
    input: PathBuf,

    /// Output version 2 request trace (Parquet).
    #[arg(short, long)]
    output: PathBuf,

    #[command(flatten)]
    tiers: TierArgs,

    #[command(flatten)]
    geometry: GeometryArgs,
}

/// Local-tier configuration for `kv tiers`.
#[derive(Args)]
#[command(next_help_heading = "Local tiers")]
struct TierArgs {
    /// Engine instances. Each has its own local tiers; all share the remote.
    #[arg(long, value_name = "N", default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
    instances: u32,

    /// How requests are assigned to instances.
    #[arg(long, value_enum, default_value_t = RouterArg::RoundRobin)]
    router: RouterArg,

    /// Seed of the prefix router's random choice among tied instances.
    #[arg(long, value_name = "SEED", default_value_t = 0)]
    router_seed: u64,

    /// GPU prefix-cache capacity per instance, in tokens: vLLM's
    /// num_gpu_blocks × block_size. 0 turns the GPU tier off; otherwise it
    /// must hold the full chunks of the trace's longest request.
    #[arg(long, value_name = "TOKENS")]
    gpu_capacity_tokens: u64,

    /// LMCache CPU capacity per worker (max_local_cpu_size). K, M and G
    /// mean 1024, 1024² and 1024³. 0 turns the CPU tier off; otherwise it
    /// must hold at least one chunk.
    #[arg(long, value_name = "BYTES", default_value = "5G", value_parser = parse_bytes)]
    cpu_bytes: u64,

    /// LMCache disk capacity per worker (max_local_disk_size), with the same
    /// suffixes. 0 turns the disk tier off; otherwise it must hold at least
    /// one chunk.
    #[arg(long, value_name = "BYTES", default_value = "0", value_parser = parse_bytes)]
    disk_bytes: u64,

    /// CPU and disk eviction policy.
    #[arg(long, value_enum, default_value_t = PolicyArg::Lru)]
    policy: PolicyArg,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, ValueEnum)]
enum RouterArg {
    /// Request i goes to instance i mod N
    RoundRobin,
    /// By a hash of session_id; requests without one go round-robin
    Session,
    /// production-stack's prefix-aware router on chunk ids: the instance
    /// that was sent the longest matching prefix, ties broken by the seed.
    /// Requests with the same first chunk all go to one instance
    Prefix,
}

impl From<RouterArg> for RouterKind {
    fn from(r: RouterArg) -> Self {
        match r {
            RouterArg::RoundRobin => Self::RoundRobin,
            RouterArg::Session => Self::Session,
            RouterArg::Prefix => Self::Prefix,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, ValueEnum)]
enum PolicyArg {
    /// Least recently used, LMCache's default cache_policy
    Lru,
}

impl TierArgs {
    fn options(&self) -> FilterOptions {
        let PolicyArg::Lru = self.policy;
        let mut o = FilterOptions::new(TierConfig {
            gpu_capacity_tokens: self.gpu_capacity_tokens,
            cpu_bytes: self.cpu_bytes,
            disk_bytes: self.disk_bytes,
        });
        o.instances = self.instances;
        o.router = self.router.into();
        o.router_seed = self.router_seed;
        o
    }
}

/// Request counts per instance for the `kv tiers` summary: every count for up
/// to 16 instances, otherwise the range.
fn per_instance(counts: &[u64]) -> String {
    if counts.len() <= 16 {
        let counts: Vec<String> = counts.iter().map(u64::to_string).collect();
        return counts.join(", ");
    }
    format!(
        "{} to {}, {} of {} instances with none",
        counts.iter().min().unwrap_or(&0),
        counts.iter().max().unwrap_or(&0),
        counts.iter().filter(|&&n| n == 0).count(),
        counts.len()
    )
}

fn parse_bytes(s: &str) -> Result<u64, String> {
    parse_size(s).map(|n| n as u64)
}

/// Options for `-f mooncake`, `-f bailian` and `-f freeinference`.
#[derive(Args)]
#[command(
    next_help_heading = "KV request trace options (-f mooncake, -f bailian, -f freeinference)"
)]
struct MooncakeArgs {
    // No clap default so that main() can tell whether it was given with
    // another format; options() applies the default.
    /// Tokens per chunk [default: 256]. Mooncake: even (a multiple of 2; it
    /// need not divide the 512-token source block). Bailian and
    /// FreeInference: a multiple of the 16-token source block.
    #[arg(long, value_name = "N")]
    chunk_tokens: Option<u64>,

    /// FreeInference: the week's sessions.parquet [default: the one beside
    /// the input, if any]. Needed for `--subagent-sessions root`; otherwise
    /// read only to count subagent and SWE-Bench sessions.
    #[arg(long, value_name = "PATH")]
    sessions: Option<PathBuf>,

    /// FreeInference: the session id of a subagent session's requests
    /// [default: own].
    #[arg(long, value_enum, value_name = "MODE")]
    subagent_sessions: Option<SubagentSessionsArg>,
}

/// `--subagent-sessions`.
#[derive(Clone, Copy, Debug, ValueEnum)]
enum SubagentSessionsArg {
    /// Its own session id.
    Own,
    /// The session id of the top-level session that spawned it
    /// (`parent_session_id` chain in sessions.parquet).
    Root,
}

impl MooncakeArgs {
    fn options(&self) -> MooncakeOptions {
        MooncakeOptions {
            chunk_tokens: self
                .chunk_tokens
                .unwrap_or(MooncakeOptions::default().chunk_tokens),
        }
    }

    fn bailian_options(&self) -> BailianOptions {
        BailianOptions {
            chunk_tokens: self
                .chunk_tokens
                .unwrap_or(BailianOptions::default().chunk_tokens),
        }
    }

    fn freeinference_options(&self) -> FreeInferenceOptions {
        let d = FreeInferenceOptions::default();
        FreeInferenceOptions {
            chunk_tokens: self.chunk_tokens.unwrap_or(d.chunk_tokens),
            subagents: match self.subagent_sessions {
                None => d.subagents,
                Some(SubagentSessionsArg::Own) => SubagentSessions::Own,
                Some(SubagentSessionsArg::Root) => SubagentSessions::Root,
            },
            sessions: self.sessions.clone(),
        }
    }
}

/// Options for `-f lcp`.
#[derive(Args)]
#[command(next_help_heading = "lcp trace options (-f lcp)")]
struct LcpArgs {
    /// Nanoseconds added to every timestamp: the time the trace's first
    /// arrival is placed at [default: 0].
    #[arg(long, value_name = "NS")]
    epoch_ns: Option<i64>,

    /// Keep requests that arrive at or after this offset from the trace's
    /// first arrival: a number with a unit us, ms, s, m, h or d (no unit:
    /// seconds), e.g. 30d.
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_us)]
    window_start: Option<u64>,

    /// Keep requests that arrive before this offset from the trace's first
    /// arrival (same units as --window-start).
    #[arg(long, value_name = "DURATION", value_parser = parse_duration_us)]
    window_end: Option<u64>,
}

impl LcpArgs {
    fn given(&self) -> bool {
        self.epoch_ns.is_some() || self.window_start.is_some() || self.window_end.is_some()
    }

    fn options(&self, chunk_tokens: Option<u64>) -> LcpOptions {
        let d = LcpOptions::default();
        LcpOptions {
            chunk_tokens: chunk_tokens.unwrap_or(d.chunk_tokens),
            epoch_ns: self.epoch_ns.unwrap_or(d.epoch_ns),
            window_start_us: self.window_start,
            window_end_us: self.window_end,
        }
    }
}

/// A duration with a unit (us, ms, s, m, h, d; none means seconds), in
/// microseconds.
fn parse_duration_us(s: &str) -> Result<u64, String> {
    let t = s.trim();
    let split = t.find(|c: char| !c.is_ascii_digit()).unwrap_or(t.len());
    let (num, unit) = t.split_at(split);
    let n: u64 = num
        .parse()
        .map_err(|_| format!("{s:?} is not a whole number with a unit (us, ms, s, m, h, d)"))?;
    let per: u64 = match unit {
        "us" => 1,
        "ms" => 1_000,
        "" | "s" => 1_000_000,
        "m" => 60_000_000,
        "h" => 3_600_000_000,
        "d" => 86_400_000_000,
        _ => return Err(format!("{s:?}: unknown unit {unit:?} (us, ms, s, m, h, d)")),
    };
    n.checked_mul(per)
        .ok_or_else(|| format!("{s:?} is too long"))
}

/// Options for `-f lmcache-agentic`.
#[derive(Args)]
#[command(next_help_heading = "LMCache agentic dataset options (-f lmcache-agentic)")]
struct LmcacheArgs {
    /// tokenizer.json of the tokenizer the prompts are tokenized with.
    #[arg(long, value_name = "PATH")]
    tokenizer: Option<PathBuf>,

    /// Name of the tokenizer for the footer, e.g. Qwen/Qwen3-14B.
    #[arg(long, value_name = "NAME")]
    tokenizer_name: Option<String>,

    /// Revision of the tokenizer for the footer, e.g. the repository commit.
    #[arg(long, value_name = "REV")]
    tokenizer_revision: Option<String>,

    /// A tokenizer_config.json with a chat_template, or a file holding the
    /// template [default: tokenizer_config.json beside --tokenizer].
    #[arg(long, value_name = "PATH")]
    chat_template: Option<PathBuf>,

    /// Name of the chat template for the footer [default: --tokenizer-name].
    #[arg(long, value_name = "NAME")]
    chat_template_name: Option<String>,

    /// Revision of the chat template for the footer [default:
    /// --tokenizer-revision].
    #[arg(long, value_name = "REV")]
    chat_template_revision: Option<String>,

    /// Dataset revision the files are from [default: the known revision,
    /// when every file's SHA-256 matches it].
    #[arg(long, value_name = "REV")]
    dataset_revision: Option<String>,

    /// Source to write (swebench, gaia, wildclaw); repeat for more
    /// [default: all]. Every row is read and counted either way.
    #[arg(long = "source", value_name = "NAME")]
    sources: Vec<String>,

    /// How timestamps are assigned [default: session-sequential].
    #[arg(long, value_enum, value_name = "MODE")]
    timing: Option<TimingArg>,

    /// Seconds between the starts of consecutive sessions [default: 0, all
    /// at 0].
    #[arg(long, value_name = "SECS")]
    session_interval: Option<f64>,

    /// open-loop: fixed latency per request, seconds [default: 0].
    #[arg(long, value_name = "SECS")]
    latency_fixed: Option<f64>,

    /// open-loop: prefill rate over a request's new input tokens, tokens/s
    /// [default: 0, no term].
    #[arg(long, value_name = "TOK/S")]
    prefill_rate: Option<f64>,

    /// open-loop: decode rate over a request's output tokens, tokens/s
    /// [default: 0, no term].
    #[arg(long, value_name = "TOK/S")]
    decode_rate: Option<f64>,

    /// Threads that render and tokenize [default: 4].
    #[arg(long, value_name = "N")]
    threads: Option<usize>,
}

/// `--timing`.
#[derive(Clone, Copy, Debug, ValueEnum)]
enum TimingArg {
    /// Session offset plus cumulative pre_gap, no assumed latency
    SessionSequential,
    /// Session offset plus, per request, an assumed latency and pre_gap
    OpenLoop,
}

impl LmcacheArgs {
    fn given(&self) -> bool {
        self.tokenizer.is_some()
            || self.tokenizer_name.is_some()
            || self.tokenizer_revision.is_some()
            || self.chat_template.is_some()
            || self.chat_template_name.is_some()
            || self.chat_template_revision.is_some()
            || self.dataset_revision.is_some()
            || !self.sources.is_empty()
            || self.timing.is_some()
            || self.session_interval.is_some()
            || self.latency_fixed.is_some()
            || self.prefill_rate.is_some()
            || self.decode_rate.is_some()
            || self.threads.is_some()
    }

    #[cfg(feature = "lmcache-agentic")]
    fn options(
        &self,
        chunk_tokens: Option<u64>,
    ) -> Result<cachesim::kvtrace::lmcache_agentic::LmcacheAgenticOptions, String> {
        use cachesim::kvtrace::lmcache_agentic::{
            LatencyModel, LmcacheAgenticOptions, NamedFile, Timing,
        };
        let need = |v: &Option<String>, flag: &str| {
            v.clone()
                .ok_or_else(|| format!("-f lmcache-agentic needs {flag}"))
        };
        let tokenizer = self
            .tokenizer
            .clone()
            .ok_or("-f lmcache-agentic needs --tokenizer")?;
        let tokenizer_name = need(&self.tokenizer_name, "--tokenizer-name")?;
        let tokenizer_revision = need(&self.tokenizer_revision, "--tokenizer-revision")?;
        let chat_template = self
            .chat_template
            .clone()
            .unwrap_or_else(|| tokenizer.with_file_name("tokenizer_config.json"));
        let secs = |v: Option<f64>, flag: &str| -> Result<u64, String> {
            let v = v.unwrap_or(0.0);
            if !v.is_finite() || v < 0.0 || v > 1e9 {
                return Err(format!("{flag} must be 0 ..= 1e9 seconds"));
            }
            Ok((v * 1e9).round() as u64)
        };
        let open_loop_given = self.latency_fixed.is_some()
            || self.prefill_rate.is_some()
            || self.decode_rate.is_some();
        let timing = match self.timing.unwrap_or(TimingArg::SessionSequential) {
            TimingArg::SessionSequential => {
                if open_loop_given {
                    return Err(
                        "--latency-fixed, --prefill-rate and --decode-rate apply only to \
                         --timing open-loop"
                            .into(),
                    );
                }
                Timing::Sequential
            }
            TimingArg::OpenLoop => Timing::OpenLoop(LatencyModel {
                fixed_ns: secs(self.latency_fixed, "--latency-fixed")?,
                prefill_tokens_per_s: self.prefill_rate.unwrap_or(0.0),
                decode_tokens_per_s: self.decode_rate.unwrap_or(0.0),
            }),
        };
        Ok(LmcacheAgenticOptions {
            chunk_tokens: chunk_tokens.unwrap_or(256),
            sources: self.sources.clone(),
            tokenizer: NamedFile {
                path: tokenizer,
                name: tokenizer_name.clone(),
                revision: tokenizer_revision.clone(),
            },
            chat_template: NamedFile {
                path: chat_template,
                name: self.chat_template_name.clone().unwrap_or(tokenizer_name),
                revision: self
                    .chat_template_revision
                    .clone()
                    .unwrap_or(tokenizer_revision),
            },
            dataset_revision: self.dataset_revision.clone(),
            timing,
            session_interval_ns: secs(self.session_interval, "--session-interval")?,
            threads: self.threads.unwrap_or(4),
        })
    }
}

/// The input files of `-f lmcache-agentic`: the file, or a directory's
/// `*.parquet` files in name order.
#[cfg(feature = "lmcache-agentic")]
fn lmcache_inputs(input: &Path) -> Result<Vec<PathBuf>, Box<dyn std::error::Error>> {
    if !input.is_dir() {
        return Ok(vec![input.to_path_buf()]);
    }
    let mut files = Vec::new();
    for e in std::fs::read_dir(input)? {
        let p = e?.path();
        if p.extension().is_some_and(|x| x == "parquet") && p.is_file() {
            files.push(p);
        }
    }
    files.sort();
    if files.is_empty() {
        return Err(format!("{} has no .parquet files", input.display()).into());
    }
    Ok(files)
}

/// Model geometry for `kv expand` and `kv tiers`.
#[derive(Args)]
#[command(next_help_heading = "Model geometry")]
struct GeometryArgs {
    /// Hugging Face repository id, e.g. Qwen/Qwen3-8B. Its config.json is
    /// downloaded (or read from the local cache) and sizes derived from it.
    #[arg(long, value_name = "REPO_ID", conflicts_with_all = ["model_config", "kv_bytes_per_token", "model_name"])]
    model: Option<String>,

    /// Branch, tag or commit of --model [default: main]. A single name:
    /// refs/pr/N and names containing '/' are not accepted.
    #[arg(long, value_name = "REV", requires = "model")]
    revision: Option<String>,

    /// Local Hugging Face config.json of the model; sizes are derived from it.
    #[arg(long, value_name = "PATH", conflicts_with = "kv_bytes_per_token")]
    model_config: Option<PathBuf>,

    /// KV bytes per token across all layers, instead of a model config.
    #[arg(long, value_name = "BYTES")]
    kv_bytes_per_token: Option<u64>,

    /// Recurrent-state bytes per sequence, with --kv-bytes-per-token. Each
    /// rank stores BYTES / tp per chunk, in every chunk object with
    /// --state-layout combined and in the state objects with separate. There
    /// is no block size: any chunk length is accepted and counts as one
    /// block.
    #[arg(long, value_name = "BYTES", requires = "kv_bytes_per_token")]
    state_bytes: Option<u64>,

    /// Override the config's dtype for KV.
    #[arg(long, value_parser = clap::builder::PossibleValuesParser::new(DTYPE_NAMES), conflicts_with = "kv_bytes_per_token")]
    kv_dtype: Option<String>,

    /// Model id recorded in the output metadata, e.g. Qwen/Qwen3-8B.
    #[arg(long, value_name = "NAME")]
    model_name: Option<String>,

    /// Tensor-parallel degree: one object per rank, each holding the rank's
    /// share of the bytes (MLA models: first rank only, full size)
    /// [default: 1].
    #[arg(long, value_name = "N")]
    tp: Option<u64>,

    /// Hybrid models: when a recurrent-state snapshot is stored
    /// [default: steps].
    #[arg(long)]
    state_mode: Option<StateModeArg>,

    /// Hybrid models: LMCache's object layout, chosen by its
    /// --separate-object-groups flag, which LMCache's documentation requires
    /// for hybrid models [default: separate]. With combined, LMCache's lookup
    /// does not check for a snapshot.
    #[arg(long)]
    state_layout: Option<StateLayoutArg>,

    /// Hybrid models with --state-mode steps: vLLM's max_num_batched_tokens,
    /// the most tokens one scheduler step computes. The default is
    /// 2 x block - 1 with block vLLM's block size (1087 for Qwen3-Next-80B at
    /// tp 1), which snapshots every block; LMCache's Qwen3.5 and Kimi-Linear
    /// recipes recommend it. For a deployment on vLLM's server default pass
    /// 8192 (GPUs of 70 GiB or more, not A100), 16384 (160 GiB or more) or
    /// 2048 (others).
    #[arg(long, value_name = "TOKENS")]
    max_num_batched_tokens: Option<u64>,
}

impl GeometryArgs {
    fn geometry(&self) -> Result<Geometry, Box<dyn std::error::Error>> {
        let kv_dtype = self.kv_dtype.as_deref();
        let (sizes, config_sha256, model_name, model_revision) =
            match (&self.model, &self.model_config, self.kv_bytes_per_token) {
                (Some(repo), None, None) => {
                    let revision = self.revision.as_deref().unwrap_or("main");
                    let bytes = fetch_model_config(repo, revision)?;
                    (
                        ModelSizes::from_config_bytes(&bytes, kv_dtype)?,
                        Some(sha256_hex(&bytes)),
                        Some(repo.clone()),
                        Some(revision.to_string()),
                    )
                }
                (None, Some(path), None) => {
                    let bytes = std::fs::read(path)
                        .map_err(|e| format!("model config {}: {e}", path.display()))?;
                    (
                        ModelSizes::from_config_bytes(&bytes, kv_dtype)?,
                        Some(sha256_hex(&bytes)),
                        self.model_name.clone(),
                        None,
                    )
                }
                (None, None, Some(kv)) => (
                    ModelSizes::explicit(kv, self.state_bytes.unwrap_or(0)),
                    None,
                    self.model_name.clone(),
                    None,
                ),
                _ => {
                    return Err("the model geometry needs one of --model, --model-config, \
                         --kv-bytes-per-token"
                        .into())
                }
            };
        let mut g = Geometry::new(sizes);
        g.model_name = model_name;
        g.model_revision = model_revision;
        g.model_config_sha256 = config_sha256;
        g.tp = self.tp.unwrap_or(1);
        if let Some(m) = self.state_mode {
            g.state_mode = m.into();
        }
        if let Some(l) = self.state_layout {
            g.state_layout = l.into();
        }
        if let Some(b) = self.max_num_batched_tokens {
            g.max_num_batched_tokens = Some(b);
        }
        Ok(g)
    }
}

/// Model options that `convert -f mooncake` took before it wrote request
/// traces; they belong to `kv expand` now.
const GEOMETRY_OPTIONS: &[&str] = &[
    "--model",
    "--revision",
    "--model-config",
    "--kv-bytes-per-token",
    "--state-bytes",
    "--kv-dtype",
    "--model-name",
    "--tp",
    "--state-mode",
    "--state-layout",
    "--max-num-batched-tokens",
];

/// If `args` (without the program name) are a `convert` command line with a
/// model option, the message pointing at `kv expand`.
fn moved_geometry_option(args: impl IntoIterator<Item = String>) -> Option<String> {
    let args: Vec<String> = args.into_iter().collect();
    if args.first().map(String::as_str) != Some("convert") {
        return None;
    }
    let flag = args.iter().find_map(|a| {
        let name = a.split('=').next().unwrap_or(a);
        GEOMETRY_OPTIONS.iter().find(|&&f| f == name)
    })?;
    Some(format!(
        "{flag} is a `cachesim kv expand` option: `convert -f mooncake` and \
         `convert -f bailian` write a model-independent request trace. Convert without \
         model options, then run \
         `cachesim kv expand -i <request trace> -o <output> {flag} ...`"
    ))
}

/// Check the geometry for chunks of `chunk_tokens`. A hybrid model needs a
/// whole number of vLLM blocks, as LMCache does ([`Geometry::hybrid_layout`]).
/// `from_mooncake` is true for a trace from `convert -f mooncake`, which
/// accepts any even chunk length, so the error can name one.
fn check_chunk_size(
    g: &Geometry,
    chunk_tokens: u64,
    from_mooncake: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    g.sharding()?;
    let Err(e) = g.hybrid_layout(chunk_tokens) else {
        return Ok(());
    };
    let mut msg = e.to_string();
    if let (true, Some(block)) = (from_mooncake, g.vllm_block_size(VLLM_KERNEL_ALIGNMENT)) {
        // The converter needs an even chunk length.
        let valid = mooncake_chunk_tokens(block);
        msg.push_str(&format!(
            ". `cachesim convert -f mooncake --chunk-tokens {valid}` writes a trace at a valid \
             chunk length"
        ));
    }
    Err(msg.into())
}

/// The smallest chunk length `convert -f mooncake` accepts that is a multiple
/// of `block`: it must be even.
fn mooncake_chunk_tokens(block: u64) -> u64 {
    if block.is_multiple_of(2) {
        block
    } else {
        block * 2
    }
}

/// Whether a request trace came from `convert -f mooncake`, from its
/// `kvtrace.source.format` metadata.
fn from_mooncake(meta: &std::collections::BTreeMap<String, String>) -> bool {
    meta.get("kvtrace.source.format").map(String::as_str) == Some("mooncake")
}

/// Reject chunk options given with a format that does not take them.
fn check_format_options(format: &InputFormatArg, mooncake: &MooncakeArgs) -> Result<(), String> {
    let freeinference = matches!(format, InputFormatArg::Freeinference);
    if !freeinference {
        if mooncake.sessions.is_some() {
            return Err("--sessions applies only to -f freeinference".into());
        }
        if mooncake.subagent_sessions.is_some() {
            return Err("--subagent-sessions applies only to -f freeinference".into());
        }
    }
    if freeinference
        || matches!(
            format,
            InputFormatArg::Mooncake
                | InputFormatArg::Bailian
                | InputFormatArg::LmcacheAgentic
                | InputFormatArg::Lcp
        )
        || mooncake.chunk_tokens.is_none()
    {
        return Ok(());
    }
    Err(
        "--chunk-tokens applies only to -f mooncake, -f bailian, -f freeinference, \
         -f lmcache-agentic and -f lcp"
            .into(),
    )
}

/// Reject the lcp options with another format.
fn check_lcp_options(format: &InputFormatArg, lcp: &LcpArgs) -> Result<(), String> {
    if !matches!(format, InputFormatArg::Lcp) && lcp.given() {
        return Err("--epoch-ns, --window-start and --window-end apply only to -f lcp".into());
    }
    Ok(())
}

/// Reject the LMCache agentic dataset options with another format.
fn check_lmcache_options(format: &InputFormatArg, lmcache: &LmcacheArgs) -> Result<(), String> {
    if !matches!(format, InputFormatArg::LmcacheAgentic) && lmcache.given() {
        return Err("the LMCache agentic dataset options apply only to -f lmcache-agentic".into());
    }
    Ok(())
}

/// `convert -f lmcache-agentic`.
#[cfg(feature = "lmcache-agentic")]
fn convert_lmcache(
    input: &Path,
    output: &Path,
    chunk_tokens: Option<u64>,
    args: &LmcacheArgs,
) -> Result<(), Box<dyn std::error::Error>> {
    use cachesim::kvtrace::lmcache_agentic::{
        convert_lmcache_agentic, ExceptionKind, API_ROWS, README_ITERATIONS, README_SESSIONS,
        README_SOURCE_SESSIONS,
    };
    let opts = args.options(chunk_tokens)?;
    let inputs = lmcache_inputs(input)?;
    eprintln!("  {} input files", inputs.len());
    let s = convert_lmcache_agentic(&inputs, output, &opts, 65_536)?;
    eprintln!(
        "  read {} rows (README: {README_ITERATIONS} iterations; datasets-server: {API_ROWS} rows), {} sessions (README: {README_SESSIONS})",
        s.rows_read, s.sessions_read
    );
    for (source, c) in &s.sources {
        let readme = README_SOURCE_SESSIONS
            .iter()
            .find(|(k, _)| k == source)
            .map(|(_, v)| v.to_string())
            .unwrap_or_else(|| "-".into());
        eprintln!(
            "    {source}: {} sessions (README: {readme}), {} rows",
            c.sessions, c.rows
        );
    }
    eprintln!(
        "  wrote {} requests in {} sessions ({}), {} full chunks of {} tokens ({} distinct), {} requests without a full chunk; input tokens {} total, {} max",
        s.requests,
        s.sessions,
        if opts.sources.is_empty() { "all sources".to_string() } else { opts.sources.join(", ") },
        s.chunks,
        opts.chunk_tokens,
        s.distinct_chunks,
        s.requests_without_chunks,
        s.input_tokens,
        s.max_input_tokens
    );
    eprintln!(
        "  timing: {}; last timestamp {:.3} s",
        opts.timing.as_str(),
        s.last_timestamp_ns as f64 / 1e9
    );
    eprintln!(
        "  prefix check: {} requests checked, {} whose chunks do not extend the previous request's: {} data, {} response not in input (data), {} template rewrite, {} tokenization; {} whose messages do not extend; {} without the previous response, whether or not their full chunks differ",
        s.prefix_checked,
        s.exceptions.len(),
        s.exceptions_of(ExceptionKind::Data),
        s.exceptions_of(ExceptionKind::ResponseNotInInput),
        s.exceptions_of(ExceptionKind::TemplateRewrite),
        s.exceptions_of(ExceptionKind::Tokenization),
        s.messages_not_extending,
        s.responses_not_in_input
    );
    for kind in [
        ExceptionKind::TemplateRewrite,
        ExceptionKind::Tokenization,
        ExceptionKind::Data,
        ExceptionKind::ResponseNotInInput,
    ] {
        for e in s.exceptions.iter().filter(|e| e.kind == kind) {
            eprintln!(
                "    {}: {} turn {}: chunk {} of {} differs ({} chunks now; {} -> {} messages)",
                kind.as_str(),
                e.session,
                e.turn,
                e.first_mismatch_chunk,
                e.previous_chunks,
                e.chunks,
                e.previous_messages,
                e.messages
            );
        }
    }
    if s.first_pre_gap_nonzero > 0 {
        eprintln!(
            "  {} first rows of a session had a nonzero pre_gap (not used)",
            s.first_pre_gap_nonzero
        );
    }
    eprintln!(
        "Converted {} requests → {} (expand with `cachesim kv expand`)",
        s.requests,
        output.display()
    );
    Ok(())
}

/// Refuse a request trace where an object-level trace is expected: its
/// columns would read as zeros.
fn check_object_trace(path: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let reader = SerializedFileReader::new(std::fs::File::open(path)?)?;
    let is_requests = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .into_iter()
        .flatten()
        .any(|kv| kv.key == KEY_FORMAT && kv.value.as_deref() == Some(FORMAT_REQUESTS));
    if is_requests {
        return Err(format!(
            "{} is a KV-cache request trace; run `cachesim kv expand` on it first",
            path.display()
        )
        .into());
    }
    Ok(())
}

#[cfg(feature = "hf-fetch")]
fn fetch_model_config(repo: &str, revision: &str) -> Result<Vec<u8>, cachesim::Error> {
    Ok(cachesim::kvtrace::hf::fetch_config(repo, revision)?)
}

#[cfg(not(feature = "hf-fetch"))]
fn fetch_model_config(_repo: &str, _revision: &str) -> Result<Vec<u8>, cachesim::Error> {
    Err(cachesim::Error::Fetch(
        "--model needs the hf-fetch feature; use --model-config with a local config.json".into(),
    ))
}

#[derive(Args)]
struct SimulateCmd {
    /// Path to the trace file (Parquet format).
    #[arg(short, long)]
    trace: PathBuf,

    /// Cache size (supports K/M/G suffixes, e.g. "64M").
    #[arg(short, long, default_value = "64M")]
    cache_size: String,

    /// Cache engine and its policy.
    #[command(subcommand)]
    engine: Engine,
}

#[derive(Args)]
struct MrcCmd {
    /// Path to the trace file (Parquet format).
    #[arg(short, long)]
    trace: PathBuf,

    /// Comma-separated cache sizes with K/M/G suffixes, e.g. "64M,128M,1G".
    #[arg(short, long)]
    sizes: String,

    /// Also write the curve as CSV to this path.
    #[arg(long)]
    csv: Option<PathBuf>,

    /// Cache engine and its policy.
    #[command(subcommand)]
    engine: Engine,
}

#[derive(Subcommand)]
enum Engine {
    /// Simulate using the segcache engine.
    Segcache {
        /// Eviction policy.
        #[arg(short, long, default_value = "fifo")]
        policy: SegcachePolicyArg,

        /// Segment size in bytes.
        #[arg(short, long, default_value_t = 1_048_576)]
        segment_size: i32,

        /// Hash table power: the table holds at most 2^N objects and takes
        /// 2^(N+3) bytes. N is 7 to 40. [default: derived from the cache size,
        /// the smallest N with 2^N >= cache size / 64, from 16 to 35]
        #[arg(long, value_parser = clap::value_parser!(u8).range(7..=40))]
        hash_power: Option<u8>,

        /// Default TTL in seconds (0 = no expiration).
        #[arg(long, default_value_t = 0)]
        default_ttl: u32,

        /// Maximum object size to cache in bytes.
        #[arg(long, default_value_t = 1_048_576)]
        max_obj_size: u32,

        /// S3-FIFO admission-pool ratio (0.0–1.0, only used with `s3-fifo`).
        #[arg(long, default_value_t = 0.10)]
        admission_ratio: f64,
    },

    /// Simulate using the cuckoo-cache engine (fixed-size item slots).
    Cuckoo {
        /// Eviction policy.
        #[arg(short, long, default_value = "random")]
        policy: CuckooPolicyArg,

        /// Fixed byte size per item slot, above the 6-byte item header. An
        /// object fits when the header, its 8-byte key and its value do. The
        /// cache size must hold at least one item.
        #[arg(long, default_value_t = 64)]
        item_size: usize,

        /// Maximum displacement depth before eviction. On a full cache each
        /// level makes an insert about 3 times slower; a depth above 6 prints
        /// a warning that the run may not finish, and a very large depth can
        /// overflow the stack.
        #[arg(long, default_value_t = CUCKOO_DEFAULT_MAX_DISPLACE)]
        max_displace: usize,

        /// Maximum TTL the cache will accept (seconds).
        #[arg(long, default_value_t = 2_592_000)]
        max_ttl: u32,

        /// Default TTL in seconds (0 = no expiration).
        #[arg(long, default_value_t = 0)]
        default_ttl: u32,

        /// Maximum object size to cache in bytes.
        #[arg(long, default_value_t = 1_048_576)]
        max_obj_size: u32,
    },

    /// Simulate using an oracle (offline-optimal) engine.
    Oracle {
        /// Oracle eviction policy.
        #[arg(short, long, default_value = "belady")]
        policy: OraclePolicyArg,
    },
}

// ---------------------------------------------------------------------------
// Argument enums
// ---------------------------------------------------------------------------

#[derive(Clone, ValueEnum)]
enum SegcachePolicyArg {
    None,
    Random,
    RandomFifo,
    Fifo,
    Cte,
    Util,
    S3Fifo,
}

impl SegcachePolicyArg {
    fn into_policy(self, admission_ratio: f64) -> SegcachePolicy {
        match self {
            Self::None => SegcachePolicy::None,
            Self::Random => SegcachePolicy::Random,
            Self::RandomFifo => SegcachePolicy::RandomFifo,
            Self::Fifo => SegcachePolicy::Fifo,
            Self::Cte => SegcachePolicy::Cte,
            Self::Util => SegcachePolicy::Util,
            Self::S3Fifo => SegcachePolicy::S3Fifo { admission_ratio },
        }
    }
}

#[derive(Clone, ValueEnum)]
enum CuckooPolicyArg {
    Random,
    Expire,
}

impl From<CuckooPolicyArg> for CuckooPolicy {
    fn from(p: CuckooPolicyArg) -> Self {
        match p {
            CuckooPolicyArg::Random => Self::Random,
            CuckooPolicyArg::Expire => Self::Expire,
        }
    }
}

#[derive(Clone, ValueEnum)]
enum OraclePolicyArg {
    Belady,
    BeladySize,
}

impl From<OraclePolicyArg> for OraclePolicy {
    fn from(p: OraclePolicyArg) -> Self {
        match p {
            OraclePolicyArg::Belady => Self::Belady,
            OraclePolicyArg::BeladySize => Self::BeladySize,
        }
    }
}

#[derive(Clone, Debug, ValueEnum)]
enum InputFormatArg {
    /// libCacheSim oracleGeneral binary (24 B/record)
    OracleGeneral,
    /// libCacheSim oracleGeneralOpNs binary (27 B/record)
    OracleGeneralOpNs,
    /// pelikan-io/cache-trace CSV (optionally zstd-compressed)
    CacheTrace,
    /// Meta key-value cache trace CSV, 202401 release (optionally zstd-compressed)
    MetaKv,
    /// Mooncake trace (JSON lines), to a KV-cache request trace
    Mooncake,
    /// Qwen-Bailian usage trace (JSON lines), to a KV-cache request trace
    Bailian,
    /// FreeInference agentic trace (a week's requests.parquet), to a
    /// KV-cache request trace
    Freeinference,
    /// LMCache Agentic Dataset Collection (its data/ directory or parquet
    /// files), rendered with a chat template and tokenized, to a KV-cache
    /// request trace
    LmcacheAgentic,
    /// PrefixSim lcp block trace (plain or zstd-compressed), e.g. the
    /// 2026_prefixcache chutes and freeinference traces, to a KV-cache
    /// request trace
    Lcp,
}

#[derive(Clone, Copy, ValueEnum)]
enum StateModeArg {
    /// At the chunks where vLLM's scheduler steps end, for one request alone
    Steps,
    /// One snapshot at each request's last chunk (not what vLLM does)
    PerRequest,
    /// A snapshot at every chunk
    PerChunk,
}

impl From<StateModeArg> for StateMode {
    fn from(m: StateModeArg) -> Self {
        match m {
            StateModeArg::Steps => Self::Steps,
            StateModeArg::PerRequest => Self::PerRequest,
            StateModeArg::PerChunk => Self::PerChunk,
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum StateLayoutArg {
    /// Recurrent pages in every chunk's object (the server's flag default;
    /// its lookup does not check for a snapshot)
    Combined,
    /// Recurrent pages as their own object at snapshot chunks
    /// (--separate-object-groups)
    Separate,
}

impl From<StateLayoutArg> for StateLayout {
    fn from(l: StateLayoutArg) -> Self {
        match l {
            StateLayoutArg::Combined => Self::Combined,
            StateLayoutArg::Separate => Self::Separate,
        }
    }
}

// ---------------------------------------------------------------------------
// Size parser
// ---------------------------------------------------------------------------

fn parse_size(s: &str) -> Result<usize, String> {
    let s = s.trim();
    let (num, mult) = match s.as_bytes().last() {
        Some(b'K' | b'k') => (&s[..s.len() - 1], 1024),
        Some(b'M' | b'm') => (&s[..s.len() - 1], 1024 * 1024),
        Some(b'G' | b'g') => (&s[..s.len() - 1], 1024 * 1024 * 1024),
        _ => (s, 1),
    };
    let n = num
        .parse::<usize>()
        .map_err(|e| format!("invalid size '{s}': {e}"))?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("invalid size '{s}': too large"))
}

/// Run one simulation of `engine` at `cache_size` bytes over `trace`.
///
/// Shared by `simulate` (one size) and `mrc` (a sweep). `verbose` prints the
/// resolved engine configuration to stderr first.
fn run_engine(
    trace: &Path,
    cache_size: usize,
    engine: &Engine,
    verbose: bool,
) -> Result<SimResult, cachesim::Error> {
    match engine {
        Engine::Segcache {
            policy,
            segment_size,
            hash_power,
            default_ttl,
            max_obj_size,
            admission_ratio,
        } => {
            let config = SimConfig {
                cache_size,
                segment_size: *segment_size,
                hash_power: resolve_hash_power(*hash_power, cache_size),
                eviction: policy.clone().into_policy(*admission_ratio),
                default_ttl: *default_ttl,
                max_obj_size: *max_obj_size,
            };
            if verbose {
                eprintln!("Running segcache simulation …");
                eprintln!("  cache size:    {} bytes", config.cache_size);
                eprintln!("  segment size:  {} bytes", config.segment_size);
                eprintln!(
                    "  hash power:    {} ({})",
                    config.hash_power,
                    hash_power_source(*hash_power)
                );
                eprintln!("  eviction:      {:?}", config.eviction);
            }
            simulate_segcache(trace, &config)
        }

        Engine::Cuckoo {
            policy,
            item_size,
            max_displace,
            max_ttl,
            default_ttl,
            max_obj_size,
        } => {
            let config = CuckooConfig {
                nitem: cache_size.checked_div(*item_size).unwrap_or(0),
                item_size: *item_size,
                max_displace: *max_displace,
                eviction: policy.clone().into(),
                default_ttl: *default_ttl,
                max_ttl: *max_ttl,
                max_obj_size: *max_obj_size,
            };
            if verbose {
                eprintln!("Running cuckoo-cache simulation …");
                eprintln!("  cache size:      {cache_size} bytes");
                eprintln!("  item size:       {} bytes", config.item_size);
                eprintln!("  nitem:           {}", config.nitem);
                eprintln!("  max displace:    {}", config.max_displace);
                eprintln!("  eviction:        {:?}", config.eviction);
            }
            simulate_cuckoo(trace, &config)
        }

        Engine::Oracle { policy } => {
            let oracle_policy: OraclePolicy = policy.clone().into();
            if verbose {
                eprintln!("Running oracle simulation …");
                eprintln!("  cache size:    {cache_size} bytes");
                eprintln!("  eviction:      {oracle_policy:?}");
            }
            simulate_oracle(trace, cache_size, oracle_policy)
        }
    }
}

/// `--hash-power` if given, else the power derived from `cache_size`.
fn resolve_hash_power(given: Option<u8>, cache_size: usize) -> u8 {
    given.unwrap_or_else(|| default_hash_power(cache_size))
}

/// Where the hash power came from, as `simulate` and `mrc` print it.
fn hash_power_source(given: Option<u8>) -> &'static str {
    match given {
        Some(_) => "--hash-power",
        None => "derived from the cache size",
    }
}

/// The text `mrc` prints on stderr before simulating `cache_size`.
fn mrc_progress(engine: &Engine, cache_size: usize) -> String {
    match engine {
        Engine::Segcache { hash_power, .. } => format!(
            "mrc: {cache_size} bytes, hash power {} ({}) …",
            resolve_hash_power(*hash_power, cache_size),
            hash_power_source(*hash_power)
        ),
        _ => format!("mrc: {cache_size} bytes …"),
    }
}

/// The warning for a run with failed inserts, or `None` when none failed.
/// Segcache reports which failures found no free hash table slot, so the
/// text says how many a larger `--hash-power` would fix; cuckoo fails only
/// an object larger than its slot.
fn insert_failure_warning(engine: &Engine, cache_size: usize, r: &SimResult) -> Option<String> {
    if r.insert_failures == 0 {
        return None;
    }
    let attempts = r.inserts + r.insert_failures;
    let mut text = format!(
        "warning: {} of {} inserts failed ({:.2}%) at cache size {} bytes.",
        r.insert_failures,
        attempts,
        r.insert_failures as f64 * 100.0 / attempts as f64,
        cache_size
    );
    match engine {
        Engine::Segcache { hash_power, .. } => {
            let power = resolve_hash_power(*hash_power, cache_size);
            if r.hash_table_full > 0 {
                text += &format!(
                    "\n  {} found no free hash table slot: at hash power {} the table holds \
                     at most {} objects. Run with a larger --hash-power; each step doubles \
                     the table, which now takes {} bytes.",
                    r.hash_table_full,
                    power,
                    1u64 << power,
                    1u64 << (power + 3)
                );
            }
            let other = r.insert_failures - r.hash_table_full;
            if other > 0 {
                text += &format!(
                    "\n  {other} failed for another reason, which a larger --hash-power does \
                     not fix: an object larger than a segment, too few segments, or -p none \
                     with a full cache."
                );
            }
        }
        Engine::Cuckoo { .. } => {
            text += "\n  Cuckoo refuses an object whose item header, 8-byte key and value do \
                     not fit --item-size; raise --item-size.";
        }
        Engine::Oracle { .. } => {}
    }
    Some(text)
}

/// Parse a comma-separated list of sizes (`64M,128M,1G`), each as `parse_size`.
fn parse_sizes(s: &str) -> Result<Vec<usize>, String> {
    let sizes: Vec<usize> = s
        .split(',')
        .filter(|p| !p.trim().is_empty())
        .map(parse_size)
        .collect::<Result<_, _>>()?;
    if sizes.is_empty() {
        return Err("no sizes given".into());
    }
    Ok(sizes)
}

/// Refuse a size the engine cannot be built with, so that `mrc` reports it
/// before the first simulation.
fn check_size(engine: &Engine, cache_size: usize) -> Result<(), String> {
    match engine {
        Engine::Segcache { segment_size, .. } => check_segcache_heap(cache_size, *segment_size)
            .map_err(|m| format!("{m} (--segment-size)")),
        Engine::Cuckoo { item_size, .. } => {
            check_cuckoo_config(1, *item_size).map_err(|e| format!("{e} (--item-size)"))?;
            if cache_size < *item_size {
                return Err(format!(
                    "cache size {cache_size} holds no item of --item-size {item_size}"
                ));
            }
            check_cuckoo_config(cache_size / item_size, *item_size)
                .map_err(|e| format!("{e} (--item-size)"))
        }
        _ => Ok(()),
    }
}

/// The warning `simulate` and `mrc` print once before they run a cuckoo
/// cache with a `--max-displace` above [`CUCKOO_MAX_QUIET_DISPLACE`], else `None`.
fn deep_displace_warning(engine: &Engine) -> Option<String> {
    match engine {
        Engine::Cuckoo { max_displace, .. } if *max_displace > CUCKOO_MAX_QUIET_DISPLACE => {
            Some(format!(
                "warning: --max-displace {max_displace} may not finish. When all of an insert's \
                 candidate slots are occupied it searches up to 3 other slots per level, depth \
                 first, so on a full cache each level above {CUCKOO_MAX_QUIET_DISPLACE} makes the \
                 run about 3 times slower; the default is {CUCKOO_DEFAULT_MAX_DISPLACE}."
            ))
        }
        _ => None,
    }
}

const MRC_CSV_HEADER: &str =
    "cache_size,hit_rate,miss_rate,requests,hits,misses,inserts,insert_failures,deletes,skipped";

fn mrc_csv_row(cache_size: usize, r: &SimResult) -> String {
    format!(
        "{},{:.6},{:.6},{},{},{},{},{},{},{}",
        cache_size,
        r.hit_rate(),
        r.miss_rate(),
        r.total_requests,
        r.hits,
        r.misses,
        r.inserts,
        r.insert_failures,
        r.deletes,
        r.skipped
    )
}

/// One simulation per size, in order. The table goes to `table` as each
/// finishes. With `csv`, the rows are written through `plan_output`: the file
/// may not be the trace, and an existing file is replaced only when every
/// size succeeded.
fn run_sweep(
    trace: &Path,
    sizes: &[usize],
    engine: &Engine,
    csv: Option<&Path>,
    table: &mut dyn Write,
) -> Result<(), Box<dyn std::error::Error>> {
    let out = match csv {
        Some(path) => Some(cachesim::kvtrace::output::plan_output(
            trace,
            &std::fs::metadata(trace)?,
            path,
        )?),
        None => None,
    };
    let mut sweep = || -> Result<(), Box<dyn std::error::Error>> {
        let mut file = match &out {
            Some(o) => {
                let mut f = std::io::BufWriter::new(std::fs::File::create(o.target())?);
                writeln!(f, "{MRC_CSV_HEADER}")?;
                Some(f)
            }
            None => None,
        };
        writeln!(
            table,
            "{:>14} {:>9} {:>9} {:>14} {:>14} {:>15}",
            "cache_size", "hit_rate", "miss_rate", "hits", "misses", "insert_failures"
        )?;
        for &cache_size in sizes {
            eprintln!("{}", mrc_progress(engine, cache_size));
            let r = run_engine(trace, cache_size, engine, false)?;
            if let Some(w) = insert_failure_warning(engine, cache_size, &r) {
                eprintln!("{w}");
            }
            writeln!(
                table,
                "{:>14} {:>8.4}% {:>8.4}% {:>14} {:>14} {:>15}",
                cache_size,
                r.hit_rate() * 100.0,
                r.miss_rate() * 100.0,
                r.hits,
                r.misses,
                r.insert_failures
            )?;
            if let Some(f) = file.as_mut() {
                writeln!(f, "{}", mrc_csv_row(cache_size, &r))?;
            }
        }
        if let Some(mut f) = file {
            f.flush()?;
        }
        Ok(())
    };
    let result = sweep();
    match (&out, result) {
        (Some(o), Ok(())) => o.commit()?,
        (Some(o), Err(e)) => {
            o.discard();
            return Err(e);
        }
        (None, r) => return r,
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(e) => {
            if let Some(msg) = moved_geometry_option(std::env::args().skip(1)) {
                eprintln!("error: {msg}");
                std::process::exit(2);
            }
            e.exit()
        }
    };

    match cli.command {
        Command::Simulate(sim) => {
            check_object_trace(&sim.trace)?;
            let cache_size =
                parse_size(&sim.cache_size).map_err(|e| format!("bad --cache-size: {e}"))?;

            check_size(&sim.engine, cache_size)?;
            if let Some(w) = deep_displace_warning(&sim.engine) {
                eprintln!("{w}");
            }
            let result = run_engine(&sim.trace, cache_size, &sim.engine, true)?;
            println!("{result}");
            if let Some(w) = insert_failure_warning(&sim.engine, cache_size, &result) {
                eprintln!("{w}");
            }
        }

        Command::Mrc(mrc) => {
            check_object_trace(&mrc.trace)?;
            let sizes = parse_sizes(&mrc.sizes).map_err(|e| format!("bad --sizes: {e}"))?;
            for &size in &sizes {
                check_size(&mrc.engine, size).map_err(|e| format!("bad --sizes: {e}"))?;
            }
            if let Some(w) = deep_displace_warning(&mrc.engine) {
                eprintln!("{w}");
            }
            run_sweep(
                &mrc.trace,
                &sizes,
                &mrc.engine,
                mrc.csv.as_deref(),
                &mut std::io::stdout().lock(),
            )?;
        }

        Command::Convert {
            input,
            output,
            format,
            mooncake,
            lmcache,
            lcp,
        } => {
            check_format_options(&format, &mooncake)?;
            check_lmcache_options(&format, &lmcache)?;
            check_lcp_options(&format, &lcp)?;
            eprintln!("Converting {:?} trace …", format);
            let count = match format {
                InputFormatArg::OracleGeneral => {
                    convert_bin_to_parquet(&input, &output, BinFormat::OracleGeneral, 65_536)?
                }
                InputFormatArg::OracleGeneralOpNs => {
                    convert_bin_to_parquet(&input, &output, BinFormat::OracleGeneralOpNs, 65_536)?
                }
                InputFormatArg::CacheTrace => {
                    convert_cache_trace_to_parquet(&input, &output, 65_536)?
                }
                InputFormatArg::MetaKv => convert_meta_kv_to_parquet(&input, &output, 65_536)?,
                InputFormatArg::Mooncake => {
                    let opts = mooncake.options();
                    let s = convert_mooncake(&input, &output, &opts, 65_536)?;
                    eprintln!(
                        "  {} requests, {} full chunks of {} tokens, {} requests without a full chunk",
                        s.requests, s.chunks, opts.chunk_tokens, s.requests_without_chunks
                    );
                    eprintln!(
                        "  input_length disagrees with hash_ids: {} beyond 512 x blocks, {} short of the last block",
                        s.input_beyond_blocks, s.input_short_of_blocks
                    );
                    eprintln!(
                        "Converted {} requests → {} (expand with `cachesim kv expand`)",
                        s.requests,
                        output.display()
                    );
                    return Ok(());
                }
                InputFormatArg::Bailian => {
                    let opts = mooncake.bailian_options();
                    let s = convert_bailian(&input, &output, &opts, 65_536)?;
                    eprintln!(
                        "  {} requests, {} full chunks of {} tokens ({} distinct), {} requests without a full chunk",
                        s.requests, s.chunks, opts.chunk_tokens, s.distinct_chunks, s.requests_without_chunks
                    );
                    eprintln!(
                        "  {} sessions, {} with more than one request, {} requests whose parent is not in the file",
                        s.sessions, s.multi_request_sessions, s.parent_missing
                    );
                    eprintln!(
                        "  input_length disagrees with hash_ids: {} beyond 16 x blocks, {} short of the last block",
                        s.input_beyond_blocks, s.input_short_of_blocks
                    );
                    eprintln!(
                        "Converted {} requests → {} (expand with `cachesim kv expand`)",
                        s.requests,
                        output.display()
                    );
                    return Ok(());
                }
                #[cfg(not(feature = "lmcache-agentic"))]
                InputFormatArg::LmcacheAgentic => {
                    return Err("-f lmcache-agentic needs the lmcache-agentic feature".into());
                }
                #[cfg(feature = "lmcache-agentic")]
                InputFormatArg::LmcacheAgentic => {
                    return convert_lmcache(&input, &output, mooncake.chunk_tokens, &lmcache);
                }
                InputFormatArg::Lcp => {
                    let opts = lcp.options(mooncake.chunk_tokens);
                    let s = convert_lcp(&input, &output, &opts, 65_536)?;
                    let h = &s.header;
                    eprintln!(
                        "  read {} requests (header n_req {}), {} block entries (n_block {}), {} sessions (n_session {}), largest block id {} (n_unique_block {})",
                        s.records, h.n_req, s.block_entries, h.n_block, s.source_sessions, h.n_session, s.max_block_id, h.n_unique_block
                    );
                    eprintln!(
                        "  {} requests out of arrival order in the file, span {:.1} days from start_time_us {}",
                        s.rows_out_of_order, s.span_us as f64 / 86_400e6, s.origin_start_us
                    );
                    eprintln!(
                        "  {} requests without a session, {} with output_length -1 (written as 0), {} whose n_blocks disagrees with input_length, {} capped by input_length",
                        s.records_without_session, s.output_length_missing, s.n_blocks_not_matching_input, s.chunks_capped_by_input
                    );
                    eprintln!(
                        "  chaining: {} chunk ids with two parents, {} at two positions; {} block density violations; largest chunk id {}",
                        s.chain_parent_conflicts, s.chain_position_conflicts, s.block_density_violations, s.max_chunk_id
                    );
                    if opts.window_start_us.is_some() || opts.window_end_us.is_some() {
                        eprintln!(
                            "  window: {} requests before it, {} after it",
                            s.before_window, s.after_window
                        );
                    }
                    eprintln!(
                        "  wrote {} requests, {} full chunks of {} tokens ({} distinct), {} requests without a full chunk, {} sessions ({} with more than one request)",
                        s.requests, s.chunks, opts.chunk_tokens, s.distinct_chunks, s.requests_without_chunks, s.sessions, s.multi_request_sessions
                    );
                    if s.chaining_violations() > 0 {
                        eprintln!("  warning: chunk ids are not chained in this file; equal chunk ids may not mean equal prefixes");
                    }
                    eprintln!(
                        "Converted {} requests → {} (expand with `cachesim kv expand`)",
                        s.requests,
                        output.display()
                    );
                    return Ok(());
                }
                InputFormatArg::Freeinference => {
                    let opts = mooncake.freeinference_options();
                    let s = convert_freeinference(&input, &output, &opts, 65_536)?;
                    eprintln!(
                        "  {} requests ({} out of arrival order in the file), {} full chunks of {} tokens ({} distinct), {} requests without a full chunk",
                        s.requests, s.rows_out_of_order, s.chunks, opts.chunk_tokens, s.distinct_chunks, s.requests_without_chunks
                    );
                    eprintln!(
                        "  {} sessions ({} with more than one request); subagent sessions: {}",
                        s.sessions,
                        s.multi_request_sessions,
                        opts.subagents.as_str()
                    );
                    if s.sessions_file_read {
                        eprintln!(
                            "  sessions.parquet: {} subagent sessions ({} requests), {} SWE-Bench sessions ({} requests), {} sessions not in it",
                            s.subagent_sessions, s.subagent_requests, s.swe_bench_sessions, s.swe_bench_requests, s.sessions_not_in_sessions_file
                        );
                    } else {
                        eprintln!("  no sessions.parquet beside the input: subagent and SWE-Bench sessions not counted");
                    }
                    eprintln!(
                        "  nulls: {} completion_tokens, {} role_tokens; {} rows whose role_tokens disagree with block_ids",
                        s.completion_tokens_null, s.role_tokens_null, s.input_not_matching_blocks
                    );
                    eprintln!(
                        "  chaining violations: {} ({} position, {} parent; {} blocks repeated in a request)",
                        s.chaining_violations(), s.chain_position_conflicts, s.chain_parent_conflicts, s.blocks_repeated_in_request
                    );
                    if s.chaining_violations() > 0 {
                        eprintln!("  warning: block ids are not chained in this file; equal chunk ids may not mean equal prefixes");
                    }
                    eprintln!(
                        "Converted {} requests → {} (expand with `cachesim kv expand`)",
                        s.requests,
                        output.display()
                    );
                    return Ok(());
                }
            };
            eprintln!("Converted {count} entries → {}", output.display());
        }

        Command::Kv(KvCommand::Expand {
            input,
            output,
            geometry,
        }) => {
            let g = geometry.geometry()?;
            eprintln!("Expanding request trace …");
            let reader = cachesim::kvtrace::RequestReader::open(&input)?;
            let from_mooncake = from_mooncake(reader.metadata());
            let chunk_tokens = u64::from(reader.chunk_tokens());
            // `expand_to_parquet` compares the geometry with the one a file
            // from `kv tiers` was filtered for, and that is never a hybrid's.
            let filtered = reader.version() == 2;
            drop(reader);
            if !filtered {
                check_chunk_size(&g, chunk_tokens, from_mooncake)?;
            }
            eprintln!(
                "  KV bytes/token: {}, state bytes/sequence: {}, tp: {}, mla: {}",
                g.sizes.kv_bytes_per_token, g.sizes.state_bytes_per_sequence, g.tp, g.sizes.mla
            );
            let s = expand_to_parquet(&input, &output, &g, 65_536)?;
            eprintln!(
                "  {} requests, {} objects, {} written at more than one size",
                s.requests, s.objects, s.multi_size_objects
            );
            eprintln!("Expanded to {} entries → {}", s.rows, output.display());
        }

        Command::Kv(KvCommand::Tiers(cmd)) => {
            let g = cmd.geometry.geometry()?;
            let opts = cmd.tiers.options();
            eprintln!("Filtering request trace through local tiers …");
            eprintln!(
                "  {} instance(s), router {} (seed {}), KV bytes/token: {}, tp: {}, mla: {}",
                opts.instances,
                opts.router.name(),
                opts.router_seed,
                g.sizes.kv_bytes_per_token,
                g.tp,
                g.sizes.mla
            );
            let s = filter_to_parquet(&cmd.input, &cmd.output, &opts, &g, 65_536)?;
            let c = s.capacities;
            eprintln!(
                "  capacity per instance: GPU {} chunks, CPU {} chunks, disk {} chunks",
                c.gpu_chunks, c.cpu_chunks, c.disk_chunks
            );
            eprintln!(
                "  requests: {}, chunks in: {}, chunks out: {}",
                s.requests, s.chunks_in, s.chunks_out
            );
            eprintln!(
                "  chunks served by the CPU and disk tiers: {}",
                s.local_chunks
            );
            eprintln!(
                "  chunks out that the GPU holds and the engine does not load: {}",
                s.gpu_skip_chunks
            );
            eprintln!(
                "  requests per instance: {}",
                per_instance(&s.instance_requests)
            );
            eprintln!(
                "  requests that load or store more chunks than the CPU tier holds: {}",
                if c.cpu_chunks == 0 {
                    "not counted, the CPU tier is off".to_string()
                } else {
                    s.cpu_overflow_requests.to_string()
                }
            );
            eprintln!(
                "Filtered {} requests → {}",
                s.requests,
                cmd.output.display()
            );
        }

        Command::Gen(cmd) => {
            let (pattern, common) = match cmd {
                GenCommand::Sequential {
                    start,
                    count,
                    stride,
                    passes,
                    common,
                } => (
                    Pattern::Sequential {
                        start,
                        count,
                        stride,
                        passes,
                    },
                    common,
                ),
                GenCommand::Zipf {
                    keys,
                    theta,
                    requests,
                    seed,
                    common,
                } => (
                    Pattern::Zipf {
                        keys,
                        theta,
                        requests,
                        seed,
                    },
                    common,
                ),
            };
            let spec = GenSpec {
                pattern,
                op: common.op.op(),
                sizes: common.sizes,
                interval_ns: common.interval_ns,
                next_access: !common.no_next_access,
            };
            let s = generate(&spec, &common.output, common.force, 65_536)?;
            match s.objects {
                Some(objects) => eprintln!(
                    "Generated {} rows over {objects} objects → {}",
                    s.rows,
                    common.output.display()
                ),
                None => eprintln!("Generated {} rows → {}", s.rows, common.output.display()),
            }
        }

        Command::Annotate { input, output } => {
            check_object_trace(&input)?;
            let stats = annotate_next_access(&input, &output, 65_536)?;
            eprintln!(
                "Annotated {} rows ({} unique objects, {} rows with a later access) → {}",
                stats.rows,
                stats.unique_objects,
                stats.reused_rows,
                output.display()
            );
        }

        Command::Info { trace } => {
            check_object_trace(&trace)?;
            let reader = TraceReader::open(&trace)?;
            let total = reader.total_entries();

            let mut min_ts = i64::MAX;
            let mut max_ts = 0i64;
            let mut min_size = u32::MAX;
            let mut max_size = 0u32;
            let mut total_size: u64 = 0;
            let mut unique_ids = HashSet::new();
            let mut with_next_access: u64 = 0;

            for entry in reader {
                let entry = entry?;
                if entry.next_access_vtime >= 0 {
                    with_next_access += 1;
                }
                min_ts = min_ts.min(entry.timestamp);
                max_ts = max_ts.max(entry.timestamp);
                min_size = min_size.min(entry.obj_size);
                max_size = max_size.max(entry.obj_size);
                total_size += entry.obj_size as u64;
                unique_ids.insert(entry.obj_id);
            }

            println!("Trace Statistics");
            println!("  total requests:  {total}");
            println!("  unique objects:  {}", unique_ids.len());
            if total > 0 {
                let duration_ns = max_ts.saturating_sub(min_ts);
                let duration_s = duration_ns as f64 / 1_000_000_000.0;
                println!("  time range:      {min_ts} – {max_ts} ns ({duration_s:.3} s)",);
                println!("  object sizes:    {min_size} – {max_size} bytes");
                println!(
                    "  avg object size: {:.1} bytes",
                    total_size as f64 / total as f64
                );
                println!("  total footprint: {total_size} bytes");
                println!(
                    "  next access:     {with_next_access} of {total} rows have next_access_vtime >= 0{}",
                    if with_next_access == 0 && unique_ids.len() < total {
                        " (`cachesim annotate` fills it in; the oracle engine needs it)"
                    } else {
                        ""
                    }
                );
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn convert(args: &[&str]) -> Result<(), String> {
        let cli = Cli::try_parse_from(
            ["cachesim", "convert", "-i", "in", "-o", "out"]
                .iter()
                .chain(args),
        )
        .map_err(|e| e.to_string())?;
        match cli.command {
            Command::Convert {
                format, mooncake, ..
            } => check_format_options(&format, &mooncake),
            _ => unreachable!(),
        }
    }

    fn lmcache(args: &[&str]) -> (InputFormatArg, LmcacheArgs, Option<u64>) {
        let cli = Cli::try_parse_from(
            ["cachesim", "convert", "-i", "in", "-o", "out"]
                .iter()
                .chain(args),
        )
        .unwrap();
        match cli.command {
            Command::Convert {
                format,
                mooncake,
                lmcache,
                ..
            } => (format, lmcache, mooncake.chunk_tokens),
            _ => unreachable!(),
        }
    }

    #[test]
    fn lmcache_options_only_with_their_format() {
        let (f, l, _) = lmcache(&["-f", "bailian", "--source", "swebench"]);
        assert!(check_lmcache_options(&f, &l).is_err());
        let (f, l, _) = lmcache(&["-f", "bailian"]);
        assert!(check_lmcache_options(&f, &l).is_ok());
        let (f, l, _) = lmcache(&["-f", "lmcache-agentic", "--source", "swebench"]);
        assert!(check_lmcache_options(&f, &l).is_ok());
    }

    #[cfg(feature = "lmcache-agentic")]
    #[test]
    fn lmcache_options() {
        use cachesim::kvtrace::lmcache_agentic::{LatencyModel, Timing};
        let base = [
            "-f",
            "lmcache-agentic",
            "--tokenizer",
            "q/tokenizer.json",
            "--tokenizer-name",
            "Qwen/Qwen3-14B",
            "--tokenizer-revision",
            "abc",
        ];
        let (_, l, c) = lmcache(&base);
        let o = l.options(c).unwrap();
        assert_eq!(o.chunk_tokens, 256);
        assert_eq!(o.timing, Timing::Sequential);
        assert_eq!(o.chat_template.path, Path::new("q/tokenizer_config.json"));
        assert_eq!(o.chat_template.name, "Qwen/Qwen3-14B");
        assert_eq!(o.chat_template.revision, "abc");
        assert_eq!((o.session_interval_ns, o.threads), (0, 4));

        let args: Vec<&str> = base
            .iter()
            .copied()
            .chain([
                "--timing",
                "open-loop",
                "--latency-fixed",
                "0.5",
                "--prefill-rate",
                "10000",
                "--session-interval",
                "2",
                "--chunk-tokens",
                "16",
            ])
            .collect();
        let (_, l, c) = lmcache(&args);
        let o = l.options(c).unwrap();
        assert_eq!(o.chunk_tokens, 16);
        assert_eq!(o.session_interval_ns, 2_000_000_000);
        assert_eq!(
            o.timing,
            Timing::OpenLoop(LatencyModel {
                fixed_ns: 500_000_000,
                prefill_tokens_per_s: 10000.0,
                decode_tokens_per_s: 0.0,
            })
        );

        // Latency options need open-loop; the tokenizer flags are required.
        let args: Vec<&str> = base
            .iter()
            .copied()
            .chain(["--decode-rate", "50"])
            .collect();
        let (_, l, c) = lmcache(&args);
        assert!(l.options(c).unwrap_err().contains("open-loop"));
        let (_, l, c) = lmcache(&base[..6]);
        assert!(l.options(c).unwrap_err().contains("--tokenizer-revision"));
    }

    #[test]
    fn mooncake_options_are_rejected_for_other_formats() {
        let err = convert(&["-f", "cache-trace", "--chunk-tokens", "128"]).unwrap_err();
        assert!(err.contains("--chunk-tokens"), "{err}");
        assert!(convert(&["-f", "cache-trace"]).is_ok());
        assert!(convert(&[]).is_ok());
        assert!(convert(&["-f", "mooncake", "--chunk-tokens", "128"]).is_ok());
        assert!(convert(&["-f", "bailian", "--chunk-tokens", "128"]).is_ok());
        assert!(convert(&["-f", "freeinference", "--chunk-tokens", "128"]).is_ok());
        assert!(convert(&[
            "-f",
            "freeinference",
            "--sessions",
            "s.parquet",
            "--subagent-sessions",
            "root"
        ])
        .is_ok());
        for (flags, name) in [
            (&["--sessions", "s.parquet"][..], "--sessions"),
            (&["--subagent-sessions", "own"], "--subagent-sessions"),
        ] {
            let mut args = vec!["-f", "bailian"];
            args.extend_from_slice(flags);
            let err = convert(&args).unwrap_err();
            assert!(err.contains(name), "{flags:?}: {err}");
        }
        // Geometry options belong to `kv expand` now.
        for flags in [
            &["--tp", "8"][..],
            &["--kv-bytes-per-token", "10"],
            &["--model", "Qwen/Qwen3-8B"],
        ] {
            let mut args = vec!["-f", "mooncake"];
            args.extend_from_slice(flags);
            let err = convert(&args).unwrap_err();
            assert!(err.contains(flags[0]), "{flags:?}: {err}");
        }
    }

    fn expand_args(args: &[&str]) -> GeometryArgs {
        let cli = Cli::try_parse_from(
            ["cachesim", "kv", "expand", "-i", "in", "-o", "out"]
                .iter()
                .chain(args),
        )
        .unwrap();
        let Command::Kv(KvCommand::Expand { geometry, .. }) = cli.command else {
            unreachable!()
        };
        geometry
    }

    #[test]
    fn request_traces_are_refused_where_objects_are_expected() {
        let dir = tempfile::tempdir().unwrap();
        let req = dir.path().join("req.parquet");
        cachesim::kvtrace::RequestWriter::create(&req, 256, 16)
            .unwrap()
            .finish()
            .unwrap();
        let err = check_object_trace(&req).unwrap_err().to_string();
        assert!(err.contains("kv expand"), "{err}");
        let obj = dir.path().join("obj.parquet");
        cachesim::trace::TraceWriter::create(&obj, 16)
            .unwrap()
            .finish()
            .unwrap();
        assert!(check_object_trace(&obj).is_ok());
    }

    #[test]
    fn model_options_on_convert_point_at_kv_expand() {
        let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        for (line, flag) in [
            (
                &[
                    "convert", "-i", "a", "-o", "b", "-f", "mooncake", "--tp", "8",
                ][..],
                "--tp",
            ),
            (
                &["convert", "-f", "mooncake", "--model=Qwen/Qwen3-8B"],
                "--model",
            ),
            (
                &["convert", "--kv-bytes-per-token", "10"],
                "--kv-bytes-per-token",
            ),
        ] {
            // clap rejects the line, and the message names the option and kv expand.
            assert!(
                Cli::try_parse_from(std::iter::once("cachesim").chain(line.iter().copied()))
                    .is_err()
            );
            let msg = moved_geometry_option(args(line)).unwrap();
            assert!(
                msg.starts_with(flag) && msg.contains("cachesim kv expand"),
                "{msg}"
            );
        }
        assert!(moved_geometry_option(args(&["convert", "-f", "mooncake"])).is_none());
        assert!(moved_geometry_option(args(&["kv", "expand", "--tp", "8"])).is_none());
    }

    #[test]
    fn hybrid_chunk_size_error() {
        let cfg = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/models/qwen3.8-27b.json"
        );
        let mut g = expand_args(&["--model-config", cfg, "--tp", "8"])
            .geometry()
            .unwrap();
        let err = |g: &Geometry, chunk, mc| check_chunk_size(g, chunk, mc).unwrap_err().to_string();
        let e = err(&g, 256, false);
        assert!(
            e.contains("chunk_tokens 256 is not a multiple of 400")
                && e.contains("smallest valid chunk is 400 tokens")
                && !e.contains("convert -f mooncake"),
            "{e}"
        );
        // From a Mooncake trace the error names a chunk length the converter
        // accepts: 400 is even.
        let e = err(&g, 256, true);
        assert!(e.contains("convert -f mooncake --chunk-tokens 400"), "{e}");
        assert!(check_chunk_size(&g, 800, false).is_ok());
        g.tp = 1;
        let e = err(&g, 256, true);
        assert!(e.contains("--chunk-tokens 784"), "{e}");
        // An even block is named as is.
        let mut h = cachesim::kvtrace::ModelSizes::explicit(10, 1000);
        h.linear_attention_layers = Some(1);
        h.hybrid_pages = Some(cachesim::kvtrace::geometry::HybridPages {
            kv_heads: 1,
            kv_head_bytes_per_token: 1,
            conv_dim: 0,
            conv_state_tokens: 0,
            conv_dtype_bytes: 1,
            value_heads: 1,
            recurrent_bytes_per_value_head: 64,
        });
        let small = Geometry::new(h);
        assert_eq!(small.vllm_block_size(VLLM_KERNEL_ALIGNMENT), Some(64));
        let e = err(&small, 48, true);
        assert!(e.contains("--chunk-tokens 64"), "{e}");
        // An invalid tp is reported as such.
        g.tp = 3;
        let e = err(&g, 256, true);
        assert!(
            e.contains("KV heads") && !e.contains("--chunk-tokens"),
            "{e}"
        );
        // Dense: any chunk length.
        let g = expand_args(&["--kv-bytes-per-token", "10"])
            .geometry()
            .unwrap();
        assert!(check_chunk_size(&g, 256, true).is_ok());
    }

    #[test]
    fn mooncake_chunk_length_is_even() {
        assert_eq!(mooncake_chunk_tokens(544), 544);
        assert_eq!(mooncake_chunk_tokens(5), 10);
    }

    #[test]
    fn only_mooncake_traces_name_a_converter_length() {
        let meta = |format: Option<&str>| {
            format
                .map(|f| ("kvtrace.source.format".to_string(), f.to_string()))
                .into_iter()
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        assert!(from_mooncake(&meta(Some("mooncake"))));
        assert!(!from_mooncake(&meta(Some("bailian"))));
        assert!(!from_mooncake(&meta(None)));
    }

    #[test]
    fn mooncake_defaults() {
        let cli = Cli::try_parse_from([
            "cachesim", "convert", "-i", "in", "-o", "out", "-f", "mooncake",
        ])
        .unwrap();
        let Command::Convert { mooncake, .. } = cli.command else {
            unreachable!()
        };
        assert_eq!(mooncake.options().chunk_tokens, 256);
        assert_eq!(mooncake.bailian_options().chunk_tokens, 256);
        assert_eq!(
            mooncake.freeinference_options(),
            FreeInferenceOptions::default()
        );
    }

    #[test]
    fn geometry_defaults() {
        let g = expand_args(&["--kv-bytes-per-token", "10"])
            .geometry()
            .unwrap();
        assert_eq!(g.sizes, ModelSizes::explicit(10, 0));
        assert_eq!(g.tp, 1);
        assert_eq!(g.state_mode, StateMode::PerRequest);
        assert_eq!(g.state_layout, StateLayout::Combined);
        let g = expand_args(&[
            "--kv-bytes-per-token",
            "10",
            "--state-bytes",
            "1000",
            "--tp",
            "2",
            "--state-mode",
            "per-chunk",
            "--state-layout",
            "combined",
            "--model-name",
            "m",
        ])
        .geometry()
        .unwrap();
        assert_eq!(g.sizes, ModelSizes::explicit(10, 1000));
        assert_eq!(g.tp, 2);
        assert_eq!(g.state_mode, StateMode::PerChunk);
        assert_eq!(g.state_layout, StateLayout::Combined);
        assert_eq!(g.model_name.as_deref(), Some("m"));
        // A hybrid model defaults to scheduler steps, the separate layout and
        // a step budget of 2 x block - 1 (resolved by ObjectMapper).
        let g = expand_args(&["--kv-bytes-per-token", "10", "--state-bytes", "1000"])
            .geometry()
            .unwrap();
        assert_eq!(g.state_mode, StateMode::Steps);
        assert_eq!(g.state_layout, StateLayout::Separate);
        assert_eq!(g.max_num_batched_tokens, None);
        let g = expand_args(&[
            "--kv-bytes-per-token",
            "10",
            "--state-bytes",
            "1000",
            "--max-num-batched-tokens",
            "2048",
        ])
        .geometry()
        .unwrap();
        assert_eq!(g.max_num_batched_tokens, Some(2048));
        let err = expand_args(&[]).geometry().unwrap_err().to_string();
        assert!(err.contains("needs one of"), "{err}");
    }

    #[test]
    fn gen_maps_ops_and_repeated_sizes() {
        use cachesim::trace::Op;
        for (arg, want) in [
            ("get", Some(Op::Get)),
            ("set", Some(Op::Set)),
            ("del", Some(Op::Delete)),
            ("none", None),
        ] {
            let cli = Cli::try_parse_from([
                "cachesim",
                "gen",
                "sequential",
                "-o",
                "x",
                "--op",
                arg,
                "--count",
                "2",
                "--size",
                "1",
                "--size",
                "2",
            ])
            .unwrap();
            let Command::Gen(GenCommand::Sequential { common, count, .. }) = cli.command else {
                panic!("not gen sequential");
            };
            assert_eq!(common.op.op(), want, "{arg}");
            assert_eq!(common.sizes, vec![1, 2]);
            assert_eq!(count, 2);
        }
        // --op and --size are required.
        assert!(Cli::try_parse_from([
            "cachesim",
            "gen",
            "zipf",
            "-o",
            "x",
            "--keys",
            "1",
            "--theta",
            "1",
            "--requests",
            "1",
            "--size",
            "1"
        ])
        .is_err());
        assert!(Cli::try_parse_from([
            "cachesim",
            "gen",
            "zipf",
            "-o",
            "x",
            "--keys",
            "1",
            "--theta",
            "1",
            "--requests",
            "1",
            "--op",
            "get"
        ])
        .is_err());
    }

    // ---- mrc ----

    /// A zipf trace of 20,000 requests over 2,000 objects, annotated so the
    /// oracle can run on it.
    fn zipf_trace(dir: &Path) -> PathBuf {
        let path = dir.join("t.parquet");
        let spec = GenSpec {
            pattern: Pattern::Zipf {
                keys: 2_000,
                theta: 0.9,
                requests: 20_000,
                seed: 1,
            },
            op: Some(cachesim::trace::Op::Get),
            sizes: vec![200, 1_000],
            interval_ns: 1,
            next_access: true,
        };
        generate(&spec, &path, true, 4096).unwrap();
        path
    }

    fn mrc_cmd(trace: &Path, sizes: &str, csv: Option<&Path>, engine: &[&str]) -> MrcCmd {
        let mut args = vec![
            "cachesim".to_string(),
            "mrc".into(),
            "-t".into(),
            trace.display().to_string(),
            "-s".into(),
            sizes.into(),
        ];
        if let Some(c) = csv {
            args.push("--csv".into());
            args.push(c.display().to_string());
        }
        args.extend(engine.iter().map(|s| s.to_string()));
        match Cli::try_parse_from(args).unwrap().command {
            Command::Mrc(m) => m,
            _ => unreachable!(),
        }
    }

    fn sweep(m: &MrcCmd) -> Result<String, String> {
        let mut table = Vec::new();
        run_sweep(
            &m.trace,
            &parse_sizes(&m.sizes)?,
            &m.engine,
            m.csv.as_deref(),
            &mut table,
        )
        .map_err(|e| e.to_string())?;
        Ok(String::from_utf8(table).unwrap())
    }

    #[test]
    fn size_lists_take_suffixes_and_spaces() {
        assert_eq!(
            parse_sizes("64M, 1g ,512k,100").unwrap(),
            [64 << 20, 1 << 30, 512 << 10, 100]
        );
        // A trailing comma adds no size.
        assert_eq!(parse_sizes("1K,").unwrap(), [1024]);
    }

    #[test]
    fn empty_and_bad_size_lists_are_rejected() {
        assert!(parse_sizes("").unwrap_err().contains("no sizes"));
        assert!(parse_sizes(" , ").unwrap_err().contains("no sizes"));
        assert!(parse_sizes("64M,abc").unwrap_err().contains("abc"));
    }

    #[test]
    fn mrc_csv_has_a_header_and_one_row_per_size() {
        let dir = tempfile::tempdir().unwrap();
        let trace = zipf_trace(dir.path());
        let csv = dir.path().join("out.csv");
        let m = mrc_cmd(&trace, "1M,2M,4M", Some(&csv), &["segcache"]);
        let table = sweep(&m).unwrap();
        assert_eq!(table.lines().count(), 4, "{table}");
        let text = std::fs::read_to_string(&csv).unwrap();
        let mut lines = text.lines();
        assert_eq!(lines.next().unwrap(), MRC_CSV_HEADER);
        let sizes: Vec<&str> = lines.map(|l| l.split(',').next().unwrap()).collect();
        assert_eq!(sizes, ["1048576", "2097152", "4194304"]);
        // No temporary file is left beside the CSV.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn mrc_rows_equal_simulate_runs() {
        let dir = tempfile::tempdir().unwrap();
        let trace = zipf_trace(dir.path());
        // Segcache runs below the working set differ from run to run, so its
        // sizes are ones that hold every object. The oracle is exact, and its
        // sizes are below the working set so the two rows differ.
        for (engine, sizes, differ) in [
            (&["segcache", "-s", "16384"][..], "4M,8M", false),
            (&["oracle"][..], "64K,256K", true),
        ] {
            let csv = dir.path().join("out.csv");
            let m = mrc_cmd(&trace, sizes, Some(&csv), engine);
            sweep(&m).unwrap();
            let text = std::fs::read_to_string(&csv).unwrap();
            let rows: Vec<&str> = text.lines().skip(1).collect();
            assert_eq!(rows.len(), 2);
            for (row, size) in rows.iter().zip(parse_sizes(sizes).unwrap()) {
                let r = run_engine(&trace, size, &m.engine, false).unwrap();
                assert_eq!(*row, mrc_csv_row(size, &r), "{engine:?}");
            }
            let hits = |row: &str| row.split(',').nth(4).unwrap().to_string();
            assert_eq!(hits(rows[0]) != hits(rows[1]), differ, "{engine:?}");
        }
    }

    #[test]
    fn mrc_csv_columns_match_the_header() {
        assert_eq!(
            MRC_CSV_HEADER,
            "cache_size,hit_rate,miss_rate,requests,hits,misses,inserts,insert_failures,deletes,skipped"
        );
        let r = SimResult {
            total_requests: 20,
            hits: 3,
            misses: 5,
            inserts: 7,
            insert_failures: 1,
            hash_table_full: 1,
            deletes: 2,
            skipped: 4,
        };
        assert_eq!(
            mrc_csv_row(4096, &r),
            "4096,0.375000,0.625000,20,3,5,7,1,2,4"
        );
    }

    #[test]
    fn mrc_table_shows_rates_and_insert_failures() {
        let dir = tempfile::tempdir().unwrap();
        let trace = zipf_trace(dir.path());
        // 1,000-byte objects do not fit a 512-byte segment, so their inserts
        // fail; the 200-byte objects all fit in 4M.
        let m = mrc_cmd(&trace, "4M", None, &["segcache", "-s", "512"]);
        let table = sweep(&m).unwrap();
        let r = run_engine(&trace, 4 << 20, &m.engine, false).unwrap();
        assert!(r.insert_failures > 0 && r.hits != r.misses);
        let row: Vec<&str> = table.lines().nth(1).unwrap().split_whitespace().collect();
        assert_eq!(
            row,
            [
                "4194304".to_string(),
                format!("{:.4}%", r.hit_rate() * 100.0),
                format!("{:.4}%", r.miss_rate() * 100.0),
                r.hits.to_string(),
                r.misses.to_string(),
                r.insert_failures.to_string(),
            ]
        );
    }

    #[test]
    fn the_warning_gives_the_count_share_and_cause() {
        let m = mrc_cmd(
            Path::new("t"),
            "1M",
            None,
            &["segcache", "--hash-power", "17"],
        );
        let mut r = SimResult {
            inserts: 3,
            ..Default::default()
        };
        assert_eq!(insert_failure_warning(&m.engine, 1 << 20, &r), None);
        r.insert_failures = 1;
        r.hash_table_full = 1;
        let w = insert_failure_warning(&m.engine, 1 << 20, &r).unwrap();
        assert!(
            w.starts_with("warning: 1 of 4 inserts failed (25.00%)"),
            "{w}"
        );
        assert!(
            w.contains("at hash power 17 the table holds at most 131072"),
            "{w}"
        );
        assert!(w.contains("now takes 1048576 bytes"), "{w}");
        assert!(!w.contains("another reason"), "{w}");
        r.insert_failures = 3;
        r.inserts = 1;
        let w = insert_failure_warning(&m.engine, 1 << 20, &r).unwrap();
        assert!(w.contains("3 of 4 inserts failed (75.00%)"), "{w}");
        assert!(w.contains("2 failed for another reason"), "{w}");
    }

    #[test]
    fn cuckoo_max_displace_defaults_to_2() {
        let m = mrc_cmd(Path::new("t"), "1M", None, &["cuckoo"]);
        assert!(matches!(
            m.engine,
            Engine::Cuckoo {
                max_displace: 2,
                ..
            }
        ));
    }

    #[test]
    fn a_deep_displace_warns_above_6() {
        for (depth, warns) in [("2", false), ("6", false), ("7", true), ("16", true)] {
            let m = mrc_cmd(
                Path::new("t"),
                "1M",
                None,
                &["cuckoo", "--max-displace", depth],
            );
            let w = deep_displace_warning(&m.engine);
            assert_eq!(w.is_some(), warns, "{depth}");
            if let Some(w) = w {
                assert!(
                    w.starts_with(&format!("warning: --max-displace {depth} may not finish")),
                    "{w}"
                );
                assert!(w.contains("about 3 times slower"), "{w}");
            }
        }
        let m = mrc_cmd(Path::new("t"), "1M", None, &["segcache"]);
        assert_eq!(deep_displace_warning(&m.engine), None);
    }

    #[test]
    fn check_size_refuses_a_cuckoo_cache_without_an_item() {
        for (size, item, text) in [
            (63, "64", "cache size 63 holds no item of --item-size 64"),
            (1 << 20, "0", "item size 0 is not above"),
            (1 << 20, "6", "item size 6 is not above"),
        ] {
            let m = mrc_cmd(Path::new("t"), "1M", None, &["cuckoo", "--item-size", item]);
            let e = check_size(&m.engine, size).unwrap_err();
            assert!(e.contains(text) && e.contains("--item-size"), "{e}");
        }
        for (size, item) in [(64, "64"), (7, "7")] {
            let m = mrc_cmd(Path::new("t"), "1M", None, &["cuckoo", "--item-size", item]);
            check_size(&m.engine, size).unwrap();
        }
    }

    #[test]
    fn the_cuckoo_warning_advises_a_larger_item_size() {
        let m = mrc_cmd(Path::new("t"), "1M", None, &["cuckoo"]);
        let r = SimResult {
            insert_failures: 1,
            ..Default::default()
        };
        let w = insert_failure_warning(&m.engine, 1 << 20, &r).unwrap();
        assert!(w.contains("raise --item-size"), "{w}");
        assert!(!w.contains("hash"), "{w}");
    }

    #[test]
    fn hash_power_is_bounded() {
        for (power, ok) in [("6", false), ("7", true), ("40", true), ("41", false)] {
            let args = [
                "cachesim",
                "simulate",
                "-t",
                "t",
                "-c",
                "1M",
                "segcache",
                "--hash-power",
                power,
            ];
            assert_eq!(Cli::try_parse_from(args).is_ok(), ok, "{power}");
        }
    }

    #[test]
    fn an_explicit_hash_power_wins_over_the_derived_one() {
        let derived = mrc_cmd(Path::new("t"), "1G", None, &["segcache"]);
        let given = mrc_cmd(
            Path::new("t"),
            "1G",
            None,
            &["segcache", "--hash-power", "17"],
        );
        assert_eq!(
            mrc_progress(&derived.engine, 1 << 30),
            "mrc: 1073741824 bytes, hash power 24 (derived from the cache size) …"
        );
        assert_eq!(
            mrc_progress(&given.engine, 1 << 30),
            "mrc: 1073741824 bytes, hash power 17 (--hash-power) …"
        );
    }

    #[test]
    fn mrc_csv_may_not_be_the_trace() {
        let dir = tempfile::tempdir().unwrap();
        let trace = zipf_trace(dir.path());
        let before = std::fs::read(&trace).unwrap();
        let m = mrc_cmd(&trace, "1M", Some(&trace), &["segcache"]);
        let err = sweep(&m).unwrap_err();
        assert!(err.contains("is the input file"), "{err}");
        assert_eq!(std::fs::read(&trace).unwrap(), before);
        assert!(cachesim::trace::TraceReader::open(&trace).is_ok());
    }

    #[test]
    fn a_failed_sweep_leaves_an_existing_csv_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let trace = zipf_trace(dir.path());
        let csv = dir.path().join("out.csv");
        std::fs::write(&csv, "previous\n").unwrap();
        // The second size is smaller than one segment, so it fails after the
        // first size has succeeded and been written.
        let m = mrc_cmd(&trace, "1M,1K", Some(&csv), &["segcache", "-s", "16384"]);
        assert!(sweep(&m).is_err());
        assert_eq!(std::fs::read_to_string(&csv).unwrap(), "previous\n");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 2);
    }

    #[test]
    fn lcp_options_and_durations() {
        assert_eq!(parse_duration_us("30d"), Ok(30 * 86_400_000_000));
        assert_eq!(parse_duration_us("90"), Ok(90_000_000));
        assert_eq!(parse_duration_us("12h"), Ok(12 * 3_600_000_000));
        assert_eq!(parse_duration_us("5m"), Ok(300_000_000));
        assert_eq!(parse_duration_us("250ms"), Ok(250_000));
        assert_eq!(parse_duration_us("7us"), Ok(7));
        assert!(parse_duration_us("1.5d").is_err());
        assert!(parse_duration_us("3w").is_err());
        assert!(parse_duration_us("-1s").is_err());

        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(
                ["cachesim", "convert", "-i", "in", "-o", "out"]
                    .iter()
                    .chain(args),
            )
            .unwrap();
            match cli.command {
                Command::Convert {
                    format,
                    mooncake,
                    lcp,
                    ..
                } => (format, mooncake, lcp),
                _ => unreachable!(),
            }
        };
        let (f, m, l) = parse(&[
            "-f",
            "lcp",
            "--chunk-tokens",
            "512",
            "--epoch-ns",
            "1000",
            "--window-start",
            "1d",
            "--window-end",
            "2d",
        ]);
        assert!(check_format_options(&f, &m).is_ok());
        assert!(check_lcp_options(&f, &l).is_ok());
        let o = l.options(m.chunk_tokens);
        assert_eq!(
            o,
            LcpOptions {
                chunk_tokens: 512,
                epoch_ns: 1000,
                window_start_us: Some(86_400_000_000),
                window_end_us: Some(2 * 86_400_000_000),
            }
        );
        let (_, m, l) = parse(&["-f", "lcp"]);
        assert_eq!(l.options(m.chunk_tokens), LcpOptions::default());
        // The lcp options belong to -f lcp.
        let (f, _, l) = parse(&["-f", "mooncake", "--window-end", "1d"]);
        assert!(check_lcp_options(&f, &l).is_err());
    }
}
