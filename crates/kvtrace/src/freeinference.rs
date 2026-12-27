//! Conversion of the FreeInference agentic trace into a request trace
//! ([`crate::format`]).
//!
//! The FreeInference agentic trace (`harvardMadsys/freeinference_agentic_trace`
//! on Hugging Face, CC BY 4.0; described in arXiv 2612.11778) holds weeks of
//! coding-agent sessions. Each week has a `processed/requests.parquet`, one
//! row per LLM request, and a `sessions.parquet` beside it, one row per
//! session. The columns read are those of the release's format version 1:
//!
//! | Column (`requests.parquet`) | Type                                  | Used as |
//! |-----------------------------|---------------------------------------|---------|
//! | `session_id`                | string                                | `session_id` (dense), sort key |
//! | `step`                      | int32                                 | sort key |
//! | `start_ms`                  | int64                                 | `timestamp` (× 10^6 ns) |
//! | `completion_tokens`         | int64, null → 0 (counted)             | `output_tokens` |
//! | `role_tokens`               | struct of five int64 fields           | `input_tokens` (their sum) |
//! | `block_ids`                 | large_list<int64>                     | `chunks` |
//!
//! Other columns are not read. A null in `session_id`, `step`, `start_ms` or
//! `block_ids`, or a `(session_id, step)` pair that repeats, is an error.
//!
//! # Arrival order and `req_id`
//!
//! The file is ordered by session and step, not by arrival. The rows are
//! sorted by `start_ms`, ties by `session_id` (as a string) and then `step`,
//! and `req_id` is a row's 0-based index in that order. The source has no
//! request id of its own. Rows whose `start_ms` is before the previous
//! file row's are counted (`kvtrace.converter.rows_out_of_order`).
//!
//! # Tokens
//!
//! `input_tokens` is the sum of the `role_tokens` fields (`system`, `user`,
//! `assistant`, `tool`, `tool_definitions`), the input's o200k tokens, which
//! `block_ids` is cut from. `prompt_tokens` is the provider's tokenizer and
//! is not used. A null `role_tokens`, or a null field in it, counts as 0 and
//! is counted (`role_tokens_null`). A row whose sum is not in
//! `16 × n ..= 16 × n + 15` for `n` block ids is counted
//! (`input_not_matching_blocks`); every row of the weeks checked matches.
//!
//! # Chunk ids
//!
//! `block_ids` lists the input's full 16-token blocks as week-local ids,
//! equal exactly when the blocks' chained prefix hashes are equal, so a
//! block id names its whole prefix. A chunk is `chunk_tokens / 16`
//! consecutive blocks (default 256 tokens, LMCache v0.5.5
//! `lmcache/v1/config.py:90`), and chunk `k` of a request is identified by
//! the id of its last block, the `(k + 1) × chunk_tokens / 16`-th. Those ids
//! are renumbered densely from 0 in order of first appearance in arrival
//! order. Only full chunks are kept, as for the Mooncake and Qwen-Bailian
//! converters (LMCache's default `save_unfull_chunk = False`).
//!
//! The chaining is checked on every block, not assumed. If ids are chained,
//! an id always appears at the same position and after the same id. The
//! converter counts each block occurrence that breaks this:
//!
//! * `chain_position_conflicts`: the id was first seen at another position;
//! * `chain_parent_conflicts`: same position, but a different preceding id
//!   (or none where there was one);
//! * `blocks_repeated_in_request`: the id already appeared earlier in the
//!   same request (these are also position conflicts).
//!
//! `chaining_violations` is the sum of the first two. A nonzero count means
//! that equal chunk ids may not imply equal prefixes in that file.
//!
//! # Sessions
//!
//! Each distinct `session_id` string gets a dense id from 0, in order of its
//! first request in arrival order. A subagent session (one with a
//! `parent_session_id` in `sessions.parquet`) keeps its own id by default
//! ([`SubagentSessions::Own`]). With [`SubagentSessions::Root`], it takes the
//! id of the top-level session its parent chain leads to, so a session
//! router keeps a subagent with the session that spawned it; a parent that
//! is not in `sessions.parquet` ends the chain there (counted,
//! `parent_missing`).
//!
//! `sessions.parquet` is read from [`FreeInferenceOptions::sessions`], or
//! from beside the input when that is `None`. It is required for
//! [`SubagentSessions::Root`]; otherwise it is read only for the counts of
//! subagent and SWE-Bench (harness `eval:swe-bench`) sessions and requests,
//! which a comparison with the paper's published tallies must drop, and is
//! skipped when absent. The converter writes every row either way.
//!
//! Block ids are local to a week: convert each week to its own file and do
//! not concatenate them.
//!
//! # Input and output
//!
//! The input must be a regular file. Its SHA-256 is recorded, with the
//! dataset's URL, license and attribution, and the sessions file's SHA-256
//! when it was read. Output handling (refusals, symlinks, the temporary
//! file) is described on [`plan_output`].

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};

use arrow::array::{Array, Int32Array, Int64Array, LargeListArray, StringArray, StructArray};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use sha2::{Digest, Sha256};

use crate::format::{Request, RequestWriter};
use crate::output::plan_output;
use crate::source::open_source;
use crate::{hex, utc_now_iso8601, Error};

/// Tokens per `block_ids` block.
pub const SOURCE_BLOCK_TOKENS: u64 = 16;

/// Largest `chunk_tokens` accepted: 4096 blocks, as for Qwen-Bailian
/// ([`crate::bailian::MAX_CHUNK_TOKENS`]).
pub const MAX_CHUNK_TOKENS: u64 = SOURCE_BLOCK_TOKENS * 4096;

/// The dataset, for the footer.
pub const DATASET_URL: &str =
    "https://huggingface.co/datasets/harvardMadsys/freeinference_agentic_trace";

/// The dataset's license.
pub const LICENSE: &str = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)";

/// The attribution the dataset asks for.
pub const ATTRIBUTION: &str = "FreeInference Agentic Trace; W. Nixon, M. Tian, Y. Zheng, \
     H. S. Gunawi, J. Yang, \"A Large-Scale Characterization of Human-Driven Agentic \
     Workloads\", arXiv 2612.11778 (2026)";

/// The `harness` of SWE-Bench evaluation sessions, which the paper's
/// tallies count separately.
pub const SWE_BENCH_HARNESS: &str = "eval:swe-bench";

/// The `role_tokens` fields summed into `input_tokens`.
pub const ROLE_TOKEN_FIELDS: [&str; 5] =
    ["system", "user", "assistant", "tool", "tool_definitions"];

/// Rows per read batch.
const READ_BATCH_SIZE: usize = 1024;

/// Which session id a subagent session's requests get.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SubagentSessions {
    /// Its own `session_id`.
    #[default]
    Own,
    /// The `session_id` of the top-level session its `parent_session_id`
    /// chain leads to. Requires `sessions.parquet`.
    Root,
}

impl SubagentSessions {
    /// The footer value: `own` or `root`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Own => "own",
            Self::Root => "root",
        }
    }
}

/// Settings for [`convert_freeinference`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreeInferenceOptions {
    /// Tokens per chunk; a multiple of [`SOURCE_BLOCK_TOKENS`], at most
    /// [`MAX_CHUNK_TOKENS`].
    pub chunk_tokens: u64,
    /// Session id of subagent sessions.
    pub subagents: SubagentSessions,
    /// `sessions.parquet`; `None` reads the one beside the input, if any.
    pub sessions: Option<PathBuf>,
}

impl Default for FreeInferenceOptions {
    /// 256-token chunks, subagents keep their own session, `sessions.parquet`
    /// beside the input.
    fn default() -> Self {
        Self {
            chunk_tokens: 256,
            subagents: SubagentSessions::Own,
            sessions: None,
        }
    }
}

impl FreeInferenceOptions {
    fn validate(&self) -> Result<(), Error> {
        let c = self.chunk_tokens;
        if c == 0 || !c.is_multiple_of(SOURCE_BLOCK_TOKENS) || c > MAX_CHUNK_TOKENS {
            return Err(Error::InvalidFormat(format!(
                "freeinference: chunk tokens ({c}) must be a positive multiple of the \
                 {SOURCE_BLOCK_TOKENS}-token source block, at most {MAX_CHUNK_TOKENS}"
            )));
        }
        Ok(())
    }
}

/// Result of [`convert_freeinference`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FreeInferenceSummary {
    /// Rows read, and requests written.
    pub requests: u64,
    /// Full chunks over all requests.
    pub chunks: u64,
    /// Distinct chunk ids.
    pub distinct_chunks: u64,
    /// Requests with no full chunk.
    pub requests_without_chunks: u64,
    /// Distinct `session_id` values written.
    pub sessions: u64,
    /// Written sessions with more than one request.
    pub multi_request_sessions: u64,
    /// Distinct `session_id` strings in the requests file.
    pub source_sessions: u64,
    /// Rows whose `start_ms` is before the previous file row's.
    pub rows_out_of_order: u64,
    /// Rows with a null `completion_tokens` (written as 0).
    pub completion_tokens_null: u64,
    /// Rows with a null `role_tokens` or a null field in it.
    pub role_tokens_null: u64,
    /// Rows whose `role_tokens` sum is not in `16 n ..= 16 n + 15` for `n`
    /// block ids.
    pub input_not_matching_blocks: u64,
    /// Block occurrences whose id was first seen at another position.
    pub chain_position_conflicts: u64,
    /// Block occurrences at an id's first position after a different id.
    pub chain_parent_conflicts: u64,
    /// Block occurrences whose id appeared earlier in the same request.
    pub blocks_repeated_in_request: u64,
    /// Whether `sessions.parquet` was read; the counts below are 0 if not.
    pub sessions_file_read: bool,
    /// Sessions in the requests file that have a `parent_session_id`.
    pub subagent_sessions: u64,
    /// Requests of those sessions.
    pub subagent_requests: u64,
    /// Sessions in the requests file whose harness is `eval:swe-bench`.
    pub swe_bench_sessions: u64,
    /// Requests of those sessions.
    pub swe_bench_requests: u64,
    /// Sessions in the requests file that are not in `sessions.parquet`.
    pub sessions_not_in_sessions_file: u64,
    /// Parent chains (with [`SubagentSessions::Root`]) that reach a session
    /// not in `sessions.parquet`.
    pub parent_missing: u64,
}

impl FreeInferenceSummary {
    /// Position and parent conflicts: block occurrences that break the
    /// chaining of block ids.
    pub fn chaining_violations(&self) -> u64 {
        self.chain_position_conflicts + self.chain_parent_conflicts
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

/// A `sessions.parquet` row.
struct SessionInfo {
    parent: Option<String>,
    harness: Option<String>,
}

/// One request row, before sorting.
struct Row {
    start_ms: i64,
    /// Index into the session names, in file order of first appearance.
    session: u32,
    step: i32,
    input_tokens: u32,
    output_tokens: u32,
    /// Range of this row's chunk-end block ids in [`Rows::chunk_ends`].
    chunk_start: usize,
    chunk_len: u32,
}

/// What the read of `requests.parquet` gives.
#[derive(Default)]
struct Rows {
    rows: Vec<Row>,
    /// Distinct session names, in file order of first appearance.
    names: Vec<String>,
    /// The chunks of each row, flattened, as indices into `distinct_ends`.
    chunk_ends: Vec<u32>,
    /// Number of distinct last block ids of a full chunk.
    distinct_ends: u32,
}

/// Where each block id was first seen, for the chaining check.
struct BlockSeen {
    position: u32,
    /// The preceding block id, `None` at position 0.
    parent: Option<i64>,
    /// The last row the id was seen in.
    last_row: u32,
}

/// Checks the chaining of block ids, one block occurrence at a time.
#[derive(Default)]
struct ChainCheck {
    seen: HashMap<i64, BlockSeen>,
    position_conflicts: u64,
    parent_conflicts: u64,
    repeated_in_request: u64,
}

impl ChainCheck {
    /// Check the blocks of row `row`.
    fn row(&mut self, row: u32, blocks: &[i64]) {
        let mut parent = None;
        for (position, &id) in blocks.iter().enumerate() {
            let position = position as u32;
            match self.seen.get_mut(&id) {
                None => {
                    self.seen.insert(
                        id,
                        BlockSeen {
                            position,
                            parent,
                            last_row: row,
                        },
                    );
                }
                Some(s) => {
                    if s.last_row == row {
                        self.repeated_in_request += 1;
                    }
                    if s.position != position {
                        self.position_conflicts += 1;
                    } else if s.parent != parent {
                        self.parent_conflicts += 1;
                    }
                    s.last_row = row;
                }
            }
            parent = Some(id);
        }
    }
}

fn bad(path: &Path, msg: impl std::fmt::Display) -> Error {
    Error::InvalidFormat(format!("freeinference: {}: {msg}", path.display()))
}

fn column<'a, T: 'static>(
    batch: &'a RecordBatch,
    path: &Path,
    name: &str,
    want: &str,
) -> Result<&'a T, Error> {
    let col = batch
        .column_by_name(name)
        .ok_or_else(|| bad(path, format!("no {name} column")))?;
    col.as_any().downcast_ref::<T>().ok_or_else(|| {
        bad(
            path,
            format!("column {name} is {}, not {want}", col.data_type()),
        )
    })
}

/// A reader over the named root columns of a Parquet file; a column that is
/// missing is an error.
fn open_columns(
    file: File,
    path: &Path,
    names: &[&str],
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader, Error> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let fields = builder.parquet_schema().root_schema().get_fields();
    let mut roots = Vec::with_capacity(names.len());
    for name in names {
        let i = fields
            .iter()
            .position(|f| f.name() == *name)
            .ok_or_else(|| bad(path, format!("no {name} column")))?;
        roots.push(i);
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    Ok(builder
        .with_projection(mask)
        .with_batch_size(READ_BATCH_SIZE)
        .build()?)
}

/// Read `sessions.parquet`: session id → parent and harness.
fn read_sessions(path: &Path) -> Result<HashMap<String, SessionInfo>, Error> {
    let file = File::open(path)?;
    let mut out = HashMap::new();
    for batch in open_columns(file, path, &["session_id", "parent_session_id", "harness"])? {
        let batch = batch?;
        let id = column::<StringArray>(&batch, path, "session_id", "string")?;
        let parent = column::<StringArray>(&batch, path, "parent_session_id", "string")?;
        let harness = column::<StringArray>(&batch, path, "harness", "string")?;
        for i in 0..batch.num_rows() {
            if id.is_null(i) {
                return Err(bad(path, "null session_id"));
            }
            let info = SessionInfo {
                parent: parent.is_valid(i).then(|| parent.value(i).to_string()),
                harness: harness.is_valid(i).then(|| harness.value(i).to_string()),
            };
            if out.insert(id.value(i).to_string(), info).is_some() {
                return Err(bad(path, format!("session_id {} repeats", id.value(i))));
            }
        }
    }
    Ok(out)
}

/// Read `requests.parquet`, checking the chaining as it goes.
fn read_requests(
    file: File,
    path: &Path,
    blocks_per_chunk: usize,
    summary: &mut FreeInferenceSummary,
) -> Result<Rows, Error> {
    let reader = open_columns(
        file,
        path,
        &[
            "session_id",
            "step",
            "start_ms",
            "completion_tokens",
            "role_tokens",
            "block_ids",
        ],
    )?;
    let mut out = Rows::default();
    let mut session_index: HashMap<String, u32> = HashMap::new();
    let mut keys: HashSet<(u32, i32)> = HashSet::new();
    let mut chain = ChainCheck::default();
    // Last block id of a full chunk -> index, in file order.
    let mut ends: HashMap<i64, usize> = HashMap::new();
    let mut prev_start = None;
    for batch in reader {
        let batch = batch?;
        let session = column::<StringArray>(&batch, path, "session_id", "string")?;
        let step = column::<Int32Array>(&batch, path, "step", "int32")?;
        let start = column::<Int64Array>(&batch, path, "start_ms", "int64")?;
        let completion = column::<Int64Array>(&batch, path, "completion_tokens", "int64")?;
        let roles = column::<StructArray>(&batch, path, "role_tokens", "a struct")?;
        let role_fields = ROLE_TOKEN_FIELDS
            .iter()
            .map(|&f| {
                let c = roles
                    .column_by_name(f)
                    .ok_or_else(|| bad(path, format!("role_tokens has no {f} field")))?;
                c.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    bad(
                        path,
                        format!("role_tokens.{f} is {}, not int64", c.data_type()),
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let blocks = column::<LargeListArray>(&batch, path, "block_ids", "large_list<int64>")?;
        let block_values = blocks
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| bad(path, "block_ids elements are not int64"))?;
        let offsets = blocks.value_offsets();

        for i in 0..batch.num_rows() {
            let row_no = out.rows.len();
            let err = |msg: String| bad(path, format!("row {row_no}: {msg}"));
            for (name, null) in [
                ("session_id", session.is_null(i)),
                ("step", step.is_null(i)),
                ("start_ms", start.is_null(i)),
                ("block_ids", blocks.is_null(i)),
            ] {
                if null {
                    return Err(err(format!("null {name}")));
                }
            }
            let name = session.value(i);
            let s = match session_index.get(name) {
                Some(&s) => s,
                None => {
                    let s = u32::try_from(out.names.len())
                        .map_err(|_| err("more than 2^32 sessions".into()))?;
                    session_index.insert(name.to_string(), s);
                    out.names.push(name.to_string());
                    s
                }
            };
            let step_v = step.value(i);
            if !keys.insert((s, step_v)) {
                return Err(err(format!("session {name} step {step_v} repeats")));
            }
            let start_ms = start.value(i);
            if start_ms.checked_mul(1_000_000).is_none() {
                return Err(err(format!("start_ms {start_ms} out of range")));
            }
            if prev_start.is_some_and(|p| start_ms < p) {
                summary.rows_out_of_order += 1;
            }
            prev_start = Some(start_ms);

            let output_tokens = if completion.is_null(i) {
                summary.completion_tokens_null += 1;
                0
            } else {
                let v = completion.value(i);
                u32::try_from(v).map_err(|_| {
                    err(format!(
                        "completion_tokens {v} is not in the output_tokens column's u32 range"
                    ))
                })?
            };

            let mut input: i64 = 0;
            let mut any_null = roles.is_null(i);
            if !roles.is_null(i) {
                for (f, c) in ROLE_TOKEN_FIELDS.iter().zip(&role_fields) {
                    if c.is_null(i) {
                        any_null = true;
                        continue;
                    }
                    let v = c.value(i);
                    if v < 0 {
                        return Err(err(format!("negative role_tokens.{f} {v}")));
                    }
                    input = input.saturating_add(v);
                }
            }
            summary.role_tokens_null += u64::from(any_null);
            let input_tokens = u32::try_from(input).map_err(|_| {
                err(format!(
                    "role_tokens sum {input} exceeds the input_tokens column's u32 range"
                ))
            })?;

            let row_blocks = &block_values.values()[offsets[i] as usize..offsets[i + 1] as usize];
            let n = row_blocks.len() as u64;
            let full = n * SOURCE_BLOCK_TOKENS;
            if !(full..full + SOURCE_BLOCK_TOKENS).contains(&u64::from(input_tokens)) {
                summary.input_not_matching_blocks += 1;
            }
            if block_values.null_count() > 0
                && (offsets[i]..offsets[i + 1]).any(|j| block_values.is_null(j as usize))
            {
                return Err(err("null block id".into()));
            }
            let row_u32 = u32::try_from(row_no).map_err(|_| err("more than 2^32 rows".into()))?;
            chain.row(row_u32, row_blocks);

            let chunk_start = out.chunk_ends.len();
            for c in row_blocks.chunks_exact(blocks_per_chunk) {
                let end = *c.last().expect("blocks_per_chunk > 0");
                let next = ends.len();
                let i = *ends.entry(end).or_insert(next);
                out.chunk_ends
                    .push(u32::try_from(i).map_err(|_| err("more than 2^32 chunks".into()))?);
            }
            out.rows.push(Row {
                start_ms,
                session: s,
                step: step_v,
                input_tokens,
                output_tokens,
                chunk_start,
                chunk_len: (out.chunk_ends.len() - chunk_start) as u32,
            });
        }
    }
    out.distinct_ends = u32::try_from(ends.len()).expect("checked as each was added");
    summary.chain_position_conflicts = chain.position_conflicts;
    summary.chain_parent_conflicts = chain.parent_conflicts;
    summary.blocks_repeated_in_request = chain.repeated_in_request;
    Ok(out)
}

/// Arrival order: indices of `rows` sorted by `start_ms`, then session name,
/// then step.
fn arrival_order(rows: &Rows) -> Vec<usize> {
    let mut order: Vec<usize> = (0..rows.rows.len()).collect();
    order.sort_by(|&a, &b| {
        let (ra, rb) = (&rows.rows[a], &rows.rows[b]);
        ra.start_ms
            .cmp(&rb.start_ms)
            .then_with(|| rows.names[ra.session as usize].cmp(&rows.names[rb.session as usize]))
            .then_with(|| ra.step.cmp(&rb.step))
    });
    order
}

/// For each session name, the name whose dense id its requests get: itself,
/// or with `Root` the top of its parent chain.
fn session_groups(
    names: &[String],
    sessions: Option<&HashMap<String, SessionInfo>>,
    mode: SubagentSessions,
    path: &Path,
    summary: &mut FreeInferenceSummary,
) -> Result<Vec<u32>, Error> {
    let index: HashMap<&str, u32> = names
        .iter()
        .enumerate()
        .map(|(i, n)| (n.as_str(), i as u32))
        .collect();
    // Roots that are not in the requests file get indices past `names`.
    let mut extra: HashMap<String, u32> = HashMap::new();
    let mut out = Vec::with_capacity(names.len());
    for (i, name) in names.iter().enumerate() {
        let (Some(sessions), SubagentSessions::Root) = (sessions, mode) else {
            out.push(i as u32);
            continue;
        };
        let mut cur = name.as_str();
        let mut visited = HashSet::new();
        loop {
            if !visited.insert(cur) {
                return Err(bad(
                    path,
                    format!("parent_session_id chain from {name} has a cycle"),
                ));
            }
            let Some(info) = sessions.get(cur) else {
                // The requests file's own sessions are counted elsewhere.
                if cur != name {
                    summary.parent_missing += 1;
                }
                break;
            };
            match &info.parent {
                Some(p) => cur = p,
                None => break,
            }
        }
        let group = match index.get(cur) {
            Some(&g) => g,
            None => {
                let next = (names.len() + extra.len()) as u32;
                *extra.entry(cur.to_string()).or_insert(next)
            }
        };
        out.push(group);
    }
    Ok(out)
}

/// SHA-256 of an open file, read from the start; leaves it at the start.
fn sha256_of(file: &mut File) -> Result<String, Error> {
    let mut hasher = Sha256::new();
    file.seek(SeekFrom::Start(0))?;
    std::io::copy(file, &mut hasher)?;
    file.seek(SeekFrom::Start(0))?;
    Ok(hex(&hasher.finalize()))
}

// ---------------------------------------------------------------------------
// Conversion
// ---------------------------------------------------------------------------

/// Convert a week's FreeInference `requests.parquet` into a request trace.
/// See the [module documentation](self).
pub fn convert_freeinference(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    opts: &FreeInferenceOptions,
    batch_size: usize,
) -> Result<FreeInferenceSummary, Error> {
    opts.validate()?;
    let input = input.as_ref();
    let output = output.as_ref();
    let (mut file, input_meta) = open_source(input, "freeinference")?;
    let sessions_path = match &opts.sessions {
        Some(p) => Some(p.clone()),
        None => {
            let beside = input.with_file_name("sessions.parquet");
            beside.is_file().then_some(beside)
        }
    };
    if opts.subagents == SubagentSessions::Root && sessions_path.is_none() {
        return Err(bad(
            input,
            "mapping subagent sessions to their root needs sessions.parquet, \
             which is not beside the input; name it with the sessions option",
        ));
    }
    let out = plan_output(input, &input_meta, output)?;
    let created = utc_now_iso8601();
    let chunk_tokens = u32::try_from(opts.chunk_tokens).expect("validated: at most 65536");
    let blocks_per_chunk = (opts.chunk_tokens / SOURCE_BLOCK_TOKENS) as usize;

    let write = || -> Result<FreeInferenceSummary, Error> {
        let mut summary = FreeInferenceSummary::default();
        let sha256 = sha256_of(&mut file)?;
        let sessions = match &sessions_path {
            Some(p) => Some((read_sessions(p)?, crate::sha256_file(p)?)),
            None => None,
        };
        let rows = read_requests(file, input, blocks_per_chunk, &mut summary)?;
        summary.source_sessions = rows.names.len() as u64;

        // Per-session counts from sessions.parquet.
        let mut requests_per_name = vec![0u64; rows.names.len()];
        for r in &rows.rows {
            requests_per_name[r.session as usize] += 1;
        }
        if let Some((info, _)) = &sessions {
            summary.sessions_file_read = true;
            for (name, &n) in rows.names.iter().zip(&requests_per_name) {
                let Some(s) = info.get(name) else {
                    summary.sessions_not_in_sessions_file += 1;
                    continue;
                };
                if s.parent.is_some() {
                    summary.subagent_sessions += 1;
                    summary.subagent_requests += n;
                }
                if s.harness.as_deref() == Some(SWE_BENCH_HARNESS) {
                    summary.swe_bench_sessions += 1;
                    summary.swe_bench_requests += n;
                }
            }
        }
        let groups = session_groups(
            &rows.names,
            sessions.as_ref().map(|(s, _)| s),
            opts.subagents,
            input,
            &mut summary,
        )?;

        let order = arrival_order(&rows);
        let mut writer = RequestWriter::create(out.target(), chunk_tokens, batch_size)?;
        // File-order chunk index -> chunk id, assigned in arrival order.
        let mut chunk_ids: Vec<u64> = vec![u64::MAX; rows.distinct_ends as usize];
        let mut distinct = 0u64;
        let mut session_ids: HashMap<u32, u64> = HashMap::new();
        let mut session_size: Vec<u64> = Vec::new();
        for (req_id, &i) in order.iter().enumerate() {
            let r = &rows.rows[i];
            let ends = &rows.chunk_ends[r.chunk_start..r.chunk_start + r.chunk_len as usize];
            let chunks: Vec<u64> = ends
                .iter()
                .map(|&e| {
                    let id = &mut chunk_ids[e as usize];
                    if *id == u64::MAX {
                        *id = distinct;
                        distinct += 1;
                    }
                    *id
                })
                .collect();
            let group = groups[r.session as usize];
            let next = session_ids.len() as u64;
            let session = *session_ids.entry(group).or_insert(next);
            if session == next {
                session_size.push(0);
            }
            session_size[session as usize] += 1;
            summary.requests += 1;
            summary.chunks += chunks.len() as u64;
            summary.requests_without_chunks += u64::from(chunks.is_empty());
            let mut request = Request::new(
                r.start_ms * 1_000_000,
                req_id as u64,
                r.input_tokens,
                r.output_tokens,
                chunks,
            );
            request.session_id = Some(session);
            writer.write(&request)?;
        }
        summary.distinct_chunks = distinct;
        summary.sessions = session_size.len() as u64;
        summary.multi_request_sessions = session_size.iter().filter(|&&n| n > 1).count() as u64;

        let file_name = |p: &Path| {
            p.file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default()
        };
        let session_rule = match opts.subagents {
            SubagentSessions::Own => {
                "dense id per distinct session_id, in order of its first request in arrival \
                 order; subagent sessions keep their own"
            }
            SubagentSessions::Root => {
                "dense id per top-level session (the end of the parent_session_id chain in \
                 sessions.parquet), in order of its first request in arrival order; subagent \
                 sessions take their root's"
            }
        };
        let s = &summary;
        let mut meta: Vec<(&str, String)> = vec![
            ("kvtrace.created", created.clone()),
            ("kvtrace.source.format", "freeinference".into()),
            ("kvtrace.source.file", file_name(input)),
            ("kvtrace.source.sha256", sha256),
            ("kvtrace.source.url", DATASET_URL.into()),
            ("kvtrace.source.license", LICENSE.into()),
            ("kvtrace.source.attribution", ATTRIBUTION.into()),
            (
                "kvtrace.source.block_tokens",
                SOURCE_BLOCK_TOKENS.to_string(),
            ),
        ];
        if let (Some(p), Some((_, sha))) = (&sessions_path, &sessions) {
            meta.push(("kvtrace.source.sessions_file", file_name(p)));
            meta.push(("kvtrace.source.sessions_sha256", sha.clone()));
        }
        meta.extend([
            (
                "kvtrace.converter.timestamp",
                "start_ms x 10^6 ns".to_string(),
            ),
            (
                "kvtrace.converter.req_id",
                "index after sorting rows by (start_ms, session_id, step)".into(),
            ),
            (
                "kvtrace.converter.input_tokens",
                "sum of role_tokens fields (o200k tokens)".into(),
            ),
            (
                "kvtrace.converter.output_tokens",
                "completion_tokens, null as 0".into(),
            ),
            (
                "kvtrace.converter.chunk_id",
                "dense id per distinct last block id of a full chunk, in order of first \
                 appearance in arrival order"
                    .into(),
            ),
            (
                "kvtrace.converter.partial_chunks",
                "dropped (only full chunks are listed)".into(),
            ),
            ("kvtrace.converter.session_id", session_rule.into()),
            (
                "kvtrace.converter.subagents",
                opts.subagents.as_str().into(),
            ),
            (
                "kvtrace.converter.dropped_fields",
                "every requests.parquet column but session_id, step, start_ms, \
                 completion_tokens, role_tokens and block_ids"
                    .into(),
            ),
            ("kvtrace.requests", s.requests.to_string()),
            ("kvtrace.chunks", s.chunks.to_string()),
            ("kvtrace.converter.rows", s.requests.to_string()),
            (
                "kvtrace.converter.distinct_chunks",
                s.distinct_chunks.to_string(),
            ),
            (
                "kvtrace.converter.requests_without_chunks",
                s.requests_without_chunks.to_string(),
            ),
            ("kvtrace.converter.sessions", s.sessions.to_string()),
            (
                "kvtrace.converter.multi_request_sessions",
                s.multi_request_sessions.to_string(),
            ),
            (
                "kvtrace.converter.source_sessions",
                s.source_sessions.to_string(),
            ),
            (
                "kvtrace.converter.rows_out_of_order",
                s.rows_out_of_order.to_string(),
            ),
            (
                "kvtrace.converter.completion_tokens_null",
                s.completion_tokens_null.to_string(),
            ),
            (
                "kvtrace.converter.role_tokens_null",
                s.role_tokens_null.to_string(),
            ),
            (
                "kvtrace.converter.input_not_matching_blocks",
                s.input_not_matching_blocks.to_string(),
            ),
            (
                "kvtrace.converter.chaining_violations",
                s.chaining_violations().to_string(),
            ),
            (
                "kvtrace.converter.chain_position_conflicts",
                s.chain_position_conflicts.to_string(),
            ),
            (
                "kvtrace.converter.chain_parent_conflicts",
                s.chain_parent_conflicts.to_string(),
            ),
            (
                "kvtrace.converter.blocks_repeated_in_request",
                s.blocks_repeated_in_request.to_string(),
            ),
        ]);
        if s.sessions_file_read {
            meta.extend([
                (
                    "kvtrace.converter.subagent_sessions",
                    s.subagent_sessions.to_string(),
                ),
                (
                    "kvtrace.converter.subagent_requests",
                    s.subagent_requests.to_string(),
                ),
                (
                    "kvtrace.converter.swe_bench_sessions",
                    s.swe_bench_sessions.to_string(),
                ),
                (
                    "kvtrace.converter.swe_bench_requests",
                    s.swe_bench_requests.to_string(),
                ),
                (
                    "kvtrace.converter.sessions_not_in_sessions_file",
                    s.sessions_not_in_sessions_file.to_string(),
                ),
                (
                    "kvtrace.converter.parent_missing",
                    s.parent_missing.to_string(),
                ),
            ]);
        }
        for (k, v) in meta {
            writer.append_key_value_metadata(k, v)?;
        }
        if out.temp.is_some() {
            writer.finish_synced()?;
        } else {
            writer.finish()?;
        }
        Ok(summary)
    };
    match write().and_then(|s| out.commit().map(|()| s)) {
        Ok(s) => Ok(s),
        Err(e) => {
            out.discard();
            Err(e)
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Builder, LargeListBuilder};
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use parquet::arrow::ArrowWriter;

    use super::*;
    use crate::format::RequestReader;

    /// A `requests.parquet` row.
    #[derive(Clone)]
    struct Src {
        session: &'static str,
        step: i32,
        start_ms: i64,
        completion: Option<i64>,
        /// `role_tokens`; `None` for a null struct.
        roles: Option<[Option<i64>; 5]>,
        blocks: Vec<i64>,
    }

    /// A row whose role_tokens put all of 16 × len(blocks) + `partial`
    /// tokens in `user`.
    fn src(session: &'static str, step: i32, start_ms: i64, blocks: &[i64]) -> Src {
        Src {
            session,
            step,
            start_ms,
            completion: Some(7),
            roles: Some([
                Some(0),
                Some(16 * blocks.len() as i64),
                Some(0),
                Some(0),
                Some(0),
            ]),
            blocks: blocks.to_vec(),
        }
    }

    fn role_fields() -> Fields {
        ROLE_TOKEN_FIELDS
            .iter()
            .map(|f| Field::new(*f, DataType::Int64, true))
            .collect()
    }

    /// Write `rows` with the release's column types (`release/schema.py`),
    /// plus a column the converter does not read.
    fn write_requests(path: &Path, rows: &[Src]) {
        let mut blocks = LargeListBuilder::new(Int64Builder::new());
        for r in rows {
            blocks.values().append_slice(&r.blocks);
            blocks.append(true);
        }
        let roles: Vec<ArrayRef> = (0..5)
            .map(|f| {
                Arc::new(Int64Array::from(
                    rows.iter()
                        .map(|r| r.roles.and_then(|x| x[f]))
                        .collect::<Vec<_>>(),
                )) as ArrayRef
            })
            .collect();
        let validity = rows.iter().map(|r| r.roles.is_some()).collect::<Vec<_>>();
        let roles = StructArray::new(role_fields(), roles, Some(validity.into()));
        let blocks = blocks.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("session_id", DataType::Utf8, true),
            Field::new("step", DataType::Int32, true),
            Field::new("start_ms", DataType::Int64, true),
            Field::new("prompt_tokens", DataType::Int64, true),
            Field::new("completion_tokens", DataType::Int64, true),
            Field::new("role_tokens", roles.data_type().clone(), true),
            Field::new("block_ids", blocks.data_type().clone(), true),
        ]));
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.session).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.step).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.start_ms).collect::<Vec<_>>(),
            )),
            // prompt_tokens: deliberately unlike input_tokens.
            Arc::new(Int64Array::from(vec![999_999; rows.len()])),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.completion).collect::<Vec<_>>(),
            )),
            Arc::new(roles),
            Arc::new(blocks),
        ];
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    /// Write a `sessions.parquet`: (session_id, parent_session_id, harness).
    fn write_sessions(path: &Path, rows: &[(&str, Option<&str>, &str)]) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("session_id", DataType::Utf8, true),
            Field::new("user_id", DataType::Utf8, true),
            Field::new("harness", DataType::Utf8, true),
            Field::new("parent_session_id", DataType::Utf8, true),
        ]));
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["u"; rows.len()])),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
        ];
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    struct Converted {
        summary: FreeInferenceSummary,
        rows: Vec<Request>,
        meta: std::collections::BTreeMap<String, String>,
        _dir: tempfile::TempDir,
    }

    fn convert_with(
        rows: &[Src],
        sessions: Option<&[(&str, Option<&str>, &str)]>,
        opts: FreeInferenceOptions,
    ) -> Result<Converted, Error> {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("requests.parquet");
        write_requests(&input, rows);
        if let Some(s) = sessions {
            write_sessions(&dir.path().join("sessions.parquet"), s);
        }
        let out = dir.path().join("out.parquet");
        let summary = convert_freeinference(&input, &out, &opts, 2)?;
        crate::format::assert_unfiltered_file(&out);
        let reader = RequestReader::open(&out).unwrap();
        let meta = reader.metadata().clone();
        let rows = reader.collect::<Result<_, _>>().unwrap();
        Ok(Converted {
            summary,
            rows,
            meta,
            _dir: dir,
        })
    }

    fn convert(rows: &[Src], chunk_tokens: u64) -> Converted {
        let opts = FreeInferenceOptions {
            chunk_tokens,
            ..Default::default()
        };
        convert_with(rows, None, opts).unwrap()
    }

    #[test]
    fn fields_map_to_columns() {
        let mut a = src("a", 0, 1_781_248_119_573, &[1, 2, 3]);
        // 3 blocks and 5 tokens of a partial block, spread over the roles.
        a.roles = Some([Some(20), Some(10), Some(3), Some(4), Some(16)]);
        a.completion = Some(251);
        let mut b = src("a", 1, 1_781_248_137_337, &[1, 2, 3, 4]);
        b.completion = None;
        // A null role field counts as 0: 64 - 5 = 59 tokens are left.
        b.roles = Some([Some(5), None, Some(59), Some(0), Some(0)]);
        let c = convert(&[a, b], 16);
        let got: Vec<_> = c
            .rows
            .iter()
            .map(|r| (r.timestamp, r.input_tokens, r.output_tokens))
            .collect();
        assert_eq!(
            got,
            [
                (1_781_248_119_573_000_000, 53, 251),
                (1_781_248_137_337_000_000, 64, 0),
            ]
        );
        let s = &c.summary;
        assert_eq!((s.completion_tokens_null, s.role_tokens_null), (1, 1));
        assert_eq!(s.input_not_matching_blocks, 0);

        // A null struct counts as 0 tokens, which no longer matches the blocks.
        let mut d = src("a", 0, 0, &[1]);
        d.roles = None;
        let mut e = src("b", 0, 0, &[9]);
        // 16 tokens short of the blocks.
        e.roles = Some([Some(0); 5]);
        let mut f = src("c", 0, 0, &[8]);
        f.roles = Some([Some(32), Some(0), Some(0), Some(0), Some(0)]);
        let c = convert(&[d, e, f], 16);
        assert_eq!(c.rows[0].input_tokens, 0);
        assert_eq!(c.summary.role_tokens_null, 1);
        assert_eq!(c.summary.input_not_matching_blocks, 3);
    }

    #[test]
    fn rows_are_sorted_into_arrival_order() {
        // File order is by session and step, as in the release.
        let rows = [
            src("b", 0, 100, &[]),
            src("b", 1, 300, &[]),
            src("b", 2, 300, &[]),
            src("a", 0, 200, &[]),
            src("a", 1, 300, &[]),
            src("c", 0, 50, &[]),
        ];
        let c = convert(&rows, 16);
        let got: Vec<_> = c
            .rows
            .iter()
            .map(|r| (r.req_id, r.timestamp / 1_000_000, r.session_id))
            .collect();
        // Ties at 300 ms: session "a" before "b", then b's step 1 before 2.
        // Sessions are numbered by first arrival: c, b, a.
        assert_eq!(
            got,
            [
                (0, 50, Some(0)),
                (1, 100, Some(1)),
                (2, 200, Some(2)),
                (3, 300, Some(2)),
                (4, 300, Some(1)),
                (5, 300, Some(1)),
            ]
        );
        // a's step 0 at 200 after b's step 2 at 300, and c after a.
        assert_eq!(c.summary.rows_out_of_order, 2);
        assert_eq!(c.meta["kvtrace.converter.rows_out_of_order"], "2");
    }

    #[test]
    fn ties_sort_by_step_not_file_order() {
        let rows = [
            src("a", 2, 10, &[]),
            src("a", 1, 10, &[]),
            src("a", 0, 10, &[]),
        ];
        let c = convert(&rows, 16);
        let got: Vec<_> = c.rows.iter().map(|r| r.req_id).collect();
        assert_eq!(got, [0, 1, 2]);
        // Steps 0, 1, 2 in arrival order: the inputs grow with no blocks, so
        // tell them apart by the file's distinct completion counts.
        let mut rows = rows.to_vec();
        for (i, r) in rows.iter_mut().enumerate() {
            r.completion = Some(i as i64);
        }
        let c = convert(&rows, 16);
        let got: Vec<_> = c.rows.iter().map(|r| r.output_tokens).collect();
        assert_eq!(got, [2, 1, 0]);
    }

    #[test]
    fn chunks_are_the_last_block_of_each_full_group() {
        // Two blocks per chunk. Chained ids: a block id names its prefix.
        // Session "x" arrives first but is second in the file, so its chunks
        // get the first ids.
        let rows = [
            // 5 blocks: chunks end at blocks 11 and 13; block 14 is partial.
            src("y", 0, 200, &[10, 11, 12, 13, 14]),
            // Shares y's first chunk, then diverges.
            src("y", 1, 300, &[10, 11, 22, 23]),
            src("x", 0, 100, &[30, 31, 32, 33]),
            // One block: no full chunk.
            src("x", 1, 400, &[30]),
        ];
        let c = convert(&rows, 32);
        let chunks: Vec<_> = c.rows.iter().map(|r| r.chunks.clone()).collect();
        assert_eq!(chunks, [vec![0, 1], vec![2, 3], vec![2, 4], vec![]]);
        let s = &c.summary;
        assert_eq!(
            (s.chunks, s.distinct_chunks, s.requests_without_chunks),
            (6, 5, 1)
        );
        assert_eq!(s.chaining_violations(), 0);
        // At 16 tokens every block is a chunk.
        let c = convert(&rows, 16);
        assert_eq!(c.rows[1].chunks, [4, 5, 6, 7, 8]);
        assert_eq!(c.summary.distinct_chunks, 11);
        // At 48 tokens: only the 5-block row has a full chunk.
        let c = convert(&rows, 48);
        let chunks: Vec<_> = c.rows.iter().map(|r| r.chunks.clone()).collect();
        assert_eq!(chunks, [vec![0], vec![1], vec![2], vec![]]);
    }

    #[test]
    fn chaining_violations_are_counted() {
        let rows = [
            src("a", 0, 0, &[1, 2, 3]),
            // 2 at position 0: a position conflict.
            src("b", 0, 1, &[2]),
            // 3 at position 2 after 9, not 2: a parent conflict.
            src("c", 0, 2, &[1, 9, 3]),
            // 5 twice in one request: a repeat, and a position conflict.
            src("d", 0, 3, &[5, 5]),
            // The same prefix again: no conflict.
            src("e", 0, 4, &[1, 2, 3]),
        ];
        let c = convert(&rows, 16);
        let s = &c.summary;
        assert_eq!(
            (
                s.chain_position_conflicts,
                s.chain_parent_conflicts,
                s.blocks_repeated_in_request
            ),
            (2, 1, 1)
        );
        assert_eq!(s.chaining_violations(), 3);
        assert_eq!(c.meta["kvtrace.converter.chaining_violations"], "3");
        assert_eq!(c.meta["kvtrace.converter.chain_position_conflicts"], "2");
        assert_eq!(c.meta["kvtrace.converter.chain_parent_conflicts"], "1");
        assert_eq!(c.meta["kvtrace.converter.blocks_repeated_in_request"], "1");
    }

    /// Rows for the session tests: root r spawns s1, which spawns s2; t is
    /// another top-level session; s2 arrives first.
    fn session_rows() -> Vec<Src> {
        vec![
            src("r", 0, 20, &[]),
            src("r", 1, 50, &[]),
            src("s1", 0, 30, &[]),
            src("s2", 0, 10, &[]),
            src("t", 0, 40, &[]),
            src("u", 0, 60, &[]),
        ]
    }

    const SESSIONS: &[(&str, Option<&str>, &str)] = &[
        ("r", None, "opencode"),
        ("s1", Some("r"), "opencode"),
        ("s2", Some("s1"), "opencode"),
        ("t", None, SWE_BENCH_HARNESS),
        // u is not in sessions.parquet. v spawned from a session that is not.
        ("v", Some("gone"), "pi"),
    ];

    fn sessions_of(c: &Converted) -> Vec<(i64, Option<u64>)> {
        c.rows
            .iter()
            .map(|r| (r.timestamp / 1_000_000, r.session_id))
            .collect()
    }

    #[test]
    fn subagents_keep_their_own_session_by_default() {
        let c = convert_with(&session_rows(), Some(SESSIONS), Default::default()).unwrap();
        assert_eq!(
            sessions_of(&c),
            [
                (10, Some(0)),
                (20, Some(1)),
                (30, Some(2)),
                (40, Some(3)),
                (50, Some(1)),
                (60, Some(4)),
            ]
        );
        let s = &c.summary;
        assert!(s.sessions_file_read);
        assert_eq!(
            (s.sessions, s.multi_request_sessions, s.source_sessions),
            (5, 1, 5)
        );
        assert_eq!((s.subagent_sessions, s.subagent_requests), (2, 2));
        assert_eq!((s.swe_bench_sessions, s.swe_bench_requests), (1, 1));
        assert_eq!(s.sessions_not_in_sessions_file, 1);
        assert_eq!(c.meta["kvtrace.converter.subagents"], "own");
        assert_eq!(c.meta["kvtrace.converter.subagent_sessions"], "2");
        assert_eq!(c.meta["kvtrace.converter.swe_bench_requests"], "1");
        assert_eq!(c.meta["kvtrace.source.sessions_file"], "sessions.parquet");
        assert_eq!(c.meta["kvtrace.source.sessions_sha256"].len(), 64);
        assert!(c.meta["kvtrace.converter.session_id"].contains("keep their own"));
    }

    #[test]
    fn subagents_can_take_their_root_session() {
        let opts = FreeInferenceOptions {
            subagents: SubagentSessions::Root,
            ..Default::default()
        };
        let c = convert_with(&session_rows(), Some(SESSIONS), opts.clone()).unwrap();
        // s2 -> s1 -> r: all three are session 0, numbered at s2's arrival.
        assert_eq!(
            sessions_of(&c),
            [
                (10, Some(0)),
                (20, Some(0)),
                (30, Some(0)),
                (40, Some(1)),
                (50, Some(0)),
                (60, Some(2)),
            ]
        );
        assert_eq!((c.summary.sessions, c.summary.parent_missing), (3, 0));
        assert_eq!(c.meta["kvtrace.converter.subagents"], "root");

        // A chain that leaves sessions.parquet ends at the missing parent;
        // two sessions sharing that parent share a session.
        let rows = [
            src("v", 0, 1, &[]),
            src("w", 0, 2, &[]),
            src("x", 0, 3, &[]),
        ];
        let sessions = [
            ("v", Some("gone"), "pi"),
            ("w", Some("gone"), "pi"),
            ("x", None, "pi"),
        ];
        let c = convert_with(&rows, Some(&sessions), opts.clone()).unwrap();
        assert_eq!(sessions_of(&c), [(1, Some(0)), (2, Some(0)), (3, Some(1))]);
        assert_eq!(c.summary.parent_missing, 2);

        // A cycle is an error.
        let sessions = [("v", Some("w"), "pi"), ("w", Some("v"), "pi")];
        let err = convert_with(&rows, Some(&sessions), opts.clone())
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("cycle"), "{err}");

        // Root needs sessions.parquet.
        let err = convert_with(&rows, None, opts).err().unwrap().to_string();
        assert!(err.contains("needs sessions.parquet"), "{err}");
    }

    #[test]
    fn without_sessions_file_nothing_is_counted() {
        let c = convert(&session_rows(), 16);
        assert!(!c.summary.sessions_file_read);
        assert_eq!(c.summary.sessions, 5);
        assert!(!c.meta.contains_key("kvtrace.source.sessions_sha256"));
        assert!(!c.meta.contains_key("kvtrace.converter.subagent_sessions"));
    }

    #[test]
    fn rows_are_validated() {
        let err = |rows: &[Src]| {
            let dir = tempfile::tempdir().unwrap();
            let input = dir.path().join("requests.parquet");
            write_requests(&input, rows);
            let out = dir.path().join("out.parquet");
            let e = convert_freeinference(&input, &out, &Default::default(), 2)
                .unwrap_err()
                .to_string();
            assert!(!out.exists());
            e
        };
        let e = err(&[src("a", 0, 0, &[]), src("a", 0, 1, &[])]);
        assert!(e.contains("row 1: session a step 0 repeats"), "{e}");
        let mut r = src("a", 0, 0, &[]);
        r.completion = Some(-1);
        assert!(err(&[r]).contains("completion_tokens -1"));
        let mut r = src("a", 0, 0, &[]);
        r.roles = Some([Some(-3), Some(0), Some(0), Some(0), Some(0)]);
        assert!(err(&[r]).contains("negative role_tokens.system"));
        let r = src("a", 0, i64::MAX / 1000, &[]);
        assert!(err(&[r]).contains("start_ms"));
    }

    #[test]
    fn wrong_column_types_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("requests.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("session_id", DataType::Utf8, true),
            Field::new("step", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(Int64Array::from(vec![0])),
            ],
        )
        .unwrap();
        let mut w = ArrowWriter::try_new(File::create(&input).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let out = dir.path().join("out.parquet");
        let e = convert_freeinference(&input, &out, &Default::default(), 2)
            .unwrap_err()
            .to_string();
        assert!(e.contains("no start_ms column"), "{e}");
        assert!(!out.exists());
        // A column of the wrong type names it and both types.
        let e = column::<Int32Array>(&batch, &input, "step", "int32")
            .err()
            .unwrap()
            .to_string();
        assert!(e.contains("column step is Int64, not int32"), "{e}");
    }

    #[test]
    fn options_are_validated() {
        for (c, ok) in [
            (0, false),
            (8, false),
            (24, false),
            (16, true),
            (256, true),
            (MAX_CHUNK_TOKENS, true),
            (MAX_CHUNK_TOKENS + 16, false),
        ] {
            let opts = FreeInferenceOptions {
                chunk_tokens: c,
                ..Default::default()
            };
            assert_eq!(opts.validate().is_ok(), ok, "chunk_tokens {c}");
        }
    }

    #[test]
    fn footer_records_source_license_and_counts() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("requests.parquet");
        write_requests(
            &input,
            &[src("a", 0, 5, &[1, 2]), src("a", 1, 6, &[1, 2, 3])],
        );
        let out = dir.path().join("w.parquet");
        convert_freeinference(&input, &out, &Default::default(), 2).unwrap();
        let reader = RequestReader::open(&out).unwrap();
        assert_eq!(reader.chunk_tokens(), 256);
        let meta = reader.metadata();
        let sha = crate::sha256_hex(&std::fs::read(&input).unwrap());
        for (k, v) in [
            ("kvtrace.format", "requests"),
            ("kvtrace.chunk_tokens", "256"),
            ("kvtrace.source.format", "freeinference"),
            ("kvtrace.source.file", "requests.parquet"),
            ("kvtrace.source.sha256", sha.as_str()),
            ("kvtrace.source.url", DATASET_URL),
            ("kvtrace.source.license", LICENSE),
            ("kvtrace.source.attribution", ATTRIBUTION),
            ("kvtrace.source.block_tokens", "16"),
            ("kvtrace.requests", "2"),
            ("kvtrace.chunks", "0"),
            ("kvtrace.converter.rows", "2"),
            ("kvtrace.converter.requests_without_chunks", "2"),
            ("kvtrace.converter.completion_tokens_null", "0"),
            ("kvtrace.converter.role_tokens_null", "0"),
            ("kvtrace.converter.input_not_matching_blocks", "0"),
            ("kvtrace.converter.chaining_violations", "0"),
            ("kvtrace.converter.sessions", "1"),
            ("kvtrace.converter.subagents", "own"),
        ] {
            assert_eq!(meta.get(k).map(String::as_str), Some(v), "{k}");
        }
        assert!(meta["kvtrace.source.license"].starts_with("CC BY 4.0"));
        assert!(meta["kvtrace.source.attribution"].contains("2612.11778"));
    }
}
