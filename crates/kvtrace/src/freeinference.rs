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
const READ_BATCH_SIZE: usize = 8192;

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
    /// The last block id of each full chunk of each row, flattened.
    chunk_ends: Vec<i64>,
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
            out.chunk_ends.extend(
                row_blocks
                    .chunks_exact(blocks_per_chunk)
                    .map(|c| *c.last().expect("blocks_per_chunk > 0")),
            );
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
        let mut chunk_ids: HashMap<i64, u64> = HashMap::new();
        let mut session_ids: HashMap<u32, u64> = HashMap::new();
        let mut session_size: Vec<u64> = Vec::new();
        for (req_id, &i) in order.iter().enumerate() {
            let r = &rows.rows[i];
            let ends = &rows.chunk_ends[r.chunk_start..r.chunk_start + r.chunk_len as usize];
            let chunks: Vec<u64> = ends
                .iter()
                .map(|&b| {
                    let next = chunk_ids.len() as u64;
                    *chunk_ids.entry(b).or_insert(next)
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
        summary.distinct_chunks = chunk_ids.len() as u64;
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
