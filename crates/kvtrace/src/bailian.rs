//! Conversion of the public Qwen-Bailian usage traces into a request trace
//! ([`crate::format`]).
//!
//! The traces (alibaba-edu/qwen-bailian-usagetraces-anon) are JSON lines, one
//! inference request per line:
//!
//! ```text
//! {"chat_id": 7, "parent_chat_id": 2, "timestamp": 61.25, "input_length": 791,
//!  "output_length": 532, "type": "text", "turn": 2, "hash_ids": [0, 1, 2, ...]}
//! ```
//!
//! `timestamp` is in seconds from the start of the trace, and each entry of
//! `hash_ids` names one 16-token block of the prompt. `type` and `turn` are
//! not carried into the request trace. Lines must be in non-decreasing
//! `timestamp` order, since a request trace is in arrival order; an earlier
//! timestamp is an error naming the line.
//!
//! # Chunk ids
//!
//! In two of the four published files (`qwen_traceA`, `qwen_traceB`) a hash
//! id names a block's content alone: the same id follows different blocks
//! in different requests, and can appear twice in one request. Equal ids
//! therefore do not imply an equal prefix, and a chunk's KV values depend on
//! every token before it. The converter keys each chunk on its whole prefix
//! instead: chunk `k` of a request is identified by the pair (id of chunk
//! `k - 1`, the block ids of chunk `k`), chunk 0 pairing with a reserved
//! value that no chunk id takes, and each distinct pair gets the next id from
//! 0, in order of first appearance. Two requests share a chunk id exactly when their block
//! ids agree from the start of the prompt through the end of that chunk.
//! The ids are dense, so they fit the 48 bits an object id has for a chunk.
//!
//! # Chunks
//!
//! A chunk is `chunk_tokens / 16` consecutive blocks (default 256 tokens,
//! LMCache v0.5.5 `lmcache/v1/config.py:90`); `chunk_tokens` must be a
//! multiple of 16. Only full chunks are kept, matching LMCache's default
//! `save_unfull_chunk = False`. The last block holds
//! `input_length - 16 * (n - 1)` tokens for `n` ids, clamped to `1..=16`
//! because `input_length` and `hash_ids` can disagree; the two cases are
//! counted as in [`crate::mooncake`] (`input_beyond_blocks`,
//! `input_short_of_blocks`). In the four published files they agree on every
//! line. Every block of a full chunk is itself full, so a partial last block
//! never contributes to a chunk id.
//!
//! # Sessions
//!
//! `chat_id` names one request. `parent_chat_id` names the request this one
//! continues, or is -1. A request's `session_id` is the `req_id` of the
//! first request of its `parent_chat_id` chain, so every request of one
//! conversation has the same `session_id`, and a request with no parent has
//! its own `req_id`. A parent that is not an earlier line of the file (the
//! trace window can cut a conversation) starts a new session at the request
//! that names it; such requests are counted in
//! `kvtrace.converter.parent_missing`. A `chat_id` that repeats is an error.
//!
//! `req_id` is the request's 0-based index among the non-empty input lines.
//!
//! # Input and output
//!
//! The input is read once, but it must be an uncompressed regular file:
//! directories, pipes and `.zst`/`.zstd`/`.gz` files are rejected. Its
//! SHA-256 is recorded. Output handling (refusals, symlinks, the temporary
//! file) is described on [`plan_output`].

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde::Deserialize;

use crate::format::{Request, RequestWriter};
use crate::output::plan_output;
use crate::source::{open_jsonl, HashingReader};
use crate::{utc_now_iso8601, Error};

/// Tokens per Qwen-Bailian `hash_ids` block.
pub const SOURCE_BLOCK_TOKENS: u64 = 16;

/// Largest `chunk_tokens` accepted: 4096 blocks. `cachesim kv expand`
/// refuses an object larger than `u32::MAX` bytes, which a chunk this long
/// reaches at 65,536 KV bytes per token.
pub const MAX_CHUNK_TOKENS: u64 = SOURCE_BLOCK_TOKENS * 4096;

/// Settings for [`convert_bailian`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BailianOptions {
    /// Tokens per chunk; a multiple of [`SOURCE_BLOCK_TOKENS`], at most
    /// [`MAX_CHUNK_TOKENS`].
    pub chunk_tokens: u64,
}

impl Default for BailianOptions {
    /// 256-token chunks.
    fn default() -> Self {
        Self { chunk_tokens: 256 }
    }
}

impl BailianOptions {
    fn validate(&self) -> Result<(), Error> {
        let c = self.chunk_tokens;
        if c == 0 || !c.is_multiple_of(SOURCE_BLOCK_TOKENS) || c > MAX_CHUNK_TOKENS {
            return Err(Error::InvalidFormat(format!(
                "bailian: chunk tokens ({c}) must be a positive multiple of the \
                 {SOURCE_BLOCK_TOKENS}-token source block, at most {MAX_CHUNK_TOKENS}"
            )));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct BailianRecord {
    chat_id: i64,
    parent_chat_id: i64,
    timestamp: f64,
    input_length: i64,
    output_length: i64,
    hash_ids: Vec<u64>,
}

/// How a request's `input_length` relates to its `hash_ids`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Agreement {
    /// `16 * (n - 1) < input_length <= 16 * n`.
    Agrees,
    /// `input_length > 16 * n`.
    Beyond,
    /// `input_length < 16 * (n - 1) + 1`.
    Short,
}

/// One parsed line, before chunk ids and session are assigned.
struct Parsed {
    chat_id: i64,
    /// `None` for -1.
    parent: Option<i64>,
    timestamp: i64,
    input_tokens: u32,
    output_tokens: u32,
    hash_ids: Vec<u64>,
    /// Number of full chunks.
    full_chunks: usize,
    agreement: Agreement,
}

fn parse_line(line: &str, lineno: usize, chunk_tokens: u64) -> Result<Parsed, Error> {
    let err = |msg: String| Error::InvalidFormat(format!("bailian line {lineno}: {msg}"));
    let r: BailianRecord = serde_json::from_str(line).map_err(|e| err(e.to_string()))?;
    if r.input_length < 0 {
        return Err(err(format!("negative input_length {}", r.input_length)));
    }
    let input_tokens = u32::try_from(r.input_length).map_err(|_| {
        err(format!(
            "input_length {} exceeds the input_tokens column's u32 range",
            r.input_length
        ))
    })?;
    let output_tokens = u32::try_from(r.output_length).map_err(|_| {
        err(format!(
            "output_length {} is not in the output_tokens column's u32 range",
            r.output_length
        ))
    })?;
    if r.chat_id < 0 {
        return Err(err(format!("negative chat_id {}", r.chat_id)));
    }
    let parent = match r.parent_chat_id {
        -1 => None,
        p if p < 0 => return Err(err(format!("parent_chat_id {p} is neither -1 nor an id"))),
        p => Some(p),
    };
    let ns = r.timestamp * 1e9;
    // i64::MAX as f64 rounds up to 2^63, so `<` keeps the cast in range.
    if !ns.is_finite() || ns.abs() >= i64::MAX as f64 {
        return Err(err(format!("timestamp {} s out of range", r.timestamp)));
    }
    let timestamp = ns.round() as i64;

    let n = r.hash_ids.len() as i64;
    let block = SOURCE_BLOCK_TOKENS as i64;
    // Tokens in the last block before clamping; i64 arithmetic cannot
    // overflow for a u32 input_length and a hash list that fits in memory.
    let last = r.input_length - block * n.saturating_sub(1);
    let agreement = if r.input_length > block * n {
        Agreement::Beyond
    } else if n > 0 && last < 1 {
        Agreement::Short
    } else {
        Agreement::Agrees
    };
    let tokens = if n == 0 {
        0
    } else {
        (block * (n - 1) + last.clamp(1, block)) as u64
    };
    Ok(Parsed {
        chat_id: r.chat_id,
        parent,
        timestamp,
        input_tokens,
        output_tokens,
        full_chunks: (tokens / chunk_tokens) as usize,
        hash_ids: r.hash_ids,
        agreement,
    })
}

/// Assigns chunk ids: one per distinct (previous chunk id, block ids) pair,
/// counting from 0 in order of first appearance.
#[derive(Default)]
struct ChunkIds {
    /// Previous chunk id -> the chunk's block ids -> chunk id.
    ids: HashMap<u64, HashMap<Box<[u64]>, u64>>,
    len: u64,
}

/// The previous-chunk value of a request's first chunk. Ids count from 0 and
/// a trace cannot hold 2^64 chunks, so no chunk has this id.
const NO_PREVIOUS: u64 = u64::MAX;

impl ChunkIds {
    /// Ids of the first `full_chunks` chunks of `hash_ids`, `blocks_per_chunk`
    /// blocks each.
    fn chunks(
        &mut self,
        hash_ids: &[u64],
        blocks_per_chunk: usize,
        full_chunks: usize,
    ) -> Vec<u64> {
        let mut out = Vec::with_capacity(full_chunks);
        let mut prev = NO_PREVIOUS;
        for blocks in hash_ids.chunks_exact(blocks_per_chunk).take(full_chunks) {
            let after = self.ids.entry(prev).or_default();
            // Looked up by slice; a key is allocated only for a new pair.
            let id = match after.get(blocks) {
                Some(&id) => id,
                None => {
                    let id = self.len;
                    after.insert(blocks.into(), id);
                    self.len += 1;
                    id
                }
            };
            out.push(id);
            prev = id;
        }
        out
    }

    fn len(&self) -> u64 {
        self.len
    }
}

// ---------------------------------------------------------------------------
// Conversion
// ---------------------------------------------------------------------------

/// Result of [`convert_bailian`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BailianSummary {
    /// Requests (non-empty input lines) written.
    pub requests: u64,
    /// Full chunks over all requests.
    pub chunks: u64,
    /// Distinct chunk ids.
    pub distinct_chunks: u64,
    /// Requests with no full chunk.
    pub requests_without_chunks: u64,
    /// Distinct `session_id` values.
    pub sessions: u64,
    /// Sessions with more than one request.
    pub multi_request_sessions: u64,
    /// Requests whose `parent_chat_id` is not an earlier line's `chat_id`.
    pub parent_missing: u64,
    /// Requests whose `input_length` exceeds `16 × len(hash_ids)`.
    pub input_beyond_blocks: u64,
    /// Requests whose `input_length` leaves the last block empty
    /// (`< 16 × (len(hash_ids) - 1) + 1`).
    pub input_short_of_blocks: u64,
}

/// Convert a Qwen-Bailian trace (JSON lines) into a request trace. See the
/// [module documentation](self).
pub fn convert_bailian(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    opts: &BailianOptions,
    batch_size: usize,
) -> Result<BailianSummary, Error> {
    opts.validate()?;
    let input = input.as_ref();
    let output = output.as_ref();
    let (file, input_meta) = open_jsonl(input, "bailian")?;
    let out = plan_output(input, &input_meta, output)?;
    let created = utc_now_iso8601();
    let chunk_tokens = u32::try_from(opts.chunk_tokens).expect("validated: at most 65536");
    let blocks_per_chunk = (opts.chunk_tokens / SOURCE_BLOCK_TOKENS) as usize;

    let write = || -> Result<BailianSummary, Error> {
        let mut writer = RequestWriter::create(out.target(), chunk_tokens, batch_size)?;
        let mut reader = BufReader::new(HashingReader::new(file));
        let mut summary = BailianSummary::default();
        let mut chunk_ids = ChunkIds::default();
        // chat_id -> session_id of that request.
        let mut session_of: HashMap<i64, u64> = HashMap::new();
        // session_id -> requests in it.
        let mut session_size: HashMap<u64, u64> = HashMap::new();
        let mut line = String::new();
        let mut lineno = 0;
        let mut prev_timestamp = None;
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            lineno += 1;
            if line.trim().is_empty() {
                continue;
            }
            let p = parse_line(&line, lineno, opts.chunk_tokens)?;
            // The writer refuses this too; checking here names the line.
            if let Some(prev) = prev_timestamp.filter(|&t| p.timestamp < t) {
                return Err(Error::InvalidFormat(format!(
                    "bailian line {lineno}: timestamp {} ns is before the previous request's \
                     {prev} ns; a request trace must be in arrival order",
                    p.timestamp
                )));
            }
            prev_timestamp = Some(p.timestamp);
            let req_id = summary.requests;
            let session = match p.parent.map(|parent| session_of.get(&parent).copied()) {
                None => req_id,
                Some(Some(s)) => s,
                Some(None) => {
                    summary.parent_missing += 1;
                    req_id
                }
            };
            if session_of.insert(p.chat_id, session).is_some() {
                return Err(Error::InvalidFormat(format!(
                    "bailian line {lineno}: chat_id {} repeats an earlier line's",
                    p.chat_id
                )));
            }
            *session_size.entry(session).or_default() += 1;
            let chunks = chunk_ids.chunks(&p.hash_ids, blocks_per_chunk, p.full_chunks);
            summary.requests += 1;
            summary.chunks += chunks.len() as u64;
            summary.requests_without_chunks += u64::from(chunks.is_empty());
            match p.agreement {
                Agreement::Agrees => {}
                Agreement::Beyond => summary.input_beyond_blocks += 1,
                Agreement::Short => summary.input_short_of_blocks += 1,
            }
            writer.write(&Request {
                timestamp: p.timestamp,
                req_id,
                input_tokens: p.input_tokens,
                output_tokens: p.output_tokens,
                chunks,
                session_id: Some(session),
            })?;
        }
        summary.distinct_chunks = chunk_ids.len();
        summary.sessions = session_size.len() as u64;
        summary.multi_request_sessions = session_size.values().filter(|&&n| n > 1).count() as u64;
        let sha256 = reader.into_inner().sha256_hex();
        let file_name = input
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        for (k, v) in [
            ("kvtrace.created", created.clone()),
            ("kvtrace.source.format", "bailian".to_string()),
            ("kvtrace.source.file", file_name),
            ("kvtrace.source.sha256", sha256),
            (
                "kvtrace.source.block_tokens",
                SOURCE_BLOCK_TOKENS.to_string(),
            ),
            (
                "kvtrace.converter.chunk_id",
                "dense id per distinct (previous chunk id, the chunk's hash_ids), \
                 in order of first appearance"
                    .to_string(),
            ),
            (
                "kvtrace.converter.partial_chunks",
                "dropped (only full chunks are listed)".to_string(),
            ),
            (
                "kvtrace.converter.session_id",
                "req_id of the first request of the parent_chat_id chain".to_string(),
            ),
            (
                "kvtrace.converter.dropped_fields",
                "chat_id, parent_chat_id, type, turn".to_string(),
            ),
            ("kvtrace.requests", summary.requests.to_string()),
            ("kvtrace.chunks", summary.chunks.to_string()),
            (
                "kvtrace.converter.distinct_chunks",
                summary.distinct_chunks.to_string(),
            ),
            (
                "kvtrace.converter.requests_without_chunks",
                summary.requests_without_chunks.to_string(),
            ),
            ("kvtrace.converter.sessions", summary.sessions.to_string()),
            (
                "kvtrace.converter.multi_request_sessions",
                summary.multi_request_sessions.to_string(),
            ),
            (
                "kvtrace.converter.parent_missing",
                summary.parent_missing.to_string(),
            ),
            (
                "kvtrace.converter.input_beyond_blocks",
                summary.input_beyond_blocks.to_string(),
            ),
            (
                "kvtrace.converter.input_short_of_blocks",
                summary.input_short_of_blocks.to_string(),
            ),
        ] {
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
    use super::*;
    use crate::format::RequestReader;

    fn fixture() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/bailian/trace.jsonl")
    }

    fn line(chat: i64, parent: i64, input_length: i64, ids: &[u64]) -> String {
        format!(
            r#"{{"chat_id": {chat}, "parent_chat_id": {parent}, "timestamp": 0.5, "input_length": {input_length}, "output_length": 3, "type": "text", "turn": 1, "hash_ids": {ids:?}}}"#
        )
    }

    fn write_input(lines: &[String]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trace.jsonl");
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        (dir, path)
    }

    fn convert_lines(
        lines: &[String],
        chunk_tokens: u64,
    ) -> Result<(BailianSummary, Vec<Request>), Error> {
        let (dir, input) = write_input(lines);
        let out = dir.path().join("out.parquet");
        let summary = convert_bailian(&input, &out, &BailianOptions { chunk_tokens }, 2)?;
        let rows = RequestReader::open(&out)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        Ok((summary, rows))
    }

    /// Block ids 0..n.
    fn ids(range: std::ops::Range<u64>) -> Vec<u64> {
        range.collect()
    }

    #[test]
    fn fields_map_to_columns() {
        let l = r#"{"chat_id": 4, "parent_chat_id": -1, "timestamp": 0.206, "input_length": 40, "output_length": 76, "type": "image", "turn": 1, "hash_ids": [7, 8, 9]}"#;
        let p = parse_line(l, 1, 16).unwrap();
        assert_eq!(p.chat_id, 4);
        assert_eq!(p.parent, None);
        assert_eq!(p.timestamp, 206_000_000);
        assert_eq!((p.input_tokens, p.output_tokens), (40, 76));
        assert_eq!(p.hash_ids, [7, 8, 9]);
        // 40 tokens: blocks of 16, 16 and 8; two full 16-token chunks.
        assert_eq!((p.full_chunks, p.agreement), (2, Agreement::Agrees));
        let l = r#"{"chat_id": 5, "parent_chat_id": 4, "timestamp": 7199.97, "input_length": 1, "output_length": 0, "type": "text", "turn": 2, "hash_ids": [1]}"#;
        let p = parse_line(l, 1, 16).unwrap();
        assert_eq!(p.parent, Some(4));
        assert_eq!(p.timestamp, 7_199_970_000_000);
    }

    #[test]
    fn full_chunks_only() {
        use Agreement::*;
        let full = |input, n, chunk| {
            let p = parse_line(&line(0, -1, input, &ids(0..n)), 1, chunk).unwrap();
            (p.full_chunks, p.agreement)
        };
        // 256-token chunks are 16 blocks.
        assert_eq!(full(255, 16, 256), (0, Agrees));
        assert_eq!(full(256, 16, 256), (1, Agrees));
        assert_eq!(full(791, 50, 256), (3, Agrees));
        assert_eq!(full(800, 50, 256), (3, Agrees));
        assert_eq!(full(16, 1, 16), (1, Agrees));
        assert_eq!(full(17, 2, 16), (1, Agrees));
        // Beyond the blocks: the last block is taken as full.
        assert_eq!(full(1000, 16, 256), (1, Beyond));
        assert_eq!(full(17, 1, 16), (1, Beyond));
        // Short of the blocks: the last block has 1 token.
        assert_eq!(full(16, 2, 16), (1, Short));
        assert_eq!(full(100, 32, 256), (1, Short));
        // No ids: no chunks.
        assert_eq!(full(0, 0, 256), (0, Agrees));
        assert_eq!(full(10, 0, 256), (0, Beyond));
    }

    #[test]
    fn chunks_are_keyed_on_the_whole_prefix() {
        let mut c = ChunkIds::default();
        // Two blocks per chunk.
        assert_eq!(c.chunks(&[1, 2, 3, 4, 5], 2, 2), [0, 1]);
        // Same prefix: same ids; the third chunk is new.
        assert_eq!(c.chunks(&[1, 2, 3, 4, 5, 6], 2, 3), [0, 1, 2]);
        // Same second chunk's blocks after a different first chunk: new id.
        assert_eq!(c.chunks(&[9, 9, 3, 4], 2, 2), [3, 4]);
        // A block repeated within the request, and a chunk equal to an
        // earlier chunk's blocks at another position.
        assert_eq!(c.chunks(&[3, 4, 3, 4], 2, 2), [5, 6]);
        // Only full_chunks chunks are taken.
        assert_eq!(c.chunks(&[1, 2, 3, 4], 2, 1), [0]);
        assert_eq!(c.len(), 7);
    }

    #[test]
    fn regrouping_to_256_tokens() {
        // Request 0: 48 blocks (768 tokens), 3 chunks.
        // Request 1 extends it to 64 blocks except for a changed block 47:
        // chunks 0 and 1 are shared, 2 and 3 are new.
        // Request 2: request 0's blocks 16..32 at the start: not shared.
        let mut b = ids(0..64);
        b[47] = 1000;
        let lines = [
            line(0, -1, 768, &ids(0..48)),
            line(1, 0, 1024, &b),
            line(2, -1, 256, &ids(16..32)),
        ];
        let (s, rows) = convert_lines(&lines, 256).unwrap();
        let chunks: Vec<_> = rows.iter().map(|r| r.chunks.clone()).collect();
        assert_eq!(chunks, [vec![0, 1, 2], vec![0, 1, 3, 4], vec![5]]);
        assert_eq!((s.chunks, s.distinct_chunks), (8, 6));
    }

    #[test]
    fn sessions_follow_parent_chains() {
        let lines = [
            line(10, -1, 16, &[1]),
            line(11, -1, 16, &[2]),
            line(12, 10, 16, &[1]),
            line(13, 12, 16, &[1]),
            line(14, 11, 16, &[2]),
            // Parent not in the file: a new session at this request.
            line(15, 99, 16, &[3]),
            line(16, 15, 16, &[3]),
        ];
        let (s, rows) = convert_lines(&lines, 16).unwrap();
        let got: Vec<_> = rows.iter().map(|r| (r.req_id, r.session_id)).collect();
        assert_eq!(
            got,
            [
                (0, Some(0)),
                (1, Some(1)),
                (2, Some(0)),
                (3, Some(0)),
                (4, Some(1)),
                (5, Some(5)),
                (6, Some(5)),
            ]
        );
        assert_eq!(
            (s.sessions, s.multi_request_sessions, s.parent_missing),
            (3, 3, 1)
        );
    }

    #[test]
    fn a_parent_must_come_first_and_ids_must_not_repeat() {
        // A parent that appears later is missing when its child is read.
        let (s, rows) = convert_lines(&[line(1, 2, 16, &[1]), line(2, -1, 16, &[1])], 16).unwrap();
        assert_eq!(s.parent_missing, 1);
        assert_eq!(rows[1].session_id, Some(1));
        let err = convert_lines(&[line(1, -1, 16, &[1]), line(1, -1, 16, &[1])], 16)
            .unwrap_err()
            .to_string();
        assert!(err.contains("line 2: chat_id 1 repeats"), "{err}");
    }

    #[test]
    fn lines_are_validated() {
        let err = |l: &str| {
            parse_line(l, 3, 16)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        };
        let base = |field: &str, value: &str| {
            let mut v: serde_json::Value = serde_json::from_str(&line(1, -1, 16, &[1])).unwrap();
            v[field] = serde_json::from_str(value).unwrap();
            v.to_string()
        };
        for (field, value, want) in [
            ("input_length", "-1", "negative input_length"),
            ("input_length", "4294967296", "u32"),
            ("output_length", "-1", "output_length"),
            ("chat_id", "-1", "negative chat_id"),
            ("parent_chat_id", "-2", "parent_chat_id -2"),
            ("timestamp", "1e10", "timestamp"),
            ("timestamp", "\"x\"", "expected f64"),
            ("hash_ids", "[-1]", "expected u64"),
        ] {
            let e = err(&base(field, value));
            assert!(
                e.contains("line 3") && e.contains(want),
                "{field}={value}: {e}"
            );
        }
        assert!(err(r#"{"chat_id": 1}"#).contains("missing field"));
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
            let opts = BailianOptions { chunk_tokens: c };
            assert_eq!(opts.validate().is_ok(), ok, "chunk_tokens {c}");
        }
    }

    #[test]
    fn out_of_order_timestamps_are_rejected() {
        let mut late = line(1, -1, 16, &[1]);
        late = late.replace("0.5", "2.0");
        let (dir, input) = write_input(&[late, line(2, -1, 16, &[1])]);
        let out = dir.path().join("out.parquet");
        let err = convert_bailian(&input, &out, &BailianOptions::default(), 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("bailian line 2: timestamp 500000000 ns is before"),
            "{err}"
        );
        assert!(!out.exists());
    }

    #[test]
    fn input_must_be_a_regular_uncompressed_file() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.parquet");
        let opts = BailianOptions::default();
        let err = convert_bailian(dir.path(), &out, &opts, 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("Invalid format: bailian:") && err.contains("is a directory"),
            "{err}"
        );
        let path = dir.path().join("trace.jsonl.zst");
        std::fs::write(&path, b"").unwrap();
        let err = convert_bailian(&path, &out, &opts, 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("Invalid format: bailian:") && err.contains("decompress"),
            "{err}"
        );
        assert!(!out.exists());
    }

    #[test]
    fn end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.parquet");
        let summary =
            convert_bailian(fixture(), &out, &BailianOptions { chunk_tokens: 32 }, 2).unwrap();
        assert_eq!(
            summary,
            BailianSummary {
                requests: 5,
                chunks: 9,
                distinct_chunks: 6,
                requests_without_chunks: 1,
                sessions: 3,
                multi_request_sessions: 1,
                parent_missing: 0,
                input_beyond_blocks: 0,
                input_short_of_blocks: 0,
            }
        );
        let reader = RequestReader::open(&out).unwrap();
        assert_eq!(reader.chunk_tokens(), 32);
        let meta = reader.metadata().clone();
        let rows: Vec<Request> = reader.collect::<Result<_, _>>().unwrap();
        let want = [
            // chat 0, root, 70 tokens over [0..5]: 2 full chunks.
            (0, 0, 70, 30, vec![0, 1], 0),
            // chat 1, root, image, 20 tokens: no full chunk.
            (206_000_000, 1, 20, 4, vec![], 1),
            // chat 2 continues chat 0: chunks 0 and 1 are chat 0's; chunks 2
            // and 3 are new (chat 0's block 4 is partial and formed no chunk).
            (1_500_000_000, 2, 128, 9, vec![0, 1, 2, 3], 0),
            // chat 3, root, content-hash ids: block 2 and 3 at the start.
            (1_500_000_000, 3, 32, 1, vec![4], 3),
            // chat 4 continues chat 2 but its second chunk differs: chunk 0
            // shared, chunk 1 new.
            (3_000_000_000, 4, 80, 2, vec![0, 5], 0),
        ];
        assert_eq!(rows.len(), want.len());
        for (r, (ts, req, input, output, chunks, session)) in rows.iter().zip(want) {
            assert_eq!(r.timestamp, ts, "request {req}");
            assert_eq!(r.req_id, req);
            assert_eq!(
                (r.input_tokens, r.output_tokens),
                (input, output),
                "request {req}"
            );
            assert_eq!(r.chunks, chunks, "request {req}");
            assert_eq!(r.session_id, Some(session), "request {req}");
        }

        let sha = crate::sha256_hex(&std::fs::read(fixture()).unwrap());
        for (k, v) in [
            ("kvtrace.format", "requests"),
            ("kvtrace.chunk_tokens", "32"),
            ("kvtrace.source.format", "bailian"),
            ("kvtrace.source.file", "trace.jsonl"),
            ("kvtrace.source.sha256", sha.as_str()),
            ("kvtrace.source.block_tokens", "16"),
            ("kvtrace.requests", "5"),
            ("kvtrace.chunks", "9"),
            ("kvtrace.max_chunks", "4"),
            ("kvtrace.converter.distinct_chunks", "6"),
            ("kvtrace.converter.sessions", "3"),
            ("kvtrace.converter.multi_request_sessions", "1"),
            ("kvtrace.converter.parent_missing", "0"),
            ("kvtrace.converter.requests_without_chunks", "1"),
        ] {
            assert_eq!(meta.get(k).map(String::as_str), Some(v), "{k}");
        }
        assert!(meta["kvtrace.converter.chunk_id"].starts_with("dense id"));
        assert!(meta["kvtrace.converter.session_id"].contains("parent_chat_id"));
    }
}
