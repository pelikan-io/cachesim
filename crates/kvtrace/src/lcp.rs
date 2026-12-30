//! Conversion of block-level traces in PrefixSim's `lcp` format into a
//! request trace ([`crate::format`]).
//!
//! `lcp` is the binary prefix-cache trace format of PrefixSim
//! (<https://github.com/cacheMon/PrefixSim>, `doc/lcp_format.md`). The
//! dataset `harvardMadsys/2026_prefixcache` on Hugging Face (CC BY 4.0),
//! which accompanies arXiv 2609.28870, publishes two traces in it,
//! `chutes.lcp.zst` (chat and roleplay on the Chutes service, 130.9 days)
//! and `freeinference.lcp.zst` (the FreeInference gateway, 7 days).
//!
//! # Layout
//!
//! Little-endian and packed. An 8192-byte header, then for each request a
//! 68-byte record followed by its `n_blocks` 16-byte block entries, to the
//! end of the file:
//!
//! | Header offset | Field                  | Type   | Checked / used |
//! |---------------|------------------------|--------|----------------|
//! | 0             | `start_magic`          | u64    | must be `0x6c63700000000001` |
//! | 8             | `version`              | u64    | must be 1 (the request record layout) |
//! | 16            | stat `version`         | i64    | at least 1 |
//! | 24            | `n_req`                | i64    | must equal the records read |
//! | 32            | `n_block`              | i64    | must equal the block entries read |
//! | 40            | `n_unique_block`       | i64    | compared with the largest block id |
//! | 48            | `n_session`            | i64    | compared with the distinct session ids |
//! | 56            | `n_user`               | i64    | reported |
//! | 64            | `max_blocks_per_req`   | i64    | reported |
//! | 88            | `block_size_tokens`    | i64    | must be positive and divide `chunk_tokens` |
//! | 8184          | `end_magic`            | u64    | must equal `start_magic` |
//!
//! | Record offset | Field              | Type | Used as |
//! |---------------|--------------------|------|---------|
//! | 0             | `start_time_us`    | i64  | `timestamp`, sort key |
//! | 8             | `complete_time_us` | i64  | dropped (file order is by it; counted when not) |
//! | 16            | `chat_id`          | i64  | dropped |
//! | 24            | `parent_chat_id`   | i64  | dropped |
//! | 32            | `session_next_req` | i64  | dropped |
//! | 40            | `session_id`       | u32  | `session_id`, 0 = none |
//! | 44            | `user_id`          | u32  | dropped |
//! | 48            | `n_blocks`         | u32  | block entries that follow |
//! | 52            | `input_length`     | i32  | `input_tokens`, chunk cap |
//! | 56            | `output_length`    | i32  | `output_tokens`, −1 → 0 (counted) |
//! | 60            | `turn`             | i32  | dropped |
//! | 64            | `type_id`          | i32  | dropped |
//!
//! A block entry is `block_id` (u64) and `next_access_delta` (i64, not
//! read). A file that ends inside a record or a block entry is an error.
//!
//! A zstd-compressed file (recognised by the zstd frame magic, not the file
//! name) is decompressed as it is read with the feature `lcp-zstd` (on by
//! default); without it, decompress it first.
//!
//! # Chunk ids
//!
//! Block ids are prefix-interned: two entries share an id exactly when the
//! block and its whole prefix are identical, and ids are dense from 1 in
//! order of first appearance. A block is `block_size_tokens` tokens (16 in
//! both published traces) and a request's last block may be partial:
//! `n_blocks` = ⌈`input_length` / 16⌉. With `b = chunk_tokens /
//! block_size_tokens` blocks per chunk, a request gets min(⌊`n_blocks` /
//! b⌋, ⌊`input_length` / `chunk_tokens`⌋) chunks, so a partial last block
//! never completes a chunk, and chunk `k` (from 0) has the id of block
//! `b (k + 1)` (1-based), which names the chunk's whole prefix. The ids are
//! kept as they are (not renumbered); one of 2^48 or more is an error.
//!
//! The chaining is checked on the chunk ids over the whole file: each id
//! should always follow the same chunk id (0 for the first chunk) and sit
//! at the same chunk position. `chain_parent_conflicts` counts chunk ids
//! seen after two different parents, `chain_position_conflicts` ids seen at
//! two positions. A block id that is new but not one more than the largest
//! seen so far breaks the density rule (`block_density_violations`).
//!
//! # Time and order
//!
//! The file is ordered by `complete_time_us`. The requests are sorted by
//! `start_time_us`, ties in file order, and `req_id` is a request's 0-based
//! index in that order. Records whose `start_time_us` is before the previous
//! record's are counted (`rows_out_of_order`). Times are microseconds from
//! the source's own origin, which need not be the start of the trace, so the
//! timestamp is (`start_time_us` − the smallest `start_time_us` in the file)
//! × 1000 ns plus [`LcpOptions::epoch_ns`].
//!
//! [`LcpOptions::window_start_us`] and [`LcpOptions::window_end_us`] keep
//! the requests whose offset `start_time_us` − smallest `start_time_us` is
//! in `[start, end)`; timestamps keep the same origin, so a window does not
//! start at the epoch. `req_id` counts the requests written.
//!
//! # What is lost
//!
//! `complete_time_us`, `chat_id`, `parent_chat_id`, `session_next_req`,
//! `user_id`, `turn`, `type_id`, the block entries' `next_access_delta`, and
//! the tokens after each prompt's last full chunk.
//!
//! # Input and output
//!
//! The input must be a regular file. Its SHA-256 (of the file as given,
//! compressed or not) is recorded, with the dataset's URL, license and
//! attribution. Output handling is described on [`plan_output`].

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use crate::format::{Request, RequestWriter};
use crate::output::plan_output;
use crate::source::{open_regular, sha256_of};
use crate::{utc_now_iso8601, Error};

/// `start_magic` and `end_magic`.
pub const MAGIC: u64 = 0x6c63_7000_0000_0001;
/// The request record layout this converter reads.
pub const VERSION: u64 = 1;
/// Header bytes.
pub const HEADER_BYTES: usize = 8192;
/// Request record bytes (version 1).
pub const RECORD_BYTES: usize = 68;
/// Block entry bytes.
pub const BLOCK_ENTRY_BYTES: usize = 16;

/// Largest chunk length accepted, in source blocks.
pub const MAX_BLOCKS_PER_CHUNK: u64 = 4096;

/// The dataset, for the footer.
pub const DATASET_URL: &str = "https://huggingface.co/datasets/harvardMadsys/2026_prefixcache";

/// The format's specification.
pub const FORMAT_URL: &str = "https://github.com/cacheMon/PrefixSim/blob/main/doc/lcp_format.md";

/// The dataset's license.
pub const LICENSE: &str = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)";

/// The attribution the dataset asks for.
pub const ATTRIBUTION: &str = "LLM Prefix-Cache Block Traces; Y. Liu, M. Yu, J. Yang, \
     \"When Fancy Eviction Fails: Rethinking Cache Replacement For LLM Prefix Reuse\", \
     arXiv 2609.28870 (2026)";

/// The zstd frame magic, as it appears in the first four bytes.
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// Block entries read at a time.
const BLOCK_BATCH: usize = 4096;

/// Settings for [`convert_lcp`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LcpOptions {
    /// Tokens per chunk; a multiple of the file's `block_size_tokens`, at
    /// most [`MAX_BLOCKS_PER_CHUNK`] blocks.
    pub chunk_tokens: u64,
    /// Nanoseconds added to every timestamp: the time of the file's first
    /// arrival.
    pub epoch_ns: i64,
    /// Keep requests from this offset (µs after the first arrival), inclusive.
    pub window_start_us: Option<u64>,
    /// Keep requests before this offset (µs after the first arrival).
    pub window_end_us: Option<u64>,
}

impl Default for LcpOptions {
    /// 256-token chunks, epoch 0, no window.
    fn default() -> Self {
        Self {
            chunk_tokens: 256,
            epoch_ns: 0,
            window_start_us: None,
            window_end_us: None,
        }
    }
}

impl LcpOptions {
    fn validate(&self) -> Result<(), Error> {
        if self.chunk_tokens == 0 {
            return Err(Error::InvalidFormat(
                "lcp: chunk tokens must be positive".into(),
            ));
        }
        if self.epoch_ns < 0 {
            return Err(Error::InvalidFormat(format!(
                "lcp: epoch ({} ns) must not be negative",
                self.epoch_ns
            )));
        }
        if let (Some(s), Some(e)) = (self.window_start_us, self.window_end_us) {
            if s >= e {
                return Err(Error::InvalidFormat(format!(
                    "lcp: window start ({s} us) must be before its end ({e} us)"
                )));
            }
        }
        Ok(())
    }

    fn in_window(&self, offset_us: u64) -> bool {
        self.window_start_us.is_none_or(|s| offset_us >= s)
            && self.window_end_us.is_none_or(|e| offset_us < e)
    }
}

/// The header fields the converter reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LcpHeader {
    pub version: u64,
    pub stat_version: i64,
    pub n_req: i64,
    pub n_block: i64,
    pub n_unique_block: i64,
    pub n_session: i64,
    pub n_user: i64,
    pub max_blocks_per_req: i64,
    pub first_complete_time_us: i64,
    pub last_complete_time_us: i64,
    pub block_size_tokens: i64,
}

/// Result of [`convert_lcp`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LcpSummary {
    /// The file's header.
    pub header: LcpHeader,

    // Over the whole file.
    /// Request records read.
    pub records: u64,
    /// Block entries read.
    pub block_entries: u64,
    /// Distinct nonzero `session_id` values read.
    pub source_sessions: u64,
    /// Records with `session_id` 0 (no session).
    pub records_without_session: u64,
    /// The largest block id read.
    pub max_block_id: u64,
    /// New block ids that were not one more than the largest seen before.
    pub block_density_violations: u64,
    /// Records whose `start_time_us` is before the previous record's.
    pub rows_out_of_order: u64,
    /// Records whose `complete_time_us` is before the previous record's.
    pub complete_out_of_order: u64,
    /// Records whose `start_time_us` is after their `complete_time_us`.
    pub start_after_complete: u64,
    /// Records with `output_length` −1 (written as 0).
    pub output_length_missing: u64,
    /// Records whose `n_blocks` is not ⌈`input_length` / block size⌉.
    pub n_blocks_not_matching_input: u64,
    /// Records where `input_length` gave fewer chunks than `n_blocks`.
    pub chunks_capped_by_input: u64,
    /// Chunk ids seen after two different parent chunk ids.
    pub chain_parent_conflicts: u64,
    /// Chunk ids seen at two different chunk positions.
    pub chain_position_conflicts: u64,
    /// The largest chunk id.
    pub max_chunk_id: u64,
    /// The smallest `start_time_us`: the origin of the timestamps.
    pub origin_start_us: i64,
    /// The largest `start_time_us` minus the smallest.
    pub span_us: u64,

    // Written (in the window).
    /// Requests written.
    pub requests: u64,
    /// Records before the window.
    pub before_window: u64,
    /// Records at or after the window's end.
    pub after_window: u64,
    /// Full chunks over the requests written.
    pub chunks: u64,
    /// Distinct chunk ids over the requests written.
    pub distinct_chunks: u64,
    /// Requests written with no full chunk.
    pub requests_without_chunks: u64,
    /// Distinct sessions written.
    pub sessions: u64,
    /// Written sessions with more than one request.
    pub multi_request_sessions: u64,
}

impl LcpSummary {
    /// Parent and position conflicts of chunk ids.
    pub fn chaining_violations(&self) -> u64 {
        self.chain_parent_conflicts + self.chain_position_conflicts
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

fn bad(path: &Path, msg: impl std::fmt::Display) -> Error {
    Error::InvalidFormat(format!("lcp: {}: {msg}", path.display()))
}

fn u64_at(b: &[u8], off: usize) -> u64 {
    u64::from_le_bytes(b[off..off + 8].try_into().expect("8 bytes"))
}

fn i64_at(b: &[u8], off: usize) -> i64 {
    i64::from_le_bytes(b[off..off + 8].try_into().expect("8 bytes"))
}

fn u32_at(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes(b[off..off + 4].try_into().expect("4 bytes"))
}

fn i32_at(b: &[u8], off: usize) -> i32 {
    i32::from_le_bytes(b[off..off + 4].try_into().expect("4 bytes"))
}

/// Parse and check the 8192-byte header.
fn parse_header(b: &[u8], path: &Path) -> Result<LcpHeader, Error> {
    let start = u64_at(b, 0);
    if start != MAGIC {
        return Err(bad(
            path,
            format!("start magic {start:#018x} is not {MAGIC:#018x}; not an lcp file"),
        ));
    }
    let end = u64_at(b, HEADER_BYTES - 8);
    if end != MAGIC {
        return Err(bad(
            path,
            format!("end magic {end:#018x} is not {MAGIC:#018x}"),
        ));
    }
    let s = 16;
    let h = LcpHeader {
        version: u64_at(b, 8),
        stat_version: i64_at(b, s),
        n_req: i64_at(b, s + 8),
        n_block: i64_at(b, s + 16),
        n_unique_block: i64_at(b, s + 24),
        n_session: i64_at(b, s + 32),
        n_user: i64_at(b, s + 40),
        max_blocks_per_req: i64_at(b, s + 48),
        first_complete_time_us: i64_at(b, s + 56),
        last_complete_time_us: i64_at(b, s + 64),
        block_size_tokens: i64_at(b, s + 72),
    };
    if h.version != VERSION {
        return Err(bad(
            path,
            format!(
                "record version {} is not supported (only {VERSION})",
                h.version
            ),
        ));
    }
    if h.stat_version < 1 {
        return Err(bad(
            path,
            format!("stat version {} is below 1", h.stat_version),
        ));
    }
    if h.block_size_tokens <= 0 {
        return Err(bad(
            path,
            format!("block_size_tokens {} is not positive", h.block_size_tokens),
        ));
    }
    Ok(h)
}

/// Fill `buf`, or return how many bytes were read before the end of input.
fn read_full<R: Read + ?Sized>(r: &mut R, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// One request, before sorting.
struct Row {
    start_us: i64,
    session: u32,
    input_tokens: u32,
    output_tokens: u32,
    /// Range of this row's chunk ids in [`Rows::chunks`].
    chunk_start: usize,
    chunk_len: u32,
}

#[derive(Default)]
struct Rows {
    rows: Vec<Row>,
    chunks: Vec<u64>,
}

/// Where a chunk id was first seen, for the chaining check.
struct ChunkSeen {
    parent: u64,
    position: u32,
    parent_conflict: bool,
    position_conflict: bool,
}

/// Open `input`, decompressing it if it is a zstd frame.
fn open_reader(mut file: File, path: &Path) -> Result<Box<dyn Read>, Error> {
    let mut magic = [0u8; 4];
    let n = read_full(&mut file, &mut magic)?;
    file.seek(SeekFrom::Start(0))?;
    if n == 4 && magic == ZSTD_MAGIC {
        #[cfg(feature = "lcp-zstd")]
        {
            let mut d = zstd::stream::read::Decoder::new(file)?;
            // The published files use a 128 MiB window (long-distance
            // matching); allow the format's largest.
            d.window_log_max(31)?;
            return Ok(Box::new(BufReader::with_capacity(1 << 20, d)));
        }
        #[cfg(not(feature = "lcp-zstd"))]
        {
            return Err(bad(
                path,
                "is zstd-compressed: decompress it first, or build with the lcp-zstd feature",
            ));
        }
    }
    let _ = path;
    Ok(Box::new(BufReader::with_capacity(1 << 20, file)))
}

/// Read every record, computing chunks and checking the chaining.
fn read_records(
    r: &mut dyn Read,
    path: &Path,
    chunk_tokens: u64,
    summary: &mut LcpSummary,
) -> Result<Rows, Error> {
    let mut header = vec![0u8; HEADER_BYTES];
    let n = read_full(r, &mut header)?;
    if n < HEADER_BYTES {
        return Err(bad(
            path,
            format!("{n} bytes, shorter than the {HEADER_BYTES}-byte header"),
        ));
    }
    let h = parse_header(&header, path)?;
    let block_tokens = h.block_size_tokens as u64;
    if !chunk_tokens.is_multiple_of(block_tokens)
        || chunk_tokens / block_tokens > MAX_BLOCKS_PER_CHUNK
    {
        return Err(bad(
            path,
            format!(
                "chunk tokens ({chunk_tokens}) must be a positive multiple of the file's \
                 {block_tokens}-token block, at most {MAX_BLOCKS_PER_CHUNK} blocks"
            ),
        ));
    }
    let blocks_per_chunk = chunk_tokens / block_tokens;
    summary.header = h;

    let mut out = Rows::default();
    if let Ok(n) = usize::try_from(summary.header.n_req) {
        out.rows.reserve(n.min(1 << 24));
    }
    let mut sessions: HashSet<u32> = HashSet::new();
    let mut chain: HashMap<u64, ChunkSeen> = HashMap::new();
    let mut prev: Option<(i64, i64)> = None;
    let mut rec = [0u8; RECORD_BYTES];
    let mut blocks = vec![0u8; BLOCK_BATCH * BLOCK_ENTRY_BYTES];
    let mut min_start = i64::MAX;
    let mut max_start = i64::MIN;
    loop {
        let record_no = summary.records;
        let n = read_full(r, &mut rec)?;
        if n == 0 {
            break;
        }
        if n < RECORD_BYTES {
            return Err(bad(
                path,
                format!("record {record_no}: the file ends inside the record"),
            ));
        }
        let err = |msg: String| bad(path, format!("record {record_no}: {msg}"));
        let start_us = i64_at(&rec, 0);
        let complete_us = i64_at(&rec, 8);
        let session = u32_at(&rec, 40);
        let n_blocks = u32_at(&rec, 48);
        let input_length = i32_at(&rec, 52);
        let output_length = i32_at(&rec, 56);

        if let Some((ps, pc)) = prev {
            summary.rows_out_of_order += u64::from(start_us < ps);
            summary.complete_out_of_order += u64::from(complete_us < pc);
        }
        prev = Some((start_us, complete_us));
        summary.start_after_complete += u64::from(start_us > complete_us);
        min_start = min_start.min(start_us);
        max_start = max_start.max(start_us);

        if input_length < 0 {
            return Err(err(format!("input_length {input_length} is negative")));
        }
        let output_tokens = match output_length {
            -1 => {
                summary.output_length_missing += 1;
                0
            }
            v if v < 0 => return Err(err(format!("output_length {v} is negative"))),
            v => v as u32,
        };
        if session == 0 {
            summary.records_without_session += 1;
        } else {
            sessions.insert(session);
        }
        let input = input_length as u64;
        if u64::from(n_blocks) != input.div_ceil(block_tokens) {
            summary.n_blocks_not_matching_input += 1;
        }
        let by_blocks = u64::from(n_blocks) / blocks_per_chunk;
        let by_input = input / chunk_tokens;
        let n_chunks = by_blocks.min(by_input);
        summary.chunks_capped_by_input += u64::from(by_input < by_blocks);

        // Block entries, in batches.
        let chunk_start = out.chunks.len();
        let mut remaining = n_blocks as usize;
        let mut index: u64 = 0; // 0-based block index in the request
        let mut parent = 0u64;
        while remaining > 0 {
            let take = remaining.min(BLOCK_BATCH);
            let buf = &mut blocks[..take * BLOCK_ENTRY_BYTES];
            if read_full(r, buf)? < buf.len() {
                return Err(err("the file ends inside the block entries".into()));
            }
            for e in buf.as_chunks::<BLOCK_ENTRY_BYTES>().0 {
                let id = u64_at(e, 0);
                if id > summary.max_block_id {
                    if id != summary.max_block_id + 1 {
                        summary.block_density_violations += 1;
                    }
                    summary.max_block_id = id;
                }
                index += 1;
                if index.is_multiple_of(blocks_per_chunk) && index / blocks_per_chunk <= n_chunks {
                    let position = (index / blocks_per_chunk - 1) as u32;
                    if id >= 1 << 48 {
                        return Err(err(format!(
                            "chunk id {id} is not below 2^48, the request format's limit"
                        )));
                    }
                    match chain.get_mut(&id) {
                        None => {
                            chain.insert(
                                id,
                                ChunkSeen {
                                    parent,
                                    position,
                                    parent_conflict: false,
                                    position_conflict: false,
                                },
                            );
                        }
                        Some(s) => {
                            if s.parent != parent && !s.parent_conflict {
                                s.parent_conflict = true;
                                summary.chain_parent_conflicts += 1;
                            }
                            if s.position != position && !s.position_conflict {
                                s.position_conflict = true;
                                summary.chain_position_conflicts += 1;
                            }
                        }
                    }
                    summary.max_chunk_id = summary.max_chunk_id.max(id);
                    out.chunks.push(id);
                    parent = id;
                }
            }
            remaining -= take;
        }
        summary.block_entries += u64::from(n_blocks);
        summary.records += 1;
        out.rows.push(Row {
            start_us,
            session,
            input_tokens: input_length as u32,
            output_tokens,
            chunk_start,
            chunk_len: (out.chunks.len() - chunk_start) as u32,
        });
    }
    summary.source_sessions = sessions.len() as u64;
    if summary.records > 0 {
        summary.origin_start_us = min_start;
        summary.span_us = max_start.abs_diff(min_start);
    }

    let h = &summary.header;
    if i64::try_from(summary.records).ok() != Some(h.n_req) {
        return Err(bad(
            path,
            format!(
                "read {} requests, but the header's n_req is {}",
                summary.records, h.n_req
            ),
        ));
    }
    if i64::try_from(summary.block_entries).ok() != Some(h.n_block) {
        return Err(bad(
            path,
            format!(
                "read {} block entries, but the header's n_block is {}",
                summary.block_entries, h.n_block
            ),
        ));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Conversion
// ---------------------------------------------------------------------------

/// Convert an `lcp` file (plain or zstd-compressed) into a request trace.
/// See the [module documentation](self).
pub fn convert_lcp(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    opts: &LcpOptions,
    batch_size: usize,
) -> Result<LcpSummary, Error> {
    opts.validate()?;
    let input = input.as_ref();
    let output = output.as_ref();
    let (mut file, input_meta) = open_regular(input, "lcp")?;
    let out = plan_output(input, &input_meta, output)?;
    let created = utc_now_iso8601();

    let write = || -> Result<LcpSummary, Error> {
        let mut summary = LcpSummary::default();
        let sha256 = sha256_of(&mut file)?;
        let mut reader = open_reader(file, input)?;
        let rows = read_records(&mut reader, input, opts.chunk_tokens, &mut summary)?;
        drop(reader);
        let chunk_tokens = u32::try_from(opts.chunk_tokens)
            .map_err(|_| bad(input, "chunk tokens do not fit in u32"))?;

        let mut order: Vec<usize> = (0..rows.rows.len()).collect();
        // Stable: ties keep file order.
        order.sort_by_key(|&i| rows.rows[i].start_us);

        let origin = summary.origin_start_us;
        let mut writer = RequestWriter::create(out.target(), chunk_tokens, batch_size)?;
        let mut distinct: HashSet<u64> = HashSet::new();
        let mut session_size: HashMap<u32, u64> = HashMap::new();
        for &i in &order {
            let r = &rows.rows[i];
            let offset_us = r.start_us.abs_diff(origin);
            if !opts.in_window(offset_us) {
                if opts.window_start_us.is_some_and(|s| offset_us < s) {
                    summary.before_window += 1;
                } else {
                    summary.after_window += 1;
                }
                continue;
            }
            let timestamp = i64::try_from(offset_us)
                .ok()
                .and_then(|o| o.checked_mul(1000))
                .and_then(|ns| ns.checked_add(opts.epoch_ns))
                .ok_or_else(|| {
                    bad(
                        input,
                        format!("timestamp of offset {offset_us} us plus the epoch overflows i64"),
                    )
                })?;
            let chunks = rows.chunks[r.chunk_start..r.chunk_start + r.chunk_len as usize].to_vec();
            summary.chunks += chunks.len() as u64;
            summary.requests_without_chunks += u64::from(chunks.is_empty());
            distinct.extend(chunks.iter().copied());
            let mut request = Request::new(
                timestamp,
                summary.requests,
                r.input_tokens,
                r.output_tokens,
                chunks,
            );
            if r.session != 0 {
                request.session_id = Some(u64::from(r.session));
                *session_size.entry(r.session).or_default() += 1;
            }
            writer.write(&request)?;
            summary.requests += 1;
        }
        summary.distinct_chunks = distinct.len() as u64;
        summary.sessions = session_size.len() as u64;
        summary.multi_request_sessions = session_size.values().filter(|&&n| n > 1).count() as u64;

        let file_name = input
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let opt = |v: Option<u64>| v.map_or_else(|| "none".to_string(), |v| v.to_string());
        let s = &summary;
        let h = &s.header;
        let meta: Vec<(&str, String)> = vec![
            ("kvtrace.created", created.clone()),
            ("kvtrace.source.format", "lcp".into()),
            ("kvtrace.source.format_spec", FORMAT_URL.into()),
            ("kvtrace.source.file", file_name),
            ("kvtrace.source.sha256", sha256),
            ("kvtrace.source.url", DATASET_URL.into()),
            ("kvtrace.source.license", LICENSE.into()),
            ("kvtrace.source.attribution", ATTRIBUTION.into()),
            (
                "kvtrace.source.block_tokens",
                h.block_size_tokens.to_string(),
            ),
            ("kvtrace.source.n_req", h.n_req.to_string()),
            ("kvtrace.source.n_block", h.n_block.to_string()),
            (
                "kvtrace.source.n_unique_block",
                h.n_unique_block.to_string(),
            ),
            ("kvtrace.source.n_session", h.n_session.to_string()),
            ("kvtrace.source.n_user", h.n_user.to_string()),
            (
                "kvtrace.source.max_blocks_per_req",
                h.max_blocks_per_req.to_string(),
            ),
            (
                "kvtrace.converter.timestamp",
                "(start_time_us - origin_start_us) x 1000 ns + epoch_ns".into(),
            ),
            ("kvtrace.converter.epoch_ns", opts.epoch_ns.to_string()),
            (
                "kvtrace.converter.origin_start_us",
                s.origin_start_us.to_string(),
            ),
            ("kvtrace.converter.span_us", s.span_us.to_string()),
            (
                "kvtrace.converter.window_start_us",
                opt(opts.window_start_us),
            ),
            ("kvtrace.converter.window_end_us", opt(opts.window_end_us)),
            (
                "kvtrace.converter.req_id",
                "index after sorting by start_time_us, ties in file order, among the \
                 requests written"
                    .into(),
            ),
            ("kvtrace.converter.input_tokens", "input_length".into()),
            (
                "kvtrace.converter.output_tokens",
                "output_length, -1 as 0".into(),
            ),
            (
                "kvtrace.converter.chunk_id",
                "block id of the last block of each full chunk (prefix-interned, not \
                 renumbered); min(n_blocks / blocks_per_chunk, input_length / chunk_tokens) \
                 chunks per request"
                    .into(),
            ),
            (
                "kvtrace.converter.partial_chunks",
                "dropped (only full chunks are listed)".into(),
            ),
            (
                "kvtrace.converter.session_id",
                "session_id, 0 as null".into(),
            ),
            (
                "kvtrace.converter.dropped_fields",
                "complete_time_us, chat_id, parent_chat_id, session_next_req, user_id, turn, \
                 type_id, next_access_delta"
                    .into(),
            ),
            ("kvtrace.requests", s.requests.to_string()),
            ("kvtrace.chunks", s.chunks.to_string()),
            ("kvtrace.converter.records", s.records.to_string()),
            (
                "kvtrace.converter.block_entries",
                s.block_entries.to_string(),
            ),
            (
                "kvtrace.converter.source_sessions",
                s.source_sessions.to_string(),
            ),
            (
                "kvtrace.converter.records_without_session",
                s.records_without_session.to_string(),
            ),
            ("kvtrace.converter.max_block_id", s.max_block_id.to_string()),
            (
                "kvtrace.converter.block_density_violations",
                s.block_density_violations.to_string(),
            ),
            (
                "kvtrace.converter.rows_out_of_order",
                s.rows_out_of_order.to_string(),
            ),
            (
                "kvtrace.converter.complete_out_of_order",
                s.complete_out_of_order.to_string(),
            ),
            (
                "kvtrace.converter.start_after_complete",
                s.start_after_complete.to_string(),
            ),
            (
                "kvtrace.converter.output_length_missing",
                s.output_length_missing.to_string(),
            ),
            (
                "kvtrace.converter.n_blocks_not_matching_input",
                s.n_blocks_not_matching_input.to_string(),
            ),
            (
                "kvtrace.converter.chunks_capped_by_input",
                s.chunks_capped_by_input.to_string(),
            ),
            (
                "kvtrace.converter.chaining_violations",
                s.chaining_violations().to_string(),
            ),
            (
                "kvtrace.converter.chain_parent_conflicts",
                s.chain_parent_conflicts.to_string(),
            ),
            (
                "kvtrace.converter.chain_position_conflicts",
                s.chain_position_conflicts.to_string(),
            ),
            ("kvtrace.converter.max_chunk_id", s.max_chunk_id.to_string()),
            (
                "kvtrace.converter.before_window",
                s.before_window.to_string(),
            ),
            ("kvtrace.converter.after_window", s.after_window.to_string()),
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
        ];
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
    use std::collections::BTreeMap;

    use super::*;
    use crate::format::RequestReader;

    /// A request record and its block ids.
    #[derive(Clone)]
    struct Rec {
        start_us: i64,
        complete_us: i64,
        session: u32,
        input: i32,
        output: i32,
        blocks: Vec<u64>,
    }

    /// A request of `input` tokens arriving at `start_us`, with blocks
    /// `first..` (⌈input / 16⌉ of them).
    fn rec(start_us: i64, input: i32, first: u64) -> Rec {
        let n = (input as u64).div_ceil(16);
        Rec {
            start_us,
            complete_us: start_us + 10,
            session: 1,
            input,
            output: 5,
            blocks: (first..first + n).collect(),
        }
    }

    struct Hdr {
        magic: u64,
        end_magic: u64,
        version: u64,
        n_req: Option<i64>,
        n_block: Option<i64>,
    }

    impl Default for Hdr {
        fn default() -> Self {
            Self {
                magic: MAGIC,
                end_magic: MAGIC,
                version: VERSION,
                n_req: None,
                n_block: None,
            }
        }
    }

    /// The lcp bytes of `recs`, with header counts from them unless `h`
    /// overrides them.
    fn lcp_bytes(recs: &[Rec], h: &Hdr) -> Vec<u8> {
        let mut b = vec![0u8; HEADER_BYTES];
        let put = |b: &mut Vec<u8>, off: usize, v: u64| {
            b[off..off + 8].copy_from_slice(&v.to_le_bytes());
        };
        let n_block: usize = recs.iter().map(|r| r.blocks.len()).sum();
        let ids: HashSet<u64> = recs.iter().flat_map(|r| r.blocks.clone()).collect();
        let sessions: HashSet<u32> = recs.iter().map(|r| r.session).filter(|&s| s != 0).collect();
        put(&mut b, 0, h.magic);
        put(&mut b, 8, h.version);
        put(&mut b, 16, 1);
        put(&mut b, 24, h.n_req.unwrap_or(recs.len() as i64) as u64);
        put(&mut b, 32, h.n_block.unwrap_or(n_block as i64) as u64);
        put(&mut b, 40, ids.len() as u64);
        put(&mut b, 48, sessions.len() as u64);
        put(&mut b, 88, 16); // block_size_tokens
        put(&mut b, HEADER_BYTES - 8, h.end_magic);
        for r in recs {
            b.extend_from_slice(&r.start_us.to_le_bytes());
            b.extend_from_slice(&r.complete_us.to_le_bytes());
            b.extend_from_slice(&7i64.to_le_bytes()); // chat_id
            b.extend_from_slice(&(-1i64).to_le_bytes()); // parent_chat_id
            b.extend_from_slice(&(-1i64).to_le_bytes()); // session_next_req
            b.extend_from_slice(&r.session.to_le_bytes());
            b.extend_from_slice(&9u32.to_le_bytes()); // user_id
            b.extend_from_slice(&(r.blocks.len() as u32).to_le_bytes());
            b.extend_from_slice(&r.input.to_le_bytes());
            b.extend_from_slice(&r.output.to_le_bytes());
            b.extend_from_slice(&3i32.to_le_bytes()); // turn
            b.extend_from_slice(&0i32.to_le_bytes()); // type_id
            for &id in &r.blocks {
                b.extend_from_slice(&id.to_le_bytes());
                b.extend_from_slice(&1i64.to_le_bytes());
            }
        }
        b
    }

    struct Converted {
        summary: LcpSummary,
        rows: Vec<Request>,
        meta: BTreeMap<String, String>,
    }

    fn convert_bytes(bytes: &[u8], opts: &LcpOptions) -> Result<Converted, Error> {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("t.lcp");
        std::fs::write(&input, bytes).unwrap();
        let out = dir.path().join("out.parquet");
        let summary = convert_lcp(&input, &out, opts, 3)?;
        let reader = RequestReader::open(&out).unwrap();
        let meta = reader.metadata().clone();
        let rows = reader.collect::<Result<_, _>>().unwrap();
        Ok(Converted {
            summary,
            rows,
            meta,
        })
    }

    fn convert(recs: &[Rec], opts: &LcpOptions) -> Converted {
        convert_bytes(&lcp_bytes(recs, &Hdr::default()), opts).unwrap()
    }

    fn err_of(bytes: &[u8]) -> String {
        convert_bytes(bytes, &LcpOptions::default())
            .err()
            .expect("an error")
            .to_string()
    }

    #[test]
    fn header_magic_and_version_are_checked() {
        let recs = [rec(0, 256, 1)];
        let e = err_of(&lcp_bytes(
            &recs,
            &Hdr {
                magic: 0x1234,
                ..Hdr::default()
            },
        ));
        assert!(
            e.contains("start magic") && e.contains("not an lcp file"),
            "{e}"
        );
        let e = err_of(&lcp_bytes(
            &recs,
            &Hdr {
                end_magic: 0,
                ..Hdr::default()
            },
        ));
        assert!(e.contains("end magic"), "{e}");
        let e = err_of(&lcp_bytes(
            &recs,
            &Hdr {
                version: 2,
                ..Hdr::default()
            },
        ));
        assert!(e.contains("record version 2"), "{e}");
        let e = err_of(&[0u8; 100]);
        assert!(e.contains("shorter than the 8192-byte header"), "{e}");
    }

    #[test]
    fn header_counts_must_match_the_records() {
        let recs = [rec(0, 256, 1), rec(5, 32, 17)];
        let e = err_of(&lcp_bytes(
            &recs,
            &Hdr {
                n_req: Some(3),
                ..Hdr::default()
            },
        ));
        assert!(
            e.contains("read 2 requests") && e.contains("n_req is 3"),
            "{e}"
        );
        let e = err_of(&lcp_bytes(
            &recs,
            &Hdr {
                n_block: Some(19),
                ..Hdr::default()
            },
        ));
        assert!(e.contains("read 18 block entries"), "{e}");
    }

    #[test]
    fn truncated_files_are_errors() {
        let bytes = lcp_bytes(&[rec(0, 256, 1)], &Hdr::default());
        let e = err_of(&bytes[..bytes.len() - 8]);
        assert!(e.contains("inside the block entries"), "{e}");
        let e = err_of(&bytes[..HEADER_BYTES + 30]);
        assert!(e.contains("inside the record"), "{e}");
    }

    #[test]
    fn chunks_are_every_sixteenth_block() {
        // 40 blocks, 640 tokens: chunks end at blocks 16 and 32.
        let c = convert(&[rec(0, 640, 100)], &LcpOptions::default());
        assert_eq!(c.rows[0].chunks, vec![115, 131]);
        assert_eq!(c.rows[0].input_tokens, 640);
        assert_eq!(c.rows[0].output_tokens, 5);
        assert_eq!(c.summary.chunks, 2);
        assert_eq!(c.summary.block_entries, 40);
        // 128-token chunks: every eighth block, 5 of them.
        let c = convert(
            &[rec(0, 640, 100)],
            &LcpOptions {
                chunk_tokens: 128,
                ..LcpOptions::default()
            },
        );
        assert_eq!(c.rows[0].chunks, vec![107, 115, 123, 131, 139]);
    }

    #[test]
    fn a_partial_last_block_never_completes_a_chunk() {
        // 250 tokens are 16 blocks (the last partial): no full chunk.
        // 256 tokens are 16 full blocks: one chunk.
        let recs = [rec(0, 250, 1), rec(1, 256, 17), rec(2, 257, 33)];
        assert_eq!(recs[0].blocks.len(), 16);
        assert_eq!(recs[1].blocks.len(), 16);
        assert_eq!(recs[2].blocks.len(), 17);
        let c = convert(&recs, &LcpOptions::default());
        assert_eq!(c.rows[0].chunks, Vec::<u64>::new());
        assert_eq!(c.rows[1].chunks, vec![32]);
        assert_eq!(c.rows[2].chunks, vec![48]);
        assert_eq!(c.summary.chunks_capped_by_input, 1);
        assert_eq!(c.summary.requests_without_chunks, 1);
        assert_eq!(c.summary.n_blocks_not_matching_input, 0);
    }

    #[test]
    fn the_time_origin_is_removed_and_the_epoch_added() {
        let base = 14_701_072_601_984;
        let recs = [rec(base, 16, 1), rec(base + 1_500, 16, 2)];
        let c = convert(&recs, &LcpOptions::default());
        assert_eq!(c.rows[0].timestamp, 0);
        assert_eq!(c.rows[1].timestamp, 1_500_000);
        assert_eq!(c.summary.origin_start_us, base);
        assert_eq!(
            c.meta["kvtrace.converter.origin_start_us"],
            base.to_string()
        );
        let epoch = 1_773_100_800_000_000_000; // 2026-03-10T00:00:00Z
        let c = convert(
            &recs,
            &LcpOptions {
                epoch_ns: epoch,
                ..LcpOptions::default()
            },
        );
        assert_eq!(c.rows[0].timestamp, epoch);
        assert_eq!(c.rows[1].timestamp, epoch + 1_500_000);
        assert_eq!(c.meta["kvtrace.converter.epoch_ns"], epoch.to_string());
    }

    #[test]
    fn requests_are_sorted_by_arrival_and_numbered_after_it() {
        // File order is by completion; arrivals 30, 10, 20, 10.
        let mut recs = vec![
            rec(30, 256, 1),
            rec(10, 256, 17),
            rec(20, 256, 33),
            rec(10, 256, 49),
        ];
        for (i, r) in recs.iter_mut().enumerate() {
            r.complete_us = 100 + i as i64;
        }
        let c = convert(&recs, &LcpOptions::default());
        let got: Vec<(i64, u64, Vec<u64>)> = c
            .rows
            .iter()
            .map(|r| (r.timestamp, r.req_id, r.chunks.clone()))
            .collect();
        // Ties (arrival 10) keep file order.
        assert_eq!(
            got,
            vec![
                (0, 0, vec![32]),
                (0, 1, vec![64]),
                (10_000, 2, vec![48]),
                (20_000, 3, vec![16]),
            ]
        );
        assert_eq!(c.summary.rows_out_of_order, 2);
        assert_eq!(c.summary.complete_out_of_order, 0);
        assert_eq!(c.meta["kvtrace.converter.rows_out_of_order"], "2");
    }

    #[test]
    fn the_window_keeps_offsets_in_it() {
        let base = 1_000_000;
        let recs: Vec<Rec> = (0..5)
            .map(|i| rec(base + i * 1_000_000, 256, 1 + 16 * i as u64))
            .collect();
        let c = convert(
            &recs,
            &LcpOptions {
                window_start_us: Some(1_000_000),
                window_end_us: Some(3_000_000),
                ..LcpOptions::default()
            },
        );
        let got: Vec<(i64, u64)> = c.rows.iter().map(|r| (r.timestamp, r.req_id)).collect();
        // Offsets 1 s and 2 s; 3 s is the window's end, not in it.
        assert_eq!(got, vec![(1_000_000_000, 0), (2_000_000_000, 1)]);
        assert_eq!(c.summary.before_window, 1);
        assert_eq!(c.summary.after_window, 2);
        assert_eq!(c.summary.records, 5);
        assert_eq!(c.summary.requests, 2);
        assert_eq!(c.meta["kvtrace.requests"], "2");
        assert_eq!(c.meta["kvtrace.converter.window_start_us"], "1000000");
        assert_eq!(c.meta["kvtrace.converter.window_end_us"], "3000000");
        // Only an end.
        let c = convert(
            &recs,
            &LcpOptions {
                window_end_us: Some(1),
                ..LcpOptions::default()
            },
        );
        assert_eq!(c.rows.len(), 1);
        // An empty window is refused.
        let e = convert_bytes(
            &lcp_bytes(&recs, &Hdr::default()),
            &LcpOptions {
                window_start_us: Some(5),
                window_end_us: Some(5),
                ..LcpOptions::default()
            },
        )
        .err()
        .unwrap()
        .to_string();
        assert!(e.contains("window start"), "{e}");
    }

    #[test]
    fn sessions_and_missing_output_lengths() {
        let mut a = rec(0, 32, 1);
        a.session = 0;
        a.output = -1;
        let mut b = rec(1, 32, 3);
        b.session = 4;
        let mut c2 = rec(2, 32, 5);
        c2.session = 4;
        let c = convert(&[a, b, c2], &LcpOptions::default());
        assert_eq!(c.rows[0].session_id, None);
        assert_eq!(c.rows[0].output_tokens, 0);
        assert_eq!(c.rows[1].session_id, Some(4));
        assert_eq!(c.summary.output_length_missing, 1);
        assert_eq!(c.summary.records_without_session, 1);
        assert_eq!(c.summary.source_sessions, 1);
        assert_eq!(c.summary.sessions, 1);
        assert_eq!(c.summary.multi_request_sessions, 1);
        // Another negative output_length is an error.
        let mut d = rec(0, 32, 1);
        d.output = -2;
        let e = err_of(&lcp_bytes(&[d], &Hdr::default()));
        assert!(e.contains("output_length -2"), "{e}");
    }

    #[test]
    fn chaining_and_density_are_checked() {
        // Two requests share their first chunk (prefix-interned).
        let a = rec(0, 512, 1); // blocks 1..=32, chunks 16, 32
        let mut b = rec(1, 512, 33);
        b.blocks[..16].copy_from_slice(&a.blocks[..16]);
        let c = convert(&[a.clone(), b.clone()], &LcpOptions::default());
        assert_eq!(c.rows[1].chunks, vec![16, 64]);
        assert_eq!(c.summary.distinct_chunks, 3);
        assert_eq!(c.summary.chaining_violations(), 0);
        // Block ids 33..=48 were skipped by b: new id 49 after 32.
        assert_eq!(c.summary.block_density_violations, 1);
        assert_eq!(c.summary.max_chunk_id, 64);

        // Chunk id 32 after two different parents.
        let mut d = rec(2, 512, 65);
        d.blocks[31] = 32;
        let c = convert(&[a.clone(), d], &LcpOptions::default());
        assert_eq!(c.summary.chain_parent_conflicts, 1);
        assert_eq!(c.summary.chain_position_conflicts, 0);
        assert_eq!(c.meta["kvtrace.converter.chaining_violations"], "1");

        // Chunk id 16 at position 1.
        let mut e = rec(3, 512, 65);
        e.blocks[31] = 16;
        let c = convert(&[a, e], &LcpOptions::default());
        assert_eq!(c.summary.chain_position_conflicts, 1);
        assert_eq!(c.summary.chain_parent_conflicts, 1);
    }

    #[test]
    fn a_chunk_id_of_2_pow_48_is_an_error() {
        let mut r = rec(0, 256, 1);
        r.blocks[15] = 1 << 48;
        let e = err_of(&lcp_bytes(&[r.clone()], &Hdr::default()));
        assert!(e.contains("not below 2^48"), "{e}");
        // A block that ends no chunk may have such an id.
        r.blocks[15] = 16;
        r.blocks[3] = 1 << 48;
        assert!(convert_bytes(&lcp_bytes(&[r], &Hdr::default()), &LcpOptions::default()).is_ok());
    }

    #[test]
    fn chunk_tokens_must_be_a_multiple_of_the_block() {
        let bytes = lcp_bytes(&[rec(0, 256, 1)], &Hdr::default());
        let e = convert_bytes(
            &bytes,
            &LcpOptions {
                chunk_tokens: 24,
                ..LcpOptions::default()
            },
        )
        .err()
        .unwrap()
        .to_string();
        assert!(e.contains("multiple of the file's 16-token block"), "{e}");
    }

    #[test]
    fn footer_records_source_and_counts() {
        let bytes = lcp_bytes(&[rec(0, 256, 1), rec(1, 300, 1)], &Hdr::default());
        let c = convert_bytes(&bytes, &LcpOptions::default()).unwrap();
        let sha = crate::sha256_hex(&bytes);
        for (k, v) in [
            ("kvtrace.format", "requests"),
            ("kvtrace.chunk_tokens", "256"),
            ("kvtrace.source.format", "lcp"),
            ("kvtrace.source.file", "t.lcp"),
            ("kvtrace.source.sha256", sha.as_str()),
            ("kvtrace.source.url", DATASET_URL),
            ("kvtrace.source.license", LICENSE),
            ("kvtrace.source.attribution", ATTRIBUTION),
            ("kvtrace.source.block_tokens", "16"),
            ("kvtrace.source.n_req", "2"),
            ("kvtrace.requests", "2"),
            ("kvtrace.chunks", "2"),
            ("kvtrace.converter.records", "2"),
            ("kvtrace.converter.block_entries", "35"),
            ("kvtrace.converter.distinct_chunks", "1"),
            ("kvtrace.converter.window_start_us", "none"),
        ] {
            assert_eq!(c.meta.get(k).map(String::as_str), Some(v), "{k}");
        }
        assert!(ATTRIBUTION.contains("arXiv 2609.28870"));
    }

    #[cfg(feature = "lcp-zstd")]
    #[test]
    fn zstd_input_is_read_directly() {
        let recs = [rec(5, 640, 1), rec(2, 250, 1)];
        let plain = lcp_bytes(&recs, &Hdr::default());
        let packed = zstd::encode_all(&plain[..], 3).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("t.lcp.zst");
        std::fs::write(&input, &packed).unwrap();
        let out = dir.path().join("o.parquet");
        let s = convert_lcp(&input, &out, &LcpOptions::default(), 8).unwrap();
        let rows: Vec<Request> = RequestReader::open(&out)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let want = convert_bytes(&plain, &LcpOptions::default()).unwrap();
        assert_eq!(rows, want.rows);
        assert_eq!(s.records, 2);
        let meta = RequestReader::open(&out).unwrap().metadata().clone();
        assert_eq!(meta["kvtrace.source.sha256"], crate::sha256_hex(&packed));
    }

    #[cfg(not(feature = "lcp-zstd"))]
    #[test]
    fn zstd_input_needs_the_feature() {
        let plain = lcp_bytes(&[rec(0, 256, 1)], &Hdr::default());
        let mut packed = ZSTD_MAGIC.to_vec();
        packed.extend_from_slice(&plain);
        let e = err_of(&packed);
        assert!(e.contains("lcp-zstd"), "{e}");
    }
}
