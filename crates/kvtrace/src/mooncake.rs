//! Conversion of the public Mooncake trace (FAST '25) into a request trace
//! ([`crate::format`]).
//!
//! A Mooncake trace is JSON lines, one inference request per line:
//!
//! ```text
//! {"timestamp": 27482, "input_length": 6955, "output_length": 52, "hash_ids": [46, 47, ...]}
//! ```
//!
//! `timestamp` is in milliseconds and each entry of `hash_ids` names one
//! 512-token block of the prompt; equal ids mean equal prefix content.
//! Lines must be in non-decreasing `timestamp` order, since a request
//! trace is in arrival order; an earlier timestamp is an error naming the
//! line. Equal timestamps are allowed, and common in the published traces.
//!
//! # Chunks
//!
//! The prompt is cut into chunks of `chunk_tokens` tokens (default 256,
//! LMCache v0.5.5 `lmcache/v1/config.py:90`), regardless of block
//! boundaries. For a request whose blocks hold `T` tokens in total (below),
//! chunk `j` exists when `(j + 1) * C <= T`, with `C` the chunk length. Its
//! last token is `e = (j + 1) * C - 1`, and its id is
//!
//! ```text
//! chunk_id(h[e / 512], (e % 512) / gcd(C, 512))
//! ```
//!
//! where `h` is the request's `hash_ids` ([`chunk_id`] is `hash_id << 8 |
//! sub`). A chunk is named by the block holding its last token and by where in
//! that block the token falls, in steps of `gcd(C, 512)`. When `C` divides
//! 512 this is `h << 8 | c` for sub-chunk `c` of block `h`, so equal blocks
//! give equal chunks. `512 / gcd(C, 512)` must be at most 256, so an odd `C`
//! is refused; `C = 0` is refused too.
//!
//! The id names the whole prefix only if a block id determines the blocks
//! before it. The public traces satisfy that: each block id has one
//! predecessor (the previous entry of `hash_ids`, none for the first) and one
//! position in `hash_ids`. When `C` does not divide 512 the converter checks
//! this while reading, on every entry of every `hash_ids` (also blocks in
//! which no chunk ends, and blocks after the last full chunk), keeping one
//! entry per distinct block id. It fails with the line number and the words
//! "block hash id" when an id appears with a different predecessor or
//! position. When `C` divides 512 an id names its block and sub-chunk, and
//! nothing is checked.
//!
//! Only full chunks are kept, matching LMCache's default
//! `save_unfull_chunk = False`. Every block but the last holds 512 tokens.
//! The last holds `input_length - 512 * (n - 1)` tokens for `n` ids, clamped
//! to `1..=512` because `input_length` and `hash_ids` can disagree:
//!
//! * `input_length > 512 * n`: the prompt is longer than the blocks; the last
//!   block is taken as full. Counted in `kvtrace.converter.input_beyond_blocks`.
//! * `input_length < 512 * (n - 1) + 1`: the last block would hold no token;
//!   it is taken as 1 token, so it has no full chunk. Counted in
//!   `kvtrace.converter.input_short_of_blocks`.
//!
//! `T` is `512 * (n - 1)` plus the clamped last block. Chunks are counted
//! from `hash_ids`, as above, in both cases.
//! `input_tokens` is `input_length` as given, `output_tokens` is
//! `output_length`, `req_id` is the request's 0-based index among the
//! non-empty input lines, and `session_id` is null.
//!
//! # One prefix, two chunk ids
//!
//! A Mooncake hash id covers a whole block, so a partial last block and the
//! full block that later extends it have different ids even when their first
//! tokens agree. Every full sub-chunk of a partial last block is keyed on
//! that partial block's id. A later request with the same prefix that holds
//! the block in full reads the same token positions under the full block's
//! id. LMCache, which keys a chunk on the token prefix, would hit; the
//! converted trace misses, so prefix reuse is undercounted. The trace cannot
//! show whether the tokens agree, so the count is an upper bound. At 256
//! tokens per chunk only sub-chunk 0 of such a block is full, and the
//! affected later reads on the public Mooncake traces are: conversation
//! 14,844 of 559,542 full-chunk reads (2.7%), toolagent 21,254 of 782,217
//! (2.7%), synthetic 3,001 of 237,347 (1.3%). Smaller chunks give more
//! affected sub-chunks per block.
//!
//! Re-chunking at a length that does not divide 512 has the same cost in
//! another form. The trace shows sharing only in 512-token steps. A chunk is
//! keyed on the block holding its last token, so two requests that share the
//! chunk's tokens but differ in that block get different ids and the second
//! one misses. This happens whenever the shared prefix ends inside a block
//! (for instance after a partial last block, or at a point where the
//! prompts diverge within a block) and the chunk's last token is in the
//! block after the last one the two requests share. Reuse is undercounted
//! by an amount the trace cannot show; no figure is given here for lengths
//! other than 256. The share of input tokens an unlimited prefix cache
//! serves moves with the chunk length, because a longer chunk drops more
//! tokens at the end of each prompt and starts its chunk boundaries at
//! different offsets.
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
use crate::source::{open_source, HashingReader};
use crate::{utc_now_iso8601, Error};

/// Tokens per Mooncake `hash_ids` block.
pub const SOURCE_BLOCK_TOKENS: u64 = 512;

const HASH_ID_BITS: u32 = 40;
const SUB_CHUNK_BITS: u32 = 8;

/// Chunk id `hash_id << 8 | sub`, where `hash_id` is the block holding the
/// chunk's last token and `sub` is the offset of that token in the block
/// divided by `gcd(chunk_tokens, 512)`; when `chunk_tokens` divides 512 it is
/// the sub-chunk index. Errors if `hash_id` does not fit 40 bits or `sub` 8
/// bits, so the id fits the 48 bits an object id has for it.
pub fn chunk_id(hash_id: u64, sub: u64) -> Result<u64, Error> {
    if hash_id >= 1 << HASH_ID_BITS || sub >= 1 << SUB_CHUNK_BITS {
        return Err(Error::InvalidFormat(format!(
            "mooncake: chunk id field out of range (hash_id {hash_id}, sub-chunk {sub})"
        )));
    }
    Ok(hash_id << SUB_CHUNK_BITS | sub)
}

/// Inverse of [`chunk_id`]: `(hash_id, sub)`, with `sub` as defined there.
pub fn chunk_id_fields(chunk: u64) -> (u64, u64) {
    (chunk >> SUB_CHUNK_BITS, chunk & ((1 << SUB_CHUNK_BITS) - 1))
}

/// Settings for [`convert_mooncake`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MooncakeOptions {
    /// Tokens per chunk; even, so that `512 / gcd(chunk_tokens, 512)` is at
    /// most 256. It need not divide [`SOURCE_BLOCK_TOKENS`].
    pub chunk_tokens: u64,
}

impl Default for MooncakeOptions {
    /// 256-token chunks.
    fn default() -> Self {
        Self { chunk_tokens: 256 }
    }
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

impl MooncakeOptions {
    fn validate(&self) -> Result<(), Error> {
        let c = self.chunk_tokens;
        if c == 0 {
            return Err(Error::InvalidFormat(
                "mooncake: chunk tokens must be at least 1".into(),
            ));
        }
        if c > u64::from(u32::MAX) {
            return Err(Error::InvalidFormat(format!(
                "mooncake: chunk tokens ({c}) exceed the chunk_tokens field's u32 range"
            )));
        }
        let step = gcd(c, SOURCE_BLOCK_TOKENS);
        if SOURCE_BLOCK_TOKENS / step > 1 << SUB_CHUNK_BITS {
            return Err(Error::InvalidFormat(format!(
                "mooncake: chunk tokens ({c}) must be even: a chunk is named by the offset of \
                 its last token in a {SOURCE_BLOCK_TOKENS}-token block in steps of \
                 gcd({c}, {SOURCE_BLOCK_TOKENS}) = {step}, which gives {} offsets, and an id \
                 has room for {}",
                SOURCE_BLOCK_TOKENS / step,
                1 << SUB_CHUNK_BITS
            )));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct MooncakeRecord {
    timestamp: i64,
    input_length: i64,
    output_length: i64,
    hash_ids: Vec<u64>,
}

/// How a request's `input_length` relates to its `hash_ids`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Agreement {
    /// `512 * (n - 1) < input_length <= 512 * n`.
    Agrees,
    /// `input_length > 512 * n`.
    Beyond,
    /// `input_length < 512 * (n - 1) + 1`.
    Short,
}

/// One parsed line: the request (with `req_id` unset), how its length agrees
/// with its blocks, and its block hash ids.
fn parse_request(
    line: &str,
    lineno: usize,
    chunk_tokens: u64,
) -> Result<(Request, Agreement, Vec<u64>), Error> {
    let err = |msg: String| Error::InvalidFormat(format!("mooncake line {lineno}: {msg}"));
    let r: MooncakeRecord = serde_json::from_str(line).map_err(|e| err(e.to_string()))?;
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
    let last = last.clamp(1, block) as u64;

    for &h in &r.hash_ids {
        if h >= 1 << HASH_ID_BITS {
            return Err(err(format!("hash id {h} does not fit {HASH_ID_BITS} bits")));
        }
    }
    let total = if n == 0 {
        0
    } else {
        SOURCE_BLOCK_TOKENS * (n as u64 - 1) + last
    };
    let step = gcd(chunk_tokens, SOURCE_BLOCK_TOKENS);
    let count = total / chunk_tokens;
    let mut chunks = Vec::with_capacity(count as usize);
    for j in 0..count {
        let e = (j + 1) * chunk_tokens - 1;
        let h = r.hash_ids[(e / SOURCE_BLOCK_TOKENS) as usize];
        chunks.push(chunk_id(h, (e % SOURCE_BLOCK_TOKENS) / step)?);
    }
    let timestamp = r
        .timestamp
        .checked_mul(1_000_000)
        .ok_or_else(|| err("timestamp out of range".into()))?;
    Ok((
        Request::new(timestamp, 0, input_tokens, output_tokens, chunks),
        agreement,
        r.hash_ids,
    ))
}

// ---------------------------------------------------------------------------
// Conversion
// ---------------------------------------------------------------------------

/// Result of [`convert_mooncake`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MooncakeSummary {
    /// Requests (non-empty input lines) written.
    pub requests: u64,
    /// Full chunks over all requests.
    pub chunks: u64,
    /// Requests with no full chunk.
    pub requests_without_chunks: u64,
    /// Requests whose `input_length` exceeds `512 × len(hash_ids)`.
    pub input_beyond_blocks: u64,
    /// Requests whose `input_length` leaves the last block empty
    /// (`< 512 × (len(hash_ids) - 1) + 1`).
    pub input_short_of_blocks: u64,
}

/// Predecessor recorded for a request's first block.
const NO_PREDECESSOR: u64 = u64::MAX;

/// Record each block hash id's predecessor and position in `seen`, and fail
/// naming `lineno` when an id was recorded with different ones.
fn check_prefix_ids(
    hash_ids: &[u64],
    seen: &mut HashMap<u64, (u64, u64)>,
    lineno: usize,
) -> Result<(), Error> {
    let mut prev = NO_PREDECESSOR;
    for (j, &id) in hash_ids.iter().enumerate() {
        let here = (prev, j as u64);
        let first = *seen.entry(id).or_insert(here);
        if first != here {
            let describe = |(p, pos): (u64, u64)| {
                if p == NO_PREDECESSOR {
                    format!("no predecessor at position {pos}")
                } else {
                    format!("predecessor {p} at position {pos}")
                }
            };
            return Err(Error::InvalidFormat(format!(
                "mooncake line {lineno}: block hash id {id} has {} here and {} earlier, so it does \
                 not determine the blocks before it; this chunk length cannot be used on this trace",
                describe(here),
                describe(first)
            )));
        }
        prev = id;
    }
    Ok(())
}

/// Convert a Mooncake trace (JSON lines) into a request trace. See the
/// [module documentation](self).
pub fn convert_mooncake(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    opts: &MooncakeOptions,
    batch_size: usize,
) -> Result<MooncakeSummary, Error> {
    opts.validate()?;
    let input = input.as_ref();
    let output = output.as_ref();
    let (file, input_meta) = open_source(input, "mooncake")?;
    let out = plan_output(input, &input_meta, output)?;
    let created = utc_now_iso8601();
    let chunk_tokens = u32::try_from(opts.chunk_tokens).expect("validated: fits u32");

    let write = || -> Result<MooncakeSummary, Error> {
        let mut writer = RequestWriter::create(out.target(), chunk_tokens, batch_size)?;
        let mut reader = BufReader::new(HashingReader::new(file));
        let mut summary = MooncakeSummary::default();
        let mut line = String::new();
        let mut lineno = 0;
        let mut prev_timestamp = None;
        // Per block hash id: (predecessor id or NO_PREDECESSOR, position). Used only
        // when the chunk length does not divide the source block.
        let check_prefixes = !SOURCE_BLOCK_TOKENS.is_multiple_of(opts.chunk_tokens);
        let mut seen: HashMap<u64, (u64, u64)> = HashMap::new();
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            lineno += 1;
            if line.trim().is_empty() {
                continue;
            }
            let (mut req, agreement, hash_ids) = parse_request(&line, lineno, opts.chunk_tokens)?;
            // The writer refuses this too; checking here names the line.
            if let Some(prev) = prev_timestamp.filter(|&p| req.timestamp < p) {
                return Err(Error::InvalidFormat(format!(
                    "mooncake line {lineno}: timestamp {} ns is before the previous request's \
                     {prev} ns; a request trace must be in arrival order",
                    req.timestamp
                )));
            }
            if check_prefixes {
                check_prefix_ids(&hash_ids, &mut seen, lineno)?;
            }
            prev_timestamp = Some(req.timestamp);
            req.req_id = summary.requests;
            summary.requests += 1;
            summary.chunks += req.chunks.len() as u64;
            summary.requests_without_chunks += u64::from(req.chunks.is_empty());
            match agreement {
                Agreement::Agrees => {}
                Agreement::Beyond => summary.input_beyond_blocks += 1,
                Agreement::Short => summary.input_short_of_blocks += 1,
            }
            writer.write(&req)?;
        }
        let sha256 = reader.into_inner().sha256_hex();
        let file_name = input
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        for (k, v) in [
            ("kvtrace.created", created.clone()),
            ("kvtrace.source.format", "mooncake".to_string()),
            ("kvtrace.source.file", file_name),
            ("kvtrace.source.sha256", sha256),
            (
                "kvtrace.source.block_tokens",
                SOURCE_BLOCK_TOKENS.to_string(),
            ),
            (
                "kvtrace.converter.chunk_id",
                "hash_id<<8 | offset of the chunk's last token in its 512-token block / gcd(chunk_tokens, 512)".to_string(),
            ),
            (
                "kvtrace.converter.partial_chunks",
                "dropped (only full chunks are listed)".to_string(),
            ),
            ("kvtrace.converter.session_id", "null".to_string()),
            ("kvtrace.requests", summary.requests.to_string()),
            ("kvtrace.chunks", summary.chunks.to_string()),
            (
                "kvtrace.converter.requests_without_chunks",
                summary.requests_without_chunks.to_string(),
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
    use std::fs::File;

    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mooncake")
            .join(name)
    }

    /// An input whose second line does not parse.
    fn bad_input() -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.jsonl");
        std::fs::write(
            &path,
            "{\"timestamp\": 0, \"input_length\": 512, \"output_length\": 1, \"hash_ids\": [1]}\n\
             not json\n",
        )
        .unwrap();
        (dir, path)
    }

    fn line(input_length: i64, ids: &[u64]) -> String {
        format!(
            r#"{{"timestamp": 0, "input_length": {input_length}, "output_length": 3, "hash_ids": {ids:?}}}"#
        )
    }

    /// `(hash_id, sub)` of each chunk and the agreement case.
    fn chunks(input_length: i64, ids: &[u64], chunk_tokens: u64) -> (Vec<(u64, u64)>, Agreement) {
        let (r, a, _) = parse_request(&line(input_length, ids), 1, chunk_tokens).unwrap();
        (r.chunks.iter().map(|&c| chunk_id_fields(c)).collect(), a)
    }

    #[test]
    fn chunk_id_layout() {
        assert_eq!(chunk_id(0, 0).unwrap(), 0);
        assert_eq!(chunk_id(5, 3).unwrap(), 5 << 8 | 3);
        assert_eq!(
            chunk_id_fields(chunk_id((1 << 40) - 1, 255).unwrap()),
            ((1 << 40) - 1, 255)
        );
        assert!(chunk_id(1 << 40, 0).is_err());
        assert!(chunk_id(0, 256).is_err());
    }

    #[test]
    fn full_chunks_only() {
        use Agreement::*;
        // 700 tokens: block 1 has 188 tokens, less than a chunk.
        assert_eq!(chunks(700, &[0, 1], 256), (vec![(0, 0), (0, 1)], Agrees));
        // 812 tokens: block 1 has 300 tokens, one full chunk and 44 dropped.
        assert_eq!(
            chunks(812, &[0, 1], 256),
            (vec![(0, 0), (0, 1), (1, 0)], Agrees)
        );
        // 1024 tokens: both blocks full.
        assert_eq!(
            chunks(1024, &[0, 1], 256),
            (vec![(0, 0), (0, 1), (1, 0), (1, 1)], Agrees)
        );
        // 1100 tokens over 3 blocks: 512 + 512 + 76; the 76 are dropped.
        assert_eq!(chunks(1100, &[0, 1, 2], 256).0.len(), 4);
        // Fewer tokens than one chunk: no chunks at all.
        assert_eq!(chunks(255, &[6], 256), (vec![], Agrees));
        // 128-token chunks: block 1 of 680 tokens has 168, one full chunk.
        assert_eq!(
            chunks(680, &[0, 1], 128),
            (vec![(0, 0), (0, 1), (0, 2), (0, 3), (1, 0)], Agrees)
        );
    }

    #[test]
    fn input_length_disagreeing_with_hash_ids() {
        use Agreement::*;
        // Beyond the blocks: the last block is taken as full.
        assert_eq!(chunks(2000, &[3], 256), (vec![(3, 0), (3, 1)], Beyond));
        assert_eq!(chunks(513, &[3], 256).1, Beyond);
        assert_eq!(chunks(512, &[3], 256).1, Agrees);
        // Short of the blocks: the last block has 1 token and no chunk, the
        // earlier full block keeps both of its chunks.
        assert_eq!(chunks(300, &[4, 5], 256), (vec![(4, 0), (4, 1)], Short));
        assert_eq!(chunks(512, &[4, 5], 256).1, Short);
        assert_eq!(chunks(513, &[4, 5], 256).1, Agrees);
        // No ids: no chunks; any positive length is beyond them.
        assert_eq!(chunks(0, &[], 256), (vec![], Agrees));
        assert_eq!(chunks(10, &[], 256), (vec![], Beyond));
    }

    #[test]
    fn lines_are_validated() {
        let err = |l: &str| {
            parse_request(l, 3, 256)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        };
        let e = err(
            r#"{"timestamp": 0, "input_length": -9223372036854775808, "output_length": 0, "hash_ids": [1, 2]}"#,
        );
        assert!(
            e.contains("line 3") && e.contains("negative input_length"),
            "{e}"
        );
        let e = err(
            r#"{"timestamp": 0, "input_length": 4294967296, "output_length": 0, "hash_ids": [1]}"#,
        );
        assert!(e.contains("u32"), "{e}");
        let e = err(r#"{"timestamp": 0, "input_length": 1, "output_length": -1, "hash_ids": [1]}"#);
        assert!(e.contains("output_length"), "{e}");
        let e = err(r#"{"timestamp": 0, "input_length": 1, "hash_ids": [1]}"#);
        assert!(e.contains("output_length"), "{e}");
        let e = err(
            r#"{"timestamp": 0, "input_length": 1, "output_length": 0, "hash_ids": [1099511627776]}"#,
        );
        assert!(e.contains("40 bits"), "{e}");
        let e = err(
            r#"{"timestamp": 9223372036854775807, "input_length": 1, "output_length": 0, "hash_ids": []}"#,
        );
        assert!(e.contains("timestamp"), "{e}");
        let (r, _, _) = parse_request(
            r#"{"timestamp": 7, "input_length": 4294967295, "output_length": 9, "hash_ids": [1]}"#,
            1,
            256,
        )
        .unwrap();
        assert_eq!(
            (r.timestamp, r.input_tokens, r.output_tokens),
            (7_000_000, u32::MAX, 9)
        );
    }

    /// Chunk ids by the rule for a chunk length that divides 512: sub-chunk
    /// `c` of block `h` is `h << 8 | c`, whole chunks of each block.
    fn legacy_chunks(input_length: i64, ids: &[u64], chunk_tokens: u64) -> Vec<u64> {
        let n = ids.len();
        let last = (input_length - 512 * n.saturating_sub(1) as i64).clamp(1, 512) as u64;
        let mut out = Vec::new();
        for (i, &h) in ids.iter().enumerate() {
            let tokens = if i + 1 < n { 512 } else { last };
            for c in 0..tokens / chunk_tokens {
                out.push(h << 8 | c);
            }
        }
        out
    }

    #[test]
    fn divisors_of_512_keep_their_ids() {
        for c in [2, 4, 16, 64, 128, 256, 512] {
            for n in 0..5usize {
                let ids: Vec<u64> = (0..n as u64).map(|i| 100 + 7 * i).collect();
                for input in [
                    0, 1, 255, 256, 300, 511, 512, 513, 700, 1024, 1100, 2000, 2560,
                ] {
                    let (r, _, _) = parse_request(&line(input, &ids), 1, c).unwrap();
                    assert_eq!(
                        r.chunks,
                        legacy_chunks(input, &ids, c),
                        "chunk {c}, {n} blocks, input {input}"
                    );
                }
            }
        }
    }

    #[test]
    fn fixture_at_256_gives_the_block_ids() {
        let (_, reader) = convert_fixture(&MooncakeOptions::default());
        let rows: Vec<Request> = reader.collect::<Result<_, _>>().unwrap();
        let want = [
            legacy_chunks(700, &[0, 1], 256),
            legacy_chunks(1100, &[0, 1, 2], 256),
            legacy_chunks(2000, &[3], 256),
            legacy_chunks(300, &[4, 5], 256),
        ];
        let got: Vec<_> = rows.into_iter().map(|r| r.chunks).collect();
        assert_eq!(got, want);
    }

    #[test]
    fn chunks_of_544_tokens() {
        use Agreement::*;
        // 1536 tokens, three full blocks: chunk 0 ends at token 543, in block
        // 1 at offset 31 (sub 0; its tokens span blocks 0 and 1). Chunk 1
        // ends at token 1087, in block 2 at offset 63 (sub 1). Chunk 2 would
        // end at 1631.
        assert_eq!(
            chunks(1536, &[10, 11, 12], 544),
            (vec![(11, 0), (12, 1)], Agrees)
        );
        // Partial last block of 76 tokens (T = 1100): chunk 1 still ends in it.
        assert_eq!(
            chunks(1100, &[10, 11, 12], 544),
            (vec![(11, 0), (12, 1)], Agrees)
        );
        // 63 tokens in the last block (T = 1087): chunk 1 does not fit.
        assert_eq!(chunks(1087, &[10, 11, 12], 544), (vec![(11, 0)], Agrees));
        // input_length beyond the blocks: the last block counts as full,
        // T = 1024, one chunk.
        assert_eq!(chunks(5000, &[3, 4], 544), (vec![(4, 0)], Beyond));
        // One block holds at most 512 tokens: no chunk.
        assert_eq!(chunks(5000, &[3], 544), (vec![], Beyond));
        // input_length short of the blocks: the last block counts as 1
        // token, T = 1025, one chunk.
        assert_eq!(chunks(100, &[3, 4, 5], 544), (vec![(4, 0)], Short));
        // No blocks, no chunks.
        assert_eq!(chunks(5000, &[], 544), (vec![], Beyond));
        // A chunk length above 512: chunk 0 of 1024 tokens ends in block 1
        // at its last token (offset 511, gcd 512).
        assert_eq!(chunks(1024, &[8, 9], 1024), (vec![(9, 0)], Agrees));
    }

    fn convert_lines(c: u64, lines: &[(i64, &[u64])]) -> Result<MooncakeSummary, Error> {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.jsonl");
        let text: String = lines.iter().map(|(n, ids)| line(*n, ids) + "\n").collect();
        std::fs::write(&input, text).unwrap();
        convert_mooncake(
            &input,
            dir.path().join("out.parquet"),
            &MooncakeOptions { chunk_tokens: c },
            16,
        )
    }

    #[test]
    fn id_with_two_predecessors_is_refused_when_chunks_do_not_divide_512() {
        // Chunk 1 is (3, 1) in both lines; its predecessor is (2, 0) in the
        // first and (7, 0) in the second.
        let lines: [(i64, &[u64]); 2] = [(1536, &[1, 2, 3]), (1536, &[1, 7, 3])];
        let e = convert_lines(544, &lines).unwrap_err().to_string();
        assert!(
            e.contains("line 2") && e.contains("block hash id") && e.contains("predecessor"),
            "{e}"
        );
        // At 256 an id names its block and sub-chunk, so the same lines pass.
        assert!(convert_lines(256, &lines).is_ok());
        // The same blocks with the same predecessors pass at 544.
        let same: [(i64, &[u64]); 2] = [(1536, &[1, 2, 3]), (1600, &[1, 2, 3, 9])];
        assert!(convert_lines(544, &same).is_ok());
    }

    #[test]
    fn differing_block_without_a_chunk_end_is_refused() {
        // At 544, [1,2] and [7,2] both give chunk (2, 0) with input 1024:
        // block 0 holds no chunk end. Refused at line 2, accepted at 256.
        let lines: [(i64, &[u64]); 2] = [(1024, &[1, 2]), (1024, &[7, 2])];
        let e = convert_lines(544, &lines).unwrap_err().to_string();
        assert!(e.contains("line 2") && e.contains("block hash id 2"), "{e}");
        assert!(convert_lines(256, &lines).is_ok());
        // At 1024 every other block is skipped.
        let mid: [(i64, &[u64]); 2] = [(2048, &[1, 2, 3, 4]), (2048, &[1, 2, 9, 4])];
        let e = convert_lines(1024, &mid).unwrap_err().to_string();
        assert!(e.contains("line 2") && e.contains("block hash id 4"), "{e}");
        assert!(convert_lines(256, &mid).is_ok());
        // Block 2 is after the last full chunk: 1087 tokens hold one chunk of
        // 544, which ends in block 1.
        let tail: [(i64, &[u64]); 2] = [(1087, &[1, 2, 3]), (1087, &[1, 4, 3])];
        let e = convert_lines(544, &tail).unwrap_err().to_string();
        assert!(e.contains("line 2") && e.contains("block hash id 3"), "{e}");
    }

    #[test]
    fn repeated_block_id_in_one_request_is_refused() {
        // [1,1,1,1]: id 1 has no predecessor at position 0 and itself at 1.
        let lines: [(i64, &[u64]); 1] = [(2048, &[1, 1, 1, 1])];
        let e = convert_lines(544, &lines).unwrap_err().to_string();
        assert!(e.contains("line 1") && e.contains("block hash id 1"), "{e}");
        assert!(convert_lines(256, &lines).is_ok());
    }

    #[test]
    fn odd_chunk_length_is_refused_with_the_reason() {
        let e = convert_lines(545, &[(1536, &[1, 2, 3])])
            .unwrap_err()
            .to_string();
        assert!(e.contains("even") && e.contains("gcd(545, 512)"), "{e}");
        assert!(convert_lines(0, &[(1536, &[1, 2, 3])]).is_err());
    }

    #[test]
    fn options_are_validated() {
        for (c, ok) in [
            (300, true),
            (544, true),
            (1024, true),
            (0, false),
            (1, false),
            (3, false),
            (545, false),
            (2, true),
            (256, true),
            (512, true),
            (u64::from(u32::MAX) - 1, true),
            (1 << 32, false),
        ] {
            let opts = MooncakeOptions { chunk_tokens: c };
            assert_eq!(opts.validate().is_ok(), ok, "chunk_tokens {c}");
        }
    }

    #[test]
    fn input_must_be_a_regular_uncompressed_file() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.parquet");
        let opts = MooncakeOptions::default();
        let err = convert_mooncake(dir.path(), &out, &opts, 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with("Invalid format: mooncake:") && err.contains("is a directory"),
            "{err}"
        );
        for name in ["trace.jsonl.zst", "trace.jsonl.ZST", "trace.jsonl.Gz"] {
            let path = dir.path().join(name);
            std::fs::write(&path, b"").unwrap();
            let err = convert_mooncake(&path, &out, &opts, 4)
                .unwrap_err()
                .to_string();
            assert!(
                err.starts_with("Invalid format: mooncake:") && err.contains("decompress"),
                "{name}: {err}"
            );
        }
        assert!(!out.exists());
    }

    fn convert_fixture(opts: &MooncakeOptions) -> (MooncakeSummary, RequestReader) {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.parquet");
        // Batch size 3 so the output spans several record batches.
        let summary = convert_mooncake(fixture("trace.jsonl"), &out, opts, 3).unwrap();
        crate::format::assert_unfiltered_file(&out);
        (summary, RequestReader::open(&out).unwrap())
    }

    #[test]
    fn end_to_end() {
        let (summary, reader) = convert_fixture(&MooncakeOptions::default());
        assert_eq!(
            summary,
            MooncakeSummary {
                requests: 4,
                chunks: 10,
                requests_without_chunks: 0,
                input_beyond_blocks: 1,
                input_short_of_blocks: 1,
            }
        );
        assert_eq!(reader.chunk_tokens(), 256);
        let meta = reader.metadata().clone();
        let rows: Vec<Request> = reader.collect::<Result<_, _>>().unwrap();
        let c = |h, s| chunk_id(h, s).unwrap();
        let want = [
            // t = 0 ms, 700 tokens: [0, 1]; block 1's 188 tokens dropped.
            (0, 700, 5, vec![c(0, 0), c(0, 1)]),
            // t = 3 ms, 1100 tokens: [0, 1, 2]; block 2's 76 tokens dropped.
            (3, 1100, 5, vec![c(0, 0), c(0, 1), c(1, 0), c(1, 1)]),
            // t = 5 ms, 2000 tokens: [3], beyond the one block.
            (5, 2000, 1, vec![c(3, 0), c(3, 1)]),
            // t = 7 ms, 300 tokens: [4, 5], short of the two blocks.
            (7, 300, 1, vec![c(4, 0), c(4, 1)]),
        ];
        assert_eq!(rows.len(), want.len());
        for (i, (r, (ms, input, output, chunks))) in rows.iter().zip(want).enumerate() {
            assert_eq!(r.req_id, i as u64);
            assert_eq!(r.timestamp, ms * 1_000_000, "request {i}");
            assert_eq!(
                (r.input_tokens, r.output_tokens),
                (input, output),
                "request {i}"
            );
            assert_eq!(r.chunks, chunks, "request {i}");
            assert_eq!(r.session_id, None);
        }

        let sha = crate::sha256_hex(&std::fs::read(fixture("trace.jsonl")).unwrap());
        for (k, v) in [
            ("kvtrace.format", "requests"),
            ("kvtrace.version", "1"),
            ("kvtrace.chunk_tokens", "256"),
            ("kvtrace.source.format", "mooncake"),
            ("kvtrace.source.file", "trace.jsonl"),
            ("kvtrace.source.sha256", sha.as_str()),
            ("kvtrace.source.block_tokens", "512"),
            ("kvtrace.requests", "4"),
            ("kvtrace.chunks", "10"),
            ("kvtrace.max_chunks", "4"),
            ("kvtrace.converter.requests_without_chunks", "0"),
            ("kvtrace.converter.input_beyond_blocks", "1"),
            ("kvtrace.converter.input_short_of_blocks", "1"),
        ] {
            assert_eq!(meta.get(k).map(String::as_str), Some(v), "{k}");
        }
        assert!(meta["kvtrace.created"].ends_with("+00:00"));
        assert!(meta["kvtrace.converter.chunk_id"].starts_with("hash_id<<8"));
    }

    #[test]
    fn blank_lines_take_no_request_id() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("trace.jsonl");
        std::fs::write(
            &input,
            "\n{\"timestamp\": 0, \"input_length\": 300, \"output_length\": 1, \"hash_ids\": [1]}\n\
             \n\
             {\"timestamp\": 1, \"input_length\": 0, \"output_length\": 1, \"hash_ids\": []}\n\
             {\"timestamp\": 2, \"input_length\": 600, \"output_length\": 1, \"hash_ids\": [2, 3]}\n",
        )
        .unwrap();
        let out = dir.path().join("out.parquet");
        let summary = convert_mooncake(&input, &out, &MooncakeOptions::default(), 4).unwrap();
        assert_eq!((summary.requests, summary.requests_without_chunks), (3, 1));
        let got: Vec<(u64, usize)> = RequestReader::open(&out)
            .unwrap()
            .map(|r| r.map(|r| (r.req_id, r.chunks.len())))
            .collect::<Result<_, _>>()
            .unwrap();
        // The request without hash_ids is id 1 and has no chunks.
        assert_eq!(got, [(0, 1), (1, 0), (2, 2)]);
    }

    #[test]
    fn out_of_order_timestamps_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("trace.jsonl");
        std::fs::write(
            &input,
            "{\"timestamp\": 5, \"input_length\": 1, \"output_length\": 1, \"hash_ids\": [1]}\n\
             {\"timestamp\": 5, \"input_length\": 1, \"output_length\": 1, \"hash_ids\": [1]}\n\
             \n\
             {\"timestamp\": 4, \"input_length\": 1, \"output_length\": 1, \"hash_ids\": [1]}\n",
        )
        .unwrap();
        let out = dir.path().join("out.parquet");
        let err = convert_mooncake(&input, &out, &MooncakeOptions::default(), 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(
                "mooncake line 4: timestamp 4000000 ns is before the previous request's 5000000 ns"
            ),
            "{err}"
        );
        assert!(!out.exists());
    }

    #[test]
    fn output_never_overwrites_the_input() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("trace.jsonl");
        std::fs::copy(fixture("trace.jsonl"), &input).unwrap();
        let before = std::fs::read(&input).unwrap();
        let opts = MooncakeOptions::default();

        let mut outputs = vec![input.clone(), dir.path().join(".").join("trace.jsonl")];
        #[cfg(unix)]
        {
            let link = dir.path().join("link.parquet");
            std::os::unix::fs::symlink(&input, &link).unwrap();
            let hard = dir.path().join("hard.parquet");
            std::fs::hard_link(&input, &hard).unwrap();
            outputs.extend([link, hard]);
        }
        for out in outputs {
            let err = convert_mooncake(&input, &out, &opts, 4)
                .err()
                .unwrap()
                .to_string();
            assert!(
                err.contains("is the input file"),
                "{}: {err}",
                out.display()
            );
            assert_eq!(std::fs::read(&input).unwrap(), before);
        }
    }

    #[test]
    fn output_is_replaced_only_on_success() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out.parquet");
        std::fs::write(&out, b"keep").unwrap();

        // A failing run leaves the existing output and no temporary file.
        let opts = MooncakeOptions::default();
        let (_bad_dir, bad) = bad_input();
        assert!(convert_mooncake(&bad, &out, &opts, 4).is_err());
        assert_eq!(std::fs::read(&out).unwrap(), b"keep");

        // A read-only output is refused up front and left as it was.
        let mut perms = std::fs::metadata(&out).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&out, perms.clone()).unwrap();
        let err = convert_mooncake(fixture("trace.jsonl"), &out, &opts, 4)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("read-only"), "{err}");
        assert_eq!(std::fs::read(&out).unwrap(), b"keep");
        #[allow(clippy::permissions_set_readonly_false)]
        perms.set_readonly(false);
        std::fs::set_permissions(&out, perms).unwrap();

        // A successful run replaces a writable output.
        convert_mooncake(fixture("trace.jsonl"), &out, &opts, 4).unwrap();
        assert_eq!(RequestReader::open(&out).unwrap().total_requests(), 4);
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["out.parquet"]);
    }

    #[test]
    fn output_directory_is_refused_before_any_work() {
        let dir = tempfile::tempdir().unwrap();
        // An input that fails to parse: the output check comes first.
        let (_bad_dir, bad) = bad_input();
        let opts = MooncakeOptions::default();
        let err = convert_mooncake(&bad, dir.path(), &opts, 4)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("is a directory"), "{err}");
        assert!(err.contains(&*dir.path().to_string_lossy()), "{err}");
    }

    #[test]
    fn temp_names_are_unique_per_call() {
        let dir = tempfile::tempdir().unwrap();
        let input = fixture("trace.jsonl");
        let meta = std::fs::metadata(&input).unwrap();
        let out = dir.path().join("out.parquet");
        let a = plan_output(&input, &meta, &out).unwrap();
        let b = plan_output(&input, &meta, &out).unwrap();
        assert_eq!(a.dest, out);
        assert_ne!(a.temp.unwrap(), b.temp.unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_output_writes_through_the_link() {
        let dir = tempfile::tempdir().unwrap();
        let real_dir = dir.path().join("real");
        std::fs::create_dir(&real_dir).unwrap();
        let target = real_dir.join("target.parquet");
        std::fs::write(&target, b"old").unwrap();
        let link = dir.path().join("link.parquet");
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let opts = MooncakeOptions::default();
        convert_mooncake(fixture("trace.jsonl"), &link, &opts, 4).unwrap();
        assert!(std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        assert_eq!(RequestReader::open(&target).unwrap().total_requests(), 4);
        let names: Vec<_> = std::fs::read_dir(&real_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["target.parquet"]);

        // A dangling link is refused.
        let dangling = dir.path().join("dangling.parquet");
        std::os::unix::fs::symlink(dir.path().join("missing/x.parquet"), &dangling).unwrap();
        let err = convert_mooncake(fixture("trace.jsonl"), &dangling, &opts, 4)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("symlink"), "{err}");
    }

    /// The writer cannot create its temporary file: the existing output must
    /// survive.
    #[cfg(unix)]
    #[test]
    fn unwritable_output_directory_keeps_existing_output() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let sub = dir.path().join("out");
        std::fs::create_dir(&sub).unwrap();
        let out = sub.join("out.parquet");
        std::fs::write(&out, b"keep").unwrap();
        std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o555)).unwrap();
        // Root ignores the permissions; nothing to test then.
        let probe = sub.join("probe");
        if File::create(&probe).is_ok() {
            std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
            return;
        }
        let opts = MooncakeOptions::default();
        let result = convert_mooncake(fixture("trace.jsonl"), &out, &opts, 4);
        let kept = std::fs::read(&out).unwrap();
        std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(result.is_err());
        assert_eq!(kept, b"keep");
    }
}
