//! Conversion of the LMCache Agentic Dataset Collection into a request trace
//! ([`crate::format`]). Feature `lmcache-agentic` (on by default).
//!
//! The dataset (<https://huggingface.co/datasets/sammshen/lmcache-agentic-traces>,
//! CC BY 4.0; used by ZipBack, arXiv 2612.34404) holds multi-turn agent
//! sessions from SWE-bench Verified, GAIA and WildClaw, split over
//! `data/train-0000N-of-00005.parquet`. One row is one LLM request:
//!
//! | Column          | Type                              | Used as |
//! |-----------------|-----------------------------------|---------|
//! | `session_id`    | string                            | session; its text before the first `__` is the source |
//! | `model`         | string                            | not used |
//! | `input`         | list of message structs           | rendered and tokenized: `input_tokens`, `chunks` |
//! | `pre_gap`       | double, seconds                   | timestamps ([`Timing`]) |
//! | `output_length` | int64                             | `output_tokens` |
//!
//! A message struct has `role`, `content` (string), `tool_calls` (list of
//! `{id, type, function: {name, arguments}}`), `tool_call_id` and `name`;
//! a null field is left out of the message given to the template. The rows
//! have no turn number and no timestamp: a session's turns are its rows in
//! file order, so a session's rows must be contiguous (an error otherwise),
//! and files are read in the order given.
//!
//! # Tokens and chunks
//!
//! Each row's `input` is rendered with a chat template as Hugging Face
//! `transformers` does (`apply_chat_template` with
//! `add_generation_prompt=True`, `tools` and `documents` None: Jinja with
//! `trim_blocks` and `lstrip_blocks`, `tojson` as Python's `json.dumps`
//! with `ensure_ascii=False` by default, refusing a value nested deeper
//! than 128 or an `indent` above 64 or below 0), and the text is tokenized
//! with a `tokenizer.json` without added special tokens (as vLLM does for a
//! chat prompt). `input_tokens` is the token
//! count. The tokens are cut into `chunk_tokens`-token chunks and only full
//! chunks are kept (LMCache's default `save_unfull_chunk = False`). Chunk `k`
//! is named by a hash chained over chunks `0..=k` (SHA-256 of the previous
//! chunk's hash and the chunk's token ids), so equal ids mean equal
//! prefixes; the hashes are renumbered densely from 0 in order of first
//! appearance in the written order.
//!
//! A tool call's `arguments` reach the template as the dataset's JSON
//! string, as in `transformers`; vLLM parses them into an object first.
//! Qwen3's template writes a string unquoted and unchanged and an object
//! with `tojson`, so the two differ where the dataset's JSON is not
//! formatted as `json.dumps` writes it (`[60,150]` against `[60, 150]`).
//! A template that applies `tojson` to the arguments whatever their type
//! writes a quoted string here and an object in vLLM.
//!
//! The tokenizer and template are inputs: the converter records their names
//! and revisions as given and their files' SHA-256 in the footer. It runs
//! nothing from the dataset.
//!
//! # Prefix check
//!
//! The dataset says each row's `input` extends the previous row's in the
//! same session. The converter checks, for each request after a session's
//! first, that the previous request's chunks are a prefix of its chunks,
//! and lists each one that is not ([`PrefixException`]) with the reason:
//!
//! * [`ExceptionKind::Data`]: the messages are not an extension of the
//!   previous request's messages;
//! * [`ExceptionKind::ResponseNotInInput`]: they are, but the first new
//!   message is not the previous request's response, so the previous
//!   rendering's generation prompt (`<|im_start|>assistant\n` for Qwen) is
//!   not followed by it (data: the agent dropped the response). The test:
//!   this rendering does not start with the previous one, does start with
//!   the previous messages rendered without the generation prompt, and the
//!   first new message is not an `assistant` message;
//! * [`ExceptionKind::TemplateRewrite`]: they are, and either the
//!   template's rendering of the previous messages without the generation
//!   prompt is not a prefix of this rendering (the template rewrites
//!   earlier turns; Qwen3's, for instance, drops the reasoning of assistant
//!   turns before the last user query, so a turn whose new messages include
//!   a user query after an assistant turn with reasoning that was after the
//!   last one rewrites it), or it is and the first new message is an
//!   `assistant` message (the template does not repeat its generation
//!   prompt before the response: DeepSeek-R1-Distill's ends it with
//!   `<think>\n`, which its history turns do not have);
//! * [`ExceptionKind::Tokenization`]: the rendered text extends, but the
//!   tokens do not (a token that merges across the old end).
//!
//! Only requests whose full chunks differ are listed, so how many are
//! listed depends on `chunk_tokens`. Every checked request that passes the
//! `ResponseNotInInput` test is counted, listed or not
//! ([`LmcacheAgenticSummary::responses_not_in_input`]).
//!
//! # Timestamps
//!
//! The dataset has no absolute times. The converter assigns them
//! ([`Timing`]), then sorts the requests by `(timestamp, session, turn)`;
//! `req_id` is the index in that order. Session `s` (0-based, in file order
//! of the written sessions) starts at `s × session_interval`.
//!
//! * [`Timing::Sequential`] (session-sequential replay): request `n` of a
//!   session is at request `n − 1`'s timestamp plus `pre_gap(n)`, rounded to
//!   the nanosecond, with no assumed latency, so the gap between consecutive
//!   requests of a session is exactly `pre_gap`. The timestamps are not
//!   wall-clock: a replayer should start a session's next request that gap
//!   after the previous one finishes.
//! * [`Timing::OpenLoop`]: request `n` is at request `n − 1`'s timestamp
//!   plus an assumed latency for request `n − 1` ([`LatencyModel`]) plus
//!   `pre_gap(n)`.
//!
//! A first row's `pre_gap` is 0.0 in the dataset; a nonzero one is counted
//! and not used.
//!
//! # Sessions and sources
//!
//! `session_id` in the output is the 0-based index of the row's session
//! among the written sessions, in file order. [`LmcacheAgenticOptions::sources`]
//! selects the sources (`swebench`, `gaia`, `wildclaw`) written; every row is
//! read and counted either way, so the summary gives the rows and the
//! per-source sessions read beside the dataset README's totals
//! ([`README_ITERATIONS`], [`README_SESSIONS`], [`README_SOURCE_SESSIONS`]) and
//! the Hugging Face datasets-server's row count ([`API_ROWS`]).

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::{Path, PathBuf};

use arrow::array::{Array, Float64Array, Int64Array, ListArray, StringArray, StructArray};
use arrow::record_batch::RecordBatch;
use minijinja::value::Value;
use minijinja::Environment;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::format::{Request, RequestWriter};
use crate::output::{plan_new_output, same_file};
use crate::source::{open_source, sha256_of};
use crate::{utc_now_iso8601, Error};

/// The dataset, for the footer.
pub const DATASET_URL: &str = "https://huggingface.co/datasets/sammshen/lmcache-agentic-traces";

/// The dataset's license.
pub const LICENSE: &str = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)";

/// The attribution the dataset's README asks for.
pub const ATTRIBUTION: &str = "LMCache, \"LMCache Agentic Dataset: Multi-Turn LLM Agent \
     Sessions for KV Cache Benchmarking\" (2026), \
     https://huggingface.co/datasets/sammshen/lmcache-agentic-traces";

/// The revision whose files [`KNOWN_FILES`] lists.
pub const KNOWN_REVISION: &str = "6e043b9e89865df3aec19fd5679286b683bfd70e";

/// The parquet files of [`KNOWN_REVISION`] and their SHA-256 (the Git LFS
/// object ids). When every input matches one of them, the revision is
/// recorded as checked.
pub const KNOWN_FILES: [(&str, &str); 5] = [
    (
        "train-00000-of-00005.parquet",
        "7d8fde279e899c0cd97e1b4b73dd2a0d76132c533e77ac1cdd310494710d7447",
    ),
    (
        "train-00001-of-00005.parquet",
        "594c934498c9d099e75f9d3332feaaed3587b8b0b8eeb5063e79514cc2aedc8f",
    ),
    (
        "train-00002-of-00005.parquet",
        "476b661879f28732bf5c56af4887666194b4f489a1128af59e58bdbfdf6d1ccc",
    ),
    (
        "train-00003-of-00005.parquet",
        "ca61176d73e4de62e273983a44531ceeacb251405f8db3b92a791d9343e2c66f",
    ),
    (
        "train-00004-of-00005.parquet",
        "a59fe71cf84ae0beb460cabb4edfd3e04f7da945c5d6777ae5df18716eceab71",
    ),
];

/// Iterations the dataset README gives.
pub const README_ITERATIONS: u64 = 24_881;
/// Sessions the dataset README gives in its total.
pub const README_SESSIONS: u64 = 787;
/// Sessions per source in the dataset README's table (they sum to 764).
pub const README_SOURCE_SESSIONS: [(&str, u64); 3] =
    [("swebench", 669), ("gaia", 85), ("wildclaw", 10)];
/// Rows the Hugging Face datasets-server `size` endpoint reports.
pub const API_ROWS: u64 = 24_880;

/// Largest `chunk_tokens` accepted.
pub const MAX_CHUNK_TOKENS: u64 = 65_536;

/// Exceptions listed in the footer; past this, only counted.
pub const MAX_FOOTER_EXCEPTIONS: usize = 1000;

/// Rows per read batch.
const READ_BATCH_SIZE: usize = 64;

/// A named, versioned input file: the tokenizer or the chat template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamedFile {
    pub path: PathBuf,
    /// E.g. a Hugging Face repository id, `Qwen/Qwen3-14B`.
    pub name: String,
    /// E.g. the repository commit the file is from.
    pub revision: String,
}

/// Assumed latency of a request, for [`Timing::OpenLoop`]: `fixed` plus
/// new input tokens over the prefill rate plus output tokens over the
/// decode rate. New input tokens are those after the longest common token
/// prefix with the session's previous request (all of them for a first
/// request). A rate of 0 leaves its term out.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct LatencyModel {
    pub fixed_ns: u64,
    pub prefill_tokens_per_s: f64,
    pub decode_tokens_per_s: f64,
}

impl LatencyModel {
    fn latency_ns(&self, new_input: u32, output: u32) -> u64 {
        let term = |tokens: u32, rate: f64| {
            if rate > 0.0 {
                (f64::from(tokens) / rate * 1e9).round() as u64
            } else {
                0
            }
        };
        self.fixed_ns
            .saturating_add(term(new_input, self.prefill_tokens_per_s))
            .saturating_add(term(output, self.decode_tokens_per_s))
    }

    fn describe(&self) -> String {
        format!(
            "latency(n) = {} ns + new_input_tokens(n) / {} tokens/s + output_tokens(n) / {} \
             tokens/s (a rate of 0 leaves its term out); new input tokens follow the longest \
             common token prefix with the session's previous request",
            self.fixed_ns, self.prefill_tokens_per_s, self.decode_tokens_per_s
        )
    }
}

/// How timestamps are assigned. See the [module documentation](self).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum Timing {
    /// Session offset plus the cumulative `pre_gap`; no assumed latency.
    #[default]
    Sequential,
    /// Session offset plus, per request, the previous request's assumed
    /// latency and `pre_gap`.
    OpenLoop(LatencyModel),
}

impl Timing {
    /// The footer value: `session-sequential` or `open-loop`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Sequential => "session-sequential",
            Self::OpenLoop(_) => "open-loop",
        }
    }
}

/// Settings for [`convert_lmcache_agentic`].
#[derive(Debug, Clone, PartialEq)]
pub struct LmcacheAgenticOptions {
    /// Tokens per chunk, 1 ..= [`MAX_CHUNK_TOKENS`].
    pub chunk_tokens: u64,
    /// Sources written (the `session_id` text before the first `__`);
    /// empty writes all.
    pub sources: Vec<String>,
    /// `tokenizer.json`.
    pub tokenizer: NamedFile,
    /// A `tokenizer_config.json` with a `chat_template`, or a file holding
    /// the template itself.
    pub chat_template: NamedFile,
    /// The dataset revision the inputs are from. `None`: the inputs must all
    /// be files of [`KNOWN_REVISION`] (checked by SHA-256).
    pub dataset_revision: Option<String>,
    pub timing: Timing,
    /// Start of session `s` is `s × session_interval_ns`.
    pub session_interval_ns: u64,
    /// Threads that render and tokenize; 0 is 1.
    pub threads: usize,
}

/// Why a request's chunks do not extend its predecessor's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExceptionKind {
    /// The messages do not extend the previous request's (data).
    Data,
    /// The messages extend, but the first new message is not the response
    /// to the previous request (the previous rendering ends with the
    /// generation prompt, which the new message does not follow): this
    /// rendering does not start with the previous one, does start with the
    /// previous messages rendered without the generation prompt, and the
    /// first new message is not an `assistant` message.
    ResponseNotInInput,
    /// The messages extend, and the previous messages rendered without the
    /// generation prompt are not a prefix of this rendering (the template
    /// rewrites earlier turns), or they are, this rendering does not start
    /// with the previous one, and the first new message is an `assistant`
    /// message (the template does not repeat its generation prompt before
    /// the response, as one ending it with `<think>\n` that history turns
    /// do not have).
    TemplateRewrite,
    /// The rendered text extends, the tokens do not.
    Tokenization,
}

impl ExceptionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::ResponseNotInInput => "response_not_in_input",
            Self::TemplateRewrite => "template_rewrite",
            Self::Tokenization => "tokenization",
        }
    }
}

/// A request whose chunks do not extend the previous request's in its
/// session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PrefixException {
    /// The dataset's `session_id`.
    pub session: String,
    /// 0-based row index within the session.
    pub turn: u32,
    pub kind: ExceptionKind,
    /// Index of the first of the previous request's chunks this one does not
    /// repeat.
    pub first_mismatch_chunk: u32,
    /// The previous request's full chunks.
    pub previous_chunks: u32,
    /// This request's full chunks.
    pub chunks: u32,
    /// Messages of the previous request and of this one.
    pub previous_messages: u32,
    pub messages: u32,
}

/// Rows and sessions read from one source.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceCount {
    pub sessions: u64,
    pub rows: u64,
}

/// Result of [`convert_lmcache_agentic`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LmcacheAgenticSummary {
    /// Rows read, over all sources.
    pub rows_read: u64,
    /// Distinct `session_id` values read.
    pub sessions_read: u64,
    /// Per source, sessions and rows read.
    pub sources: BTreeMap<String, SourceCount>,
    /// Requests written.
    pub requests: u64,
    /// Sessions written.
    pub sessions: u64,
    /// Full chunks over all requests.
    pub chunks: u64,
    /// Distinct chunk ids.
    pub distinct_chunks: u64,
    /// Requests with no full chunk.
    pub requests_without_chunks: u64,
    /// Sum of `input_tokens`.
    pub input_tokens: u64,
    /// Largest `input_tokens`.
    pub max_input_tokens: u32,
    /// Requests checked against the previous request of their session.
    pub prefix_checked: u64,
    /// Every checked request whose chunks do not extend the previous ones.
    pub exceptions: Vec<PrefixException>,
    /// Checked requests whose messages do not extend the previous ones,
    /// whether or not the chunks do.
    pub messages_not_extending: u64,
    /// Checked requests whose messages extend the previous request's but
    /// whose rendering does not continue the previous rendering's
    /// generation prompt with the response, while it starts with the
    /// previous messages rendered without the generation prompt and the
    /// first new message is not an `assistant` message (the test of
    /// [`ExceptionKind::ResponseNotInInput`]), whether or not their full
    /// chunks differ. Only those whose full chunks differ are listed in
    /// [`Self::exceptions`], which makes that number depend on
    /// `chunk_tokens`; this one does not.
    pub responses_not_in_input: u64,
    /// First rows of a session with a nonzero `pre_gap` (not used).
    pub first_pre_gap_nonzero: u64,
    /// Last timestamp written, ns.
    pub last_timestamp_ns: i64,
    /// Whether the inputs matched [`KNOWN_FILES`].
    pub revision_checked: bool,
}

impl LmcacheAgenticSummary {
    /// Exceptions of one kind.
    pub fn exceptions_of(&self, kind: ExceptionKind) -> usize {
        self.exceptions.iter().filter(|e| e.kind == kind).count()
    }
}

// ---------------------------------------------------------------------------
// Messages and rendering
// ---------------------------------------------------------------------------

/// A tool call's `function`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Function {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    arguments: Option<String>,
}

/// An entry of `tool_calls`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct ToolCall {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    function: Option<Function>,
}

/// A message of `input`; null fields are left out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Message {
    role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<Vec<ToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

/// A chat template and the special-token strings `transformers` passes to it.
struct ChatTemplate {
    env: Environment<'static>,
    bos_token: Option<String>,
    eos_token: Option<String>,
}

/// A special token in `tokenizer_config.json`: a string or `{content: ...}`.
fn token_string(v: Option<&serde_json::Value>) -> Option<String> {
    match v? {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Object(o) => o.get("content")?.as_str().map(str::to_string),
        _ => None,
    }
}

/// Deepest nesting [`py_json`] writes; deeper is an error, not a stack
/// overflow (Python's `json.dumps` raises `RecursionError` near 1000).
const MAX_JSON_DEPTH: usize = 128;

/// Largest `indent` [`py_json`] accepts; larger is an error, not an
/// allocation that aborts the process.
const MAX_JSON_INDENT: usize = 64;

/// The arguments of `tojson`, as `transformers` defines it:
/// `json.dumps(x, ensure_ascii=ensure_ascii, indent=indent,
/// separators=separators, sort_keys=sort_keys)`, with `ensure_ascii`
/// defaulting to `False`.
#[derive(Debug, Clone, Default)]
struct JsonOptions {
    ensure_ascii: bool,
    indent: Option<usize>,
    /// Item and key separators; `None` is Python's default: `(", ", ": ")`
    /// without `indent`, `(",", ": ")` with it.
    separators: Option<(String, String)>,
    sort_keys: bool,
}

impl JsonOptions {
    fn from_kwargs(kwargs: &minijinja::value::Kwargs) -> Result<Self, minijinja::Error> {
        let invalid =
            |msg: String| minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, msg);
        let indent: Option<usize> = kwargs.get("indent")?;
        if indent.is_some_and(|n| n > MAX_JSON_INDENT) {
            return Err(invalid(format!(
                "tojson: indent above {MAX_JSON_INDENT} is not supported"
            )));
        }
        let separators = match kwargs.get::<Option<Value>>("separators")? {
            None => None,
            Some(v) if v.is_none() => None,
            Some(v) => {
                let parts: Vec<String> = v
                    .try_iter()
                    .ok()
                    .and_then(|i| i.map(|p| p.as_str().map(str::to_string)).collect())
                    .unwrap_or_default();
                match <[String; 2]>::try_from(parts) {
                    Ok([item, key]) => Some((item, key)),
                    Err(_) => {
                        return Err(invalid(
                            "tojson: separators must be two strings, (item, key)".into(),
                        ))
                    }
                }
            }
        };
        let opts = Self {
            ensure_ascii: kwargs.get::<Option<bool>>("ensure_ascii")?.unwrap_or(false),
            indent,
            separators,
            sort_keys: kwargs.get::<Option<bool>>("sort_keys")?.unwrap_or(false),
        };
        kwargs.assert_all_used()?;
        Ok(opts)
    }

    fn item_separator(&self) -> &str {
        match (&self.separators, self.indent) {
            (Some((item, _)), _) => item,
            (None, Some(_)) => ",",
            (None, None) => ", ",
        }
    }

    fn key_separator(&self) -> &str {
        self.separators.as_ref().map_or(": ", |(_, key)| key)
    }
}

/// A float as Python's `repr` writes it (`json.dumps` uses `float.__repr__`,
/// and `NaN`, `Infinity` and `-Infinity` for the others).
fn py_float(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f.is_infinite() {
        return if f > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    // Shortest round-trip digits, as Python: `{:e}` gives them with the
    // decimal exponent.
    let sci = format!("{f:e}");
    let (mantissa, exp) = sci.split_once('e').expect("{:e} has an exponent");
    let exp: i32 = exp.parse().expect("{:e} exponent is an integer");
    if (-4..16).contains(&exp) {
        let s = format!("{f}");
        if s.contains('.') {
            s
        } else {
            format!("{s}.0")
        }
    } else {
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{mantissa}e{sign}{:02}", exp.unsigned_abs())
    }
}

/// `tojson`: `v` as Python's `json.dumps` writes it with `opts`.
fn py_json(
    v: &Value,
    opts: &JsonOptions,
    level: usize,
    out: &mut String,
) -> Result<(), minijinja::Error> {
    use minijinja::value::ValueKind;
    if level > MAX_JSON_DEPTH {
        return Err(minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            format!("tojson: value nested deeper than {MAX_JSON_DEPTH}"),
        ));
    }
    let nl = |out: &mut String, level: usize| {
        if let Some(n) = opts.indent {
            out.push('\n');
            out.push_str(&" ".repeat(n * level));
        }
    };
    match v.kind() {
        ValueKind::Undefined | ValueKind::None => out.push_str("null"),
        ValueKind::Bool => out.push_str(if v.is_true() { "true" } else { "false" }),
        ValueKind::Number => {
            if v.is_integer() {
                out.push_str(&v.to_string());
            } else if let Ok(f) = f64::try_from(v.clone()) {
                out.push_str(&py_float(f));
            } else {
                out.push_str(&v.to_string());
            }
        }
        ValueKind::Seq | ValueKind::Iterable => {
            let items: Vec<Value> = v.try_iter().map(|i| i.collect()).unwrap_or_default();
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push_str(opts.item_separator());
                }
                nl(out, level + 1);
                py_json(item, opts, level + 1, out)?;
            }
            if !items.is_empty() {
                nl(out, level);
            }
            out.push(']');
        }
        ValueKind::Map => {
            // Keys as json.dumps converts them: strings as they are, None as
            // "null", booleans and numbers as their JSON text.
            let mut keys: Vec<(String, Value)> = v
                .try_iter()
                .map(|i| i.collect::<Vec<Value>>())
                .unwrap_or_default()
                .into_iter()
                .map(|k| {
                    let text = match k.kind() {
                        ValueKind::String => k.to_string(),
                        ValueKind::None | ValueKind::Undefined => "null".into(),
                        ValueKind::Bool => (if k.is_true() { "true" } else { "false" }).into(),
                        ValueKind::Number if !k.is_integer() => {
                            f64::try_from(k.clone()).map_or_else(|_| k.to_string(), py_float)
                        }
                        _ => k.to_string(),
                    };
                    (text, k)
                })
                .collect();
            if opts.sort_keys {
                sort_keys_as_python(&mut keys)?;
            }
            out.push('{');
            for (i, (text, k)) in keys.iter().enumerate() {
                if i > 0 {
                    out.push_str(opts.item_separator());
                }
                nl(out, level + 1);
                py_json_str(text, opts.ensure_ascii, out);
                out.push_str(opts.key_separator());
                py_json(&v.get_item(k).unwrap_or_default(), opts, level + 1, out)?;
            }
            if !keys.is_empty() {
                nl(out, level);
            }
            out.push('}');
        }
        _ => py_json_str(&v.to_string(), opts.ensure_ascii, out),
    }
    Ok(())
}

/// `sorted(d.items())` as `json.dumps(sort_keys=True)` does it: by the
/// keys themselves, so strings as text and numbers (booleans as 0 and 1) by
/// value; keys of both kinds, or `None` beside another key, are an error,
/// as Python's `TypeError`.
fn sort_keys_as_python(keys: &mut [(String, Value)]) -> Result<(), minijinja::Error> {
    use minijinja::value::ValueKind;
    if keys.len() < 2 {
        return Ok(());
    }
    let numeric = |k: &Value| matches!(k.kind(), ValueKind::Number | ValueKind::Bool);
    if keys.iter().all(|(_, k)| k.kind() == ValueKind::String) {
        keys.sort_by(|a, b| a.0.cmp(&b.0));
    } else if keys.iter().all(|(_, k)| numeric(k)) {
        let value = |k: &Value| match k.kind() {
            ValueKind::Bool => Value::from(i64::from(k.is_true())),
            _ => k.clone(),
        };
        keys.sort_by(|a, b| {
            value(&a.1)
                .partial_cmp(&value(&b.1))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
    } else {
        return Err(minijinja::Error::new(
            minijinja::ErrorKind::InvalidOperation,
            "tojson: sort_keys with keys that do not compare (strings and numbers, or none)",
        ));
    }
    Ok(())
}

/// A JSON string as Python writes it: with `ensure_ascii`, every character
/// outside space ..= `~` is escaped (`\uXXXX`, surrogate pairs above the
/// BMP); without it, only `"`, `\\` and control characters.
fn py_json_str(s: &str, ensure_ascii: bool, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (ensure_ascii && !(' '..='~').contains(&c)) => {
                let mut units = [0u16; 2];
                for u in c.encode_utf16(&mut units) {
                    out.push_str(&format!("\\u{:04x}", u));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

impl ChatTemplate {
    /// Load `bytes`, read from `path`, as a `tokenizer_config.json` (a
    /// `.json` file, its `chat_template`: a string, or a list of
    /// `{name, template}` whose `default` is used) or from a file holding
    /// the template.
    fn load(path: &Path, bytes: Vec<u8>) -> Result<Self, Error> {
        let bad = |msg: &str| {
            Error::InvalidFormat(format!(
                "lmcache-agentic: chat template {}: {msg}",
                path.display()
            ))
        };
        let text = String::from_utf8(bytes).map_err(|_| bad("not UTF-8"))?;
        let is_json = path
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("json"));
        let (source, bos_token, eos_token) = if is_json {
            let config: serde_json::Value =
                serde_json::from_str(&text).map_err(|e| bad(&format!("not valid JSON: {e}")))?;
            let source = match config.get("chat_template") {
                Some(serde_json::Value::String(s)) => s.clone(),
                Some(serde_json::Value::Array(list)) => list
                    .iter()
                    .find(|t| t.get("name").and_then(|n| n.as_str()) == Some("default"))
                    .and_then(|t| t.get("template"))
                    .and_then(|t| t.as_str())
                    .ok_or_else(|| bad("chat_template list has no \"default\" template"))?
                    .to_string(),
                _ => return Err(bad("no chat_template string")),
            };
            (
                source,
                token_string(config.get("bos_token")),
                token_string(config.get("eos_token")),
            )
        } else {
            (text, None, None)
        };
        let mut env = Environment::new();
        env.set_syntax(
            minijinja::syntax::SyntaxConfig::builder()
                .trim_blocks(true)
                .lstrip_blocks(true)
                .build()
                .expect("the default syntax with whitespace options builds"),
        );
        env.set_unknown_method_callback(minijinja_contrib::pycompat::unknown_method_callback);
        env.add_filter(
            "tojson",
            |v: Value, kwargs: minijinja::value::Kwargs| -> Result<Value, minijinja::Error> {
                let opts = JsonOptions::from_kwargs(&kwargs)?;
                let mut out = String::new();
                py_json(&v, &opts, 0, &mut out)?;
                Ok(Value::from_safe_string(out))
            },
        );
        env.add_function(
            "raise_exception",
            |msg: String| -> Result<Value, minijinja::Error> {
                Err(minijinja::Error::new(
                    minijinja::ErrorKind::InvalidOperation,
                    msg,
                ))
            },
        );
        env.add_template_owned("chat", source)
            .map_err(|e| bad(&format!("does not parse: {e}")))?;
        Ok(Self {
            env,
            bos_token,
            eos_token,
        })
    }

    /// Render `messages` with the generation prompt.
    fn render(&self, messages: &[Message]) -> Result<String, minijinja::Error> {
        self.render_with(messages, true)
    }

    fn render_with(
        &self,
        messages: &[Message],
        add_generation_prompt: bool,
    ) -> Result<String, minijinja::Error> {
        let t = self.env.get_template("chat")?;
        let mut ctx: BTreeMap<&str, Value> = BTreeMap::new();
        ctx.insert("messages", Value::from(minijinja::value::Serde(messages)));
        ctx.insert("add_generation_prompt", Value::from(add_generation_prompt));
        // `apply_chat_template` with no tools and no documents passes both
        // as None: defined, and falsy.
        ctx.insert("tools", Value::from(()));
        ctx.insert("documents", Value::from(()));
        if let Some(b) = &self.bos_token {
            ctx.insert("bos_token", Value::from(b.as_str()));
        }
        if let Some(e) = &self.eos_token {
            ctx.insert("eos_token", Value::from(e.as_str()));
        }
        t.render(ctx)
    }
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

fn bad(path: &Path, msg: impl std::fmt::Display) -> Error {
    Error::InvalidFormat(format!("lmcache-agentic: {}: {msg}", path.display()))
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

fn struct_field<'a, T: 'static>(
    s: &'a StructArray,
    path: &Path,
    name: &str,
    want: &str,
) -> Result<Option<&'a T>, Error> {
    let Some(col) = s.column_by_name(name) else {
        return Ok(None);
    };
    col.as_any().downcast_ref::<T>().map(Some).ok_or_else(|| {
        bad(
            path,
            format!("field {name} is {}, not {want}", col.data_type()),
        )
    })
}

fn opt_str(a: Option<&StringArray>, i: usize) -> Option<String> {
    a.filter(|a| a.is_valid(i)).map(|a| a.value(i).to_string())
}

/// The messages of row `row` of `input`.
fn messages(input: &ListArray, row: usize, path: &Path) -> Result<Vec<Message>, Error> {
    let items = input.value(row);
    let items = items
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| bad(path, "input elements are not structs"))?;
    let role = struct_field::<StringArray>(items, path, "role", "string")?
        .ok_or_else(|| bad(path, "input messages have no role"))?;
    let content = struct_field::<StringArray>(items, path, "content", "string")?;
    let tool_call_id = struct_field::<StringArray>(items, path, "tool_call_id", "string")?;
    let name = struct_field::<StringArray>(items, path, "name", "string")?;
    let tool_calls = struct_field::<ListArray>(items, path, "tool_calls", "a list")?;
    let mut out = Vec::with_capacity(items.len());
    for i in 0..items.len() {
        if items.is_null(i) || role.is_null(i) {
            return Err(bad(path, "null message or role"));
        }
        let calls = match tool_calls {
            Some(tc) if tc.is_valid(i) => Some(tool_call_list(tc, i, path)?),
            _ => None,
        };
        out.push(Message {
            role: role.value(i).to_string(),
            content: opt_str(content, i),
            tool_calls: calls,
            tool_call_id: opt_str(tool_call_id, i),
            name: opt_str(name, i),
        });
    }
    Ok(out)
}

fn tool_call_list(tc: &ListArray, i: usize, path: &Path) -> Result<Vec<ToolCall>, Error> {
    let calls = tc.value(i);
    let calls = calls
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| bad(path, "tool_calls elements are not structs"))?;
    let id = struct_field::<StringArray>(calls, path, "id", "string")?;
    let kind = struct_field::<StringArray>(calls, path, "type", "string")?;
    let function = struct_field::<StructArray>(calls, path, "function", "a struct")?;
    let (fname, fargs) = match function {
        Some(f) => (
            struct_field::<StringArray>(f, path, "name", "string")?,
            struct_field::<StringArray>(f, path, "arguments", "string")?,
        ),
        None => (None, None),
    };
    let mut out = Vec::with_capacity(calls.len());
    for j in 0..calls.len() {
        out.push(ToolCall {
            id: opt_str(id, j),
            kind: opt_str(kind, j),
            function: function.filter(|f| f.is_valid(j)).map(|_| Function {
                name: opt_str(fname, j),
                arguments: opt_str(fargs, j),
            }),
        });
    }
    Ok(out)
}

/// A reader over the named root columns of a Parquet file.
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

/// The source of a `session_id`: its text before the first `__`.
pub fn source_of(session_id: &str) -> &str {
    session_id.split("__").next().unwrap_or(session_id)
}

/// A row to be written.
struct Row {
    /// Index among the written sessions.
    session: u32,
    turn: u32,
    pre_gap_ns: u64,
    input_tokens: u32,
    /// Tokens after the longest common token prefix with the previous turn.
    new_input_tokens: u32,
    output_tokens: u32,
    /// Range in [`Converter::chunk_keys`].
    chunk_start: usize,
    chunk_len: u32,
}

/// The previous turn of the session being read.
struct Previous {
    messages: Vec<Message>,
    text: String,
    tokens: Vec<u32>,
    chunk_keys: Vec<[u8; 16]>,
}

/// One row read, before rendering.
struct Pending {
    session_name: String,
    session: u32,
    turn: u32,
    pre_gap_ns: u64,
    output_tokens: u32,
    messages: Vec<Message>,
}

/// A row's rendered text and its token ids.
type Encoded = (String, Vec<u32>);

/// Chained chunk hashes of `tokens`.
fn chunk_keys(tokens: &[u32], chunk_tokens: usize) -> Vec<[u8; 16]> {
    let mut prev = [0u8; 16];
    let mut out = Vec::with_capacity(tokens.len() / chunk_tokens);
    for c in tokens.chunks_exact(chunk_tokens) {
        let mut h = Sha256::new();
        h.update(prev);
        for t in c {
            h.update(t.to_le_bytes());
        }
        let d = h.finalize();
        prev.copy_from_slice(&d[..16]);
        out.push(prev);
    }
    out
}

fn common_prefix<T: PartialEq>(a: &[T], b: &[T]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

struct Converter<'a> {
    opts: &'a LmcacheAgenticOptions,
    template: ChatTemplate,
    tokenizer: tokenizers::Tokenizer,
    summary: LmcacheAgenticSummary,
    rows: Vec<Row>,
    chunk_keys: Vec<[u8; 16]>,
    /// Session names in file order, all sources.
    seen_sessions: HashMap<String, ()>,
    last_session: Option<String>,
    written_sessions: Vec<String>,
    turn: u32,
    previous: Option<Previous>,
}

impl Converter<'_> {
    fn selected(&self, source: &str) -> bool {
        self.opts.sources.is_empty() || self.opts.sources.iter().any(|s| s == source)
    }

    /// Read one file: count every row, queue the selected ones.
    fn read_file(&mut self, path: &Path, file: File) -> Result<(), Error> {
        let reader = open_columns(
            file,
            path,
            &["session_id", "input", "pre_gap", "output_length"],
        )?;
        for batch in reader {
            let batch = batch?;
            let session = column::<StringArray>(&batch, path, "session_id", "string")?;
            let input = column::<ListArray>(&batch, path, "input", "a list")?;
            let pre_gap = column::<Float64Array>(&batch, path, "pre_gap", "double")?;
            let output = column::<Int64Array>(&batch, path, "output_length", "int64")?;
            let mut pending = Vec::new();
            for i in 0..batch.num_rows() {
                let row_no = self.summary.rows_read;
                let err = |msg: String| bad(path, format!("row {row_no}: {msg}"));
                for (name, null) in [
                    ("session_id", session.is_null(i)),
                    ("input", input.is_null(i)),
                    ("pre_gap", pre_gap.is_null(i)),
                    ("output_length", output.is_null(i)),
                ] {
                    if null {
                        return Err(err(format!("null {name}")));
                    }
                }
                self.summary.rows_read += 1;
                let name = session.value(i);
                let source = source_of(name).to_string();
                let new_session = self.last_session.as_deref() != Some(name);
                if new_session {
                    if self.seen_sessions.insert(name.to_string(), ()).is_some() {
                        return Err(err(format!(
                            "the rows of session {name} are not contiguous, so its turn \
                             order is not known"
                        )));
                    }
                    self.last_session = Some(name.to_string());
                    self.summary.sessions_read += 1;
                    self.summary
                        .sources
                        .entry(source.clone())
                        .or_default()
                        .sessions += 1;
                    self.turn = 0;
                } else {
                    self.turn += 1;
                }
                self.summary.sources.entry(source.clone()).or_default().rows += 1;
                if !self.selected(&source) {
                    continue;
                }
                if new_session {
                    self.written_sessions.push(name.to_string());
                }
                let gap = pre_gap.value(i);
                if !gap.is_finite() || gap < 0.0 || gap * 1e9 > u64::MAX as f64 / 2.0 {
                    return Err(err(format!("pre_gap {gap} is not a time")));
                }
                let mut pre_gap_ns = (gap * 1e9).round() as u64;
                if self.turn == 0 && pre_gap_ns != 0 {
                    self.summary.first_pre_gap_nonzero += 1;
                    pre_gap_ns = 0;
                }
                let out = output.value(i);
                let output_tokens = u32::try_from(out)
                    .map_err(|_| err(format!("output_length {out} is not in u32 range")))?;
                pending.push(Pending {
                    session_name: name.to_string(),
                    session: (self.written_sessions.len() - 1) as u32,
                    turn: self.turn,
                    pre_gap_ns,
                    output_tokens,
                    messages: messages(input, i, path).map_err(|e| err(e.to_string()))?,
                });
            }
            self.process(pending, path)?;
        }
        Ok(())
    }

    /// Render and tokenize a batch, in parallel, then check and queue it in
    /// order.
    fn process(&mut self, pending: Vec<Pending>, path: &Path) -> Result<(), Error> {
        if pending.is_empty() {
            return Ok(());
        }
        let threads = self.opts.threads.max(1).min(pending.len());
        let template = &self.template;
        let tokenizer = &self.tokenizer;
        let encode = |p: &Pending| -> Result<Encoded, Error> {
            let text = template.render(&p.messages).map_err(|e| {
                bad(
                    path,
                    format!(
                        "session {} turn {}: template: {e:#}",
                        p.session_name, p.turn
                    ),
                )
            })?;
            let enc = tokenizer
                .encode(text.as_str(), &tokenizers::EncodeOptions::no_specials())
                .wait()
                .map_err(|e| {
                    bad(
                        path,
                        format!("session {} turn {}: tokenizer: {e}", p.session_name, p.turn),
                    )
                })?;
            let ids = enc.first().map(|e| e.ids().to_vec()).unwrap_or_default();
            Ok((text, ids))
        };
        let mut results: Vec<Option<Result<Encoded, Error>>> =
            (0..pending.len()).map(|_| None).collect();
        std::thread::scope(|s| {
            let chunks: Vec<_> = results
                .chunks_mut(pending.len().div_ceil(threads))
                .zip(pending.chunks(pending.len().div_ceil(threads)))
                .map(|(out, inp)| {
                    s.spawn(move || {
                        for (o, p) in out.iter_mut().zip(inp) {
                            *o = Some(encode(p));
                        }
                    })
                })
                .collect();
            for c in chunks {
                c.join().expect("render thread panicked");
            }
        });
        for (p, r) in pending.into_iter().zip(results) {
            let (text, tokens) = r.expect("every row was processed")?;
            self.push(p, text, tokens)?;
        }
        Ok(())
    }

    fn push(&mut self, p: Pending, text: String, tokens: Vec<u32>) -> Result<(), Error> {
        let chunk_tokens = self.opts.chunk_tokens as usize;
        let keys = chunk_keys(&tokens, chunk_tokens);
        let input_tokens = u32::try_from(tokens.len()).map_err(|_| {
            Error::InvalidFormat(format!(
                "lmcache-agentic: session {} turn {}: more than 2^32 tokens",
                p.session_name, p.turn
            ))
        })?;
        let mut new_input_tokens = input_tokens;
        if p.turn > 0 {
            let prev = self
                .previous
                .as_ref()
                .expect("a turn after the first has a previous turn");
            self.summary.prefix_checked += 1;
            new_input_tokens = (tokens.len() - common_prefix(&prev.tokens, &tokens)) as u32;
            let messages_extend = prev.messages.len() <= p.messages.len()
                && prev.messages[..] == p.messages[..prev.messages.len()];
            self.summary.messages_not_extending += u64::from(!messages_extend);
            // How the rendering relates to the previous one; `None`: it
            // extends the previous rendering, generation prompt included.
            let text_kind = if !messages_extend {
                Some(ExceptionKind::Data)
            } else if text.starts_with(prev.text.as_str()) {
                None
            } else {
                let bare = self
                    .template
                    .render_with(&prev.messages, false)
                    .map_err(|e| {
                        Error::InvalidFormat(format!(
                            "lmcache-agentic: session {} turn {}: template: {e:#}",
                            p.session_name,
                            p.turn - 1
                        ))
                    })?;
                // A first new message from the assistant is the response:
                // the template does not repeat its generation prompt before
                // it (one ending in `<think>\n` that history leaves out).
                let response_next = p
                    .messages
                    .get(prev.messages.len())
                    .is_some_and(|m| m.role == "assistant");
                Some(if text.starts_with(bare.as_str()) && !response_next {
                    ExceptionKind::ResponseNotInInput
                } else {
                    ExceptionKind::TemplateRewrite
                })
            };
            self.summary.responses_not_in_input +=
                u64::from(text_kind == Some(ExceptionKind::ResponseNotInInput));
            let common = common_prefix(&prev.chunk_keys, &keys);
            if common < prev.chunk_keys.len() {
                let kind = text_kind.unwrap_or(ExceptionKind::Tokenization);
                self.summary.exceptions.push(PrefixException {
                    session: p.session_name.clone(),
                    turn: p.turn,
                    kind,
                    first_mismatch_chunk: common as u32,
                    previous_chunks: prev.chunk_keys.len() as u32,
                    chunks: keys.len() as u32,
                    previous_messages: prev.messages.len() as u32,
                    messages: p.messages.len() as u32,
                });
            }
        }
        let chunk_start = self.chunk_keys.len();
        self.chunk_keys.extend_from_slice(&keys);
        self.rows.push(Row {
            session: p.session,
            turn: p.turn,
            pre_gap_ns: p.pre_gap_ns,
            input_tokens,
            new_input_tokens,
            output_tokens: p.output_tokens,
            chunk_start,
            chunk_len: keys.len() as u32,
        });
        self.previous = Some(Previous {
            messages: p.messages,
            text,
            tokens,
            chunk_keys: keys,
        });
        Ok(())
    }
}

/// Timestamps for `rows` (in file order, sessions contiguous).
fn timestamps(rows: &[Row], timing: &Timing, interval_ns: u64) -> Result<Vec<i64>, Error> {
    let mut out = Vec::with_capacity(rows.len());
    let mut t: u64 = 0;
    for (i, r) in rows.iter().enumerate() {
        if r.turn == 0 {
            t = u64::from(r.session)
                .checked_mul(interval_ns)
                .ok_or_else(|| {
                    Error::InvalidFormat("lmcache-agentic: session offset overflows".into())
                })?;
        } else {
            let latency = match timing {
                Timing::Sequential => 0,
                Timing::OpenLoop(m) => {
                    let p = &rows[i - 1];
                    m.latency_ns(p.new_input_tokens, p.output_tokens)
                }
            };
            t = t
                .checked_add(latency)
                .and_then(|t| t.checked_add(r.pre_gap_ns))
                .ok_or_else(|| {
                    Error::InvalidFormat("lmcache-agentic: timestamp overflows".into())
                })?;
        }
        out.push(
            i64::try_from(t).map_err(|_| {
                Error::InvalidFormat("lmcache-agentic: timestamp past i64 ns".into())
            })?,
        );
    }
    Ok(out)
}

impl LmcacheAgenticOptions {
    fn validate(&self) -> Result<(), Error> {
        let c = self.chunk_tokens;
        if c == 0 || c > MAX_CHUNK_TOKENS {
            return Err(Error::InvalidFormat(format!(
                "lmcache-agentic: chunk tokens ({c}) must be 1 ..= {MAX_CHUNK_TOKENS}"
            )));
        }
        if let Timing::OpenLoop(m) = &self.timing {
            for (what, r) in [
                ("prefill", m.prefill_tokens_per_s),
                ("decode", m.decode_tokens_per_s),
            ] {
                if !r.is_finite() || r < 0.0 {
                    return Err(Error::InvalidFormat(format!(
                        "lmcache-agentic: {what} rate {r} must be a finite rate >= 0"
                    )));
                }
            }
        }
        for (what, f) in [
            ("tokenizer", &self.tokenizer),
            ("chat template", &self.chat_template),
        ] {
            if f.name.trim().is_empty() || f.revision.trim().is_empty() {
                return Err(Error::InvalidFormat(format!(
                    "lmcache-agentic: the {what} needs a name and a revision for the footer"
                )));
            }
        }
        Ok(())
    }
}

fn file_name(p: &Path) -> String {
    p.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// Convert dataset parquet files, read in the order given, into a request
/// trace. See the [module documentation](self).
pub fn convert_lmcache_agentic(
    inputs: &[PathBuf],
    output: impl AsRef<Path>,
    opts: &LmcacheAgenticOptions,
    batch_size: usize,
) -> Result<LmcacheAgenticSummary, Error> {
    opts.validate()?;
    let output = output.as_ref();
    if inputs.is_empty() {
        return Err(Error::InvalidFormat(
            "lmcache-agentic: no input files".into(),
        ));
    }
    let mut files: Vec<File> = Vec::with_capacity(inputs.len());
    for input in inputs {
        let (file, meta) = open_source(input, "lmcache-agentic")?;
        if same_file(input, &meta, output) {
            return Err(Error::InvalidFormat(format!(
                "output {} is an input file",
                output.display()
            )));
        }
        files.push(file);
    }
    for (what, f) in [
        ("tokenizer", &opts.tokenizer),
        ("chat template", &opts.chat_template),
    ] {
        if let Ok(meta) = std::fs::metadata(&f.path) {
            if same_file(&f.path, &meta, output) {
                return Err(Error::InvalidFormat(format!(
                    "output {} is the {what} file",
                    output.display()
                )));
            }
        }
    }
    let out = plan_new_output(output)?;
    let created = utc_now_iso8601();

    let write =
        || -> Result<LmcacheAgenticSummary, Error> {
            // Hashes of the inputs and the revision check.
            let mut input_hashes = Vec::with_capacity(inputs.len());
            // From the open files, so the hash is of what is read.
            for f in &mut files {
                input_hashes.push(sha256_of(f)?);
            }
            let all_known = inputs.iter().zip(&input_hashes).all(|(p, h)| {
                KNOWN_FILES
                    .iter()
                    .any(|(n, k)| *n == file_name(p) && k == h)
            });
            let revision = match (&opts.dataset_revision, all_known) {
                (Some(r), _) => r.clone(),
                (None, true) => KNOWN_REVISION.to_string(),
                (None, false) => {
                    return Err(Error::InvalidFormat(format!(
                    "lmcache-agentic: the inputs are not all files of revision {KNOWN_REVISION} \
                     (by name and SHA-256); name the dataset revision they are from"
                )))
                }
            };
            let revision_checked = all_known && revision == KNOWN_REVISION;

            // Each read once: the hash is of the bytes used.
            let tokenizer_bytes = std::fs::read(&opts.tokenizer.path)?;
            let tokenizer = tokenizers::from_bytes(&tokenizer_bytes).map_err(|e| {
                Error::InvalidFormat(format!(
                    "lmcache-agentic: tokenizer {}: {e}",
                    opts.tokenizer.path.display()
                ))
            })?;
            let tokenizer_sha = crate::sha256_hex(&tokenizer_bytes);
            drop(tokenizer_bytes);
            let template_bytes = std::fs::read(&opts.chat_template.path)?;
            let template_sha = crate::sha256_hex(&template_bytes);
            let template = ChatTemplate::load(&opts.chat_template.path, template_bytes)?;

            let mut conv = Converter {
                opts,
                template,
                tokenizer,
                summary: LmcacheAgenticSummary {
                    revision_checked,
                    ..Default::default()
                },
                rows: Vec::new(),
                chunk_keys: Vec::new(),
                seen_sessions: HashMap::new(),
                last_session: None,
                written_sessions: Vec::new(),
                turn: 0,
                previous: None,
            };
            for (p, f) in inputs.iter().zip(files) {
                conv.read_file(p, f)?;
            }
            for source in &opts.sources {
                if !conv.summary.sources.contains_key(source) {
                    let read: Vec<&str> = conv.summary.sources.keys().map(String::as_str).collect();
                    return Err(Error::InvalidFormat(format!(
                        "lmcache-agentic: no row is from source {source} (the sources read: {})",
                        if read.is_empty() {
                            "none".to_string()
                        } else {
                            read.join(", ")
                        }
                    )));
                }
            }
            let ts = timestamps(&conv.rows, &opts.timing, opts.session_interval_ns)?;
            let mut order: Vec<usize> = (0..conv.rows.len()).collect();
            order.sort_by_key(|&i| (ts[i], conv.rows[i].session, conv.rows[i].turn));

            let chunk_tokens = u32::try_from(opts.chunk_tokens).expect("validated");
            let mut writer = RequestWriter::create(out.target(), chunk_tokens, batch_size)?;
            let mut ids: HashMap<[u8; 16], u64> = HashMap::new();
            let mut summary = std::mem::take(&mut conv.summary);
            for (req_id, &i) in order.iter().enumerate() {
                let r = &conv.rows[i];
                let keys = &conv.chunk_keys[r.chunk_start..r.chunk_start + r.chunk_len as usize];
                let chunks: Vec<u64> = keys
                    .iter()
                    .map(|k| {
                        let next = ids.len() as u64;
                        *ids.entry(*k).or_insert(next)
                    })
                    .collect();
                summary.requests += 1;
                summary.chunks += chunks.len() as u64;
                summary.requests_without_chunks += u64::from(chunks.is_empty());
                summary.input_tokens += u64::from(r.input_tokens);
                summary.max_input_tokens = summary.max_input_tokens.max(r.input_tokens);
                summary.last_timestamp_ns = ts[i];
                let mut request = Request::new(
                    ts[i],
                    req_id as u64,
                    r.input_tokens,
                    r.output_tokens,
                    chunks,
                );
                request.session_id = Some(u64::from(r.session));
                writer.write(&request)?;
            }
            summary.distinct_chunks = ids.len() as u64;
            summary.sessions = conv.written_sessions.len() as u64;

            let s = &summary;
            let timing_rule = match &opts.timing {
                Timing::Sequential => {
                    "session offset + cumulative pre_gap (each rounded to the ns); \
                 no assumed latency, so consecutive requests of a session are pre_gap apart. \
                 Not wall-clock: replay a session's next request pre_gap after the previous \
                 one finishes"
                        .to_string()
                }
                Timing::OpenLoop(m) => format!(
                    "session offset, then t(n) = t(n-1) + latency(n-1) + pre_gap(n); {}",
                    m.describe()
                ),
            };
            let per_source = |f: fn(&SourceCount) -> u64| {
                s.sources
                    .iter()
                    .map(|(k, v)| format!("{k}={}", f(v)))
                    .collect::<Vec<_>>()
                    .join(",")
            };
            let readme_sources = README_SOURCE_SESSIONS
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(",");
            let footer_exceptions: Vec<&PrefixException> =
                s.exceptions.iter().take(MAX_FOOTER_EXCEPTIONS).collect();
            let mut meta: Vec<(&str, String)> =
                vec![
            ("kvtrace.created", created.clone()),
            ("kvtrace.source.format", "lmcache-agentic".into()),
            (
                "kvtrace.source.files",
                inputs.iter().map(|p| file_name(p)).collect::<Vec<_>>().join(","),
            ),
            ("kvtrace.source.sha256", input_hashes.join(",")),
            ("kvtrace.source.url", DATASET_URL.into()),
            ("kvtrace.source.revision", revision.clone()),
            (
                "kvtrace.source.revision_checked",
                if s.revision_checked {
                    "every file's SHA-256 matches the revision's".into()
                } else {
                    "given, not checked".to_string()
                },
            ),
            ("kvtrace.source.license", LICENSE.into()),
            ("kvtrace.source.attribution", ATTRIBUTION.into()),
            ("kvtrace.converter.tokenizer", opts.tokenizer.name.clone()),
            (
                "kvtrace.converter.tokenizer_revision",
                opts.tokenizer.revision.clone(),
            ),
            (
                "kvtrace.converter.tokenizer_file",
                file_name(&opts.tokenizer.path),
            ),
            ("kvtrace.converter.tokenizer_sha256", tokenizer_sha),
            (
                "kvtrace.converter.chat_template",
                opts.chat_template.name.clone(),
            ),
            (
                "kvtrace.converter.chat_template_revision",
                opts.chat_template.revision.clone(),
            ),
            (
                "kvtrace.converter.chat_template_file",
                file_name(&opts.chat_template.path),
            ),
            ("kvtrace.converter.chat_template_sha256", template_sha),
            (
                "kvtrace.converter.rendering",
                "apply_chat_template(messages, add_generation_prompt=True), tools and \
                 documents None, tool-call arguments as the dataset's JSON strings; \
                 tokenized without added special tokens"
                    .into(),
            ),
            ("kvtrace.converter.timing", opts.timing.as_str().into()),
            ("kvtrace.converter.timing_rule", timing_rule),
            (
                "kvtrace.converter.timestamps_wall_clock",
                "false".to_string(),
            ),
            (
                "kvtrace.converter.session_offset",
                if opts.session_interval_ns == 0 {
                    "all sessions start at 0".to_string()
                } else {
                    format!(
                        "session s starts at s x {} ns (s in file order of written sessions)",
                        opts.session_interval_ns
                    )
                },
            ),
            (
                "kvtrace.converter.session_interval_ns",
                opts.session_interval_ns.to_string(),
            ),
            (
                "kvtrace.converter.req_id",
                "index after sorting by (timestamp, session, turn)".into(),
            ),
            (
                "kvtrace.converter.session_id",
                "index of the session among the written sessions, in file order".into(),
            ),
            (
                "kvtrace.converter.input_tokens",
                "tokens of the rendered prompt".into(),
            ),
            ("kvtrace.converter.output_tokens", "output_length".into()),
            (
                "kvtrace.converter.chunk_id",
                "dense id per distinct chained hash of a full chunk's token ids, in order of \
                 first appearance in the written order"
                    .into(),
            ),
            (
                "kvtrace.converter.partial_chunks",
                "dropped (only full chunks are listed)".into(),
            ),
            (
                "kvtrace.converter.sources_written",
                if opts.sources.is_empty() {
                    "all".to_string()
                } else {
                    opts.sources.join(",")
                },
            ),
            ("kvtrace.requests", s.requests.to_string()),
            ("kvtrace.chunks", s.chunks.to_string()),
            ("kvtrace.converter.rows_read", s.rows_read.to_string()),
            ("kvtrace.converter.sessions_read", s.sessions_read.to_string()),
            (
                "kvtrace.converter.source_sessions_read",
                per_source(|c| c.sessions),
            ),
            ("kvtrace.converter.source_rows_read", per_source(|c| c.rows)),
            (
                "kvtrace.converter.readme_iterations",
                README_ITERATIONS.to_string(),
            ),
            (
                "kvtrace.converter.readme_sessions",
                README_SESSIONS.to_string(),
            ),
            ("kvtrace.converter.readme_source_sessions", readme_sources),
            ("kvtrace.converter.api_rows", API_ROWS.to_string()),
            ("kvtrace.converter.sessions", s.sessions.to_string()),
            (
                "kvtrace.converter.distinct_chunks",
                s.distinct_chunks.to_string(),
            ),
            (
                "kvtrace.converter.requests_without_chunks",
                s.requests_without_chunks.to_string(),
            ),
            (
                "kvtrace.converter.prefix_checked",
                s.prefix_checked.to_string(),
            ),
            (
                "kvtrace.converter.prefix_exceptions_data",
                s.exceptions_of(ExceptionKind::Data).to_string(),
            ),
            (
                "kvtrace.converter.prefix_exceptions_response_not_in_input",
                s.exceptions_of(ExceptionKind::ResponseNotInInput).to_string(),
            ),
            (
                "kvtrace.converter.prefix_exceptions_template_rewrite",
                s.exceptions_of(ExceptionKind::TemplateRewrite).to_string(),
            ),
            (
                "kvtrace.converter.prefix_exceptions_tokenization",
                s.exceptions_of(ExceptionKind::Tokenization).to_string(),
            ),
            (
                "kvtrace.converter.prefix_exceptions",
                serde_json::to_string(&footer_exceptions).expect("serializable"),
            ),
            (
                "kvtrace.converter.messages_not_extending",
                s.messages_not_extending.to_string(),
            ),
            (
                "kvtrace.converter.response_not_in_input",
                s.responses_not_in_input.to_string(),
            ),
            (
                "kvtrace.converter.first_pre_gap_nonzero",
                s.first_pre_gap_nonzero.to_string(),
            ),
            (
                "kvtrace.converter.dropped_fields",
                "model; message order and content are used only through the rendered prompt"
                    .into(),
            ),
        ];
            if let Timing::OpenLoop(m) = &opts.timing {
                meta.extend([
                    ("kvtrace.converter.latency_fixed_ns", m.fixed_ns.to_string()),
                    (
                        "kvtrace.converter.latency_prefill_tokens_per_s",
                        m.prefill_tokens_per_s.to_string(),
                    ),
                    (
                        "kvtrace.converter.latency_decode_tokens_per_s",
                        m.decode_tokens_per_s.to_string(),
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

    use arrow::array::{ArrayRef, Float64Array, Int64Array, ListArray, StringArray, StructArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use parquet::arrow::ArrowWriter;

    use super::*;
    use crate::format::RequestReader;

    /// A message: role, content, and a tool call's (name, arguments).
    #[derive(Clone)]
    struct Msg(
        &'static str,
        &'static str,
        Option<(&'static str, &'static str)>,
    );

    /// A dataset row.
    struct Src {
        session: &'static str,
        input: Vec<Msg>,
        pre_gap: f64,
        output: i64,
    }

    fn function_fields() -> Fields {
        Fields::from(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("arguments", DataType::Utf8, true),
        ])
    }

    fn call_fields() -> Fields {
        Fields::from(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("type", DataType::Utf8, true),
            Field::new("function", DataType::Struct(function_fields()), true),
        ])
    }

    fn message_fields() -> Fields {
        Fields::from(vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, true),
            Field::new(
                "tool_calls",
                DataType::List(Arc::new(Field::new(
                    "element",
                    DataType::Struct(call_fields()),
                    true,
                ))),
                true,
            ),
            Field::new("tool_call_id", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
        ])
    }

    /// Write `rows` with the dataset's column types.
    fn write_dataset(path: &Path, rows: &[Src]) {
        write_batch(path, &dataset_batch(rows));
    }

    fn write_batch(path: &Path, batch: &RecordBatch) {
        let mut w =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        w.write(batch).unwrap();
        w.close().unwrap();
    }

    /// `rows` as a batch with the dataset's column types.
    fn dataset_batch(rows: &[Src]) -> RecordBatch {
        let msgs: Vec<&Msg> = rows.iter().flat_map(|r| &r.input).collect();
        let calls: Vec<(&str, &str)> = msgs.iter().filter_map(|m| m.2).collect();
        let function = StructArray::new(
            function_fields(),
            vec![
                Arc::new(StringArray::from_iter_values(calls.iter().map(|c| c.0))) as ArrayRef,
                Arc::new(StringArray::from_iter_values(calls.iter().map(|c| c.1))),
            ],
            None,
        );
        let call = StructArray::new(
            call_fields(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..calls.len()).map(|i| format!("call_{i}")),
                )) as ArrayRef,
                Arc::new(StringArray::from_iter_values(
                    calls.iter().map(|_| "function"),
                )),
                Arc::new(function),
            ],
            None,
        );
        let tool_calls = ListArray::new(
            Arc::new(Field::new("element", DataType::Struct(call_fields()), true)),
            OffsetBuffer::from_lengths(msgs.iter().map(|m| usize::from(m.2.is_some()))),
            Arc::new(call),
            Some(msgs.iter().map(|m| m.2.is_some()).collect()),
        );
        let message = StructArray::new(
            message_fields(),
            vec![
                Arc::new(StringArray::from_iter_values(msgs.iter().map(|m| m.0))) as ArrayRef,
                Arc::new(StringArray::from_iter_values(msgs.iter().map(|m| m.1))),
                Arc::new(tool_calls),
                Arc::new(StringArray::from(vec![None::<&str>; msgs.len()])),
                Arc::new(StringArray::from(vec![None::<&str>; msgs.len()])),
            ],
            None,
        );
        let input = ListArray::new(
            Arc::new(Field::new(
                "element",
                DataType::Struct(message_fields()),
                true,
            )),
            OffsetBuffer::from_lengths(rows.iter().map(|r| r.input.len())),
            Arc::new(message),
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("session_id", DataType::Utf8, true),
            Field::new("model", DataType::Utf8, true),
            Field::new("input", input.data_type().clone(), true),
            Field::new("output_length", DataType::Int64, true),
            Field::new("pre_gap", DataType::Float64, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|r| r.session),
                )),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "m"))),
                Arc::new(input),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.output))),
                Arc::new(Float64Array::from_iter_values(
                    rows.iter().map(|r| r.pre_gap),
                )),
            ],
        )
        .unwrap()
    }

    /// A legacy (1.0) tokenizer.json: BPE over single printable ASCII
    /// characters and newline, no merges, so each character is one token.
    fn write_tokenizer(path: &Path) {
        write_tokenizer_with(path, &[]);
    }

    /// [`write_tokenizer`] with `merges`, each pair of single characters
    /// merged into one token.
    fn write_tokenizer_with(path: &Path, merges: &[(char, char)]) {
        let mut vocab = serde_json::Map::new();
        for (i, c) in ('\n'..='\n').chain(' '..='~').enumerate() {
            vocab.insert(c.to_string(), serde_json::json!(i));
        }
        for (a, b) in merges {
            let next = vocab.len();
            vocab.insert(format!("{a}{b}"), serde_json::json!(next));
        }
        let merges: Vec<String> = merges.iter().map(|(a, b)| format!("{a} {b}")).collect();
        let t = serde_json::json!({
            "version": "1.0", "truncation": null, "padding": null, "added_tokens": [],
            "normalizer": null, "pre_tokenizer": null, "post_processor": null, "decoder": null,
            "model": {"type": "BPE", "dropout": null, "unk_token": null,
                      "continuing_subword_prefix": null, "end_of_word_suffix": null,
                      "fuse_unk": false, "byte_fallback": false, "ignore_merges": false,
                      "vocab": vocab, "merges": merges}
        });
        std::fs::write(path, t.to_string()).unwrap();
    }

    /// Renders every message; does not rewrite.
    const PLAIN: &str = "{% for m in messages %}<{{ m.role }}>{{ m.content }}\
        {% if m.tool_calls %}{% for c in m.tool_calls %}[{{ c.function.name }} \
        {{ c.function.arguments | tojson }}]{% endfor %}{% endif %}{{ '\\n' }}{% endfor %}\
        {% if add_generation_prompt %}<assistant>{% endif %}";

    /// Drops the content of assistant messages before the last user message,
    /// as Qwen3's template drops their reasoning.
    const REWRITING: &str = "{% set ns = namespace(last=0) %}\
        {% for m in messages %}{% if m.role == 'user' %}{% set ns.last = loop.index0 %}{% endif %}{% endfor %}\
        {% for m in messages %}<{{ m.role }}>\
        {% if m.role != 'assistant' or loop.index0 > ns.last %}{{ m.content }}{% endif %}{{ '\\n' }}{% endfor %}\
        {% if add_generation_prompt %}<assistant>{% endif %}";

    struct Fixture {
        dir: tempfile::TempDir,
        inputs: Vec<PathBuf>,
        opts: LmcacheAgenticOptions,
    }

    fn fixture(files: &[&[Src]], template: &str) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let mut inputs = Vec::new();
        for (i, rows) in files.iter().enumerate() {
            let p = dir.path().join(format!("part-{i}.parquet"));
            write_dataset(&p, rows);
            inputs.push(p);
        }
        let tok = dir.path().join("tokenizer.json");
        write_tokenizer(&tok);
        let tpl = dir.path().join("chat.jinja");
        std::fs::write(&tpl, template).unwrap();
        let opts = LmcacheAgenticOptions {
            chunk_tokens: 8,
            sources: Vec::new(),
            tokenizer: NamedFile {
                path: tok,
                name: "test/chars".into(),
                revision: "r1".into(),
            },
            chat_template: NamedFile {
                path: tpl,
                name: "test/template".into(),
                revision: "r2".into(),
            },
            dataset_revision: Some("test-rev".into()),
            timing: Timing::Sequential,
            session_interval_ns: 0,
            threads: 2,
        };
        Fixture { dir, inputs, opts }
    }

    fn run(
        f: &Fixture,
    ) -> (
        LmcacheAgenticSummary,
        Vec<Request>,
        BTreeMap<String, String>,
    ) {
        let out = f.dir.path().join("out.parquet");
        let s = convert_lmcache_agentic(&f.inputs, &out, &f.opts, 3).unwrap();
        let r = RequestReader::open(&out).unwrap();
        let meta = r.metadata().clone();
        let reqs = r.map(|x| x.unwrap()).collect();
        (s, reqs, meta)
    }

    fn sys() -> Msg {
        Msg("system", "You are a test agent.", None)
    }

    /// Two sessions whose messages grow by a turn each row.
    fn growing() -> Vec<Src> {
        let a1 = Msg(
            "assistant",
            "Reading the file.",
            Some(("read", "{\"p\": \"a.py\"}")),
        );
        let t1 = Msg("tool", "def f(): pass", None);
        let a2 = Msg("assistant", "Editing it.", None);
        let u2 = Msg("user", "Tests pass.", None);
        let q = Msg("user", "Fix the bug in a.py please.", None);
        let q2 = Msg("user", "Answer the question about b.", None);
        vec![
            Src {
                session: "swebench__x__m",
                input: vec![sys(), q.clone()],
                pre_gap: 0.0,
                output: 10,
            },
            Src {
                session: "swebench__x__m",
                input: vec![sys(), q.clone(), a1.clone(), t1.clone()],
                pre_gap: 1.25,
                output: 20,
            },
            Src {
                session: "swebench__x__m",
                input: vec![sys(), q.clone(), a1, t1, a2, u2],
                pre_gap: 0.5,
                output: 30,
            },
            Src {
                session: "gaia__y__c",
                input: vec![sys(), q2.clone()],
                pre_gap: 0.0,
                output: 5,
            },
            Src {
                session: "gaia__y__c",
                input: vec![
                    sys(),
                    q2,
                    Msg("assistant", "It is b.", None),
                    Msg("user", "Why?", None),
                ],
                pre_gap: 0.75,
                output: 6,
            },
        ]
    }

    #[test]
    fn sequential_gaps_equal_pre_gap() {
        let rows = growing();
        let f = fixture(&[&rows[..2], &rows[2..]], PLAIN);
        let (s, reqs, meta) = run(&f);
        assert_eq!(s.rows_read, 5);
        assert_eq!(s.sessions_read, 2);
        assert_eq!(
            s.sources["swebench"],
            SourceCount {
                sessions: 1,
                rows: 3
            }
        );
        assert_eq!(
            s.sources["gaia"],
            SourceCount {
                sessions: 1,
                rows: 2
            }
        );
        assert_eq!(s.requests, 5);
        assert_eq!(s.prefix_checked, 3);
        assert!(s.exceptions.is_empty(), "{:?}", s.exceptions);
        assert_eq!(s.messages_not_extending, 0);

        // Sorted by timestamp, then session: both sessions start at 0.
        let ts: Vec<i64> = reqs.iter().map(|r| r.timestamp).collect();
        assert!(ts.windows(2).all(|w| w[0] <= w[1]));
        assert_eq!(
            reqs.iter()
                .map(|r| (r.session_id.unwrap(), r.timestamp))
                .collect::<Vec<_>>(),
            [
                (0, 0),
                (1, 0),
                (1, 750_000_000),
                (0, 1_250_000_000),
                (0, 1_750_000_000)
            ]
        );
        assert_eq!(
            reqs.iter().map(|r| r.req_id).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4]
        );
        assert_eq!(
            reqs.iter().map(|r| r.output_tokens).collect::<Vec<_>>(),
            [10, 5, 6, 20, 30]
        );
        // One token per character of the rendering.
        let first = "<system>You are a test agent.\n<user>Fix the bug in a.py please.\n<assistant>";
        assert_eq!(reqs[0].input_tokens as usize, first.len());
        assert_eq!(reqs[0].chunks.len(), first.len() / 8);
        // Each session's chunks extend its previous request's, and the two
        // sessions share the chunks of the system prompt.
        let by_session =
            |s: u64| -> Vec<&Request> { reqs.iter().filter(|r| r.session_id == Some(s)).collect() };
        for s in 0..2 {
            for w in by_session(s).windows(2) {
                assert!(w[1].chunks.starts_with(&w[0].chunks));
                assert!(w[1].chunks.len() > w[0].chunks.len());
            }
        }
        // "<system>You are a test agent.\n<user>" is 36 characters: 4 full
        // chunks of 8 in common.
        assert_eq!(reqs[0].chunks[..4], reqs[1].chunks[..4]);
        assert_ne!(reqs[0].chunks[4], reqs[1].chunks[4]);
        // Dense ids in order of first appearance.
        assert_eq!(
            reqs[0].chunks,
            (0..reqs[0].chunks.len() as u64).collect::<Vec<_>>()
        );

        for (k, v) in [
            ("kvtrace.source.format", "lmcache-agentic"),
            ("kvtrace.source.revision", "test-rev"),
            ("kvtrace.source.revision_checked", "given, not checked"),
            ("kvtrace.source.files", "part-0.parquet,part-1.parquet"),
            ("kvtrace.converter.tokenizer", "test/chars"),
            ("kvtrace.converter.tokenizer_revision", "r1"),
            ("kvtrace.converter.chat_template", "test/template"),
            ("kvtrace.converter.chat_template_revision", "r2"),
            ("kvtrace.converter.timing", "session-sequential"),
            ("kvtrace.converter.timestamps_wall_clock", "false"),
            (
                "kvtrace.converter.session_offset",
                "all sessions start at 0",
            ),
            ("kvtrace.converter.rows_read", "5"),
            (
                "kvtrace.converter.source_sessions_read",
                "gaia=1,swebench=1",
            ),
            ("kvtrace.converter.readme_iterations", "24881"),
            ("kvtrace.converter.readme_sessions", "787"),
            ("kvtrace.converter.api_rows", "24880"),
            ("kvtrace.converter.prefix_exceptions", "[]"),
            ("kvtrace.chunk_tokens", "8"),
        ] {
            assert_eq!(meta.get(k).map(String::as_str), Some(v), "{k}");
        }
        for k in [
            "kvtrace.converter.tokenizer_sha256",
            "kvtrace.converter.chat_template_sha256",
            "kvtrace.source.sha256",
            "kvtrace.converter.timing_rule",
        ] {
            assert!(meta.contains_key(k), "{k}");
        }
    }

    #[test]
    fn sources_select_what_is_written() {
        let rows = growing();
        let mut f = fixture(&[&rows], PLAIN);
        f.opts.sources = vec!["gaia".into()];
        f.opts.session_interval_ns = 1000;
        let (s, reqs, meta) = run(&f);
        assert_eq!(
            (s.rows_read, s.sessions_read, s.requests, s.sessions),
            (5, 2, 2, 1)
        );
        assert_eq!(
            reqs.iter().map(|r| r.timestamp).collect::<Vec<_>>(),
            [0, 750_000_000]
        );
        assert_eq!(meta["kvtrace.converter.sources_written"], "gaia");
        // Session offsets count written sessions only.
        f.opts.sources = Vec::new();
        let (_, reqs, meta) = run(&f);
        assert_eq!(
            reqs.iter()
                .filter(|r| r.session_id == Some(1))
                .map(|r| r.timestamp)
                .min(),
            Some(1000)
        );
        assert!(meta["kvtrace.converter.session_offset"].contains("1000 ns"));
    }

    #[test]
    fn open_loop_adds_the_latency_of_the_previous_request() {
        let rows = growing();
        let mut f = fixture(&[&rows[..3]], PLAIN);
        f.opts.timing = Timing::OpenLoop(LatencyModel {
            fixed_ns: 100,
            prefill_tokens_per_s: 1e9,
            decode_tokens_per_s: 1e8,
        });
        let (_, reqs, meta) = run(&f);
        // Request 0: all its tokens are new; latency = 100 + n + 10 x 10.
        let n0 = u64::from(reqs[0].input_tokens);
        let t1 = 100 + n0 + 100 + 1_250_000_000;
        assert_eq!(reqs[1].timestamp as u64, t1);
        // Request 1's new tokens follow its common prefix with request 0,
        // which ends before request 0's generation prompt.
        let common = "<system>You are a test agent.\n<user>Fix the bug in a.py please.\n<assistant>"
            .len() as u64;
        let new1 = u64::from(reqs[1].input_tokens) - common;
        assert_eq!(
            reqs[2].timestamp as u64,
            t1 + 100 + new1 + 200 + 500_000_000
        );
        assert_eq!(meta["kvtrace.converter.timing"], "open-loop");
        assert_eq!(meta["kvtrace.converter.latency_fixed_ns"], "100");
        assert_eq!(
            meta["kvtrace.converter.latency_decode_tokens_per_s"],
            "100000000"
        );
    }

    #[test]
    fn rewrites_and_data_exceptions_are_told_apart() {
        let q = Msg("user", "Fix the bug in a.py please.", None);
        let a = Msg("assistant", "Thinking hard about the bug.", None);
        let t = Msg("tool", "output of the tool", None);
        let a2 = Msg("assistant", "Now the test.", None);
        let u = Msg("user", "Go on.", None);
        let u2 = Msg("user", "Missing a parameter.", None);
        let row = |input: Vec<Msg>| Src {
            session: "swebench__x__m",
            input,
            pre_gap: 0.0,
            output: 1,
        };
        let rows = vec![
            row(vec![sys(), q.clone()]),
            row(vec![sys(), q.clone(), a.clone(), t.clone()]),
            // A user message after `a`: the rewriting template drops its
            // content.
            row(vec![
                sys(),
                q.clone(),
                a.clone(),
                t.clone(),
                a2.clone(),
                u.clone(),
            ]),
            // No response between the two user messages.
            row(vec![
                sys(),
                q.clone(),
                a.clone(),
                t.clone(),
                a2.clone(),
                u.clone(),
                u2,
            ]),
            // Messages that do not extend the previous ones.
            row(vec![
                sys(),
                Msg("user", "A different question altogether.", None),
            ]),
        ];
        let f = fixture(&[&rows], REWRITING);
        let (s, _, meta) = run(&f);
        assert_eq!(s.prefix_checked, 4);
        assert_eq!(
            s.exceptions
                .iter()
                .map(|e| (e.turn, e.kind))
                .collect::<Vec<_>>(),
            [
                (2, ExceptionKind::TemplateRewrite),
                (3, ExceptionKind::ResponseNotInInput),
                (4, ExceptionKind::Data)
            ]
        );
        assert_eq!(s.messages_not_extending, 1);
        let e = &s.exceptions[0];
        assert_eq!(e.session, "swebench__x__m");
        assert!(e.first_mismatch_chunk < e.previous_chunks);
        assert_eq!((e.previous_messages, e.messages), (4, 6));
        for (k, v) in [
            ("template_rewrite", "1"),
            ("response_not_in_input", "1"),
            ("data", "1"),
            ("tokenization", "0"),
        ] {
            assert_eq!(meta[&format!("kvtrace.converter.prefix_exceptions_{k}")], v);
        }
        assert!(meta["kvtrace.converter.prefix_exceptions"]
            .contains("\"turn\":2,\"kind\":\"template_rewrite\""));

        // A template that does not rewrite: the data exceptions alone.
        let f = fixture(&[&rows], PLAIN);
        let (s, _, _) = run(&f);
        assert_eq!(
            s.exceptions
                .iter()
                .map(|e| (e.turn, e.kind))
                .collect::<Vec<_>>(),
            [
                (3, ExceptionKind::ResponseNotInInput),
                (4, ExceptionKind::Data)
            ]
        );
    }

    #[test]
    fn refusals() {
        let rows = growing();
        // A session whose rows are not contiguous.
        let split = [&rows[..1], &rows[3..4], &rows[1..2]];
        let f = fixture(&split, PLAIN);
        let out = f.dir.path().join("out.parquet");
        let e = convert_lmcache_agentic(&f.inputs, &out, &f.opts, 3).unwrap_err();
        assert!(e.to_string().contains("not contiguous"), "{e}");
        assert!(!out.exists());

        // Files of an unknown revision with no revision given.
        let mut f = fixture(&[&rows], PLAIN);
        f.opts.dataset_revision = None;
        let e = convert_lmcache_agentic(&f.inputs, f.dir.path().join("o.parquet"), &f.opts, 3)
            .unwrap_err();
        assert!(e.to_string().contains("not all files of revision"), "{e}");

        // The output is an input; a missing name; chunk tokens 0.
        let f = fixture(&[&rows], PLAIN);
        assert!(convert_lmcache_agentic(&f.inputs, &f.inputs[0], &f.opts, 3).is_err());
        let mut o = f.opts.clone();
        o.tokenizer.revision = String::new();
        assert!(convert_lmcache_agentic(&f.inputs, f.dir.path().join("o.parquet"), &o, 3).is_err());
        let mut o = f.opts.clone();
        o.chunk_tokens = 0;
        assert!(convert_lmcache_agentic(&f.inputs, f.dir.path().join("o.parquet"), &o, 3).is_err());
    }

    #[test]
    fn template_from_tokenizer_config() {
        let rows = growing();
        let f = fixture(&[&rows[..1]], PLAIN);
        let cfg = f.dir.path().join("tokenizer_config.json");
        std::fs::write(
            &cfg,
            serde_json::json!({"chat_template": "{{ eos_token }}|{{ messages | length }}", "eos_token": {"content": "<e>"}}).to_string(),
        )
        .unwrap();
        let t = ChatTemplate::load(&cfg, std::fs::read(&cfg).unwrap()).unwrap();
        let m = vec![Message {
            role: "user".into(),
            content: Some("x".into()),
            tool_calls: None,
            tool_call_id: None,
            name: None,
        }];
        assert_eq!(t.render(&m).unwrap(), "<e>|1");
    }

    #[test]
    fn tojson_is_pythons() {
        let v = Value::from(minijinja::value::Serde(serde_json::json!({
            "b": [1, 2.5, 3.0, true, null], "a": "é\"\n<"
        })));
        let mut s = String::new();
        py_json(&v, &JsonOptions::default(), 0, &mut s).unwrap();
        assert_eq!(s, r#"{"a": "é\"\n<", "b": [1, 2.5, 3.0, true, null]}"#);
        let mut s = String::new();
        py_json(
            &Value::from(minijinja::value::Serde(serde_json::json!({"k": [1]}))),
            &JsonOptions {
                indent: Some(2),
                ..Default::default()
            },
            0,
            &mut s,
        )
        .unwrap();
        assert_eq!(s, "{\n  \"k\": [\n    1\n  ]\n}");
    }

    /// Renders the contents alone, so a test controls every token.
    const CONTENT: &str = "{% for m in messages %}{{ m.content }}{% endfor %}";

    fn convert_err(f: &Fixture) -> String {
        let out = f.dir.path().join("refused.parquet");
        let e = convert_lmcache_agentic(&f.inputs, &out, &f.opts, 3).unwrap_err();
        assert!(!out.exists());
        e.to_string()
    }

    #[test]
    fn chunk_ids_chain_over_the_earlier_chunks() {
        let row = |session, content| Src {
            session,
            input: vec![Msg("user", content, None)],
            pre_gap: 0.0,
            output: 1,
        };
        // Chunk 1 holds the same tokens in all three; chunk 0 differs in the
        // second.
        let rows = vec![
            row("swebench__a", "AAAAAAAACCCCCCCC"),
            row("swebench__b", "BBBBBBBBCCCCCCCC"),
            row("swebench__c", "AAAAAAAACCCCCCCCD"),
        ];
        let f = fixture(&[&rows], CONTENT);
        let (_, reqs, _) = run(&f);
        assert_eq!(
            reqs.iter().map(|r| r.chunks.clone()).collect::<Vec<_>>(),
            [vec![0, 1], vec![2, 3], vec![0, 1]]
        );
        let keys = |t: &str| chunk_keys(&t.bytes().map(u32::from).collect::<Vec<_>>(), 8);
        let (a, b) = (keys("AAAAAAAACCCCCCCC"), keys("BBBBBBBBCCCCCCCC"));
        assert_ne!(a[1], b[1]);
        assert_eq!(a, keys("AAAAAAAACCCCCCCCDDDD"));
    }

    /// Whitespace control, Python string methods, `tojson` with its
    /// arguments, `bos_token`, `tools` and `documents` as None, and a tool
    /// call whose arguments stay a JSON string, as `transformers` renders
    /// them. The expected text is jinja2 3.1's (set up as transformers'
    /// `apply_chat_template`) for the same template and messages.
    #[test]
    fn rendering_matches_transformers() {
        const TEMPLATE: &str = r#"{{- bos_token }}
{%- for m in messages %}
    {%- if m.role == 'system' and not loop.first %}
        {{- raise_exception('System message must be first') }}
    {%- endif %}
    {%- if m.role == 'assistant' %}
<|assistant|>
{{ m.content.split('</think>')[-1].strip() }}
        {%- if m.tool_calls %}
            {%- for c in m.tool_calls %}
<tool_call>{{ c.function | tojson }}</tool_call>
            {%- endfor %}
        {%- endif %}
    {% else %}
<|{{ m.role }}|>
{{ m.content | trim }}
    {% endif %}
{% endfor %}
{%- if add_generation_prompt %}
<|assistant|>
{% endif %}
{%- if tools is defined and tools is none and documents is none %}[no tools]{% endif %}
{{ {'b': [1, 2.5], 'a': 'é'} | tojson(sort_keys=true, separators=(',', ':'), ensure_ascii=true) }}
"#;
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("tokenizer_config.json");
        std::fs::write(
            &cfg,
            serde_json::json!({"chat_template": TEMPLATE, "bos_token": "<s>", "eos_token": "</s>"})
                .to_string(),
        )
        .unwrap();
        let t = ChatTemplate::load(&cfg, std::fs::read(&cfg).unwrap()).unwrap();
        let msg = |role: &str, content: &str| Message {
            role: role.into(),
            content: Some(content.into()),
            tool_calls: None,
            tool_call_id: None,
            name: None,
        };
        let mut assistant = msg("assistant", "<think>hmm</think>\n\n Done. ");
        assistant.tool_calls = Some(vec![ToolCall {
            id: Some("call_0".into()),
            kind: Some("function".into()),
            function: Some(Function {
                name: Some("read".into()),
                arguments: Some("{\"p\": \"a.py\"}".into()),
            }),
        }]);
        let messages = vec![
            msg("system", "  Be brief.  "),
            msg("user", "Fix\ta.py\n"),
            assistant,
            msg("tool", "ok"),
        ];
        assert_eq!(
            t.render(&messages).unwrap(),
            "<s><|system|>\nBe brief.\n<|user|>\nFix\ta.py\n<|assistant|>\nDone.<tool_call>{\"name\": \"read\", \"arguments\": \"{\\\"p\\\": \\\"a.py\\\"}\"}</tool_call><|tool|>\nok\n<|assistant|>\n[no tools]{\"a\":\"\\u00e9\",\"b\":[1,2.5]}"
        );
        let e = t
            .render(&[messages[1].clone(), messages[0].clone()])
            .unwrap_err();
        assert!(
            format!("{e:#}").contains("System message must be first"),
            "{e:#}"
        );
    }

    #[test]
    fn null_columns_are_refused() {
        use arrow::array::make_array;
        use arrow::buffer::NullBuffer;
        let rows = growing();
        for name in ["session_id", "input", "pre_gap", "output_length"] {
            let f = fixture(&[&rows[..2]], PLAIN);
            let batch = dataset_batch(&rows[..2]);
            let i = batch.schema().index_of(name).unwrap();
            let mut columns = batch.columns().to_vec();
            let data = columns[i]
                .to_data()
                .into_builder()
                .nulls(Some(NullBuffer::from(vec![true, false])))
                .build()
                .unwrap();
            columns[i] = make_array(data);
            write_batch(
                &f.inputs[0],
                &RecordBatch::try_new(batch.schema(), columns).unwrap(),
            );
            let e = convert_err(&f);
            assert!(e.contains(&format!("row 1: null {name}")), "{name}: {e}");
        }
    }

    #[test]
    fn pre_gap_is_checked_rounded_and_unused_on_a_first_row() {
        let rows = |first: f64, second: f64| {
            let mut r: Vec<Src> = growing().into_iter().take(2).collect();
            r[0].pre_gap = first;
            r[1].pre_gap = second;
            r
        };
        for gap in [-1.0, f64::NAN, f64::INFINITY, 1e12] {
            let r = rows(0.0, gap);
            let e = convert_err(&fixture(&[&r], PLAIN));
            assert!(e.contains("is not a time"), "{gap}: {e}");
        }
        // Rounded to the nanosecond, not truncated.
        let r = rows(0.0, 1.000_000_000_6);
        let (s, reqs, meta) = run(&fixture(&[&r], PLAIN));
        assert_eq!(reqs[1].timestamp, 1_000_000_001);
        assert_eq!(s.first_pre_gap_nonzero, 0);
        assert_eq!(meta["kvtrace.converter.first_pre_gap_nonzero"], "0");
        // A first row's nonzero pre_gap is counted and not used.
        let r = rows(5.0, 0.25);
        let (s, reqs, meta) = run(&fixture(&[&r], PLAIN));
        assert_eq!(
            reqs.iter().map(|r| r.timestamp).collect::<Vec<_>>(),
            [0, 250_000_000]
        );
        assert_eq!(s.first_pre_gap_nonzero, 1);
        assert_eq!(meta["kvtrace.converter.first_pre_gap_nonzero"], "1");
    }

    #[test]
    fn a_token_merging_across_the_old_end_is_a_tokenization_exception() {
        // The gaia session: its second rendering continues the first's
        // "<assistant>" with "It is b.", and the tokenizer merges ">I".
        let rows: Vec<Src> = growing().into_iter().skip(3).collect();
        let mut f = fixture(&[&rows], PLAIN);
        write_tokenizer_with(&f.opts.tokenizer.path, &[('>', 'I')]);
        f.opts.chunk_tokens = 1;
        let (s, _, meta) = run(&f);
        assert_eq!(
            s.exceptions
                .iter()
                .map(|e| (e.turn, e.kind))
                .collect::<Vec<_>>(),
            [(1, ExceptionKind::Tokenization)]
        );
        assert_eq!(s.responses_not_in_input, 0);
        assert_eq!(
            meta["kvtrace.converter.prefix_exceptions_tokenization"],
            "1"
        );
        // Without the merge, the tokens extend.
        let mut f = fixture(&[&rows], PLAIN);
        f.opts.chunk_tokens = 1;
        assert!(run(&f).0.exceptions.is_empty());
    }

    #[test]
    fn the_known_revision_is_checked_by_name_and_sha256() {
        let rows = growing();
        let mut f = fixture(&[&rows], PLAIN);
        // A known file name with other contents.
        let renamed = f.dir.path().join(KNOWN_FILES[0].0);
        std::fs::rename(&f.inputs[0], &renamed).unwrap();
        f.inputs[0] = renamed;
        f.opts.dataset_revision = None;
        assert!(convert_err(&f).contains("not all files of revision"));
        // Naming the revision converts it, recorded as not checked.
        f.opts.dataset_revision = Some(KNOWN_REVISION.into());
        let (s, _, meta) = run(&f);
        assert!(!s.revision_checked);
        assert_eq!(
            meta["kvtrace.source.revision_checked"],
            "given, not checked"
        );
        assert_eq!(
            meta["kvtrace.source.sha256"],
            crate::sha256_file(&f.inputs[0]).unwrap()
        );
    }

    #[test]
    fn responses_not_in_input_are_counted_whatever_the_chunk_length() {
        let q = Msg("user", "Fix the bug in a.py please.", None);
        let row = |input: Vec<Msg>| Src {
            session: "swebench__x__m",
            input,
            pre_gap: 0.0,
            output: 1,
        };
        // The second row adds a user message where the response would be.
        let rows = vec![
            row(vec![sys(), q.clone()]),
            row(vec![sys(), q, Msg("user", "Missing a parameter.", None)]),
        ];
        let mut f = fixture(&[&rows], PLAIN);
        let (s, _, meta) = run(&f);
        assert_eq!(s.exceptions_of(ExceptionKind::ResponseNotInInput), 1);
        assert_eq!(s.responses_not_in_input, 1);
        assert_eq!(meta["kvtrace.converter.response_not_in_input"], "1");
        // Chunks longer than the prompts: nothing is listed, the count
        // stays.
        f.opts.chunk_tokens = 4096;
        let (s, _, meta) = run(&f);
        assert!(s.exceptions.is_empty());
        assert_eq!(s.responses_not_in_input, 1);
        assert_eq!(meta["kvtrace.converter.response_not_in_input"], "1");
        assert_eq!(
            meta["kvtrace.converter.prefix_exceptions_response_not_in_input"],
            "0"
        );
    }

    /// A generation prompt that opens `<think>`, which history turns do not
    /// have (as DeepSeek-R1-Distill's template): the previous rendering is
    /// not a prefix, the previous messages rendered without the generation
    /// prompt are, and the response is there. That is a template rewrite,
    /// not a missing response.
    #[test]
    fn a_generation_prompt_opening_think_is_not_a_missing_response() {
        const THINK: &str = "{% for m in messages %}<{{ m.role }}>{{ m.content }}\
            {{ '\\n' }}{% endfor %}{% if add_generation_prompt %}<assistant><think>\n{% endif %}";
        let q = Msg("user", "Fix the bug in a.py please.", None);
        let a1 = Msg("assistant", "Reading it.", None);
        let u1 = Msg("user", "Go on.", None);
        let a2 = Msg("assistant", "Fixed.", None);
        let u2 = Msg("user", "Thanks.", None);
        let row = |input: Vec<Msg>| Src {
            session: "swebench__x__m",
            input,
            pre_gap: 0.0,
            output: 1,
        };
        let rows = vec![
            row(vec![sys(), q.clone()]),
            row(vec![sys(), q.clone(), a1.clone(), u1.clone()]),
            row(vec![sys(), q, a1, u1, a2, u2]),
        ];
        let mut f = fixture(&[&rows], THINK);
        f.opts.chunk_tokens = 1;
        let (s, _, meta) = run(&f);
        assert_eq!(s.responses_not_in_input, 0);
        assert_eq!(meta["kvtrace.converter.response_not_in_input"], "0");
        assert_eq!(
            s.exceptions
                .iter()
                .map(|e| (e.turn, e.kind))
                .collect::<Vec<_>>(),
            [
                (1, ExceptionKind::TemplateRewrite),
                (2, ExceptionKind::TemplateRewrite)
            ]
        );
    }

    #[test]
    fn the_output_is_not_the_tokenizer_or_template_and_sources_match() {
        let rows = growing();
        let f = fixture(&[&rows], PLAIN);
        for (what, path) in [
            ("tokenizer", &f.opts.tokenizer.path),
            ("chat template", &f.opts.chat_template.path),
        ] {
            let before = std::fs::read(path).unwrap();
            let e = convert_lmcache_agentic(&f.inputs, path, &f.opts, 3).unwrap_err();
            assert!(
                e.to_string().contains(&format!("is the {what} file")),
                "{e}"
            );
            assert_eq!(std::fs::read(path).unwrap(), before);
        }
        let mut f = fixture(&[&rows], PLAIN);
        f.opts.sources = vec!["gaia".into(), "wildclaw".into()];
        let e = convert_err(&f);
        assert!(
            e.contains("no row is from source wildclaw (the sources read: gaia, swebench)"),
            "{e}"
        );
    }

    #[test]
    fn tojson_arguments_and_limits() {
        let json = |v: serde_json::Value, opts: &JsonOptions| {
            let mut s = String::new();
            py_json(&Value::from(minijinja::value::Serde(v)), opts, 0, &mut s).map(|()| s)
        };
        let ascii = JsonOptions {
            ensure_ascii: true,
            ..Default::default()
        };
        assert_eq!(
            json(serde_json::json!("é😀\u{7f}~"), &ascii).unwrap(),
            r#""\u00e9\ud83d\ude00\u007f~""#
        );
        assert_eq!(
            json(serde_json::json!("é\u{7f}"), &JsonOptions::default()).unwrap(),
            "\"é\u{7f}\""
        );
        assert_eq!(
            json(
                serde_json::json!([1e16, 1.5e-5, 0.0001, 1e15, 123.0, -0.0, 0.1]),
                &JsonOptions::default()
            )
            .unwrap(),
            "[1e+16, 1.5e-05, 0.0001, 1000000000000000.0, 123.0, -0.0, 0.1]"
        );
        assert_eq!(
            py_float(f64::NAN) + &py_float(f64::NEG_INFINITY),
            "NaN-Infinity"
        );
        let mut deep = serde_json::json!(1);
        for _ in 0..MAX_JSON_DEPTH + 1 {
            deep = serde_json::json!([deep]);
        }
        assert!(json(deep, &JsonOptions::default()).is_err());

        // Through a template: the arguments, a refused indent and an
        // unknown argument.
        let dir = tempfile::tempdir().unwrap();
        let render = |tpl: &str| {
            let p = dir.path().join("t.jinja");
            std::fs::write(&p, tpl).unwrap();
            ChatTemplate::load(&p, tpl.as_bytes().to_vec())
                .unwrap()
                .render(&[])
        };
        assert_eq!(
            render("{{ {'b': 1, 'a': [1]} | tojson(indent=1, sort_keys=true) }}").unwrap(),
            "{\n \"a\": [\n  1\n ],\n \"b\": 1\n}"
        );
        assert_eq!(
            render("{{ {'b': 1, 'a': 2} | tojson(separators=(';', '=')) }}").unwrap(),
            "{\"b\"=1;\"a\"=2}"
        );
        assert!(render("{{ [1] | tojson(indent=100000000000) }}").is_err());
        assert!(render("{{ [1] | tojson(separators=(',',)) }}").is_err());
        assert!(render("{{ [1] | tojson(default=1) }}").is_err());
        assert!(render("{{ [1] | tojson(indent=-1) }}").is_err());
        // Keys that are not strings, as json.dumps converts them, in order.
        assert_eq!(
            render("{{ {true: 1, none: 2, 1.5: 3} | tojson }}").unwrap(),
            "{\"true\": 1, \"null\": 2, \"1.5\": 3}"
        );
        // sort_keys sorts numbers by value (Python: sorted(d.items())),
        // booleans as 0 and 1, and refuses keys that do not compare.
        assert_eq!(
            render("{{ {10: 1, 2: 2, 1.5: 3, true: 4} | tojson(sort_keys=true) }}").unwrap(),
            "{\"true\": 4, \"1.5\": 3, \"2\": 2, \"10\": 1}"
        );
        assert_eq!(
            render("{{ {'b': 1, 'a10': 2, 'a2': 3} | tojson(sort_keys=true) }}").unwrap(),
            "{\"a10\": 2, \"a2\": 3, \"b\": 1}"
        );
        assert!(render("{{ {'a': 1, 2: 2} | tojson(sort_keys=true) }}").is_err());
        assert!(render("{{ {none: 1, 2: 2} | tojson(sort_keys=true) }}").is_err());
        assert_eq!(
            render("{{ {none: 1} | tojson(sort_keys=true) }}").unwrap(),
            "{\"null\": 1}"
        );
    }
}
