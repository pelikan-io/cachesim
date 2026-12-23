//! The request-level trace format: one Parquet row per inference request.
//!
//! | Column          | Arrow type              | Nullable | Meaning                                      |
//! |-----------------|-------------------------|----------|----------------------------------------------|
//! | `timestamp`     | `Timestamp(ns, UTC)`    | no       | Request arrival, ns since the Unix epoch      |
//! | `req_id`        | `UInt64`                | no       | Request id                                    |
//! | `input_tokens`  | `UInt32`                | no       | Prompt length in tokens, as the source gives  |
//! | `output_tokens` | `UInt32`                | no       | Generated tokens                              |
//! | `chunks`        | `List<UInt64>`          | no       | Ids of full prefix chunks, in order, each below 2^48: all of the prompt's in version 1, a suffix in version 2 |
//! | `session_id`    | `UInt64`                | yes      | Session, for sources that need reconstruction |
//! | `local_chunks`  | `UInt32`                | no       | Version 2 only: prompt chunks the local tiers served, before `chunks` |
//! | `gpu_skip_chunks` | `UInt32`              | no       | Version 2 only: chunks at the start of `chunks` the GPU holds |
//! | `instance`      | `UInt32`                | no       | Version 2 only: engine instance the request was routed to |
//!
//! # Versions
//!
//! A file is version 1 ([`FORMAT_VERSION`]) unless it was filtered through
//! the local cache tiers ([`crate::tiers`]); a filtered file is version 2
//! ([`FORMAT_VERSION_FILTERED`]). Version 2 differs in these ways:
//!
//! * `chunks` holds the chunks after the first `local_chunks` chunks of the
//!   prompt: element `i` is prompt chunk `local_chunks + i`. An empty list
//!   means the local tiers served every full chunk.
//! * `input_tokens` still counts the whole prompt.
//! * The three columns `local_chunks`, `gpu_skip_chunks` and `instance` are
//!   present. `gpu_skip_chunks` is at most the length of `chunks`, and
//!   `instance` is below `kvtrace.tiers.instances`.
//! * The footer has the `kvtrace.tiers.*` keys ([`TiersMetadata`]).
//!
//! An older reader refuses a version 2 file instead of reading the suffix as
//! the whole prompt. [`RequestReader`] reads both; for a version 1 file the
//! three [`Request`] fields are 0, and the file's columns of those names, if
//! any, are not read. [`RequestWriter::create`] writes version 1 and rejects
//! a request with a nonzero tier field; [`RequestWriter::create_filtered`]
//! writes version 2. Any other version is refused.
//!
//! Chunk ids must be below 2^48 because an object id packs the chunk id with
//! a key slot and a tensor-parallel rank in 64 bits
//! (`chunk << 16 | slot << 12 | rank`, [`obj_id`](crate::obj_id));
//! [`RequestWriter::write`] rejects larger ids, and [`RequestReader`] rejects
//! them naming the file, row and `req_id`. No column may be null except
//! `session_id`; [`RequestReader`] rejects a batch with nulls elsewhere.
//!
//! Rows are in arrival order: each `timestamp` is at least the previous
//! row's. [`RequestWriter::write`] rejects a request that arrives before the
//! previous one, and [`RequestReader`] rejects such a row. A consumer can
//! therefore replay a trace as it reads it, without sorting it first. The
//! reader checks order, and a row's chunk count against
//! [`RequestReader::max_chunks`], as it reads each row: a consumer gets the
//! error at the offending row, after the rows before it.
//!
//! Equal chunk ids mean equal prefix content. Every chunk covers the same
//! number of tokens, given once per file by the `kvtrace.chunk_tokens`
//! metadata key; tokens after the last full chunk are not represented.
//! Nothing in the format depends on a model: object sizes come from a
//! [`Geometry`] when the trace is mapped to objects. A version 2 file
//! records the geometry its filter used under `kvtrace.tiers.geometry.*`.
//!
//! File key-value metadata written by [`RequestWriter`]:
//!
//! * `kvtrace.format` = `requests`
//! * `kvtrace.version` = [`FORMAT_VERSION`] or [`FORMAT_VERSION_FILTERED`]
//! * `kvtrace.chunk_tokens`
//! * `kvtrace.max_chunks`: the most chunks any request has (the longest
//!   `chunks` list, in either version), written by
//!   [`RequestWriter::finish`]. Files from other writers may lack it;
//!   [`RequestReader::max_chunks`] then reads the `chunks` column to find it.
//! * Version 2 only: the `kvtrace.tiers.*` keys listed at [`TiersMetadata`].
//!
//! Converters add `kvtrace.created`, `kvtrace.source.*` (source format, file
//! name, SHA-256) and `kvtrace.converter.*` (parameters and counts).

use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ListArray, ListBuilder, TimestampNanosecondArray, UInt32Array, UInt64Array,
    UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use crate::geometry::{Geometry, ModelSizes, StateLayout, StateMode};
use crate::tiers::{TierCapacities, TierConfig};
use crate::Error;

/// Version of an unfiltered request trace, in `kvtrace.version`.
pub const FORMAT_VERSION: &str = "1";
/// Version of a request trace filtered through the local tiers, in
/// `kvtrace.version`.
pub const FORMAT_VERSION_FILTERED: &str = "2";

/// Metadata key: `requests` for this format.
pub const KEY_FORMAT: &str = "kvtrace.format";
/// Metadata key: format version.
pub const KEY_VERSION: &str = "kvtrace.version";
/// Metadata key: tokens per chunk.
pub const KEY_CHUNK_TOKENS: &str = "kvtrace.chunk_tokens";
/// Metadata key: the most chunks any request in the file has.
pub const KEY_MAX_CHUNKS: &str = "kvtrace.max_chunks";
/// Value of [`KEY_FORMAT`] in a request trace.
pub const FORMAT_REQUESTS: &str = "requests";
/// Prefix of the metadata keys a version 2 file records its filter's
/// configuration under ([`TiersMetadata`]).
pub const KEY_TIERS_PREFIX: &str = "kvtrace.tiers.";
/// Value of `kvtrace.tiers.duration`: the filter treats every request as
/// taking no time (approximation A1 of the design document).
pub const TIERS_DURATION_ZERO: &str = "zero";

/// One inference request.
///
/// Build one with [`Request::new`] and set the other fields; more fields
/// may be added, so the struct cannot be built with a literal outside this
/// crate.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Request {
    /// Arrival time, ns since the Unix epoch.
    pub timestamp: i64,
    pub req_id: u64,
    /// Prompt length as the source gives it, the whole prompt in either
    /// version. It can disagree with `(local_chunks + chunks.len()) *
    /// chunk_tokens`, which counts full chunks only.
    pub input_tokens: u32,
    pub output_tokens: u32,
    /// Full prefix chunk ids, in prefix order. In a version 1 file, all of
    /// the prompt's full chunks; in a version 2 file, the ones after the
    /// first [`local_chunks`](Self::local_chunks): element `i` is prompt
    /// chunk `local_chunks + i`.
    pub chunks: Vec<u64>,
    pub session_id: Option<u64>,
    /// Version 2: prompt chunks the local tiers served, which precede
    /// [`chunks`](Self::chunks). 0 in a version 1 file.
    pub local_chunks: u32,
    /// Version 2: chunks at the start of [`chunks`](Self::chunks) the
    /// GPU holds, which the engine does not load from the remote; at most
    /// `chunks.len()`. 0 in a version 1 file.
    pub gpu_skip_chunks: u32,
    /// Version 2: the engine instance the request was routed to, below
    /// [`TiersMetadata::instances`]. 0 in a version 1 file.
    pub instance: u32,
}

impl Request {
    /// A request with no session and the version 2 fields 0.
    pub fn new(
        timestamp: i64,
        req_id: u64,
        input_tokens: u32,
        output_tokens: u32,
        chunks: Vec<u64>,
    ) -> Self {
        Self {
            timestamp,
            req_id,
            input_tokens,
            output_tokens,
            chunks,
            session_id: None,
            local_chunks: 0,
            gpu_skip_chunks: 0,
            instance: 0,
        }
    }

    /// Whether any version 2 field is nonzero.
    pub(crate) fn has_tier_fields(&self) -> bool {
        self.local_chunks != 0 || self.gpu_skip_chunks != 0 || self.instance != 0
    }
}

// ---------------------------------------------------------------------------
// Tiers metadata (version 2)
// ---------------------------------------------------------------------------

/// The geometry a filter converted byte capacities with, as a version 2
/// file records it under `kvtrace.tiers.geometry.*`. Built from a
/// [`Geometry`] with [`from_geometry`](Self::from_geometry).
///
/// The model fields identify where the sizes came from; the other fields
/// determine object sizes. `ranks` and `kv_bytes_per_token_per_rank` are
/// derived ([`Geometry::sharding`]) and recorded so a reader can size a
/// chunk without the model's config.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TiersGeometry {
    /// `geometry.model`, omitted when `None`.
    pub model: Option<String>,
    /// `geometry.model_revision`, omitted when `None`.
    pub model_revision: Option<String>,
    /// `geometry.model_config_sha256`, omitted when `None`.
    pub model_config_sha256: Option<String>,
    /// `geometry.kv_bytes_per_token`: all ranks.
    pub kv_bytes_per_token: u64,
    /// `geometry.state_bytes_per_sequence`: all ranks.
    pub state_bytes_per_sequence: u64,
    /// `geometry.mla`: `true` or `false`.
    pub mla: bool,
    /// `geometry.kv_heads`, omitted when `None`.
    pub kv_heads: Option<u64>,
    /// `geometry.tp`.
    pub tp: u64,
    /// `geometry.state_mode`: [`StateMode::as_str`].
    pub state_mode: StateMode,
    /// `geometry.state_layout`: [`StateLayout::as_str`].
    pub state_layout: StateLayout,
    /// `geometry.ranks`: objects per chunk, [`Sharding::ranks`](crate::Sharding::ranks).
    pub ranks: u64,
    /// `geometry.kv_bytes_per_token_per_rank`:
    /// [`Sharding::kv_per_token`](crate::Sharding::kv_per_token).
    pub kv_bytes_per_token_per_rank: u64,
}

impl TiersGeometry {
    /// The recorded form of `geometry`. Errors if [`Geometry::sharding`]
    /// does, or if the model has recurrent state: the local tiers do not
    /// model hybrid models (`kv tiers` refuses them too), and these fields
    /// do not record what sizes a hybrid model's objects (its block size,
    /// recurrent pages per chunk and step budget).
    pub fn from_geometry(geometry: &Geometry) -> Result<Self, Error> {
        refuse_state(geometry.sizes.state_bytes_per_sequence)?;
        let sharding = geometry.sharding()?;
        Ok(Self {
            model: geometry.model_name.clone(),
            model_revision: geometry.model_revision.clone(),
            model_config_sha256: geometry.model_config_sha256.clone(),
            kv_bytes_per_token: geometry.sizes.kv_bytes_per_token,
            state_bytes_per_sequence: geometry.sizes.state_bytes_per_sequence,
            mla: geometry.sizes.mla,
            kv_heads: geometry.sizes.kv_heads,
            tp: geometry.tp,
            state_mode: geometry.state_mode,
            state_layout: geometry.state_layout,
            ranks: sharding.ranks,
            kv_bytes_per_token_per_rank: sharding.kv_per_token,
        })
    }

    /// A [`Geometry`] with the recorded sizes, for
    /// [`ObjectMapper::new`](crate::ObjectMapper::new). The config fields that
    /// are not recorded (`attention_heads`, `state_heads`, `state_conv_dim`,
    /// `hybrid_pages` and the layer counts) are
    /// `None`. Errors if `state_bytes_per_sequence` is not 0 (see
    /// [`from_geometry`](Self::from_geometry)), if [`Geometry::sharding`]
    /// does, or if it gives another `ranks` or `kv_bytes_per_token_per_rank`
    /// than the recorded ones.
    pub fn to_geometry(&self) -> Result<Geometry, Error> {
        refuse_state(self.state_bytes_per_sequence)?;
        let mut sizes =
            ModelSizes::explicit(self.kv_bytes_per_token, self.state_bytes_per_sequence);
        sizes.mla = self.mla;
        sizes.kv_heads = self.kv_heads;
        let mut g = Geometry::new(sizes);
        g.model_name = self.model.clone();
        g.model_revision = self.model_revision.clone();
        g.model_config_sha256 = self.model_config_sha256.clone();
        g.tp = self.tp;
        g.state_mode = self.state_mode;
        g.state_layout = self.state_layout;
        let s = g.sharding()?;
        if (s.ranks, s.kv_per_token) != (self.ranks, self.kv_bytes_per_token_per_rank) {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: {KEY_TIERS_PREFIX}geometry records {} ranks of {} KV bytes per token, \
                 but its other fields give {} ranks of {}",
                self.ranks, self.kv_bytes_per_token_per_rank, s.ranks, s.kv_per_token
            )));
        }
        Ok(g)
    }

    /// Whether `geometry` gives every chunk the same objects at the same
    /// sizes as the recorded one. The model name, revision and config hash
    /// are not compared, nor are the state mode and layout, which have no
    /// effect without recurrent state. A `geometry` with recurrent state
    /// does not match. Errors if [`to_geometry`](Self::to_geometry) does or
    /// if `geometry`'s sharding does.
    pub fn sizes_match(&self, geometry: &Geometry) -> Result<bool, Error> {
        let (a, b) = (self.to_geometry()?.sharding()?, geometry.sharding()?);
        Ok((a.ranks, a.kv_per_token, a.state) == (b.ranks, b.kv_per_token, b.state))
    }
}

fn refuse_state(state_bytes_per_sequence: u64) -> Result<(), Error> {
    if state_bytes_per_sequence == 0 {
        return Ok(());
    }
    Err(Error::InvalidFormat(format!(
        "kvtrace: {KEY_TIERS_PREFIX}geometry for a model with recurrent state \
         ({state_bytes_per_sequence} state bytes per sequence) is not supported: the local \
         tiers do not model hybrid models"
    )))
}

/// The `kvtrace.tiers.*` footer metadata of a version 2 file: the filter's
/// configuration, the geometry, and the chunk capacities derived from them.
///
/// Keys, each after [`KEY_TIERS_PREFIX`]:
///
/// * `duration`: [`TIERS_DURATION_ZERO`], always.
/// * `instances`, `router`, `router_seed`, `policy`.
/// * `gpu_capacity_tokens`, `cpu_bytes`, `disk_bytes` ([`TierConfig`]).
/// * `gpu_chunks`, `cpu_chunks`, `disk_chunks` ([`TierCapacities`]).
/// * `geometry.*`, listed at [`TiersGeometry`].
///
/// The router and policy names are not checked here; the filter that writes
/// the file owns them. A key that changes how the file must be read requires
/// a new [`KEY_VERSION`], because readers ignore keys they do not know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TiersMetadata {
    /// Engine instances, at least 1.
    pub instances: u32,
    /// Router name, for example `round-robin`.
    pub router: String,
    /// Seed of the router's random tie-breaks.
    pub router_seed: u64,
    /// CPU and disk eviction policy; `LRU` from [`new`](Self::new).
    pub policy: String,
    pub config: TierConfig,
    pub capacities: TierCapacities,
    pub geometry: TiersGeometry,
}

impl TiersMetadata {
    /// Metadata with policy `LRU`, the only one the filter implements.
    pub fn new(
        instances: u32,
        router: impl Into<String>,
        router_seed: u64,
        config: TierConfig,
        capacities: TierCapacities,
        geometry: TiersGeometry,
    ) -> Self {
        Self {
            instances,
            router: router.into(),
            router_seed,
            policy: "LRU".to_string(),
            config,
            capacities,
            geometry,
        }
    }

    /// The footer key-value pairs, keys with [`KEY_TIERS_PREFIX`].
    pub fn to_metadata(&self) -> Vec<(String, String)> {
        let g = &self.geometry;
        let mut kv: Vec<(&str, String)> = vec![
            ("duration", TIERS_DURATION_ZERO.to_string()),
            ("instances", self.instances.to_string()),
            ("router", self.router.clone()),
            ("router_seed", self.router_seed.to_string()),
            ("policy", self.policy.clone()),
            (
                "gpu_capacity_tokens",
                self.config.gpu_capacity_tokens.to_string(),
            ),
            ("cpu_bytes", self.config.cpu_bytes.to_string()),
            ("disk_bytes", self.config.disk_bytes.to_string()),
            ("gpu_chunks", self.capacities.gpu_chunks.to_string()),
            ("cpu_chunks", self.capacities.cpu_chunks.to_string()),
            ("disk_chunks", self.capacities.disk_chunks.to_string()),
            (
                "geometry.kv_bytes_per_token",
                g.kv_bytes_per_token.to_string(),
            ),
            (
                "geometry.state_bytes_per_sequence",
                g.state_bytes_per_sequence.to_string(),
            ),
            ("geometry.mla", g.mla.to_string()),
            ("geometry.tp", g.tp.to_string()),
            ("geometry.state_mode", g.state_mode.as_str().to_string()),
            ("geometry.state_layout", g.state_layout.as_str().to_string()),
            ("geometry.ranks", g.ranks.to_string()),
            (
                "geometry.kv_bytes_per_token_per_rank",
                g.kv_bytes_per_token_per_rank.to_string(),
            ),
        ];
        let optional = [
            ("geometry.model", g.model.clone()),
            ("geometry.model_revision", g.model_revision.clone()),
            (
                "geometry.model_config_sha256",
                g.model_config_sha256.clone(),
            ),
            ("geometry.kv_heads", g.kv_heads.map(|h| h.to_string())),
        ];
        kv.extend(optional.into_iter().filter_map(|(k, v)| Some((k, v?))));
        kv.into_iter()
            .map(|(k, v)| (format!("{KEY_TIERS_PREFIX}{k}"), v))
            .collect()
    }

    /// Parse the `kvtrace.tiers.*` keys of a file's metadata. Errors naming
    /// the key if a required key is missing or does not parse, if
    /// `duration` is not [`TIERS_DURATION_ZERO`], if `instances` is 0, or if
    /// [`TiersGeometry::to_geometry`] does.
    /// Keys under the prefix that this version does not know are ignored.
    pub fn from_metadata(metadata: &BTreeMap<String, String>) -> Result<Self, Error> {
        let get = |k: &str| metadata.get(&format!("{KEY_TIERS_PREFIX}{k}"));
        let req = |k: &str| {
            get(k).ok_or_else(|| {
                Error::InvalidFormat(format!(
                    "kvtrace: version 2 request trace lacks {KEY_TIERS_PREFIX}{k}"
                ))
            })
        };
        fn parse<T: std::str::FromStr>(k: &str, v: &str) -> Result<T, Error> {
            v.parse().map_err(|_| {
                Error::InvalidFormat(format!(
                    "kvtrace: {KEY_TIERS_PREFIX}{k} {v:?} does not parse as {}",
                    std::any::type_name::<T>()
                ))
            })
        }
        let num = |k: &str| -> Result<u64, Error> { parse(k, req(k)?) };
        let chunks = |k: &str| -> Result<usize, Error> { parse(k, req(k)?) };
        let duration = req("duration")?;
        if duration != TIERS_DURATION_ZERO {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: {KEY_TIERS_PREFIX}duration is {duration:?}; this reader knows only \
                 {TIERS_DURATION_ZERO:?}"
            )));
        }
        let instances: u32 = parse("instances", req("instances")?)?;
        if instances == 0 {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: {KEY_TIERS_PREFIX}instances is 0"
            )));
        }
        let state_mode = match req("geometry.state_mode")?.as_str() {
            "steps" => StateMode::Steps,
            "per-request" => StateMode::PerRequest,
            "per-chunk" => StateMode::PerChunk,
            v => {
                return Err(Error::InvalidFormat(format!(
                    "kvtrace: {KEY_TIERS_PREFIX}geometry.state_mode {v:?} is not steps, \
                     per-request or per-chunk"
                )))
            }
        };
        let state_layout = match req("geometry.state_layout")?.as_str() {
            "combined" => StateLayout::Combined,
            "separate" => StateLayout::Separate,
            v => {
                return Err(Error::InvalidFormat(format!(
                    "kvtrace: {KEY_TIERS_PREFIX}geometry.state_layout {v:?} is not combined \
                     or separate"
                )))
            }
        };
        let kv_heads = get("geometry.kv_heads")
            .map(|v| parse::<u64>("geometry.kv_heads", v))
            .transpose()?;
        let tiers = Self {
            instances,
            router: req("router")?.clone(),
            router_seed: num("router_seed")?,
            policy: req("policy")?.clone(),
            config: TierConfig {
                gpu_capacity_tokens: num("gpu_capacity_tokens")?,
                cpu_bytes: num("cpu_bytes")?,
                disk_bytes: num("disk_bytes")?,
            },
            capacities: TierCapacities {
                gpu_chunks: chunks("gpu_chunks")?,
                cpu_chunks: chunks("cpu_chunks")?,
                disk_chunks: chunks("disk_chunks")?,
            },
            geometry: TiersGeometry {
                model: get("geometry.model").cloned(),
                model_revision: get("geometry.model_revision").cloned(),
                model_config_sha256: get("geometry.model_config_sha256").cloned(),
                kv_bytes_per_token: num("geometry.kv_bytes_per_token")?,
                state_bytes_per_sequence: num("geometry.state_bytes_per_sequence")?,
                mla: parse("geometry.mla", req("geometry.mla")?)?,
                kv_heads,
                tp: num("geometry.tp")?,
                state_mode,
                state_layout,
                ranks: num("geometry.ranks")?,
                kv_bytes_per_token_per_rank: num("geometry.kv_bytes_per_token_per_rank")?,
            },
        };
        tiers.geometry.to_geometry()?;
        Ok(tiers)
    }
}

fn chunk_item_field() -> Arc<Field> {
    Arc::new(Field::new("item", DataType::UInt64, false))
}

/// The version 2 columns, in schema order.
const TIER_COLUMNS: [&str; 3] = ["local_chunks", "gpu_skip_chunks", "instance"];

/// Arrow schema of a version 1 request trace.
pub fn request_schema() -> Schema {
    Schema::new(request_fields())
}

/// Arrow schema of a version 2 (filtered) request trace: the version 1
/// columns followed by `local_chunks`, `gpu_skip_chunks` and `instance`.
pub fn filtered_request_schema() -> Schema {
    let mut fields = request_fields();
    fields.extend(
        TIER_COLUMNS
            .iter()
            .map(|n| Field::new(*n, DataType::UInt32, false)),
    );
    Schema::new(fields)
}

fn request_fields() -> Vec<Field> {
    vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
            false,
        ),
        Field::new("req_id", DataType::UInt64, false),
        Field::new("input_tokens", DataType::UInt32, false),
        Field::new("output_tokens", DataType::UInt32, false),
        Field::new("chunks", DataType::List(chunk_item_field()), false),
        Field::new("session_id", DataType::UInt64, true),
    ]
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Writes requests to a ZSTD-compressed Parquet file.
pub struct RequestWriter {
    writer: ArrowWriter<File>,
    schema: Arc<Schema>,
    timestamps: Vec<i64>,
    req_ids: Vec<u64>,
    input_tokens: Vec<u32>,
    output_tokens: Vec<u32>,
    chunks: ListBuilder<UInt64Builder>,
    session_ids: Vec<Option<u64>>,
    /// Version 2 only: `instances` from the tiers metadata, and the three
    /// tier columns.
    filtered: Option<FilteredColumns>,
    batch_size: usize,
    /// Timestamp of the last request written, for the order check.
    last_timestamp: Option<i64>,
    /// Most chunks in any request written, for [`KEY_MAX_CHUNKS`].
    max_chunks: usize,
}

struct FilteredColumns {
    instances: u32,
    local_chunks: Vec<u32>,
    gpu_skip_chunks: Vec<u32>,
    instance: Vec<u32>,
}

impl RequestWriter {
    /// Create a version 1 request trace whose chunks cover `chunk_tokens`
    /// tokens each. Writes the format, version and chunk length metadata.
    /// [`write`](Self::write) rejects a request with a nonzero
    /// `local_chunks`, `gpu_skip_chunks` or `instance`.
    pub fn create(
        path: impl AsRef<Path>,
        chunk_tokens: u32,
        batch_size: usize,
    ) -> Result<Self, Error> {
        Self::create_version(path.as_ref(), chunk_tokens, batch_size, None)
    }

    /// Create a version 2 request trace: the output of the local-tier
    /// filter, with the three tier columns and `tiers` in the footer.
    /// Errors if `chunk_tokens` or `tiers.instances` is 0, or if
    /// [`TiersGeometry::to_geometry`] does.
    pub fn create_filtered(
        path: impl AsRef<Path>,
        chunk_tokens: u32,
        batch_size: usize,
        tiers: &TiersMetadata,
    ) -> Result<Self, Error> {
        if tiers.instances == 0 {
            return Err(Error::InvalidFormat(
                "kvtrace: tiers metadata has 0 instances".into(),
            ));
        }
        tiers.geometry.to_geometry()?;
        Self::create_version(path.as_ref(), chunk_tokens, batch_size, Some(tiers))
    }

    fn create_version(
        path: &Path,
        chunk_tokens: u32,
        batch_size: usize,
        tiers: Option<&TiersMetadata>,
    ) -> Result<Self, Error> {
        if chunk_tokens == 0 {
            return Err(Error::InvalidFormat("kvtrace: chunk_tokens is 0".into()));
        }
        let (schema, version) = match tiers {
            None => (request_schema(), FORMAT_VERSION),
            Some(_) => (filtered_request_schema(), FORMAT_VERSION_FILTERED),
        };
        let schema = Arc::new(schema);
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .build();
        let mut writer = ArrowWriter::try_new(File::create(path)?, schema.clone(), Some(props))?;
        for (k, v) in [
            (KEY_FORMAT.to_string(), FORMAT_REQUESTS.to_string()),
            (KEY_VERSION.to_string(), version.to_string()),
            (KEY_CHUNK_TOKENS.to_string(), chunk_tokens.to_string()),
        ]
        .into_iter()
        .chain(tiers.into_iter().flat_map(TiersMetadata::to_metadata))
        {
            writer.append_key_value_metadata(KeyValue::new(k, v));
        }
        let batch_size = batch_size.max(1);
        let filtered = tiers.map(|t| FilteredColumns {
            instances: t.instances,
            local_chunks: Vec::with_capacity(batch_size),
            gpu_skip_chunks: Vec::with_capacity(batch_size),
            instance: Vec::with_capacity(batch_size),
        });
        Ok(Self {
            writer,
            schema,
            timestamps: Vec::with_capacity(batch_size),
            req_ids: Vec::with_capacity(batch_size),
            input_tokens: Vec::with_capacity(batch_size),
            output_tokens: Vec::with_capacity(batch_size),
            chunks: ListBuilder::new(UInt64Builder::new()).with_field(chunk_item_field()),
            session_ids: Vec::with_capacity(batch_size),
            filtered,
            batch_size,
            last_timestamp: None,
            max_chunks: 0,
        })
    }

    /// Add a key-value pair to the file footer. Pairs appended any time
    /// before [`finish`](Self::finish) are written. Errors for
    /// [`KEY_MAX_CHUNKS`], which `finish` writes from the requests, and for
    /// [`KEY_VERSION`] and keys under [`KEY_TIERS_PREFIX`], which
    /// [`create`](Self::create) and [`create_filtered`](Self::create_filtered)
    /// write.
    pub fn append_key_value_metadata(
        &mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<(), Error> {
        let key = key.into();
        if key == KEY_MAX_CHUNKS {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: {KEY_MAX_CHUNKS} is written by RequestWriter::finish"
            )));
        }
        if key == KEY_VERSION || key.starts_with(KEY_TIERS_PREFIX) {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: {key} is written by RequestWriter::create or create_filtered"
            )));
        }
        self.writer
            .append_key_value_metadata(KeyValue::new(key, value.into()));
        Ok(())
    }

    /// Append one request (buffered; flushed in batches). Errors if a chunk
    /// id is 2^48 or more, since it would not fit an object id, or if the
    /// request's timestamp is earlier than the previous request's. In a
    /// version 1 file, errors if `local_chunks`, `gpu_skip_chunks` or
    /// `instance` is nonzero; in a version 2 file, errors if
    /// `gpu_skip_chunks` exceeds the chunk count or `instance` is not below
    /// the metadata's `instances`. Nothing is written for a request that
    /// errors.
    pub fn write(&mut self, r: &Request) -> Result<(), Error> {
        match &self.filtered {
            None if r.has_tier_fields() => {
                return Err(Error::InvalidFormat(format!(
                    "kvtrace: request {} has local_chunks {}, gpu_skip_chunks {} and \
                     instance {}; a version {FORMAT_VERSION} file holds unfiltered requests, \
                     whose tier fields are 0 (use RequestWriter::create_filtered)",
                    r.req_id, r.local_chunks, r.gpu_skip_chunks, r.instance
                )))
            }
            None => {}
            Some(f) => check_tier_fields(r, f.instances)
                .map_err(|m| Error::InvalidFormat(format!("kvtrace: request {}: {m}", r.req_id)))?,
        }
        if let Some(&c) = r
            .chunks
            .iter()
            .find(|&&c| c >= 1 << crate::objects::CHUNK_ID_BITS)
        {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: request {} has chunk id {c}, which is not below 2^{}",
                r.req_id,
                crate::objects::CHUNK_ID_BITS
            )));
        }
        if let Some(prev) = self.last_timestamp.filter(|&p| r.timestamp < p) {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: request {} has timestamp {}, before the previous request's {prev}; \
                 requests must be written in arrival order",
                r.req_id, r.timestamp
            )));
        }
        self.last_timestamp = Some(r.timestamp);
        self.max_chunks = self.max_chunks.max(r.chunks.len());
        self.timestamps.push(r.timestamp);
        self.req_ids.push(r.req_id);
        self.input_tokens.push(r.input_tokens);
        self.output_tokens.push(r.output_tokens);
        self.chunks.values().append_slice(&r.chunks);
        self.chunks.append(true);
        self.session_ids.push(r.session_id);
        if let Some(f) = &mut self.filtered {
            f.local_chunks.push(r.local_chunks);
            f.gpu_skip_chunks.push(r.gpu_skip_chunks);
            f.instance.push(r.instance);
        }
        if self.timestamps.len() >= self.batch_size {
            self.flush_batch()?;
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<(), Error> {
        if self.timestamps.is_empty() {
            return Ok(());
        }
        let mut arrays: Vec<ArrayRef> = vec![
            Arc::new(
                TimestampNanosecondArray::from(std::mem::take(&mut self.timestamps))
                    .with_timezone("UTC"),
            ),
            Arc::new(UInt64Array::from(std::mem::take(&mut self.req_ids))),
            Arc::new(UInt32Array::from(std::mem::take(&mut self.input_tokens))),
            Arc::new(UInt32Array::from(std::mem::take(&mut self.output_tokens))),
            Arc::new(self.chunks.finish()),
            Arc::new(UInt64Array::from(std::mem::take(&mut self.session_ids))),
        ];
        if let Some(f) = &mut self.filtered {
            for col in [&mut f.local_chunks, &mut f.gpu_skip_chunks, &mut f.instance] {
                arrays.push(Arc::new(UInt32Array::from(std::mem::take(col))));
            }
        }
        let batch = RecordBatch::try_new(self.schema.clone(), arrays)?;
        self.writer.write(&batch)?;
        Ok(())
    }

    fn write_footer_metadata(&mut self) {
        self.writer.append_key_value_metadata(KeyValue::new(
            KEY_MAX_CHUNKS.to_string(),
            self.max_chunks.to_string(),
        ));
    }

    /// Flush buffered requests, write [`KEY_MAX_CHUNKS`], and close the file.
    pub fn finish(mut self) -> Result<(), Error> {
        self.flush_batch()?;
        self.write_footer_metadata();
        self.writer.close()?;
        Ok(())
    }

    /// Like [`finish`](Self::finish), then flush the file to stable storage
    /// (`File::sync_all`).
    pub fn finish_synced(mut self) -> Result<(), Error> {
        self.flush_batch()?;
        self.write_footer_metadata();
        self.writer.into_inner()?.sync_all()?;
        Ok(())
    }
}

/// The version 2 row rules: `gpu_skip_chunks` at most the chunk count,
/// `instance` below `instances`.
fn check_tier_fields(r: &Request, instances: u32) -> Result<(), String> {
    if r.gpu_skip_chunks as usize > r.chunks.len() {
        return Err(format!(
            "gpu_skip_chunks {} is more than its {} chunks",
            r.gpu_skip_chunks,
            r.chunks.len()
        ));
    }
    if r.instance >= instances {
        return Err(format!(
            "instance {} is not below the {instances} instances",
            r.instance
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

const READ_BATCH_SIZE: usize = 8192;

/// Reads requests from a request trace, one record batch at a time.
pub struct RequestReader {
    batches: ParquetRecordBatchReader,
    total_requests: usize,
    chunk_tokens: u32,
    /// [`KEY_MAX_CHUNKS`] from the footer, or the scan's result once
    /// [`max_chunks`](Self::max_chunks) has run. Rows are checked against it
    /// once it is set.
    max_chunks: OnceCell<usize>,
    /// For a file without [`KEY_MAX_CHUNKS`]: a handle to the opened file, so
    /// the scan reads it even if the path is replaced. It shares a file
    /// offset with `batches`; parquet seeks before every read.
    scan_file: Option<File>,
    metadata: BTreeMap<String, String>,
    /// The parsed `kvtrace.tiers.*` keys; `Some` exactly for version 2.
    tiers: Option<TiersMetadata>,
    current: Option<Columns>,
    row_idx: usize,
    failed: bool,
    /// For error messages.
    path: std::path::PathBuf,
    /// Rows returned so far, for error messages.
    rows_read: u64,
    /// Timestamp of the last row returned, for the order check.
    last_timestamp: Option<i64>,
}

struct Columns {
    timestamp: TimestampNanosecondArray,
    req_id: UInt64Array,
    input_tokens: UInt32Array,
    output_tokens: UInt32Array,
    chunks: ListArray,
    session_id: UInt64Array,
    /// Version 2: `local_chunks`, `gpu_skip_chunks`, `instance`.
    tiers: Option<[UInt32Array; 3]>,
}

impl Columns {
    fn from_batch(batch: &RecordBatch, filtered: bool) -> Result<Self, Error> {
        fn col<T: Array + Clone + 'static>(batch: &RecordBatch, name: &str) -> Result<T, Error> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<T>())
                .cloned()
                .ok_or_else(|| {
                    Error::InvalidFormat(format!(
                        "kvtrace: request trace column {name} is missing or has the wrong type"
                    ))
                })
        }
        let chunks: ListArray = col(batch, "chunks")?;
        if chunks
            .values()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .is_none()
        {
            return Err(Error::InvalidFormat(
                "kvtrace: request trace column chunks is not a list of UInt64".into(),
            ));
        }
        let cols = Self {
            timestamp: col(batch, "timestamp")?,
            req_id: col(batch, "req_id")?,
            input_tokens: col(batch, "input_tokens")?,
            output_tokens: col(batch, "output_tokens")?,
            chunks,
            session_id: col(batch, "session_id")?,
            tiers: if filtered {
                Some([
                    col(batch, TIER_COLUMNS[0])?,
                    col(batch, TIER_COLUMNS[1])?,
                    col(batch, TIER_COLUMNS[2])?,
                ])
            } else {
                None
            },
        };
        // Files from other writers may declare these columns nullable; a
        // null would otherwise read as 0 or an empty list.
        let mut null_counts = vec![
            ("timestamp", cols.timestamp.null_count()),
            ("req_id", cols.req_id.null_count()),
            ("input_tokens", cols.input_tokens.null_count()),
            ("output_tokens", cols.output_tokens.null_count()),
            ("chunks", cols.chunks.null_count()),
            ("chunks item", cols.chunks.values().null_count()),
        ];
        if let Some(t) = &cols.tiers {
            null_counts.extend(
                TIER_COLUMNS
                    .iter()
                    .zip(t)
                    .map(|(n, a)| (*n, a.null_count())),
            );
        }
        if let Some((name, n)) = null_counts.iter().find(|(_, n)| *n > 0) {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: request trace column {name} has {n} null values in a batch; \
                 only session_id may be null"
            )));
        }
        Ok(cols)
    }

    fn request(&self, i: usize) -> Request {
        let list = self.chunks.value(i);
        let ids = list
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("checked in from_batch");
        let [local_chunks, gpu_skip_chunks, instance] = self
            .tiers
            .as_ref()
            .map_or([0; 3], |t| [t[0].value(i), t[1].value(i), t[2].value(i)]);
        Request {
            timestamp: self.timestamp.value(i),
            req_id: self.req_id.value(i),
            input_tokens: self.input_tokens.value(i),
            output_tokens: self.output_tokens.value(i),
            chunks: ids.values().to_vec(),
            session_id: (!self.session_id.is_null(i)).then(|| self.session_id.value(i)),
            local_chunks,
            gpu_skip_chunks,
            instance,
        }
    }

    fn len(&self) -> usize {
        self.req_id.len()
    }
}

impl RequestReader {
    /// Open a request trace of version 1 or 2. Errors if the file's
    /// metadata does not name this format or one of those versions, lacks a
    /// positive `kvtrace.chunk_tokens`, or has a `kvtrace.max_chunks` that
    /// is not an integer. A version 2 file must also have the
    /// `kvtrace.tiers.*` keys ([`TiersMetadata::from_metadata`]) and the
    /// columns `local_chunks`, `gpu_skip_chunks` and `instance` of type
    /// `UInt32`; nulls in them are read errors, like those in other columns.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        let file = File::open(path)?;
        let scan_clone = file.try_clone()?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let file_meta = builder.metadata().file_metadata();
        let metadata: BTreeMap<String, String> = file_meta
            .key_value_metadata()
            .into_iter()
            .flatten()
            .filter_map(|kv| Some((kv.key.clone(), kv.value.clone()?)))
            .collect();
        let bad = |msg: String| Error::InvalidFormat(format!("{}: {msg}", path.display()));
        match metadata.get(KEY_FORMAT).map(String::as_str) {
            Some(FORMAT_REQUESTS) => {}
            other => {
                return Err(bad(format!(
                    "not a kvtrace request trace ({KEY_FORMAT} is {other:?})"
                )))
            }
        }
        let tiers = match metadata.get(KEY_VERSION).map(String::as_str) {
            Some(FORMAT_VERSION) => None,
            Some(FORMAT_VERSION_FILTERED) => {
                let tiers = TiersMetadata::from_metadata(&metadata).map_err(|e| match e {
                    Error::InvalidFormat(m) => bad(m),
                    e => e,
                })?;
                let schema = builder.schema();
                for name in TIER_COLUMNS {
                    match schema.field_with_name(name).map(|f| f.data_type()) {
                        Ok(DataType::UInt32) => {}
                        Ok(t) => {
                            return Err(bad(format!(
                                "version {FORMAT_VERSION_FILTERED} request trace column {name} \
                                 has type {t}, not UInt32"
                            )))
                        }
                        Err(_) => {
                            return Err(bad(format!(
                                "version {FORMAT_VERSION_FILTERED} request trace has no column \
                                 {name}"
                            )))
                        }
                    }
                }
                Some(tiers)
            }
            other => {
                return Err(bad(format!(
                    "unsupported request trace version {other:?} (expected \
                     {FORMAT_VERSION} or {FORMAT_VERSION_FILTERED})"
                )))
            }
        };
        let chunk_tokens = metadata
            .get(KEY_CHUNK_TOKENS)
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&c| c > 0)
            .ok_or_else(|| {
                bad(format!(
                    "{KEY_CHUNK_TOKENS} missing or not a positive integer"
                ))
            })?;
        let max_chunks = OnceCell::new();
        let scan_file = match metadata.get(KEY_MAX_CHUNKS) {
            Some(v) => {
                let n = v
                    .parse::<usize>()
                    .map_err(|_| bad(format!("{KEY_MAX_CHUNKS} {v:?} is not an integer")))?;
                let _ = max_chunks.set(n);
                None
            }
            None => Some(scan_clone),
        };
        let total_requests = usize::try_from(file_meta.num_rows())
            .map_err(|_| bad("negative row count in footer".into()))?;
        let batches = builder.with_batch_size(READ_BATCH_SIZE).build()?;
        Ok(Self {
            batches,
            total_requests,
            chunk_tokens,
            max_chunks,
            scan_file,
            metadata,
            tiers,
            current: None,
            row_idx: 0,
            failed: false,
            path: path.to_path_buf(),
            rows_read: 0,
            last_timestamp: None,
        })
    }

    /// Requests in the file, from the footer.
    pub fn total_requests(&self) -> usize {
        self.total_requests
    }

    /// Tokens per chunk.
    pub fn chunk_tokens(&self) -> u32 {
        self.chunk_tokens
    }

    /// The file's key-value metadata.
    pub fn metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    /// The file's format version: 1, or 2 for a filtered file.
    pub fn version(&self) -> u32 {
        if self.tiers.is_some() {
            2
        } else {
            1
        }
    }

    /// The filter's configuration and geometry, for a version 2 file;
    /// `None` for version 1.
    pub fn tiers(&self) -> Option<&TiersMetadata> {
        self.tiers.as_ref()
    }

    /// The most chunks any request in the file has, for sizing buffers
    /// before reading the requests. Taken from `kvtrace.max_chunks` when the
    /// footer has it; otherwise the first call reads the file's `chunks`
    /// column and later calls return that result. Reading a row with more
    /// chunks than the value is an error.
    pub fn max_chunks(&self) -> Result<usize, Error> {
        if let Some(&n) = self.max_chunks.get() {
            return Ok(n);
        }
        let file = self
            .scan_file
            .as_ref()
            .expect("opened in open() when the footer has no max_chunks")
            .try_clone()?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let root = builder
            .parquet_schema()
            .root_schema()
            .get_fields()
            .iter()
            .position(|f| f.name() == "chunks")
            .ok_or_else(|| {
                Error::InvalidFormat(format!(
                    "{}: request trace has no chunks column",
                    self.path.display()
                ))
            })?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), [root]);
        let mut max = 0;
        for batch in builder
            .with_projection(mask)
            .with_batch_size(READ_BATCH_SIZE)
            .build()?
        {
            let batch = batch?;
            let chunks = batch
                .column_by_name("chunks")
                .and_then(|c| c.as_any().downcast_ref::<ListArray>())
                .ok_or_else(|| {
                    Error::InvalidFormat(format!(
                        "{}: request trace column chunks is not a list",
                        self.path.display()
                    ))
                })?;
            let longest = chunks
                .offsets()
                .windows(2)
                .map(|w| (w[1] - w[0]) as usize)
                .max()
                .unwrap_or(0);
            max = max.max(longest);
        }
        let _ = self.max_chunks.set(max);
        Ok(max)
    }

    fn next_batch(&mut self) -> Result<bool, Error> {
        loop {
            match self.batches.next() {
                Some(Ok(batch)) if batch.num_rows() == 0 => continue,
                Some(Ok(batch)) => {
                    self.current = Some(Columns::from_batch(&batch, self.tiers.is_some())?);
                    self.row_idx = 0;
                    return Ok(true);
                }
                Some(Err(e)) => return Err(e.into()),
                None => {
                    self.current = None;
                    return Ok(false);
                }
            }
        }
    }
}

impl Iterator for RequestReader {
    type Item = Result<Request, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self
            .current
            .as_ref()
            .is_none_or(|c| self.row_idx >= c.len())
        {
            match self.next_batch() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    self.failed = true;
                    return Some(Err(match e {
                        Error::InvalidFormat(m) => Error::InvalidFormat(format!(
                            "{}: batch after row {}: {m}",
                            self.path.display(),
                            self.rows_read
                        )),
                        e => e,
                    }));
                }
            }
        }
        let cols = self.current.as_ref()?;
        let i = self.row_idx;
        self.row_idx += 1;
        let req = cols.request(i);
        let row = self.rows_read;
        self.rows_read += 1;
        if let Some(&c) = req
            .chunks
            .iter()
            .find(|&&c| c >= 1 << crate::objects::CHUNK_ID_BITS)
        {
            self.failed = true;
            return Some(Err(Error::InvalidFormat(format!(
                "{}: row {row} (req_id {}) has chunk id {c}, which is not below 2^{}",
                self.path.display(),
                req.req_id,
                crate::objects::CHUNK_ID_BITS
            ))));
        }
        if let Some(prev) = self.last_timestamp.filter(|&p| req.timestamp < p) {
            self.failed = true;
            return Some(Err(Error::InvalidFormat(format!(
                "{}: row {row} (req_id {}) has timestamp {}, before the previous row's {prev}; \
                 requests must be in arrival order",
                self.path.display(),
                req.req_id,
                req.timestamp
            ))));
        }
        self.last_timestamp = Some(req.timestamp);
        if let Some(Err(m)) = self
            .tiers
            .as_ref()
            .map(|t| check_tier_fields(&req, t.instances))
        {
            self.failed = true;
            return Some(Err(Error::InvalidFormat(format!(
                "{}: row {row} (req_id {}): {m}",
                self.path.display(),
                req.req_id
            ))));
        }
        if let Some(&max) = self.max_chunks.get().filter(|&&m| req.chunks.len() > m) {
            self.failed = true;
            return Some(Err(Error::InvalidFormat(format!(
                "{}: row {row} (req_id {}) has {} chunks, more than {KEY_MAX_CHUNKS} {max}",
                self.path.display(),
                req.req_id,
                req.chunks.len()
            ))));
        }
        Some(Ok(req))
    }
}

/// Assert that `path` is a version 1 file in [`request_schema`] with no
/// `kvtrace.tiers.*` keys: what the converters must keep writing.
#[cfg(test)]
pub(crate) fn assert_unfiltered_file(path: &Path) {
    let b = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    assert_eq!(b.schema().fields(), request_schema().fields());
    let r = RequestReader::open(path).unwrap();
    assert_eq!(r.metadata()[KEY_VERSION], FORMAT_VERSION);
    assert_eq!(r.version(), 1);
    assert!(r.tiers().is_none());
    assert!(
        !r.metadata().keys().any(|k| k.starts_with(KEY_TIERS_PREFIX)),
        "{:?}",
        r.metadata()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<Request> {
        vec![
            Request {
                timestamp: 1_000_000,
                req_id: 0,
                input_tokens: 700,
                output_tokens: 5,
                chunks: vec![0, 1],
                session_id: None,
                local_chunks: 0,
                gpu_skip_chunks: 0,
                instance: 0,
            },
            Request {
                timestamp: 3_000_000,
                req_id: 1,
                input_tokens: 10,
                output_tokens: 0,
                chunks: vec![],
                session_id: Some(42),
                local_chunks: 0,
                gpu_skip_chunks: 0,
                instance: 0,
            },
            Request {
                timestamp: 5_000_000,
                req_id: 7,
                input_tokens: u32::MAX,
                output_tokens: 1,
                chunks: vec![(1 << 48) - 1, 0, 3],
                session_id: Some(0),
                local_chunks: 0,
                gpu_skip_chunks: 0,
                instance: 0,
            },
        ]
    }

    fn write(path: &Path, reqs: &[Request], batch: usize) {
        let mut w = RequestWriter::create(path, 256, batch).unwrap();
        w.append_key_value_metadata("kvtrace.source.format", "test")
            .unwrap();
        for r in reqs {
            w.write(r).unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn round_trip() {
        let dir = tempfile::tempdir().unwrap();
        // Batch sizes 1 and 2 put requests in several record batches.
        for batch in [1, 2, 1024] {
            let path = dir.path().join(format!("r{batch}.parquet"));
            write(&path, &sample(), batch);
            let r = RequestReader::open(&path).unwrap();
            assert_eq!(r.total_requests(), 3);
            assert_eq!(r.chunk_tokens(), 256);
            assert_eq!(r.metadata()["kvtrace.source.format"], "test");
            assert_eq!(r.metadata()[KEY_FORMAT], "requests");
            assert_eq!(r.metadata()[KEY_VERSION], FORMAT_VERSION);
            assert_eq!(r.version(), 1);
            assert!(r.tiers().is_none());
            assert_eq!(r.metadata()[KEY_MAX_CHUNKS], "3");
            assert_eq!(r.max_chunks().unwrap(), 3);
            let got: Vec<Request> = r.collect::<Result<_, _>>().unwrap();
            assert_eq!(got, sample(), "batch {batch}");
        }
    }

    #[test]
    fn schema_types() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.parquet");
        write(&path, &sample(), 16);
        let b = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
        let schema = b.schema();
        let want = request_schema();
        for f in want.fields() {
            let got = schema.field_with_name(f.name()).unwrap();
            assert_eq!(got.data_type(), f.data_type(), "{}", f.name());
            assert_eq!(got.is_nullable(), f.is_nullable(), "{}", f.name());
        }
        assert_eq!(schema.fields().len(), 6);
        assert_unfiltered_file(&path);
    }

    #[test]
    fn other_files_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        // A Parquet file without the format metadata.
        let path = dir.path().join("plain.parquet");
        let schema = Arc::new(request_schema());
        let w = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
        w.close().unwrap();
        let err = RequestReader::open(&path).err().unwrap().to_string();
        assert!(err.contains("not a kvtrace request trace"), "{err}");

        // Right format, other version.
        let path = dir.path().join("v9.parquet");
        let mut w = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            Arc::new(request_schema()),
            None,
        )
        .unwrap();
        w.append_key_value_metadata(KeyValue::new(
            KEY_FORMAT.into(),
            FORMAT_REQUESTS.to_string(),
        ));
        w.append_key_value_metadata(KeyValue::new(KEY_VERSION.into(), "9".to_string()));
        w.close().unwrap();
        let err = RequestReader::open(&path).err().unwrap().to_string();
        assert!(err.contains("version"), "{err}");

        assert!(RequestWriter::create(dir.path().join("z.parquet"), 0, 16).is_err());
    }

    #[test]
    fn chunk_ids_must_fit_48_bits() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = RequestWriter::create(dir.path().join("r.parquet"), 256, 16).unwrap();
        let mut r = sample().remove(0);
        r.chunks = vec![1, 1 << 48];
        let err = w.write(&r).unwrap_err().to_string();
        assert!(err.contains("2^48"), "{err}");
        r.chunks = vec![(1 << 48) - 1];
        assert!(w.write(&r).is_ok());
    }

    /// A file in the request schema but with every column nullable, as
    /// another writer might produce, with the given arrays.
    fn write_nullable(path: &Path, compression: Compression, arrays: Vec<ArrayRef>) {
        write_nullable_with(path, compression, arrays, &[]);
    }

    /// [`write_nullable`] with extra footer metadata.
    fn write_nullable_with(
        path: &Path,
        compression: Compression,
        arrays: Vec<ArrayRef>,
        extra: &[(&str, &str)],
    ) {
        let item = Arc::new(Field::new("item", DataType::UInt64, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("req_id", DataType::UInt64, true),
            Field::new("input_tokens", DataType::UInt32, true),
            Field::new("output_tokens", DataType::UInt32, true),
            Field::new("chunks", DataType::List(item), true),
            Field::new("session_id", DataType::UInt64, true),
        ]));
        let props = WriterProperties::builder()
            .set_compression(compression)
            .build();
        let mut w =
            ArrowWriter::try_new(File::create(path).unwrap(), schema.clone(), Some(props)).unwrap();
        for (k, v) in [
            (KEY_FORMAT, FORMAT_REQUESTS),
            (KEY_VERSION, FORMAT_VERSION),
            (KEY_CHUNK_TOKENS, "256"),
        ]
        .iter()
        .chain(extra)
        {
            w.append_key_value_metadata(KeyValue::new(k.to_string(), v.to_string()));
        }
        w.write(&RecordBatch::try_new(schema, arrays).unwrap())
            .unwrap();
        w.close().unwrap();
    }

    /// Two requests; `null` picks the column given a null in request 1.
    fn arrays(null: Option<&str>) -> Vec<ArrayRef> {
        let n = |c: &str| null == Some(c);
        let mut chunks = ListBuilder::new(UInt64Builder::new()).with_field(Arc::new(Field::new(
            "item",
            DataType::UInt64,
            true,
        )));
        chunks.values().append_slice(&[1, 2]);
        chunks.append(true);
        if n("chunks") {
            chunks.append(false);
        } else {
            chunks.values().append_value(3);
            if n("chunks item") {
                chunks.values().append_null();
            }
            chunks.append(true);
        }
        vec![
            Arc::new(
                TimestampNanosecondArray::from(vec![Some(1), (!n("timestamp")).then_some(2)])
                    .with_timezone("UTC"),
            ),
            Arc::new(UInt64Array::from(vec![
                Some(0),
                (!n("req_id")).then_some(1),
            ])),
            Arc::new(UInt32Array::from(vec![
                Some(512),
                (!n("input_tokens")).then_some(256),
            ])),
            Arc::new(UInt32Array::from(vec![
                Some(1),
                (!n("output_tokens")).then_some(1),
            ])),
            Arc::new(chunks.finish()),
            Arc::new(UInt64Array::from(vec![None, Some(4)])),
        ]
    }

    #[test]
    fn nulls_are_rejected_except_in_session_id() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ok.parquet");
        write_nullable(&path, Compression::UNCOMPRESSED, arrays(None));
        let got: Vec<Request> = RequestReader::open(&path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(got[1].chunks, [3]);
        assert_eq!((got[0].session_id, got[1].session_id), (None, Some(4)));

        for col in [
            "timestamp",
            "req_id",
            "input_tokens",
            "output_tokens",
            "chunks",
            "chunks item",
        ] {
            let path = dir.path().join(format!("{col}.parquet"));
            write_nullable(&path, Compression::UNCOMPRESSED, arrays(Some(col)));
            let err = RequestReader::open(&path)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!("column {col} has 1 null"))
                    && err.contains(&format!("{col}.parquet")),
                "{col}: {err}"
            );
        }
    }

    #[test]
    fn reader_rejects_chunk_ids_of_2_pow_48() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.parquet");
        let mut a = arrays(None);
        let mut chunks = ListBuilder::new(UInt64Builder::new()).with_field(Arc::new(Field::new(
            "item",
            DataType::UInt64,
            true,
        )));
        chunks.values().append_slice(&[1, (1 << 48) - 1]);
        chunks.append(true);
        chunks.values().append_slice(&[2, 1 << 48]);
        chunks.append(true);
        a[4] = Arc::new(chunks.finish());
        write_nullable(&path, Compression::UNCOMPRESSED, a);
        let mut r = RequestReader::open(&path).unwrap();
        assert_eq!(r.next().unwrap().unwrap().chunks, [1, (1 << 48) - 1]);
        let err = r.next().unwrap().unwrap_err().to_string();
        assert!(
            err.contains("big.parquet")
                && err.contains("row 1 (req_id 1)")
                && err.contains("281474976710656"),
            "{err}"
        );
        assert!(r.next().is_none());
    }

    /// pyarrow 21, `compression="gzip"`, one request. The footer is not
    /// compressed, so the file opens; the first batch needs the gzip codec,
    /// which is not built in.
    #[test]
    fn gzip_file_fails_at_first_batch() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/requests/pyarrow-gzip.parquet");
        let mut r = RequestReader::open(&path).unwrap();
        assert_eq!(r.total_requests(), 1);
        let err = r.next().unwrap().unwrap_err().to_string();
        assert!(err.contains("Disabled feature at compile time"), "{err}");
    }

    #[test]
    fn snappy_files_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snappy.parquet");
        write_nullable(&path, Compression::SNAPPY, arrays(None));
        assert_eq!(RequestReader::open(&path).unwrap().count(), 2);
    }

    /// Written by pyarrow 21 with its defaults (snappy compression, list item
    /// field named `element`):
    ///
    /// ```python
    /// t = pa.table({
    ///     "timestamp": pa.array([1_000_000, 2_000_000], pa.timestamp("ns", tz="UTC")),
    ///     "req_id": pa.array([0, 1], pa.uint64()),
    ///     "input_tokens": pa.array([700, 300], pa.uint32()),
    ///     "output_tokens": pa.array([5, 1], pa.uint32()),
    ///     "chunks": pa.array([[0, 1], []], pa.list_(pa.uint64())),
    ///     "session_id": pa.array([None, 9], pa.uint64()),
    /// }).replace_schema_metadata({"kvtrace.format": "requests",
    ///     "kvtrace.version": "1", "kvtrace.chunk_tokens": "256"})
    /// pq.write_table(t, "pyarrow-snappy.parquet")
    /// ```
    #[test]
    fn pyarrow_file_is_read() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/requests/pyarrow-snappy.parquet");
        let r = RequestReader::open(&path).unwrap();
        assert_eq!(r.chunk_tokens(), 256);
        assert_eq!(r.version(), 1);
        assert!(r.tiers().is_none());
        assert!(!r.metadata().contains_key(KEY_MAX_CHUNKS));
        assert_eq!(r.max_chunks().unwrap(), 2);
        let got: Vec<Request> = r.collect::<Result<_, _>>().unwrap();
        for g in &got {
            assert_eq!((g.local_chunks, g.gpu_skip_chunks, g.instance), (0, 0, 0));
        }
        assert_eq!(
            got,
            [
                Request {
                    timestamp: 1_000_000,
                    req_id: 0,
                    input_tokens: 700,
                    output_tokens: 5,
                    chunks: vec![0, 1],
                    session_id: None,
                    local_chunks: 0,
                    gpu_skip_chunks: 0,
                    instance: 0,
                },
                Request {
                    timestamp: 2_000_000,
                    req_id: 1,
                    input_tokens: 300,
                    output_tokens: 1,
                    chunks: vec![],
                    session_id: Some(9),
                    local_chunks: 0,
                    gpu_skip_chunks: 0,
                    instance: 0,
                },
            ]
        );
    }

    #[test]
    fn writer_requires_arrival_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.parquet");
        let mut w = RequestWriter::create(&path, 256, 16).unwrap();
        let [a, b, c]: [Request; 3] = sample().try_into().unwrap();
        w.write(&b).unwrap();
        let err = w.write(&a).unwrap_err().to_string();
        assert!(
            err.contains("request 0 has timestamp 1000000, before the previous request's 3000000"),
            "{err}"
        );
        // An equal timestamp is in order, and the rejected request was not
        // written.
        w.write(&b).unwrap();
        w.write(&c).unwrap();
        w.finish().unwrap();
        let got: Vec<u64> = RequestReader::open(&path)
            .unwrap()
            .map(|r| r.unwrap().req_id)
            .collect();
        assert_eq!(got, [1, 1, 7]);
    }

    #[test]
    fn empty_trace_has_max_chunks_0() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("e.parquet");
        RequestWriter::create(&path, 256, 16)
            .unwrap()
            .finish_synced()
            .unwrap();
        let r = RequestReader::open(&path).unwrap();
        assert_eq!(r.metadata()[KEY_MAX_CHUNKS], "0");
        assert_eq!(r.max_chunks().unwrap(), 0);
    }

    #[test]
    fn reader_rejects_rows_out_of_arrival_order() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("order.parquet");
        let mut a = arrays(None);
        a[0] = Arc::new(TimestampNanosecondArray::from(vec![5, 4]).with_timezone("UTC"));
        write_nullable(&path, Compression::UNCOMPRESSED, a);
        let mut r = RequestReader::open(&path).unwrap();
        assert_eq!(r.next().unwrap().unwrap().timestamp, 5);
        let err = r.next().unwrap().unwrap_err().to_string();
        assert!(
            err.contains("order.parquet")
                && err.contains("row 1 (req_id 1) has timestamp 4, before the previous row's 5"),
            "{err}"
        );
        assert!(r.next().is_none());
    }

    #[test]
    fn max_chunks_without_footer_key_reads_the_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nokey.parquet");
        // Request 0 has 2 chunks, request 1 has 1.
        write_nullable(&path, Compression::SNAPPY, arrays(None));
        let r = RequestReader::open(&path).unwrap();
        assert!(!r.metadata().contains_key(KEY_MAX_CHUNKS));
        assert_eq!(r.max_chunks().unwrap(), 2);
        assert_eq!(r.count(), 2);
    }

    #[test]
    fn reader_rejects_a_row_longer_than_footer_max_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short.parquet");
        write_nullable_with(
            &path,
            Compression::UNCOMPRESSED,
            arrays(None),
            &[(KEY_MAX_CHUNKS, "1")],
        );
        let mut r = RequestReader::open(&path).unwrap();
        assert_eq!(r.max_chunks().unwrap(), 1);
        let err = r.next().unwrap().unwrap_err().to_string();
        assert!(
            err.contains("row 0 (req_id 0) has 2 chunks, more than kvtrace.max_chunks 1"),
            "{err}"
        );
        assert!(r.next().is_none());

        let path = dir.path().join("bad.parquet");
        write_nullable_with(
            &path,
            Compression::UNCOMPRESSED,
            arrays(None),
            &[(KEY_MAX_CHUNKS, "lots")],
        );
        let err = RequestReader::open(&path).err().unwrap().to_string();
        assert!(
            err.contains("kvtrace.max_chunks \"lots\" is not an integer"),
            "{err}"
        );
    }

    #[test]
    fn max_chunks_key_cannot_be_appended() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.parquet");
        let mut w = RequestWriter::create(&path, 256, 16).unwrap();
        let err = w
            .append_key_value_metadata(KEY_MAX_CHUNKS, "1")
            .unwrap_err()
            .to_string();
        assert!(err.contains("written by RequestWriter::finish"), "{err}");
        for r in sample() {
            w.write(&r).unwrap();
        }
        w.finish().unwrap();
        let r = RequestReader::open(&path).unwrap();
        assert_eq!(r.max_chunks().unwrap(), 3);
    }

    /// Without the footer key, the scan reads the file that was opened even
    /// after the path is replaced, and its result is kept. Unix only:
    /// Windows refuses to replace a file that is open.
    #[cfg(unix)]
    #[test]
    fn max_chunks_scan_reads_the_opened_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nokey.parquet");
        // Request 0 has 2 chunks, request 1 has 1.
        write_nullable(&path, Compression::UNCOMPRESSED, arrays(None));
        let r = RequestReader::open(&path).unwrap();
        // Replace the path with a file whose longest request has 3 chunks.
        let other = dir.path().join("other.parquet");
        let mut a = arrays(None);
        let mut chunks = ListBuilder::new(UInt64Builder::new()).with_field(Arc::new(Field::new(
            "item",
            DataType::UInt64,
            true,
        )));
        chunks.values().append_slice(&[1, 2, 3]);
        chunks.append(true);
        chunks.values().append_slice(&[4]);
        chunks.append(true);
        a[4] = Arc::new(chunks.finish());
        write_nullable(&other, Compression::UNCOMPRESSED, a);
        std::fs::rename(&other, &path).unwrap();
        assert_eq!(r.max_chunks.get(), None);
        assert_eq!(r.max_chunks().unwrap(), 2);
        assert_eq!(r.max_chunks.get(), Some(&2));
        assert_eq!(r.max_chunks().unwrap(), 2);
        assert_eq!(r.count(), 2);
    }

    // -----------------------------------------------------------------------
    // Version 2
    // -----------------------------------------------------------------------

    fn sample_geometry() -> TiersGeometry {
        let mut sizes = ModelSizes::explicit(4096, 0);
        sizes.kv_heads = Some(8);
        let mut g = Geometry::new(sizes);
        g.tp = 2;
        g.model_name = Some("test/model".into());
        g.model_revision = Some("abc123".into());
        TiersGeometry::from_geometry(&g).unwrap()
    }

    fn sample_tiers() -> TiersMetadata {
        TiersMetadata::new(
            3,
            "prefix",
            7,
            TierConfig {
                gpu_capacity_tokens: 2560,
                cpu_bytes: 1 << 30,
                disk_bytes: 0,
            },
            TierCapacities {
                gpu_chunks: 10,
                cpu_chunks: 2048,
                disk_chunks: 0,
            },
            sample_geometry(),
        )
    }

    /// [`sample`] as a filter might emit it: suffixes, with tier fields.
    fn sample_filtered() -> Vec<Request> {
        let mut reqs = sample();
        // Request 0: one local chunk, then one chunk the GPU holds.
        reqs[0].chunks = vec![1];
        reqs[0].local_chunks = 1;
        reqs[0].gpu_skip_chunks = 1;
        reqs[0].instance = 2;
        // Request 1: no full chunks, on instance 1.
        reqs[1].instance = 1;
        // Request 2: the largest local_chunks, then two chunks the GPU holds.
        reqs[2].gpu_skip_chunks = 2;
        reqs[2].local_chunks = u32::MAX;
        reqs
    }

    fn write_filtered(path: &Path, reqs: &[Request], batch: usize) {
        let mut w = RequestWriter::create_filtered(path, 256, batch, &sample_tiers()).unwrap();
        w.append_key_value_metadata("kvtrace.source.format", "test")
            .unwrap();
        for r in reqs {
            w.write(r).unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn round_trip_version_2() {
        let dir = tempfile::tempdir().unwrap();
        for batch in [1, 2, 1024] {
            let path = dir.path().join(format!("f{batch}.parquet"));
            write_filtered(&path, &sample_filtered(), batch);
            let r = RequestReader::open(&path).unwrap();
            assert_eq!(r.version(), 2);
            assert_eq!(r.metadata()[KEY_VERSION], FORMAT_VERSION_FILTERED);
            assert_eq!(r.tiers(), Some(&sample_tiers()));
            assert_eq!(r.metadata()["kvtrace.source.format"], "test");
            // The longest chunks list, not the longest prompt.
            assert_eq!(r.max_chunks().unwrap(), 3);
            let got: Vec<Request> = r.collect::<Result<_, _>>().unwrap();
            assert_eq!(got, sample_filtered(), "batch {batch}");
        }
    }

    #[test]
    fn version_2_schema_types() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.parquet");
        write_filtered(&path, &sample_filtered(), 16);
        let b = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap()).unwrap();
        assert_eq!(b.schema().fields(), filtered_request_schema().fields());
        let names: Vec<&str> = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names[6..], ["local_chunks", "gpu_skip_chunks", "instance"]);
    }

    #[test]
    fn tiers_metadata_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.parquet");
        write_filtered(&path, &[], 16);
        let r = RequestReader::open(&path).unwrap();
        let m = r.metadata();
        for (k, v) in [
            ("duration", "zero"),
            ("instances", "3"),
            ("router", "prefix"),
            ("router_seed", "7"),
            ("policy", "LRU"),
            ("gpu_capacity_tokens", "2560"),
            ("cpu_bytes", "1073741824"),
            ("disk_bytes", "0"),
            ("gpu_chunks", "10"),
            ("cpu_chunks", "2048"),
            ("disk_chunks", "0"),
            ("geometry.model", "test/model"),
            ("geometry.model_revision", "abc123"),
            ("geometry.kv_bytes_per_token", "4096"),
            ("geometry.state_bytes_per_sequence", "0"),
            ("geometry.mla", "false"),
            ("geometry.kv_heads", "8"),
            ("geometry.tp", "2"),
            ("geometry.state_mode", "per-request"),
            ("geometry.state_layout", "combined"),
            ("geometry.ranks", "2"),
            ("geometry.kv_bytes_per_token_per_rank", "2048"),
        ] {
            assert_eq!(
                m.get(&format!("kvtrace.tiers.{k}")).map(String::as_str),
                Some(v),
                "{k}"
            );
        }
        // An absent option is omitted, and reads back as None.
        assert!(!m.contains_key("kvtrace.tiers.geometry.model_config_sha256"));
        assert_eq!(r.tiers(), Some(&sample_tiers()));

        // Every other value of each field also survives.
        let mut t = sample_tiers();
        t.geometry.model = None;
        t.geometry.model_revision = None;
        t.geometry.model_config_sha256 = Some("ff".into());
        t.geometry.kv_heads = None;
        t.geometry.mla = true;
        t.geometry.state_mode = StateMode::PerChunk;
        t.geometry.state_layout = StateLayout::Separate;
        // An MLA model has one storing rank at any tp, so tp and ranks differ.
        t.geometry.tp = 4;
        t.geometry.ranks = 1;
        t.geometry.kv_bytes_per_token_per_rank = 4096;
        t.policy = "other".into();
        t.capacities.disk_chunks = usize::MAX;
        let kv: BTreeMap<String, String> = t.to_metadata().into_iter().collect();
        assert_eq!(kv["kvtrace.tiers.geometry.model_config_sha256"], "ff");
        assert_eq!(TiersMetadata::from_metadata(&kv).unwrap(), t);
        t.geometry.state_mode = StateMode::Steps;
        let kv: BTreeMap<String, String> = t.to_metadata().into_iter().collect();
        assert_eq!(kv["kvtrace.tiers.geometry.state_mode"], "steps");
        assert_eq!(TiersMetadata::from_metadata(&kv).unwrap(), t);

        // A footer that records recurrent state is refused: these keys do
        // not hold what sizes a hybrid model's objects.
        t.geometry.mla = false;
        t.geometry.tp = 2;
        t.geometry.ranks = 2;
        t.geometry.kv_bytes_per_token_per_rank = 2048;
        assert!(TiersMetadata::from_metadata(&t.to_metadata().into_iter().collect()).is_ok());
        t.geometry.state_bytes_per_sequence = 80;
        let err = TiersMetadata::from_metadata(&t.to_metadata().into_iter().collect())
            .unwrap_err()
            .to_string();
        assert!(err.contains("recurrent state (80 state bytes"), "{err}");
    }

    #[test]
    fn bad_tiers_metadata_is_refused() {
        let full: BTreeMap<String, String> = sample_tiers().to_metadata().into_iter().collect();
        // Every key but the four optional ones is required.
        for key in full.keys() {
            let mut m = full.clone();
            m.remove(key);
            let optional = ["model", "model_revision", "model_config_sha256", "kv_heads"]
                .iter()
                .any(|k| *key == format!("kvtrace.tiers.geometry.{k}"));
            match TiersMetadata::from_metadata(&m) {
                Ok(_) => assert!(optional, "{key} may be missing"),
                Err(e) => assert!(
                    !optional && e.to_string().contains(&format!("lacks {key}")),
                    "{key}: {e}"
                ),
            }
        }

        // An unparsable value, another duration, 0 instances and a geometry
        // that cannot be or contradicts itself.
        for (key, value, want) in [
            ("kvtrace.tiers.geometry.tp", "two", "geometry.tp \"two\""),
            ("kvtrace.tiers.geometry.mla", "yes", "geometry.mla \"yes\""),
            ("kvtrace.tiers.geometry.state_mode", "x", "state_mode \"x\""),
            (
                "kvtrace.tiers.geometry.state_layout",
                "x",
                "state_layout \"x\"",
            ),
            ("kvtrace.tiers.geometry.tp", "0", "tp (0)"),
            ("kvtrace.tiers.geometry.kv_heads", "0", "is 0"),
            ("kvtrace.tiers.geometry.ranks", "0", "records 0 ranks"),
            (
                "kvtrace.tiers.geometry.kv_bytes_per_token_per_rank",
                "0",
                "records 2 ranks of 0 KV bytes",
            ),
            (
                "kvtrace.tiers.duration",
                "measured",
                "duration is \"measured\"",
            ),
            ("kvtrace.tiers.instances", "0", "instances is 0"),
        ] {
            let mut m = full.clone();
            m.insert(key.into(), value.into());
            let err = TiersMetadata::from_metadata(&m).unwrap_err().to_string();
            assert!(err.contains(want), "{key}: {err}");
        }
    }

    /// Every recorded field comes from its own part of the geometry.
    #[test]
    fn tiers_geometry_records_the_geometry() {
        let mut sizes = ModelSizes::explicit(4096, 0);
        sizes.mla = true;
        sizes.kv_heads = Some(16);
        let mut g = Geometry::new(sizes);
        g.tp = 8;
        g.model_name = Some("m".into());
        g.model_revision = Some("r".into());
        g.model_config_sha256 = Some("s".into());
        g.state_mode = StateMode::PerChunk;
        g.state_layout = StateLayout::Separate;
        let want = TiersGeometry {
            model: Some("m".into()),
            model_revision: Some("r".into()),
            model_config_sha256: Some("s".into()),
            kv_bytes_per_token: 4096,
            state_bytes_per_sequence: 0,
            mla: true,
            kv_heads: Some(16),
            tp: 8,
            state_mode: StateMode::PerChunk,
            state_layout: StateLayout::Separate,
            ranks: 1,
            kv_bytes_per_token_per_rank: 4096,
        };
        assert_eq!(TiersGeometry::from_geometry(&g).unwrap(), want);

        g.sizes.mla = false;
        let want = TiersGeometry {
            mla: false,
            ranks: 8,
            kv_bytes_per_token_per_rank: 512,
            ..want
        };
        let t = TiersGeometry::from_geometry(&g).unwrap();
        assert_eq!(t, want);
        assert_eq!(
            TiersGeometry::from_geometry(&t.to_geometry().unwrap()).unwrap(),
            want
        );

        // A model with recurrent state is refused in both directions.
        g.sizes.state_bytes_per_sequence = 80;
        let err = TiersGeometry::from_geometry(&g).unwrap_err().to_string();
        assert!(err.contains("recurrent state (80 state bytes"), "{err}");
        let t = TiersGeometry {
            state_bytes_per_sequence: 80,
            ..want
        };
        assert!(t.to_geometry().is_err());
        assert!(t.sizes_match(&g).is_err());
    }

    #[test]
    fn sizes_match_compares_object_sizes() {
        let mut g = Geometry::new(ModelSizes::explicit(4096, 0));
        g.tp = 2;
        let t = TiersGeometry::from_geometry(&g).unwrap();
        let matches = |change: &dyn Fn(&mut Geometry)| {
            let mut g = g.clone();
            change(&mut g);
            t.sizes_match(&g).unwrap()
        };
        assert!(matches(&|_| {}));
        // The same sizes under another name or from a config with a head count.
        assert!(matches(&|g| g.model_name = Some("other".into())));
        assert!(matches(&|g| g.sizes.kv_heads = Some(8)));
        assert!(!matches(&|g| g.sizes.kv_bytes_per_token = 4098));
        assert!(!matches(&|g| g.tp = 1));
        // The same per-rank KV from twice the ranks.
        assert!(!matches(&|g| {
            g.tp = 4;
            g.sizes.kv_bytes_per_token = 8192;
        }));
        // A geometry with recurrent state never matches a recorded one.
        assert!(!matches(&|g| g.sizes.state_bytes_per_sequence = 82));

        // Without state, its mode and layout do not change any object.
        assert!(matches(&|g| {
            g.state_mode = StateMode::PerChunk;
            g.state_layout = StateLayout::Separate;
        }));
    }

    /// The writer refuses metadata the reader would refuse.
    #[test]
    fn version_2_writer_checks_the_geometry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.parquet");
        let mut t = sample_tiers();
        t.geometry.tp = 0;
        let err = RequestWriter::create_filtered(&path, 256, 16, &t)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("tp (0)"), "{err}");
        assert!(!path.exists());
    }

    #[test]
    fn version_1_writer_refuses_tier_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("r.parquet");
        let mut w = RequestWriter::create(&path, 256, 16).unwrap();
        for field in 0..3 {
            let mut r = sample().remove(2);
            match field {
                0 => r.local_chunks = 1,
                1 => r.gpu_skip_chunks = 1,
                _ => r.instance = 1,
            }
            let err = w.write(&r).unwrap_err().to_string();
            assert!(
                err.contains("request 7 has local_chunks") && err.contains("create_filtered"),
                "{field}: {err}"
            );
        }
        // Nothing was written for the refused requests.
        w.write(&sample()[0]).unwrap();
        w.finish().unwrap();
        assert_eq!(RequestReader::open(&path).unwrap().count(), 1);
    }

    #[test]
    fn version_2_writer_checks_tier_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.parquet");
        let mut w = RequestWriter::create_filtered(&path, 256, 16, &sample_tiers()).unwrap();
        let mut r = sample_filtered().remove(0);
        r.gpu_skip_chunks = 2;
        let err = w.write(&r).unwrap_err().to_string();
        assert!(
            err.contains("request 0: gpu_skip_chunks 2 is more than its 1 chunks"),
            "{err}"
        );
        let mut r = sample_filtered().remove(0);
        r.instance = 3;
        let err = w.write(&r).unwrap_err().to_string();
        assert!(
            err.contains("request 0: instance 3 is not below the 3 instances"),
            "{err}"
        );
        let mut t = sample_tiers();
        t.instances = 0;
        assert!(RequestWriter::create_filtered(dir.path().join("z.parquet"), 256, 16, &t).is_err());
    }

    #[test]
    fn version_and_tiers_keys_cannot_be_appended() {
        let dir = tempfile::tempdir().unwrap();
        let mut w = RequestWriter::create(dir.path().join("r.parquet"), 256, 16).unwrap();
        for key in [KEY_VERSION, "kvtrace.tiers.instances"] {
            let err = w
                .append_key_value_metadata(key, "2")
                .unwrap_err()
                .to_string();
            assert!(err.contains("written by RequestWriter::create"), "{err}");
        }
    }

    #[test]
    fn unknown_versions_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        for v in [
            None,
            Some("0"),
            Some("3"),
            Some(""),
            Some("1.0"),
            Some(" 2"),
        ] {
            let path = dir.path().join("v.parquet");
            let mut w = ArrowWriter::try_new(
                File::create(&path).unwrap(),
                Arc::new(filtered_request_schema()),
                None,
            )
            .unwrap();
            let mut kv = vec![(KEY_FORMAT, FORMAT_REQUESTS), (KEY_CHUNK_TOKENS, "256")];
            if let Some(v) = v {
                kv.push((KEY_VERSION, v));
            }
            let tiers = sample_tiers().to_metadata();
            for (k, val) in kv
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .chain(tiers)
            {
                w.append_key_value_metadata(KeyValue::new(k, val));
            }
            w.close().unwrap();
            let err = RequestReader::open(&path).err().unwrap().to_string();
            assert!(
                err.contains(&format!(
                    "unsupported request trace version {v:?} (expected 1 or 2)"
                )),
                "{v:?}: {err}"
            );
        }
    }

    /// A version 2 file whose tier columns are nullable `UInt32`, as another
    /// writer might produce. `tier_columns` gives each column's name and
    /// array; the base columns come from [`arrays`].
    fn write_v2_with(path: &Path, tier_columns: Vec<(&str, ArrayRef)>, version: &str) {
        let item = Arc::new(Field::new("item", DataType::UInt64, true));
        let mut fields = vec![
            Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
                true,
            ),
            Field::new("req_id", DataType::UInt64, true),
            Field::new("input_tokens", DataType::UInt32, true),
            Field::new("output_tokens", DataType::UInt32, true),
            Field::new("chunks", DataType::List(item), true),
            Field::new("session_id", DataType::UInt64, true),
        ];
        let mut cols = arrays(None);
        for (name, a) in tier_columns {
            fields.push(Field::new(name, a.data_type().clone(), true));
            cols.push(a);
        }
        let schema = Arc::new(Schema::new(fields));
        let mut w =
            ArrowWriter::try_new(File::create(path).unwrap(), schema.clone(), None).unwrap();
        for (k, v) in [
            (KEY_FORMAT.to_string(), FORMAT_REQUESTS.to_string()),
            (KEY_VERSION.to_string(), version.to_string()),
            (KEY_CHUNK_TOKENS.to_string(), "256".to_string()),
        ]
        .into_iter()
        .chain(sample_tiers().to_metadata())
        {
            w.append_key_value_metadata(KeyValue::new(k, v));
        }
        w.write(&RecordBatch::try_new(schema, cols).unwrap())
            .unwrap();
        w.close().unwrap();
    }

    /// The three tier columns for [`arrays`]' two requests (2 and 1
    /// chunks): request 1 gets `values` for local_chunks, gpu_skip_chunks
    /// and instance.
    fn tier_columns(values: [Option<u32>; 3]) -> Vec<(&'static str, ArrayRef)> {
        TIER_COLUMNS
            .iter()
            .zip(values)
            .map(|(n, v)| {
                (
                    *n,
                    Arc::new(UInt32Array::from(vec![Some(0), v])) as ArrayRef,
                )
            })
            .collect()
    }

    #[test]
    fn version_2_from_another_writer_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ok.parquet");
        write_v2_with(&path, tier_columns([Some(4), Some(1), Some(2)]), "2");
        let got: Vec<Request> = RequestReader::open(&path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            (got[1].local_chunks, got[1].gpu_skip_chunks, got[1].instance),
            (4, 1, 2)
        );

        // The same columns in a version 1 file are not read.
        let path = dir.path().join("v1.parquet");
        write_v2_with(&path, tier_columns([Some(4), Some(1), Some(2)]), "1");
        let r = RequestReader::open(&path).unwrap();
        assert!(r.tiers().is_none());
        for g in r {
            let g = g.unwrap();
            assert_eq!((g.local_chunks, g.gpu_skip_chunks, g.instance), (0, 0, 0));
        }
    }

    #[test]
    fn version_2_without_a_tier_column_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for missing in TIER_COLUMNS {
            let path = dir.path().join(format!("no-{missing}.parquet"));
            let cols = tier_columns([Some(0); 3])
                .into_iter()
                .filter(|(n, _)| *n != missing)
                .collect();
            write_v2_with(&path, cols, "2");
            let err = RequestReader::open(&path).err().unwrap().to_string();
            assert!(
                err.contains(&format!("version 2 request trace has no column {missing}"))
                    && err.contains(&format!("no-{missing}.parquet")),
                "{err}"
            );
        }
    }

    #[test]
    fn version_2_tier_column_of_wrong_type_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for wrong in TIER_COLUMNS {
            let path = dir.path().join(format!("{wrong}.parquet"));
            let cols = tier_columns([Some(0); 3])
                .into_iter()
                .map(|(n, a)| {
                    if n == wrong {
                        (n, Arc::new(UInt64Array::from(vec![0, 0])) as ArrayRef)
                    } else {
                        (n, a)
                    }
                })
                .collect();
            write_v2_with(&path, cols, "2");
            let err = RequestReader::open(&path).err().unwrap().to_string();
            assert!(
                err.contains(&format!("column {wrong} has type UInt64, not UInt32")),
                "{err}"
            );
        }
    }

    #[test]
    fn version_2_tier_column_with_null_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..3 {
            let mut values = [Some(0); 3];
            values[i] = None;
            let path = dir.path().join(format!("null{i}.parquet"));
            write_v2_with(&path, tier_columns(values), "2");
            let err = RequestReader::open(&path)
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(&format!("column {} has 1 null", TIER_COLUMNS[i])),
                "{err}"
            );
        }
    }

    #[test]
    fn version_2_without_tiers_metadata_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nometa.parquet");
        let mut w = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            Arc::new(filtered_request_schema()),
            None,
        )
        .unwrap();
        for (k, v) in [
            (KEY_FORMAT, FORMAT_REQUESTS),
            (KEY_VERSION, "2"),
            (KEY_CHUNK_TOKENS, "256"),
        ] {
            w.append_key_value_metadata(KeyValue::new(k.to_string(), v.to_string()));
        }
        w.close().unwrap();
        let err = RequestReader::open(&path).err().unwrap().to_string();
        assert!(
            err.contains("nometa.parquet") && err.contains("lacks kvtrace.tiers.duration"),
            "{err}"
        );
    }

    #[test]
    fn reader_checks_version_2_rows() {
        let dir = tempfile::tempdir().unwrap();
        // Request 1 has one chunk.
        let path = dir.path().join("skip.parquet");
        write_v2_with(&path, tier_columns([Some(0), Some(2), Some(0)]), "2");
        let mut r = RequestReader::open(&path).unwrap();
        assert!(r.next().unwrap().is_ok());
        let err = r.next().unwrap().unwrap_err().to_string();
        assert!(
            err.contains("row 1 (req_id 1): gpu_skip_chunks 2 is more than its 1 chunks"),
            "{err}"
        );
        assert!(r.next().is_none());

        let path = dir.path().join("inst.parquet");
        write_v2_with(&path, tier_columns([Some(0), Some(0), Some(3)]), "2");
        let err = RequestReader::open(&path)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("row 1 (req_id 1): instance 3 is not below the 3 instances"),
            "{err}"
        );
    }
}
