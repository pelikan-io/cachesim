//! The local-tier filter's file driver: read a version 1 request trace,
//! route and serve every request through a [`Cluster`], and write the
//! version 2 trace of what reaches the remote store
//! (`docs/design/local-tiers.md`, "Output format").
//!
//! Requests are streamed: the driver holds the tier, router and remote state
//! and one batch of rows, not the trace.

use std::path::Path;

use crate::output::plan_output;
use crate::router::{Router, RouterKind};
use crate::tiers::{Cluster, TierCapacities, TierConfig};
use crate::{
    sha256_file, utc_now_iso8601, Error, Geometry, Request, RequestReader, RequestWriter,
    TiersGeometry, TiersMetadata,
};

/// Prefix of the footer keys [`filter_to_parquet`] writes about its input
/// and its counts.
pub const KEY_FILTER_PREFIX: &str = "kvtrace.filter.";

/// Configuration of [`filter_to_parquet`] ("Configuration" in the design
/// document) other than the geometry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterOptions {
    /// Engine instances, at least 1.
    pub instances: u32,
    pub router: RouterKind,
    /// Seed of the `prefix` router's tie-breaks.
    pub router_seed: u64,
    pub tiers: TierConfig,
}

impl FilterOptions {
    /// One instance, `round-robin`, seed 0.
    pub fn new(tiers: TierConfig) -> Self {
        Self {
            instances: 1,
            router: RouterKind::RoundRobin,
            router_seed: 0,
            tiers,
        }
    }
}

/// Counts from [`filter_to_parquet`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct FilterSummary {
    /// Requests read and written.
    pub requests: u64,
    /// Chunks in the input's `chunks` lists.
    pub chunks_in: u64,
    /// Chunks in the output's `chunks` lists: the ones the remote is asked
    /// about.
    pub chunks_out: u64,
    /// Sum of `local_chunks`; `chunks_in = local_chunks + chunks_out`.
    pub local_chunks: u64,
    /// Sum of `gpu_skip_chunks`.
    pub gpu_skip_chunks: u64,
    /// Requests whose step-5 load or step-6 store had more chunks than the
    /// CPU tier holds ([`Served::exceeds_cpu`](crate::Served::exceeds_cpu),
    /// approximation A6). 0 when the CPU tier is off.
    pub cpu_overflow_requests: u64,
    /// Requests routed to each instance.
    pub instance_requests: Vec<u64>,
    /// The capacities in chunks the configuration converted to.
    pub capacities: TierCapacities,
}

/// Filter the request trace `input` through the local tiers and write the
/// requests as they reach the remote store to `output`, a version 2 request
/// trace ([`RequestWriter::create_filtered`]).
///
/// Each request is routed ([`Router`]), served by its instance's tiers
/// ([`LocalTiers::serve`](crate::LocalTiers::serve)) with one remote shared
/// by all instances, and written with `chunks` = the chunks after the local
/// hit, `local_chunks`, `gpu_skip_chunks`, `instance` and the input's
/// other fields. Requests stay in input order.
///
/// Refused before the output is touched: an input that is already version
/// 2, 0 instances, hybrid geometry, and a GPU tier that is on and holds
/// fewer chunks than the input's `max_chunks`. Refused while reading: a
/// request whose `chunks` holds an id twice (the error names the request),
/// and an input that changed while it was read (its SHA-256 differs before
/// and after). The output is written as described on [`plan_output`], so a
/// refusal leaves no output file and an existing one unchanged.
///
/// Footer metadata: the `kvtrace.tiers.*` keys ([`TiersMetadata`]); the
/// input's `kvtrace.source.*` and `kvtrace.converter.*` keys, copied;
/// `kvtrace.created`; `kvtrace.requests` and `kvtrace.chunks` (chunks in the
/// output); and under [`KEY_FILTER_PREFIX`]: `input.file` and
/// `input.sha256` (the input's file name and SHA-256), `chunks_in`,
/// `local_chunks`, `gpu_skip_chunks` and `cpu_overflow_requests`
/// ([`FilterSummary`]).
pub fn filter_to_parquet(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    opts: &FilterOptions,
    geometry: &Geometry,
    batch_size: usize,
) -> Result<FilterSummary, Error> {
    let input = input.as_ref();
    let output = output.as_ref();
    let reader = RequestReader::open(input)?;
    if reader.version() != 1 {
        return Err(Error::Tiers(format!(
            "{} is a version {} request trace, already filtered through local tiers; \
             filter the version 1 trace it was made from",
            input.display(),
            reader.version()
        )));
    }
    let chunk_tokens = reader.chunk_tokens();
    let router = Router::new(opts.router, opts.instances, opts.router_seed)?;
    let capacities = TierCapacities::from_config(&opts.tiers, geometry, chunk_tokens)?;
    let max_chunks = reader.max_chunks()?;
    let mut cluster = Cluster::new(router, capacities, chunk_tokens, max_chunks)?;
    let tiers = TiersMetadata::new(
        opts.instances,
        opts.router.name(),
        opts.router_seed,
        opts.tiers,
        capacities,
        TiersGeometry::from_geometry(geometry)?,
    );
    let out = plan_output(input, &std::fs::metadata(input)?, output)?;
    let input_sha256 = sha256_file(input)?;
    let provenance: Vec<(String, String)> = reader
        .metadata()
        .iter()
        .filter(|(k, _)| k.starts_with("kvtrace.source.") || k.starts_with("kvtrace.converter."))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let file_name = input
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();

    let write = || -> Result<FilterSummary, Error> {
        let mut writer =
            RequestWriter::create_filtered(out.target(), chunk_tokens, batch_size, &tiers)?;
        let mut s = FilterSummary {
            requests: 0,
            chunks_in: 0,
            chunks_out: 0,
            local_chunks: 0,
            gpu_skip_chunks: 0,
            cpu_overflow_requests: 0,
            instance_requests: vec![0; opts.instances as usize],
            capacities,
        };
        for req in reader {
            let req = req?;
            let (k, served) = cluster.serve(&req)?;
            s.requests += 1;
            s.chunks_in += req.chunks.len() as u64;
            s.chunks_out += served.chunks.len() as u64;
            s.local_chunks += served.local_chunks as u64;
            s.gpu_skip_chunks += served.gpu_skip_chunks as u64;
            s.cpu_overflow_requests += u64::from(served.exceeds_cpu(capacities.cpu_chunks));
            s.instance_requests[k as usize] += 1;
            let mut o = Request::new(
                req.timestamp,
                req.req_id,
                req.input_tokens,
                req.output_tokens,
                served.chunks,
            );
            o.session_id = req.session_id;
            // Both are at most the request's chunk count, which the reader
            // bounds by max_chunks; a u32 holds any list Arrow can read.
            o.local_chunks = u32::try_from(served.local_chunks).expect("chunk count fits u32");
            o.gpu_skip_chunks =
                u32::try_from(served.gpu_skip_chunks).expect("chunk count fits u32");
            o.instance = k;
            writer.write(&o)?;
        }
        if sha256_file(input)? != input_sha256 {
            return Err(Error::InvalidFormat(format!(
                "kv tiers: {} changed while it was read",
                input.display()
            )));
        }
        let mut meta = provenance.clone();
        meta.push(("kvtrace.created".into(), utc_now_iso8601()));
        meta.push(("kvtrace.requests".into(), s.requests.to_string()));
        meta.push(("kvtrace.chunks".into(), s.chunks_out.to_string()));
        for (k, v) in [
            ("input.file", file_name.clone()),
            ("input.sha256", input_sha256.clone()),
            ("chunks_in", s.chunks_in.to_string()),
            ("local_chunks", s.local_chunks.to_string()),
            ("gpu_skip_chunks", s.gpu_skip_chunks.to_string()),
            ("cpu_overflow_requests", s.cpu_overflow_requests.to_string()),
        ] {
            meta.push((format!("{KEY_FILTER_PREFIX}{k}"), v));
        }
        for (k, v) in meta {
            writer.append_key_value_metadata(k, v)?;
        }
        if out.temp.is_some() {
            writer.finish_synced()?;
        } else {
            writer.finish()?;
        }
        Ok(s)
    };
    match write().and_then(|s| out.commit().map(|()| s)) {
        Ok(s) => Ok(s),
        Err(e) => {
            out.discard();
            Err(e)
        }
    }
}
