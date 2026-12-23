//! The local-tier filter's file driver: read a version 1 request trace,
//! route and serve every request through a [`Cluster`], and write the
//! version 2 trace of what reaches the remote store
//! (`docs/design/local-tiers.md`, "Output format").
//!
//! Requests are streamed: the driver holds the tier, router and remote
//! state, one batch of rows and the Parquet writer's current row group.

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
#[non_exhaustive]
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
/// 2, 0 instances, hybrid geometry, a capacity that is not 0 but holds less
/// than one chunk, and a GPU tier that is on and holds fewer chunks than the
/// input's `max_chunks`. Refused while reading: a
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
/// `local_chunks`, `gpu_skip_chunks`, `cpu_overflow_requests` and
/// `instance_requests`, comma-separated in instance order
/// ([`FilterSummary`]).
pub fn filter_to_parquet(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    opts: &FilterOptions,
    geometry: &Geometry,
    batch_size: usize,
) -> Result<FilterSummary, Error> {
    filter(
        input.as_ref(),
        output.as_ref(),
        opts,
        geometry,
        batch_size,
        || {},
    )
}

/// [`filter_to_parquet`], calling `after_request` after each request, which
/// lets a test change the input while it is read.
fn filter(
    input: &Path,
    output: &Path,
    opts: &FilterOptions,
    geometry: &Geometry,
    batch_size: usize,
    mut after_request: impl FnMut(),
) -> Result<FilterSummary, Error> {
    // Opened once to report an input that is not a request trace, then
    // hashed, then opened again, so that the file read is the one hashed or
    // the hash taken at the end differs.
    drop(RequestReader::open(input)?);
    let input_sha256 = sha256_file(input)?;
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
            after_request();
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
            (
                "instance_requests",
                s.instance_requests
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            ),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ModelSizes;
    use std::path::PathBuf;

    /// 1 KV byte per token: a 256-token chunk is 256 bytes, so byte
    /// capacities are 256 per chunk.
    fn geometry() -> Geometry {
        Geometry::new(ModelSizes::explicit(1, 0))
    }

    fn opts(gpu_chunks: u64, cpu_chunks: u64, disk_chunks: u64) -> FilterOptions {
        FilterOptions::new(TierConfig {
            gpu_capacity_tokens: gpu_chunks * 256,
            cpu_bytes: cpu_chunks * 256,
            disk_bytes: disk_chunks * 256,
        })
    }

    type Row<'a> = (&'a [u64], u32, Option<u64>);

    /// A version 1 trace of `rows` (chunks, input tokens, session), request
    /// `i` at timestamp `i`, with provenance keys to copy and one not to.
    fn write_trace(path: &Path, rows: &[Row]) {
        let mut w = RequestWriter::create(path, 256, 3).unwrap();
        for (k, v) in [
            ("kvtrace.source.format", "test"),
            ("kvtrace.source.sha256", "abc"),
            ("kvtrace.converter.chunk_id", "by hand"),
            ("kvtrace.requests", "999"),
            ("other.key", "x"),
        ] {
            w.append_key_value_metadata(k, v).unwrap();
        }
        for (i, (chunks, t, session)) in rows.iter().enumerate() {
            let mut r = Request::new(i as i64, i as u64, *t, 7, chunks.to_vec());
            r.session_id = *session;
            w.write(&r).unwrap();
        }
        w.finish().unwrap();
    }

    fn read(path: &Path) -> Vec<Request> {
        RequestReader::open(path)
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    struct Dir {
        _dir: tempfile::TempDir,
        input: PathBuf,
        output: PathBuf,
    }

    fn dir(rows: &[Row]) -> Dir {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");
        write_trace(&input, rows);
        Dir {
            _dir: dir,
            input,
            output,
        }
    }

    const EXAMPLE_1: [Row; 5] = [
        (&[1, 2, 3], 778, None),
        (&[4, 5], 522, None),
        (&[1, 2, 3, 6], 1034, None),
        (&[4, 5, 8], 778, None),
        (&[4, 5], 512, None),
    ];

    const EXAMPLE_2: [Row; 9] = [
        (&[1, 2, 3, 4], 1024, None),
        (&[1, 2, 3, 4], 1024, None),
        (&[1, 2, 3], 768, None),
        (&[1, 2], 522, None),
        (&[5, 6, 7], 778, None),
        (&[5, 6, 7], 778, None),
        (&[1], 256, None),
        (&[1, 2, 3, 4], 1034, None),
        (&[1, 2, 3], 778, None),
    ];

    /// Both examples, with sessions on some requests, for the controls.
    fn control_rows() -> Vec<Row<'static>> {
        EXAMPLE_1
            .iter()
            .chain(&EXAMPLE_2)
            .enumerate()
            .map(|(i, &(c, t, _))| (c, t, (i % 3 != 0).then_some(i as u64 % 5)))
            .collect()
    }

    /// `(chunks, local_chunks, gpu_skip_chunks)` per output request.
    fn outcome(reqs: &[Request]) -> Vec<(Vec<u64>, u32, u32)> {
        reqs.iter()
            .map(|r| (r.chunks.clone(), r.local_chunks, r.gpu_skip_chunks))
            .collect()
    }

    fn expect(rows: &[(&[u64], u32, u32)]) -> Vec<(Vec<u64>, u32, u32)> {
        rows.iter().map(|(c, l, g)| (c.to_vec(), *l, *g)).collect()
    }

    /// The design document's worked examples, through the file driver.
    #[test]
    fn worked_examples_through_the_filter() {
        let d = dir(&EXAMPLE_1);
        let s = filter_to_parquet(&d.input, &d.output, &opts(4, 4, 0), &geometry(), 2).unwrap();
        let out = read(&d.output);
        assert_eq!(
            outcome(&out),
            expect(&[
                (&[1, 2, 3], 0, 0),
                (&[4, 5], 0, 0),
                (&[1, 2, 3, 6], 0, 2),
                (&[8], 2, 0),
                (&[], 2, 0),
            ])
        );
        assert!(out.iter().all(|r| r.instance == 0));
        assert_eq!(
            (
                s.requests,
                s.chunks_in,
                s.chunks_out,
                s.local_chunks,
                s.gpu_skip_chunks
            ),
            (5, 14, 10, 4, 2)
        );
        // 10 chunks out, the design's 10 `kv expand` rows with the filter.

        let d = dir(&EXAMPLE_2);
        let s = filter_to_parquet(&d.input, &d.output, &opts(4, 3, 5), &geometry(), 2).unwrap();
        assert_eq!(
            outcome(&read(&d.output)),
            expect(&[
                (&[1, 2, 3, 4], 0, 0),
                (&[], 4, 0),
                (&[], 3, 0),
                (&[], 2, 0),
                (&[5, 6, 7], 0, 0),
                (&[], 3, 0),
                (&[], 1, 0),
                (&[3, 4], 2, 0),
                (&[3], 2, 1),
            ])
        );
        assert_eq!((s.requests, s.chunks_in, s.chunks_out), (9, 27, 10));
        // Only S1 exceeds the 3-chunk CPU tier: it stores 4. S5 stores 3 and
        // S8 loads 3.
        assert_eq!(s.cpu_overflow_requests, 1);
    }

    /// All tiers off: every request comes out with its chunks, `L = 0`,
    /// `g = 0` and the router's instance, for every router and instance
    /// count.
    #[test]
    fn zero_capacity_control() {
        let rows = control_rows();
        let d = dir(&rows);
        let input = read(&d.input);
        for &kind in RouterKind::ALL {
            for n in [1, 4] {
                let mut o = opts(0, 0, 0);
                o.router = kind;
                o.instances = n;
                o.router_seed = 3;
                filter_to_parquet(&d.input, &d.output, &o, &geometry(), 4).unwrap();
                let out = read(&d.output);
                let mut router = Router::new(kind, n, 3).unwrap();
                assert_eq!(out.len(), input.len());
                for (a, b) in input.iter().zip(&out) {
                    let at = format!("{} x{n}, request {}", kind.name(), a.req_id);
                    assert_eq!(b.chunks, a.chunks, "{at}");
                    assert_eq!((b.local_chunks, b.gpu_skip_chunks), (0, 0), "{at}");
                    assert_eq!(b.instance, router.route(a).unwrap(), "{at}");
                    assert_eq!(
                        (
                            b.timestamp,
                            b.req_id,
                            b.input_tokens,
                            b.output_tokens,
                            b.session_id
                        ),
                        (
                            a.timestamp,
                            a.req_id,
                            a.input_tokens,
                            a.output_tokens,
                            a.session_id
                        ),
                        "{at}"
                    );
                }
                if n == 4 {
                    let used: std::collections::BTreeSet<u32> =
                        out.iter().map(|r| r.instance).collect();
                    assert!(used.len() > 1, "{}: one instance only", kind.name());
                }
            }
        }
    }

    /// GPU on, CPU and disk off: `chunks` and `local_chunks` are the
    /// input's, and only `gpu_skip_chunks` moves.
    #[test]
    fn gpu_only_control() {
        let rows = control_rows();
        let d = dir(&rows);
        let s = filter_to_parquet(&d.input, &d.output, &opts(4, 0, 0), &geometry(), 4).unwrap();
        for (a, b) in read(&d.input).iter().zip(&read(&d.output)) {
            assert_eq!((&b.chunks, b.local_chunks), (&a.chunks, 0));
        }
        assert!(s.gpu_skip_chunks > 0, "the control never exercised the GPU");
        assert_eq!(s.chunks_out, s.chunks_in);
    }

    /// One instance: every router gives the same output.
    #[test]
    fn one_instance_control() {
        let rows = control_rows();
        let d = dir(&rows);
        let run = |kind| {
            let mut o = opts(4, 3, 5);
            o.router = kind;
            o.router_seed = 11;
            filter_to_parquet(&d.input, &d.output, &o, &geometry(), 4).unwrap();
            read(&d.output)
        };
        let rr = run(RouterKind::RoundRobin);
        assert!(rr.iter().any(|r| r.local_chunks > 0));
        assert_eq!(run(RouterKind::Session), rr);
        assert_eq!(run(RouterKind::Prefix), rr);
    }

    #[test]
    fn provenance_and_tiers_metadata() {
        let d = dir(&EXAMPLE_1);
        let mut o = opts(4, 4, 0);
        o.instances = 2;
        o.router = RouterKind::Prefix;
        o.router_seed = 6;
        let s = filter_to_parquet(&d.input, &d.output, &o, &geometry(), 4).unwrap();
        let r = RequestReader::open(&d.output).unwrap();
        assert_eq!(r.version(), 2);
        let m = r.metadata();
        assert_eq!(m["kvtrace.source.format"], "test");
        assert_eq!(m["kvtrace.source.sha256"], "abc");
        assert_eq!(m["kvtrace.converter.chunk_id"], "by hand");
        assert!(!m.contains_key("other.key"));
        assert_eq!(m["kvtrace.requests"], "5");
        assert_eq!(m["kvtrace.chunks"], s.chunks_out.to_string());
        assert_eq!(m["kvtrace.filter.input.file"], "in.parquet");
        assert_eq!(
            m["kvtrace.filter.input.sha256"],
            sha256_file(&d.input).unwrap()
        );
        assert_eq!(m["kvtrace.filter.chunks_in"], "14");
        assert_eq!(m["kvtrace.filter.local_chunks"], s.local_chunks.to_string());
        assert!(m["kvtrace.created"].ends_with("+00:00"));
        let t = r.tiers().unwrap();
        assert_eq!(
            (t.instances, t.router.as_str(), t.router_seed),
            (2, "prefix", 6)
        );
        assert_eq!(t.config, o.tiers);
        assert_eq!(
            t.capacities,
            TierCapacities {
                gpu_chunks: 4,
                cpu_chunks: 4,
                disk_chunks: 0
            }
        );
        assert!(t.geometry.sizes_match(&geometry()).unwrap());
        // Seed 6 sends first chunk 1 (2 requests) to instance 1 and first
        // chunk 4 (3 requests) to instance 0.
        assert_eq!(s.instance_requests, [3, 2]);
        assert_eq!(m["kvtrace.filter.instance_requests"], "3,2");
    }

    /// Run `f` twice: once with no output file, once with an existing one.
    /// Each run must fail with an error containing `message`, leave no file
    /// in the directory other than the input and the existing output, and
    /// leave the existing output's bytes unchanged.
    fn assert_refused(
        rows: &[Row],
        message: &str,
        f: impl Fn(&Path, &Path) -> Result<FilterSummary, Error>,
    ) {
        let d = dir(rows);
        let err = f(&d.input, &d.output).unwrap_err().to_string();
        assert!(err.contains(message), "{err}");
        assert!(!d.output.exists(), "{message}: output written");
        std::fs::write(&d.output, b"existing").unwrap();
        let err = f(&d.input, &d.output).unwrap_err().to_string();
        assert!(err.contains(message), "{err}");
        assert_eq!(std::fs::read(&d.output).unwrap(), b"existing");
        let names: Vec<_> = std::fs::read_dir(d.input.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names.len(), 2, "{message}: {names:?}");
    }

    #[test]
    fn refuses_a_version_2_input() {
        let d = dir(&EXAMPLE_1);
        filter_to_parquet(&d.input, &d.output, &opts(4, 4, 0), &geometry(), 4).unwrap();
        let filtered = std::fs::read(&d.output).unwrap();
        assert_refused(&EXAMPLE_1, "version 2 request trace", |input, output| {
            std::fs::write(input, &filtered).unwrap();
            filter_to_parquet(input, output, &opts(4, 4, 0), &geometry(), 4)
        });
    }

    #[test]
    fn refuses_a_repeated_chunk_id() {
        // Rows are written before the bad one: batches of 1.
        let rows: [Row; 3] = [
            (&[1, 2], 600, None),
            (&[3], 300, None),
            (&[4, 5, 4], 900, None),
        ];
        assert_refused(
            &rows,
            "request 2 (timestamp 2) holds chunk id 4 twice",
            |i, o| filter_to_parquet(i, o, &opts(4, 4, 0), &geometry(), 1),
        );
    }

    #[test]
    fn refuses_a_gpu_smaller_than_max_chunks() {
        assert_refused(
            &EXAMPLE_1,
            "fewer than the trace's max_chunks (4)",
            |i, o| filter_to_parquet(i, o, &opts(3, 4, 0), &geometry(), 4),
        );
    }

    #[test]
    fn refuses_a_capacity_below_one_chunk() {
        assert_refused(
            &EXAMPLE_1,
            "cpu_bytes 255 is less than one chunk",
            |i, o| {
                let mut x = opts(4, 0, 0);
                x.tiers.cpu_bytes = 255;
                filter_to_parquet(i, o, &x, &geometry(), 4)
            },
        );
    }

    /// A byte appended after the first request: the reader still reads the
    /// rows, and the hash at the end differs.
    #[test]
    fn refuses_an_input_that_changes_while_read() {
        use std::io::Write;
        let original = std::cell::RefCell::new(None);
        assert_refused(&EXAMPLE_1, "changed while it was read", |i, o| {
            let bytes = original
                .borrow_mut()
                .get_or_insert_with(|| std::fs::read(i).unwrap())
                .clone();
            std::fs::write(i, bytes).unwrap();
            let mut calls = 0;
            filter(i, o, &opts(4, 4, 0), &geometry(), 4, || {
                calls += 1;
                if calls == 1 {
                    let mut f = std::fs::OpenOptions::new().append(true).open(i).unwrap();
                    f.write_all(b"x").unwrap();
                }
            })
        });
    }

    #[test]
    fn refuses_hybrid_geometry() {
        let hybrid = Geometry::new(ModelSizes::explicit(1, 4096));
        assert_refused(&EXAMPLE_1, "hybrid geometry", |i, o| {
            filter_to_parquet(i, o, &opts(4, 4, 0), &hybrid, 4)
        });
    }

    #[test]
    fn refuses_zero_instances() {
        assert_refused(&EXAMPLE_1, "instances is 0", |i, o| {
            let mut x = opts(4, 4, 0);
            x.instances = 0;
            filter_to_parquet(i, o, &x, &geometry(), 4)
        });
    }
}
