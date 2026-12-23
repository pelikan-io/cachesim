//! KV-cache request traces in the simulator.
//!
//! [`expand_to_parquet`] turns a request trace ([`kvtrace::format`]) into an
//! object-level trace ([`cachetrace`]) for one model geometry, so the
//! object-level engines can replay it. A simulation mode that replays request
//! traces directly (prefix lookups per request) belongs in this module.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use cachetrace::{Op, TraceEntry, TraceWriter};
use kvtrace::output::plan_output;
use kvtrace::{Geometry, ObjectMapper, Prefill, RequestReader, StateLayout, StateMode};

use crate::Error;

/// Version of the `kvtrace.*` metadata on an object trace made by
/// [`expand_to_parquet`]. Version 1 was written by the direct Mooncake
/// conversion, which also emitted partial chunks.
pub const OBJECT_METADATA_VERSION: &str = "2";

/// Result of [`expand_to_parquet`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpandSummary {
    /// Object rows written.
    pub rows: usize,
    /// Requests read.
    pub requests: usize,
    /// Distinct object ids.
    pub objects: usize,
    /// Ids written at more than one size. [`ObjectMapper`] writes every id
    /// at one size, so this is 0; it is counted from the rows as a check.
    pub multi_size_objects: usize,
}

/// Expand a request trace into an object-level trace.
///
/// Each request becomes the rows of its objects ([`ObjectMapper::objects_with`]
/// with [`Prefill::of`] the request: a hybrid model's snapshots fall where
/// its scheduler steps would end if it computed its chunks from the first,
/// with no hit in the remote store), in request order and, within a
/// request, in prefix order. Every row is a
/// GET (`op = 1`) at the request's timestamp with a null `ttl`; a serving
/// engine reads each prefix chunk and stores it on a miss, so writes in a
/// replay come from the replayer's fill on miss. `next_access_vtime` is the
/// row index of the next row with the same `obj_id`, or -1.
///
/// `obj_size` is the object's size, the same on every row of an id (with
/// the combined layout a hybrid chunk object holds its recurrent pages
/// whether or not they hold a snapshot). The count of ids written at more
/// than one size is [`ExpandSummary::multi_size_objects`] and
/// `kvtrace.multi_size_objects`, 0 by construction. The object has no key,
/// so `key_size` is null and `value_size` equals `obj_size`.
///
/// Whether a later write replaces a stored object depends on the store's
/// write rule (SET or insert-if-absent; see the `kvtrace::objects` docs). A
/// replay with the object-level engines fills on a miss and keeps the
/// stored size on a hit.
///
/// The input is read twice: once for the object ids, from which a reverse
/// scan computes `next_access_vtime` in place (8 bytes per row), and once to
/// write the rows. Its SHA-256 must match before and after. An object larger
/// than `u32::MAX` bytes is an error. The output is written as described on
/// [`plan_output`].
///
/// A version 2 (filtered) request trace gives rows for the chunks in its
/// `chunks` column only, the ones after the local tiers' hit. It is refused
/// unless `geometry` gives the object sizes of the one recorded in the file
/// ([`TiersGeometry::sizes_match`](kvtrace::TiersGeometry::sizes_match)),
/// because the filter converted its byte capacities to chunks with that one.
///
/// Provenance goes to the footer as `kvtrace.*` metadata: the request
/// trace's `kvtrace.source.*`, `kvtrace.converter.*` and chunk keys, the
/// request trace's file name and SHA-256, and the geometry.
pub fn expand_to_parquet(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    geometry: &Geometry,
    batch_size: usize,
) -> Result<ExpandSummary, Error> {
    let input = input.as_ref();
    let output = output.as_ref();
    let reader = RequestReader::open(input)?;
    let chunk_tokens = reader.chunk_tokens();
    if let Some(tiers) = reader.tiers() {
        let g = &tiers.geometry;
        if !g.sizes_match(geometry)? {
            let shard = geometry.sharding()?;
            let describe = |ranks, kv, tp, mla, state, mode: StateMode, layout: StateLayout| {
                format!(
                    "{ranks} objects per chunk of {kv} KV bytes per token each (tp {tp}, mla \
                     {mla}, {state} state bytes over all ranks, {}, {})",
                    mode.as_str(),
                    layout.as_str()
                )
            };
            return Err(Error::InvalidFormat(format!(
                "kv expand: {} was filtered for {}, model {}; the geometry given has {}",
                input.display(),
                describe(
                    g.ranks,
                    g.kv_bytes_per_token_per_rank,
                    g.tp,
                    g.mla,
                    g.state_bytes_per_sequence,
                    g.state_mode,
                    g.state_layout
                ),
                g.model.as_deref().unwrap_or("not recorded"),
                describe(
                    shard.ranks,
                    shard.kv_per_token,
                    geometry.tp,
                    geometry.sizes.mla,
                    geometry.sizes.state_bytes_per_sequence,
                    geometry.state_mode,
                    geometry.state_layout
                ),
            )));
        }
    }
    let mapper = ObjectMapper::new(geometry, u64::from(chunk_tokens))?;
    let max = mapper.max_object_size();
    if max > u64::from(u32::MAX) {
        return Err(Error::InvalidFormat(format!(
            "kv expand: an object of {max} bytes exceeds the obj_size column's u32 range"
        )));
    }
    let out = plan_output(input, &std::fs::metadata(input)?, output)?;
    let input_sha256 = kvtrace::sha256_file(input)?;
    let request_meta = reader.metadata().clone();

    // Pass 1: object ids, overwritten by a reverse scan with the row index of
    // each id's next access. -1 (no next access) is stored as u64::MAX.
    // Also records each id's first size and whether it was written at another.
    let mut next_access: Vec<u64> = Vec::new();
    let mut sizes: HashMap<u64, (u64, bool)> = HashMap::new();
    let mut requests = 0usize;
    for req in reader {
        let req = req?;
        requests += 1;
        for o in mapper.objects_with(&req.chunks, Prefill::of(&req))? {
            let e = sizes.entry(o.obj_id).or_insert((o.size, false));
            e.1 |= e.0 != o.size;
            next_access.push(o.obj_id);
        }
    }
    let objects = sizes.len();
    let multi_size_objects = sizes.values().filter(|&&(_, multi)| multi).count();
    drop(sizes);
    let mut seen: HashMap<u64, u64> = HashMap::with_capacity(objects);
    for i in (0..next_access.len()).rev() {
        let id = next_access[i];
        next_access[i] = seen.insert(id, i as u64).unwrap_or(u64::MAX);
    }
    drop(seen);
    let rows = next_access.len();

    let metadata = object_metadata(
        &request_meta,
        input,
        &input_sha256,
        geometry,
        &mapper,
        requests,
        multi_size_objects,
    );

    // Pass 2: regenerate the rows and stream them out.
    let changed = || Error::InvalidFormat("kv expand: input changed between the two passes".into());
    let write = || -> Result<(), Error> {
        let mut writer = TraceWriter::create(out.target(), batch_size)?;
        for (k, v) in &metadata {
            writer.append_key_value_metadata(k.clone(), v.clone());
        }
        let mut row = 0usize;
        for req in RequestReader::open(input)? {
            let req = req?;
            for o in mapper.objects_with(&req.chunks, Prefill::of(&req))? {
                let next = *next_access.get(row).ok_or_else(changed)?;
                // Checked against max_object_size() above.
                let size = o.size as u32;
                let mut entry = TraceEntry::new(req.timestamp, o.obj_id, size);
                entry.next_access_vtime = next as i64;
                entry.op = Some(Op::Get as u8);
                // The object is bytes with no key: the store's key is
                // the consumer's to make.
                entry.value_size = Some(size);
                writer.write(&entry)?;
                row += 1;
            }
        }
        if row != rows || kvtrace::sha256_file(input)? != input_sha256 {
            return Err(changed());
        }
        if out.temp.is_some() {
            writer.finish_synced()?;
        } else {
            writer.finish()?;
        }
        Ok(())
    };
    if let Err(e) = write().and_then(|()| out.commit().map_err(Error::from)) {
        out.discard();
        return Err(e);
    }
    Ok(ExpandSummary {
        rows,
        requests,
        objects,
        multi_size_objects,
    })
}

/// Footer metadata of an expanded trace.
fn object_metadata(
    request_meta: &BTreeMap<String, String>,
    input: &Path,
    input_sha256: &str,
    geometry: &Geometry,
    mapper: &ObjectMapper,
    requests: usize,
    multi_size_objects: usize,
) -> BTreeMap<String, String> {
    // The request trace's provenance, minus the keys that describe that file.
    let mut m: BTreeMap<String, String> = request_meta
        .iter()
        .filter(|(k, _)| {
            k.starts_with("kvtrace.")
                && !matches!(
                    k.as_str(),
                    "kvtrace.format" | "kvtrace.version" | "kvtrace.created"
                )
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let sizes = &geometry.sizes;
    let shard = mapper.sharding();
    let state = mapper.has_state();
    let opt_count = |v: Option<u64>| v.map_or("None".to_string(), |n| n.to_string());
    let none_without_state = |s: &str| if state { s } else { "none" }.to_string();
    let mut set = |k: &str, v: String| {
        m.insert(k.to_string(), v);
    };
    set("kvtrace.format", "objects".into());
    set("kvtrace.version", OBJECT_METADATA_VERSION.into());
    set("kvtrace.created", kvtrace::utc_now_iso8601());
    set(
        "kvtrace.request_trace.file",
        input
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
    );
    set("kvtrace.request_trace.sha256", input_sha256.to_string());
    set(
        "kvtrace.request_trace.version",
        request_meta
            .get("kvtrace.version")
            .cloned()
            .unwrap_or_default(),
    );
    set("kvtrace.requests", requests.to_string());
    set("kvtrace.multi_size_objects", multi_size_objects.to_string());
    set(
        "kvtrace.model",
        geometry.model_name.clone().unwrap_or_default(),
    );
    if let Some(rev) = &geometry.model_revision {
        set("kvtrace.model.revision", rev.clone());
    }
    if let Some(sha) = &geometry.model_config_sha256 {
        set("kvtrace.model.config_sha256", sha.clone());
    }
    set(
        "kvtrace.kv_bytes_per_token",
        sizes.kv_bytes_per_token.to_string(),
    );
    set(
        "kvtrace.state_bytes_per_sequence",
        sizes.state_bytes_per_sequence.to_string(),
    );
    set(
        "kvtrace.full_attention_layers",
        opt_count(sizes.full_attention_layers),
    );
    set(
        "kvtrace.linear_attention_layers",
        opt_count(sizes.linear_attention_layers),
    );
    set("kvtrace.tp", geometry.tp.to_string());
    set("kvtrace.kv_tp_divisor", shard.kv_div.to_string());
    set(
        "kvtrace.state_tp_divisor",
        none_without_state(&shard.state_div.to_string()),
    );
    set(
        "kvtrace.state_mode",
        none_without_state(geometry.state_mode.as_str()),
    );
    set(
        "kvtrace.state_layout",
        none_without_state(geometry.state_layout.as_str()),
    );
    if let Some(block) = mapper.block_tokens() {
        // Hybrid models only, so dense and MLA footers keep their keys.
        set("kvtrace.block_tokens", block.to_string());
        set(
            "kvtrace.state_bytes_per_object",
            mapper.state_size().to_string(),
        );
        set(
            "kvtrace.max_num_batched_tokens",
            mapper
                .max_num_batched_tokens()
                .map_or("none".to_string(), |b| b.to_string()),
        );
    }
    set(
        "kvtrace.mla_first_rank_only",
        if sizes.mla { "True" } else { "False" }.to_string(),
    );
    set(
        "kvtrace.ops",
        "every row is GET; SETs come from the replayer's backfill on miss".into(),
    );
    set("kvtrace.obj_id_layout", kvtrace::objects::obj_id_layout());
    m
}

#[cfg(test)]
mod tests {
    use super::*;
    use cachetrace::TraceReader;
    use kvtrace::mooncake::{chunk_id, convert_mooncake, MooncakeOptions};
    use kvtrace::{obj_id, ModelSizes, ObjectKind};
    use parquet::file::reader::{FileReader, SerializedFileReader};

    /// Copies of kvtrace's fixtures, so the packaged crate's tests have them.
    fn fixture(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name)
    }

    /// The fixture Mooncake trace converted to a request trace.
    fn request_trace(dir: &Path) -> std::path::PathBuf {
        let path = dir.join("requests.parquet");
        convert_mooncake(
            fixture("mooncake/trace.jsonl"),
            &path,
            &MooncakeOptions::default(),
            2,
        )
        .unwrap();
        path
    }

    fn expand(g: &Geometry) -> (ExpandSummary, Vec<TraceEntry>, BTreeMap<String, String>) {
        let dir = tempfile::tempdir().unwrap();
        let input = request_trace(dir.path());
        let out = dir.path().join("objects.parquet");
        // Batch size 4 so the output spans several record batches.
        let summary = expand_to_parquet(&input, &out, g, 4).unwrap();
        let rows: Vec<TraceEntry> = TraceReader::open(&out)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        // An object is bytes with no key: key_size is unknown and
        // value_size is the object's size.
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row.key_size, None, "row {i}");
            assert_eq!(row.value_size, Some(row.obj_size), "row {i}");
        }
        let reader = SerializedFileReader::new(std::fs::File::open(&out).unwrap()).unwrap();
        let meta = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .filter(|kv| kv.key.starts_with("kvtrace."))
            .map(|kv| (kv.key.clone(), kv.value.clone().unwrap_or_default()))
            .collect();
        (summary, rows, meta)
    }

    /// Object id of sub-chunk `sub` of Mooncake block `block`.
    fn id(block: u64, sub: u64, kind: ObjectKind, rank: u64) -> u64 {
        obj_id(chunk_id(block, sub).unwrap(), kind, rank).unwrap()
    }

    #[test]
    fn dense() {
        let mut g = Geometry::new(ModelSizes::explicit(10, 0));
        g.model_name = Some("test/dense".into());
        let (summary, rows, meta) = expand(&g);
        use ObjectKind::Kv;
        let expect: &[(i64, u64, u32, i64)] = &[
            // request 0, t = 0 ms, 700 tokens: [0, 1]; block 1 has no full chunk.
            (0, id(0, 0, Kv, 0), 2560, 2),
            (0, id(0, 1, Kv, 0), 2560, 3),
            // request 1, t = 3 ms, 1100 tokens: [0, 1, 2]
            (3, id(0, 0, Kv, 0), 2560, -1),
            (3, id(0, 1, Kv, 0), 2560, -1),
            (3, id(1, 0, Kv, 0), 2560, -1),
            (3, id(1, 1, Kv, 0), 2560, -1),
            // request 2, t = 5 ms, 2000 tokens: [3]
            (5, id(3, 0, Kv, 0), 2560, -1),
            (5, id(3, 1, Kv, 0), 2560, -1),
            // request 3, t = 7 ms, 300 tokens: [4, 5]
            (7, id(4, 0, Kv, 0), 2560, -1),
            (7, id(4, 1, Kv, 0), 2560, -1),
        ];
        assert_eq!(rows.len(), expect.len());
        for (i, (row, &(ms, oid, size, next))) in rows.iter().zip(expect).enumerate() {
            assert_eq!(row.timestamp, ms * 1_000_000, "row {i}");
            assert_eq!(row.obj_id, oid, "row {i}");
            assert_eq!(row.obj_size, size, "row {i}");
            assert_eq!(row.next_access_vtime, next, "row {i}");
            assert_eq!(row.op, Some(Op::Get as u8), "row {i}");
            assert_eq!(row.ttl, None, "row {i}");
        }
        assert_eq!(
            summary,
            ExpandSummary {
                rows: 10,
                requests: 4,
                objects: 8,
                multi_size_objects: 0,
            }
        );

        for (k, v) in [
            ("kvtrace.format", "objects"),
            ("kvtrace.version", "2"),
            ("kvtrace.request_trace.file", "requests.parquet"),
            ("kvtrace.request_trace.version", "1"),
            ("kvtrace.source.format", "mooncake"),
            ("kvtrace.source.file", "trace.jsonl"),
            ("kvtrace.source.block_tokens", "512"),
            ("kvtrace.converter.input_beyond_blocks", "1"),
            ("kvtrace.converter.input_short_of_blocks", "1"),
            ("kvtrace.model", "test/dense"),
            ("kvtrace.kv_bytes_per_token", "10"),
            ("kvtrace.state_bytes_per_sequence", "0"),
            ("kvtrace.full_attention_layers", "None"),
            ("kvtrace.chunk_tokens", "256"),
            ("kvtrace.tp", "1"),
            ("kvtrace.kv_tp_divisor", "1"),
            ("kvtrace.state_tp_divisor", "none"),
            ("kvtrace.state_mode", "none"),
            ("kvtrace.state_layout", "none"),
            ("kvtrace.mla_first_rank_only", "False"),
            ("kvtrace.requests", "4"),
        ] {
            assert_eq!(meta.get(k).map(String::as_str), Some(v), "{k}");
        }
        let source_sha =
            kvtrace::sha256_hex(&std::fs::read(fixture("mooncake/trace.jsonl")).unwrap());
        assert_eq!(meta["kvtrace.source.sha256"], source_sha);
        assert_eq!(meta["kvtrace.request_trace.sha256"].len(), 64);
        assert!(meta["kvtrace.obj_id_layout"].starts_with("chunk<<16"));
    }

    #[test]
    fn tp_and_mla() {
        let mut g = Geometry::new(ModelSizes::explicit(12, 0));
        g.tp = 4;
        let (summary, rows, meta) = expand(&g);
        // 10 chunks x 4 ranks, each 256 x 12 / 4 bytes, rank in the low bits.
        assert_eq!(summary.rows, 40);
        for (i, r) in rows.iter().enumerate() {
            assert_eq!(r.obj_size, 768);
            assert_eq!(kvtrace::obj_id_fields(r.obj_id).2, (i % 4) as u64);
        }
        // Rank 2 of request 0's first chunk is next read at row 8 + 2.
        assert_eq!(rows[2].next_access_vtime, 10);
        assert_eq!(meta["kvtrace.kv_tp_divisor"], "4");

        g.sizes.mla = true;
        let (summary, rows, meta) = expand(&g);
        assert_eq!(summary.rows, 10);
        assert!(rows.iter().all(|r| r.obj_size == 3072));
        assert!(rows.iter().all(|r| kvtrace::obj_id_fields(r.obj_id).2 == 0));
        assert_eq!(meta["kvtrace.mla_first_rank_only"], "True");

        // DeepSeek-V3's published config at tp 8: one first-rank object per
        // chunk of 256 x 61 x (512 + 64) x 2 bytes.
        let sizes = ModelSizes::from_config_file(fixture("models/deepseek-v3.json"), None).unwrap();
        let mut g = Geometry::new(sizes);
        g.tp = 8;
        let (summary, rows, meta) = expand(&g);
        assert_eq!(summary.rows, 10);
        assert!(rows.iter().all(|r| r.obj_size == 256 * 70_272));
        assert!(rows.iter().all(|r| kvtrace::obj_id_fields(r.obj_id).2 == 0));
        assert_eq!(meta["kvtrace.kv_tp_divisor"], "1");
        assert_eq!(meta["kvtrace.mla_first_rank_only"], "True");
    }

    #[test]
    fn hybrid_tp() {
        let mut g = Geometry::new(ModelSizes::explicit(10, 1000));
        g.tp = 2;
        g.state_layout = StateLayout::Combined;
        let (summary, rows, meta) = expand(&g);
        let mut expect: Vec<(u64, u32)> = Vec::new();
        let mut both = |b, s| expect.extend((0..2).map(|r| (id(b, s, ObjectKind::Kv, r), 1780)));
        // Combined: every chunk object holds the KV and the state bytes,
        // (2560 + 1000) / 2 = 1780 per rank, with or without a snapshot.
        for (b, s) in [
            (0, 0),
            (0, 1),
            (0, 0),
            (0, 1),
            (1, 0),
            (1, 1),
            (3, 0),
            (3, 1),
            (4, 0),
            (4, 1),
        ] {
            both(b, s);
        }
        let got: Vec<(u64, u32)> = rows.iter().map(|r| (r.obj_id, r.obj_size)).collect();
        assert_eq!(got, expect);
        let next: Vec<i64> = rows.iter().map(|r| r.next_access_vtime).collect();
        let mut want = vec![-1i64; 20];
        want[..4].copy_from_slice(&[4, 5, 6, 7]);
        assert_eq!(next, want);
        // 8 chunks x 2 ranks, each at one size.
        assert_eq!(summary.objects, 16);
        assert_eq!(summary.multi_size_objects, 0);
        assert_eq!(meta["kvtrace.multi_size_objects"], "0");
        assert_eq!(meta["kvtrace.state_mode"], "steps");
        // Explicit sizes: the 256-token chunk is one block, and the default
        // budget is 2 x 256 - 1.
        assert_eq!(meta["kvtrace.max_num_batched_tokens"], "511");
        assert_eq!(meta["kvtrace.block_tokens"], "256");
        assert_eq!(meta["kvtrace.state_bytes_per_object"], "500");
        assert_eq!(meta["kvtrace.state_layout"], "combined");
        assert_eq!(meta["kvtrace.state_tp_divisor"], "2");

        // The budget given is recorded.
        g.max_num_batched_tokens = Some(2048);
        let (_, _, meta) = expand(&g);
        assert_eq!(meta["kvtrace.max_num_batched_tokens"], "2048");

        // Separate per-chunk state: each chunk is KV rank 0, 1, state rank 0, 1.
        // Outside steps no budget is recorded.
        g.state_layout = StateLayout::Separate;
        g.state_mode = StateMode::PerChunk;
        let (_, rows, meta) = expand(&g);
        assert_eq!(meta["kvtrace.max_num_batched_tokens"], "none");
        assert_eq!(meta["kvtrace.state_layout"], "separate");
        assert_eq!(rows.len(), 40);
        for chunk in rows.chunks(4) {
            let fields: Vec<(u64, u64, u32)> = chunk
                .iter()
                .map(|r| {
                    let (_, kind, rank) = kvtrace::obj_id_fields(r.obj_id);
                    (kind, rank, r.obj_size)
                })
                .collect();
            assert_eq!(
                fields,
                [(0, 0, 1280), (0, 1, 1280), (1, 0, 500), (1, 1, 500)]
            );
        }
    }

    /// An object read three times: each row points at the next read, not the
    /// last one.
    #[test]
    fn next_access_is_the_nearest_later_row() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("req.parquet");
        let mut w = kvtrace::RequestWriter::create(&input, 4, 2).unwrap();
        for (i, chunks) in [vec![1], vec![1, 2], vec![2, 1], vec![1]]
            .into_iter()
            .enumerate()
        {
            w.write(&kvtrace::Request::new(
                i as i64,
                i as u64,
                4 * chunks.len() as u32,
                0,
                chunks,
            ))
            .unwrap();
        }
        w.finish().unwrap();
        let out = dir.path().join("out.parquet");
        let g = Geometry::new(ModelSizes::explicit(1, 0));
        let s = expand_to_parquet(&input, &out, &g, 4).unwrap();
        assert_eq!((s.rows, s.requests, s.objects), (6, 4, 2));
        let rows: Vec<(u64, i64)> = TraceReader::open(&out)
            .unwrap()
            .map(|r| r.map(|r| (kvtrace::obj_id_fields(r.obj_id).0, r.next_access_vtime)))
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows, [(1, 1), (1, 4), (2, 3), (2, -1), (1, 5), (1, -1)]);
    }

    /// Qwen3-Next-80B at tp 1 (block 544; see kvtrace's
    /// `lmcache_layout_by_hand`), on requests that share a prefix and end at
    /// different chunks, with 544- and 1,088-token chunks, both layouts, and
    /// the default and an 8,192-token budget. No id is written at two sizes.
    /// Sizes: KV 24,576 B/token x chunk; recurrent pages 39,794,688 per
    /// chunk whatever its length.
    ///
    /// Default budget (2 x 544 - 1): every chunk carries a snapshot, so the
    /// separate layout writes a state object after every chunk. Budget
    /// 8,192 (15 blocks): these prompts are shorter than one step, so a
    /// snapshot falls only at each prompt's last block boundary when that
    /// is a chunk end: the last chunk of [1, 2, 3], [1, 2] and [1, 2, 3, 4,
    /// 5] (a 100-token tail holds no block), and not [1, 6] at 1,088-token
    /// chunks, whose 600-token tail holds a block, so its last boundary
    /// (2,720) is inside the partial chunk.
    #[test]
    fn hybrid_ids_have_one_size_at_a_valid_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let write = |chunk_tokens: u32, tail: [u32; 4]| {
            let input = dir.path().join(format!("req-{chunk_tokens}.parquet"));
            let mut w = kvtrace::RequestWriter::create(&input, chunk_tokens, 5).unwrap();
            let chunks: [&[u64]; 4] = [&[1, 2, 3], &[1, 2], &[1, 2, 3, 4, 5], &[1, 6]];
            for (i, (c, t)) in chunks.iter().zip(tail).enumerate() {
                let tokens = c.len() as u32 * chunk_tokens + t;
                let r = kvtrace::Request::new(i as i64, i as u64, tokens, 0, c.to_vec());
                w.write(&r).unwrap();
            }
            w.finish().unwrap();
            input
        };
        let sizes =
            ModelSizes::from_config_file(fixture("models/qwen3-next-80b-a3b.json"), None).unwrap();
        let run = |input: &Path, g: &Geometry| {
            let out = dir.path().join("out.parquet");
            let s = expand_to_parquet(input, &out, g, 4).unwrap();
            let rows: Vec<(u64, u64, u32)> = TraceReader::open(&out)
                .unwrap()
                .map(|r| {
                    r.map(|r| {
                        let (chunk, slot, _) = kvtrace::obj_id_fields(r.obj_id);
                        (chunk, slot, r.obj_size)
                    })
                })
                .collect::<Result<_, _>>()
                .unwrap();
            let mut by_id: HashMap<(u64, u64), Vec<u32>> = HashMap::new();
            for &(chunk, slot, size) in &rows {
                by_id.entry((chunk, slot)).or_default().push(size);
            }
            assert_eq!(s.multi_size_objects, 0);
            for (id, sizes) in &by_id {
                assert!(sizes.iter().all(|&x| x == sizes[0]), "{id:?}: {sizes:?}");
            }
            // Chunk 1 is in every request's prefix.
            assert_eq!(by_id[&(1, 0)].len(), 4);
            rows
        };
        const STATE: u32 = 39_794_688;
        let every: Vec<u64> = vec![1, 2, 3, 1, 2, 1, 2, 3, 4, 5, 1, 6];
        for (chunk_tokens, tail) in [(544u32, [0, 100, 0, 300]), (1088, [0, 100, 0, 600])] {
            let input = write(chunk_tokens, tail);
            let kv = chunk_tokens * 24_576;
            for budget in [None, Some(8192)] {
                let mut g = Geometry::new(sizes.clone());
                g.max_num_batched_tokens = budget;
                assert_eq!(g.state_layout, StateLayout::Separate);
                let rows = run(&input, &g);
                let state: Vec<u64> = rows
                    .iter()
                    .filter(|r| r.1 == 1)
                    .inspect(|r| assert_eq!(r.2, STATE))
                    .map(|r| r.0)
                    .collect();
                let want = match (budget, chunk_tokens) {
                    (None, _) => every.clone(),
                    (Some(_), 544) => vec![3, 2, 5, 6],
                    (Some(_), _) => vec![3, 2, 5],
                };
                assert_eq!(state, want, "{chunk_tokens} {budget:?}");
                assert!(rows.iter().filter(|r| r.1 == 0).all(|r| r.2 == kv));

                g.state_layout = StateLayout::Combined;
                let rows = run(&input, &g);
                assert_eq!(rows.len(), 12);
                assert!(rows.iter().all(|r| r.1 == 0 && r.2 == kv + STATE));
            }
        }
    }

    /// A version 2 file expands to rows for its suffixes, and only with a
    /// geometry that sizes objects as the recorded one does.
    #[test]
    fn filtered_trace_needs_the_recorded_geometry() {
        use kvtrace::tiers::{TierCapacities, TierConfig};
        use kvtrace::{Request, RequestWriter, TiersGeometry, TiersMetadata};
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("filtered.parquet");
        let mut g = Geometry::new(ModelSizes::explicit(4096, 0));
        g.tp = 2;
        let tiers = TiersMetadata::new(
            1,
            "round-robin",
            0,
            TierConfig {
                gpu_capacity_tokens: 2560,
                cpu_bytes: 0,
                disk_bytes: 0,
            },
            TierCapacities {
                gpu_chunks: 10,
                cpu_chunks: 0,
                disk_chunks: 0,
            },
            TiersGeometry::from_geometry(&g).unwrap(),
        );
        let mut w = RequestWriter::create_filtered(&input, 256, 4, &tiers).unwrap();
        // Prompt chunks 0 to 2 were served locally; 3 and 4 were not.
        let mut r = Request::new(0, 0, 1280, 1, vec![3, 4]);
        r.local_chunks = 3;
        w.write(&r).unwrap();
        // Served locally in full: no rows.
        let mut r = Request::new(1, 1, 256, 1, vec![]);
        r.local_chunks = 1;
        w.write(&r).unwrap();
        w.finish().unwrap();

        let out = dir.path().join("out.parquet");
        let mut other = g.clone();
        other.tp = 1;
        let err = expand_to_parquet(&input, &out, &other, 4)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("filtered for 2 objects per chunk of 2048 KV bytes per token each (tp 2")
                && err.contains("the geometry given has 1 objects per chunk of 4096"),
            "{err}"
        );
        assert!(!out.exists());

        let s = expand_to_parquet(&input, &out, &g, 4).unwrap();
        assert_eq!((s.rows, s.requests, s.objects), (4, 2, 4));
        let rows: Vec<(u64, u32)> = TraceReader::open(&out)
            .unwrap()
            .map(|r| r.map(|r| (kvtrace::obj_id_fields(r.obj_id).0, r.obj_size)))
            .collect::<Result<_, _>>()
            .unwrap();
        let size = 2048 * 256;
        assert_eq!(rows, [(3, size), (3, size), (4, size), (4, size)]);
    }

    #[test]
    fn oversized_objects_and_bad_outputs_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let input = request_trace(dir.path());
        let out = dir.path().join("out.parquet");
        // 2^24 bytes per token x 256 tokens = 2^32 bytes.
        let g = Geometry::new(ModelSizes::explicit(1 << 24, 0));
        let err = expand_to_parquet(&input, &out, &g, 4)
            .unwrap_err()
            .to_string();
        assert!(err.contains("u32"), "{err}");
        assert!(!out.exists());

        let g = Geometry::new(ModelSizes::explicit(10, 0));
        let before = std::fs::read(&input).unwrap();
        let err = expand_to_parquet(&input, &input, &g, 4)
            .unwrap_err()
            .to_string();
        assert!(err.contains("is the input file"), "{err}");
        assert_eq!(std::fs::read(&input).unwrap(), before);

        // An object-level trace is not a request trace.
        expand_to_parquet(&input, &out, &g, 4).unwrap();
        let err = expand_to_parquet(&out, dir.path().join("x.parquet"), &g, 4)
            .unwrap_err()
            .to_string();
        assert!(err.contains("not a kvtrace request trace"), "{err}");
    }
}
