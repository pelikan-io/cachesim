# CLAUDE.md

## Project

Cache trace simulator (`cachesim-rs`) for the [cache-rs](https://github.com/pelikan-io/cache-rs) crate family. Replays Parquet-format traces against segcache, cuckoo-cache, and oracle engines, reporting hit/miss statistics.

Cargo workspace (virtual root `Cargo.toml`, shared versions in `[workspace.dependencies]`):

- `crates/cachetrace` — object-level trace format: Parquet schema, `TraceEntry`, `Op`, `TraceReader`/`TraceWriter`. Importers (libCacheSim binary, cache-trace CSV, Meta key-value CSV) behind the `import` feature, default on; the core must build with `--no-default-features` with no direct dependency on `ahash`/`zstd` (both still build through arrow/parquet). `cachetrace::Error` is `#[non_exhaustive]`.
- `crates/kvtrace` — KV-cache request traces: request-level Parquet format, model geometry (HF config → sizes, TP sharding), request → objects mapping (`ObjectMapper`), Mooncake, Qwen-Bailian and FreeInference converters, the LMCache agentic dataset converter behind `lmcache-agentic` (default on: minijinja, minijinja-contrib, tokenizers), HF fetch behind `hf-fetch` (default on), zstd input to the lcp converter behind `lcp-zstd` (default on). Must not depend on `cachetrace`, and must build with `--no-default-features` (no HTTP client, no tokenizer): a load generator depends on it for keys and value sizes. `kvtrace::Error` is `#[non_exhaustive]`.
- `crates/cachesim` — package `cachesim-rs` (published on crates.io), library `cachesim`, binary `cachesim`. Depends on both. Re-exports `cachetrace` as `cachesim::trace` (keep that path working) and `kvtrace` as `cachesim::kvtrace`. `kv::expand_to_parquet` turns a request trace into an object-level trace. Publish `cachetrace` and `kvtrace` before `cachesim-rs`.
- Rust edition 2021, Apache-2.0

## Build & Test

```bash
cargo build --workspace              # dev build
cargo build --release                # optimized (lto, codegen-units=1)
cargo test --workspace               # all tests
cargo test --workspace --no-default-features
cargo test -p cachetrace --no-default-features   # trace core without importers
cargo test -p kvtrace --no-default-features      # kvtrace without the HTTP client
cargo clippy --workspace --all-targets -- -D warnings   # lint (CI enforces zero warnings)
cargo clippy --workspace --all-targets --no-default-features -- -D warnings
cargo clippy -p cachetrace --all-targets --no-default-features -- -D warnings
cargo clippy -p kvtrace --all-targets --no-default-features -- -D warnings
cargo test --workspace -- --ignored  # network test: fetches a config from huggingface.co
cargo test -p kvtrace --lib -- tiers router filter  # local-tier model, routers, filter driver
cargo test -p cachesim-rs --test cli_kv_tiers    # `cachesim kv tiers` through the binary
cargo fmt --all --check              # format check (CI enforces)
```

`--workspace --no-default-features` still builds cachetrace with `import`, because cachesim enables it; test the core with `-p cachetrace`.

CI runs on ubuntu, macos, and windows. All four checks (lint, 3x build-and-test) must pass.

## Source Layout

```
crates/cachetrace/src/lib.rs     TraceEntry, Op, trace_schema(), TraceReader/Writer, Error
crates/cachetrace/src/import.rs  libCacheSim binary, cache-trace CSV and Meta key-value CSV importers (feature `import`)
crates/kvtrace/src/format.rs     Request trace schema (versions 1 and 2), Request, RequestReader/Writer, TiersMetadata, TiersGeometry, kvtrace.* metadata keys
crates/kvtrace/src/geometry.rs   ModelSizes (config.json → sizes), Geometry (#[non_exhaustive]; max_num_batched_tokens None = LMCache's 2 × block - 1, resolved by ObjectMapper), Sharding (TP checks), StateMode (steps default for hybrid, per-request otherwise), StateLayout (separate default for hybrid, combined otherwise), Geometry::hybrid_layout (vLLM block size, recurrent page bytes per chunk object; chunk not a whole number of blocks is an error)
crates/kvtrace/src/objects.rs    ObjectMapper: request chunks → KvObject (obj_id, size, rank, kind, chunk_index); lookup_ids. obj_id = chunk<<16 | slot<<12 | rank: slot 0 = the chunk's object (combined layout: KV and recurrent pages, one size whether or not it holds a snapshot), slot 1 = separate state object, written at snapshot chunks. `objects_with(chunks, Prefill)` places snapshots at scheduler-step ends (`StateMode::Steps`, budget `Geometry::max_num_batched_tokens`)
crates/kvtrace/src/mooncake.rs   Mooncake JSON lines → request trace (full chunks only, any even chunk length, chunk_id)
crates/kvtrace/src/bailian.rs    Qwen-Bailian JSON lines → request trace (dense prefix-keyed chunk ids, session_id from parent_chat_id)
crates/kvtrace/src/freeinference.rs  FreeInference agentic trace (a week's requests.parquet, CC BY 4.0) → request trace: sorted by (start_ms, session_id, step), req_id = index in that order, input_tokens = sum of role_tokens, chunk = last block id of each full group renumbered densely, chaining checked on every block and counted; subagent sessions own (default) or root via sessions.parquet
crates/kvtrace/src/lcp.rs        PrefixSim lcp block trace (harvardMadsys/2026_prefixcache, arXiv 2609.28870, CC BY 4.0) → request trace: header magic/version checked, n_req and n_block must match what is read; chunk k = block id 16(k+1) (not renumbered), min(n_blocks/16, input_length/256) chunks; sorted by start_time_us (ties file order), timestamp = (start − min start) × 1000 + epoch_ns; optional window [start, end) on that offset; chunk chaining counted; zstd read directly with `lcp-zstd` (detected by frame magic)
crates/kvtrace/src/lmcache_agentic.rs  LMCache agentic dataset (data/*.parquet, CC BY 4.0, revision 6e043b9) → request trace (feature `lmcache-agentic`): each row's `input` messages rendered with a named chat template (minijinja set up as transformers' apply_chat_template, add_generation_prompt=True) and tokenized with a named tokenizer.json; chunk ids = chained SHA-256 over full chunks' token ids, densely renumbered; prefix check per session (data, response_not_in_input, template_rewrite, tokenization; listed only where full chunks differ, response_not_in_input also counted for every request); timestamps synthesized (`Timing::Sequential` = offset + cumulative pre_gap, default; `Timing::OpenLoop` with `LatencyModel`), then sorted; session turns = contiguous rows in file order
crates/kvtrace/src/source.rs     Converter input checks (regular, uncompressed) and the hashing reader
crates/kvtrace/src/output.rs     plan_output / plan_new_output (no input file): output refusals, temp file + rename
crates/kvtrace/src/tiers.rs      Local tiers (docs/design/local-tiers.md): LruTier (insert-if-absent, pin set), GpuTier, TierCapacities (bytes → chunks, hybrid refused), Remote (chunk ids ever stored, shared by all instances), LocalTiers::serve(req, &mut Remote) (steps 2-8) → Served, Cluster (instances + one Remote + Router: steps 1-8); std only, no I/O
crates/kvtrace/src/router.rs     Router: round-robin, session (null → round-robin counter of its own), prefix (trie on chunk ids, never evicted); SplitMix64 and session_instance defined here so routing does not depend on platform or Rust version
crates/kvtrace/src/filter.rs     filter_to_parquet: version 1 request trace → Cluster → version 2 trace, streamed, plan_output; refuses version 2 input, hybrid, GPU < max_chunks, a nonzero capacity below one chunk, repeated chunk id; copies kvtrace.source.*/converter.*, writes kvtrace.filter.*; `cachesim kv tiers`
crates/kvtrace/src/hf.rs         Hugging Face config.json fetch + cache (feature `hf-fetch`, default on)
crates/kvtrace/tests/fixtures/   Mooncake and Qwen-Bailian traces, model configs (incl. DeepSeek-V3), a pyarrow-written request trace
crates/cachesim/src/lib.rs       Policy enums (SegcachePolicy, CuckooPolicy), Error, `pub use cachetrace as trace`, `pub use kvtrace`
crates/cachesim/src/kv.rs        expand_to_parquet: request trace + Geometry → object-level trace (KV simulation mode goes here)
crates/cachesim/src/annotate.rs  annotate_next_access(): two-pass next_access_vtime computation (backward over obj_id, then copy forward); `cachesim annotate`
crates/cachesim/src/oracle.rs    OracleCache with Belady/BeladySize policies
crates/cachesim/src/simulator.rs SimConfig/CuckooConfig, default_hash_power() (segcache power when --hash-power is not given), check_segcache_heap()/check_cuckoo_config() (refuse what the engine builders reject or panic on, as InvalidInput), CUCKOO_DEFAULT_MAX_DISPLACE (2) and CUCKOO_MAX_QUIET_DISPLACE (6: deeper prints a warning, each level about 3x slower on a full cache), simulate_segcache()/simulate_cuckoo()/simulate_oracle(), SimResult (hash_table_full: segcache HashTableInsertEx)
crates/cachesim/src/synth.rs     generate(): GenSpec (sequential or seeded zipf Pattern, one op, sizes by id) → object-level trace; `cachesim gen`
crates/cachesim/src/main.rs      CLI (clap): simulate, mrc, convert (incl. -f mooncake, bailian, freeinference, lmcache-agentic, lcp), annotate, info, kv expand, kv tiers, gen; GeometryArgs is shared by kv expand and kv tiers
crates/cachesim/tests/           api_paths.rs (old `cachesim::trace` paths); cli_convert.rs (incl. -f lmcache-agentic, -f lcp), cli_mrc.rs, cli_hash_power.rs, cli_cuckoo.rs and cli_kv_tiers.rs (run the binary; cli_kv_tiers has the zero-capacity control through kv expand); fixtures/ copies kvtrace fixtures used by kv.rs tests
```

## Architecture

### Engines

Each engine has its own config struct, simulation function, and policy enum:

| Engine | Config | Function | Policy enum | Backing crate |
|--------|--------|----------|-------------|---------------|
| segcache | `SimConfig` | `simulate_segcache()` | `SegcachePolicy` | `segcache` (crates.io) |
| cuckoo | `CuckooConfig` | `simulate_cuckoo()` | `CuckooPolicy` | `cuckoo-cache` (crates.io) |
| oracle | params only | `simulate_oracle()` | `OraclePolicy` | in-tree `oracle.rs` |

### Adding a new engine

1. Add dependency to `crates/cachesim/Cargo.toml`
2. Add policy enum + `From` impl in `crates/cachesim/src/lib.rs`; add error variant to `Error`
3. Add config struct + `simulate_*()` function in `simulator.rs`
4. Add `Engine` variant, CLI arg enum, and a match arm in `run_engine()` in `main.rs` (`simulate` and `mrc` both call it)
5. Add tests in `simulator.rs`

### Simulation model

- **Read** (GET): lookup, demand-fetch on miss
- **Write** (SET): unconditional insert
- **Delete**: remove from cache
- Objects exceeding `max_obj_size` or with size 0 are skipped
- TTL uses wall-clock time (not trace timestamps)

### Trace format

Parquet with ZSTD compression. Core columns: `timestamp` (ns), `obj_id` (u64), `obj_size` (u32), `next_access_vtime` (i64). Optional: `op` (u8), `ttl` (i32), `key_size` and `value_size` (u32, null = unknown, 0 = length zero). `TraceReader::open` requires `timestamp`, `obj_id`, `obj_size` and refuses a column with the wrong type; nulls in the four core columns are read errors. `obj_size` is the size as the source defines it, not always key + value (the published Meta libCacheSim binaries hold the value alone; `kv expand` objects have no key), so never derive a missing part by subtraction. Size rule, in `TraceEntry::check_sizes`, enforced by `TraceWriter::write` and the reader: both set → `key_size + value_size == obj_size` (as u64); one set → not above `obj_size`. `TraceEntry` is `#[non_exhaustive]`: build it with `TraceEntry::new` and assign fields. Importer rules for the two columns are in README's Sizes section; cache-trace CSV value 0 is null except on storing ops, because the source records 0 for a miss. Import from libCacheSim binary, pelikan-io/cache-trace CSV or Meta key-value CSV via `convert`.

KV-cache request traces (kvtrace): one row per request with `chunks` list<u64> of full-chunk ids (< 2^48, enforced by the writer); rows in non-decreasing `timestamp` order (writer and reader enforce it, so consumers can stream); `chunk_tokens` and `max_chunks` are file metadata (`RequestReader::max_chunks()` scans the column when a file lacks the key); no object sizes; only `session_id` may be null (the reader rejects other nulls). Version 1 is unfiltered. Version 2 (`RequestWriter::create_filtered`) is filtered through the local tiers: `chunks` is the suffix after the first `local_chunks` prompt chunks, with non-null u32 columns `local_chunks`, `gpu_skip_chunks`, `instance` and `kvtrace.tiers.*` metadata (`TiersMetadata`); a consumer that needs whole prompts must check `RequestReader::version()`, and `kv expand` refuses a geometry that sizes objects differently from the recorded one. `TiersGeometry` refuses recurrent state in both directions. `Request` is `#[non_exhaustive]`: build it with `Request::new`. `convert -f mooncake` writes a version 1 file; `kv tiers` filters a version 1 file into a version 2 file; `kv expand` maps either to object rows with a model geometry. `ObjectMapper` lists the objects a request writes; reuse rules (a chunk counts only if present on every storing rank; hybrid: resume only at a chunk whose state is present on every rank) and the store's write rule (SET vs insert-if-absent) belong to consumers. Dense, MLA and hybrid geometry follow the source of vLLM v0.31.0 and LMCache v0.5.5 (multiprocess server); the hybrid sizes come from reading that source, not from running LMCache, and the docs say so. What is not modelled for hybrid models (other requests in a step, remote-store hits in `kv expand`, null-block state objects at two or more blocks per chunk, decode-completed chunks, FlashInfer's split blocks, other vLLM modes) is listed in the `objects` module docs and README "Hybrid models". Parquet's `snap` feature is on so files from pyarrow (snappy by default) open.

## Conventions

- Run `cargo fmt` before committing
- `cargo clippy --workspace --all-targets -- -D warnings` must be clean (and the `--no-default-features` forms above)
- Keep README.md in sync with code changes (CLI options, engines, architecture)
- Policy enums in `lib.rs` mirror upstream crate policies with `From` conversions
- Errors use `thiserror` with `#[from]` for automatic conversion; one `Error` per crate. A new `cachetrace::Error` or `kvtrace::Error` variant needs a matching arm in the `From` impls in `crates/cachesim/src/lib.rs`
- Tests use synthetic Parquet traces via `write_synthetic_trace()` helper in `simulator::tests`
- Do not include `claude.ai` session links in commits or PRs
