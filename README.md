# cachesim

A cache trace simulator for [cache-rs](https://github.com/pelikan-io/cache-rs)
crates, with a trace format inspired by
[libCacheSim](https://github.com/cacheMon/libCacheSim).

## Overview

cachesim replays recorded cache workload traces against cache implementations
from the cache-rs project —
[segcache](https://github.com/pelikan-io/cache-rs/tree/main/crates/segcache)
(segment-structured) and
[cuckoo-cache](https://github.com/pelikan-io/cache-rs/tree/main/crates/cuckoo)
(cuckoo-hashing with fixed-size item slots) — and reports hit/miss statistics.
It also includes oracle (offline-optimal) eviction policies — Belady and
BeladySize — as theoretical baselines.

Traces are stored on disk as [Parquet](https://parquet.apache.org/) files, and
cachesim can import libCacheSim's binary trace formats,
[pelikan-io/cache-trace](https://github.com/pelikan-io/cache-trace) CSV files,
Meta's key-value cache trace CSV files, and the public
[Mooncake](https://github.com/kvcache-ai/Mooncake) and
[Qwen-Bailian](https://github.com/alibaba-edu/qwen-bailian-usagetraces-anon)
LLM serving traces and the
[FreeInference agentic trace](https://huggingface.co/datasets/harvardMadsys/freeinference_agentic_trace)
and the [LMCache agentic dataset](https://huggingface.co/datasets/sammshen/lmcache-agentic-traces)
and PrefixSim's `lcp` block traces, such as the Chutes and FreeInference
traces of [harvardMadsys/2026_prefixcache](https://huggingface.co/datasets/harvardMadsys/2026_prefixcache)
(as KV-cache request traces, which `cachesim kv expand`
turns into object traces for a given model).

## Data Format

### Parquet Schema

Each row in a trace file represents a single cache request:

| Column             | Arrow Type | Nullable | Description                                       |
|--------------------|------------|----------|---------------------------------------------------|
| `timestamp`        | `Timestamp(ns, UTC)` | no | Request time in **nanoseconds** since Unix epoch |
| `obj_id`           | `UInt64`   | no       | Object identifier                                  |
| `obj_size`         | `UInt32`   | no       | Object size in bytes, as the source defines it (see [Sizes](#sizes)) |
| `next_access_vtime`| `Int64`    | no       | Virtual time of the next access (`-1` = no reuse)  |
| `op`               | `UInt8`    | yes      | Operation type (see below)                         |
| `ttl`              | `Int32`    | yes      | Time-to-live in seconds                            |
| `key_size`         | `UInt32`   | yes      | Key length in bytes; null when unknown             |
| `value_size`       | `UInt32`   | yes      | Value length in bytes; null when unknown           |

Parquet files are compressed with ZSTD by default.

The first four columns correspond directly to libCacheSim's **oracleGeneral**
binary format. `op` and `ttl` are extension columns that support richer trace
data (e.g. the **oracleGeneralOpNs** format). `key_size` and `value_size` hold
the key and value lengths when the source records them, for a replay tool that
makes its own keys and needs the value length. A file without them (one
written before they existed) reads them as null.

### Sizes

- `obj_size` is the object's size as the source defines it. The CSV importers
  write key + value. A libCacheSim binary trace keeps its own meaning: the
  published Twitter files hold key + value, and the published Meta key-value
  files hold the value alone. `kv expand` writes the object's bytes, with no
  key.
- `key_size` and `value_size` are lengths in bytes. Null means unknown; 0
  means a length of zero. Either may be null without the other.
- The size rule: when both are set, `key_size + value_size` (summed as a
  64-bit integer) equals `obj_size`; when one is set, it is not larger than
  `obj_size`. The writer refuses a row that breaks it, and reading such a row
  fails with an error naming the row's `obj_id` and the three values.
- Do not compute a missing part by subtracting the other from `obj_size`,
  because `obj_size` may not include the key.
- A consumer that finds `value_size` null may use `obj_size` as an
  approximation of the value length, and should say that it does.

What each source writes:

| Source | `key_size` | `value_size` |
|--------|------------|--------------|
| cache-trace CSV | as recorded | as recorded when not 0; a 0 is 0 for `set`, `add`, `replace`, `cas`, `append` and `prepend` and null for every other op, because the source records 0 for a miss |
| Meta key-value CSV | as recorded | `size` as recorded, or filled from another row of the key as `obj_size` is; null for a key that never has a size |
| libCacheSim binary | null | null |
| `cachesim gen` | null | null |
| `cachesim kv expand` | null | `obj_size` |
| `cachesim annotate` | copied | copied |

Both CSV importers fail when `key_size + value_size` is larger than
`u32::MAX`. The simulator charges `obj_size`; it uses `key_size` and
`value_size` only for the size-rule check.

Readers check a file against this schema:

- `timestamp`, `obj_id` and `obj_size` must be present. A missing
  `next_access_vtime` reads as `-1`, and a missing `op`, `ttl`, `key_size` or
  `value_size` as null.
- A column named in the table must have the type shown (`timestamp` may carry
  any timezone, and the nullable columns may have the Arrow type `Null`,
  which reads as null). Otherwise opening the file fails with an error naming the
  column, the type found and the type expected.
- A null in `timestamp`, `obj_id`, `obj_size` or `next_access_vtime` fails the
  read with an error naming the column.
- A row that breaks the size rule (see [Sizes](#sizes)) fails the read.
- Columns that are not in the table are ignored by `simulate` and `info`.
  `annotate` refuses a file that has one, because it cannot write it to the
  output.

### Operation Types

The `op` column uses the same integer encoding as libCacheSim's `req_op_e`:

| Value | Name      | Category |
|-------|-----------|----------|
| 0     | NOP       | read     |
| 1     | GET       | read     |
| 2     | GETS      | read     |
| 3     | SET       | write    |
| 4     | ADD       | write    |
| 5     | CAS       | write    |
| 6     | REPLACE   | write    |
| 7     | APPEND    | write    |
| 8     | PREPEND   | write    |
| 9     | DELETE    | delete   |
| 10    | INCR      | write    |
| 11    | DECR      | write    |
| 12    | READ      | read     |
| 13    | WRITE     | write    |
| 14    | UPDATE    | write    |

When the `op` column is absent or null, every request is treated as a **GET**
(read with demand-fetch on miss).

### libCacheSim Binary Formats

cachesim can import these packed little-endian binary formats via
`cachesim convert`:

**oracleGeneral** (24 bytes/record, no header):

```text
offset  size  type     field
─────────────────────────────────
 0      4     u32      timestamp (seconds)
 4      8     u64      obj_id
12      4     u32      obj_size
16      8     i64      next_access_vtime
```

**oracleGeneralOpNs** (27 bytes/record, no header):

```text
offset  size  type     field
─────────────────────────────────
 0      4     u32      timestamp (seconds)
 4      8     u64      obj_id
12      4     u32      obj_size
16      1     u8       op
17      2     u16      namespace (not stored)
19      8     i64      next_access_vtime
```

During import, the u32-second timestamps are widened to u64 nanoseconds.

### pelikan-io/cache-trace CSV

cachesim can also import
[pelikan-io/cache-trace](https://github.com/pelikan-io/cache-trace) CSV files
(Twitter production Memcache traces). Files with a `.zst` extension are
decompressed automatically.

CSV columns (no header row):

```
timestamp,key,key_size,value_size,client_id,operation,ttl
```

Field mapping during import:

| CSV field     | Parquet column       | Transformation                              |
|---------------|----------------------|---------------------------------------------|
| `timestamp`   | `timestamp`          | seconds -> nanoseconds (`* 1_000_000_000`)  |
| `key`         | `obj_id`             | deterministic hash (ahash, fixed seed)      |
| `key_size`    | `key_size`, `obj_size` | as recorded; `obj_size = key_size + value_size`, past `u32::MAX` is an error |
| `value_size`  | `value_size`, `obj_size` | as recorded when not 0; 0 -> 0 on `set`, `add`, `replace`, `cas`, `append`, `prepend`, null on other ops |
| `client_id`   | —                    | not stored                                  |
| `operation`   | `op`                 | string -> `req_op_e` integer                |
| `ttl`         | `ttl`                | 0 -> null, >0 -> Some                       |
| —             | `next_access_vtime`  | set to `-1` (not available in CSV)          |

The oracle engine needs `next_access_vtime`. Run `cachesim annotate` on a
trace converted from CSV before simulating it with the oracle engine.

### Meta key-value cache trace CSV

cachesim imports the 202401 release of the key-value cache traces Meta
publishes for
[CacheLib](https://cachelib.org/docs/Cache_Library_User_Guides/Cachebench_FB_HW_eval/)
(`kvcache_traces_*.csv`). Files with a `.zst` extension are decompressed
automatically. The 202206 release has other columns and is rejected.

CSV columns, after a header row:

```
op_time,key,key_size,op,op_count,size,cache_hits,ttl,usecase,sub_usecase
```

A row stands for `op_count` requests to one key in one second, and is
written as `op_count` rows with the same timestamp.

| CSV field     | Parquet column       | Transformation                                   |
|---------------|----------------------|--------------------------------------------------|
| `op_time`     | `timestamp`          | seconds -> nanoseconds (`* 1_000_000_000`); negative or past i64 ns is an error |
| `key`         | `obj_id`             | the 16-digit hex value; other keys hashed (ahash, fixed seed) |
| `key_size`    | `key_size`, `obj_size` | as recorded; `obj_size = key_size + size`, past `u32::MAX` is an error |
| `op`          | `op`                 | `GET`, `GET_LEASE` -> GET; `SET`, `SET_LEASE` -> SET; `DELETE` -> DELETE |
| `op_count`    | —                    | number of rows written                           |
| `size`        | `value_size`, `obj_size` | 0 -> the key's size, see below; null when the key never has one |
| `cache_hits`  | —                    | not stored                                       |
| `ttl`         | `ttl`                | 0 -> null, >0 -> Some                            |
| `usecase`, `sub_usecase` | —         | not stored                                       |
| —             | `next_access_vtime`  | set to `-1` (not available in CSV); run `cachesim annotate` before the oracle engine |

A GET miss and every DELETE record `size` 0. Any row with `size` 0, whatever
its op, takes the key's value size from its most recent row with a size, or,
when there is none yet, from the first row after it with one. A key that
never has a size has a null `value_size`, and its `obj_size` is `key_size`.
All `op_count` copies of a row get the same values. The importer reads
the input twice to do this, so the input must be a regular file, not a pipe.
It holds one map entry per key with a size.

Day 1 of the release (`kvcache_traces_1.csv`) has 154,604,153 rows
standing for 281,577,413 requests to 19,087,078 keys over 86,520 s, and
35,079,591 size-0 GET and GET_LEASE rows. 2,335,801 keys (12.2%) never
have a size; they take 10,465,374 requests (3.7%), 8,674,087 of them GET
misses.

### Mooncake traces and KV-cache request traces

KV-cache traces have two levels:

1. A request trace (crate `kvtrace`): one row per inference request, listing
   the ids of the request's full prefix chunks (in a version 2 file, the
   ones after the local tiers' hit). It does not depend on a model.
2. An object-level trace in the format above: one row per KV-cache object a
   request writes, sized for one model geometry (sizes, tensor parallelism,
   recurrent-state placement), as an LLM serving engine with an external KV
   store (LMCache-style) would look them up and store them.

Dense, MLA and hybrid (linear-attention) geometry follows the source of
vLLM v0.31.0 and LMCache v0.5.5, with the citations below. The hybrid sizes
were worked out by reading that source; nobody has run LMCache to check
them. What is not modelled for hybrid models is listed under "Hybrid
models" below.

`cachesim convert -f mooncake` makes the first from a Mooncake trace,
`cachesim convert -f bailian` from a Qwen-Bailian trace, and
`cachesim convert -f freeinference` from a week of the FreeInference agentic
trace, `cachesim convert -f lmcache-agentic` from the LMCache agentic
dataset, and `cachesim convert -f lcp` from a PrefixSim `lcp` block trace;
`cachesim kv expand` makes the second from the first. Between the two,
`cachesim kv tiers` can filter a request trace through the serving engines'
local cache tiers, leaving the requests as they reach the remote store.

CLI change: `convert -f mooncake` used to write the object-level trace
directly and took the model options (`--model`, `--model-config`,
`--kv-bytes-per-token`, `--tp`, `--state-mode`, ...). It now writes a request
trace and takes only `--chunk-tokens`; the model options moved to
`cachesim kv expand`; giving one of them to `convert` is an error that says
so. `simulate` and `info` refuse a request trace.

`expand(convert(x))` differs from the old direct conversion in these ways:

- Rows of partial chunks are dropped (only full chunks are kept).
- Hybrid models are sized to LMCache's layout (see "Hybrid models" below),
  which the direct conversion did not do, and need a chunk length that is a
  whole number of vLLM blocks.
- `next_access_vtime` is renumbered for the new row sequence and ids.

On the public Mooncake conversation trace, with Qwen3-8B at TP 1 and
DeepSeek-V3 at TP 8, the expanded rows equal the old rows with these
changes applied.

#### Converting a Mooncake trace

A Mooncake trace (FAST '25) is JSON lines, one request per line:

```json
{"timestamp": 27482, "input_length": 6955, "output_length": 52, "hash_ids": [46, 47, 48]}
```

`timestamp` is in milliseconds. Each `hash_ids` entry names one 512-token
prompt block; equal ids mean equal prefix content. The prompt is cut into
chunks of `--chunk-tokens` tokens (default 256, as in LMCache v0.5.5),
whether or not the length divides 512. For a request whose blocks hold `T`
tokens in total (below), chunk `j` exists when `(j + 1) * C <= T`, with `C`
the chunk length. Its last token is `e = (j + 1) * C - 1` and its id is
`h[e / 512] << 8 | (e % 512) / gcd(C, 512)`, where `h` is the request's
`hash_ids`; for a `C` that divides 512 that is `h << 8 | c` for sub-chunk `c`
of block `h`. An odd `C` is refused, because the id has room for 256 offsets
per block. Only full chunks are kept, as
LMCache does by default (`save_unfull_chunk = False`). Every block but the
last holds 512 tokens; the last holds `input_length - 512 * (n - 1)`, clamped
to 1..512, because `input_length` and `hash_ids` can disagree:

- `input_length > 512 * n`: the last block is taken as full. Counted as
  `kvtrace.converter.input_beyond_blocks`.
- `input_length < 512 * (n - 1) + 1`: the last block is taken as 1 token and
  has no full chunk. Counted as `kvtrace.converter.input_short_of_blocks`.

Both counts are also printed on stderr. `input_tokens` keeps `input_length`
as given.

One token prefix can get two chunk ids. A hash id covers a whole block, so a
partial last block and the full block that later extends it have different
ids even when their first tokens agree. Every full sub-chunk of a partial
last block is keyed on that partial block's id; a later request with the
same prefix that holds the block in full reads the same token positions
under the full block's id. A store keyed on the token prefix (as LMCache's
is) would hit there, so the converted trace undercounts prefix reuse. The
trace cannot show whether the tokens agree, so the count is an upper bound.
At 256 tokens per chunk only sub-chunk 0 of such a block is full, and the
later full-chunk reads affected are: conversation 14,844 of 559,542 (2.7%),
toolagent 21,254 of 782,217 (2.7%), synthetic 3,001 of 237,347 (1.3%).
Smaller chunks give more affected sub-chunks per block.

At a length that does not divide 512 (such as 544) a chunk is keyed on the
block holding its last token. The trace shows sharing only in 512-token
steps, so a chunk whose last token lies in a block that two requests do not
share misses even when the tokens up to the chunk's end agree, and reuse is
undercounted. No figure is given for these lengths. The converter also
checks, while reading, that each block id has one predecessor and one
position in `hash_ids`, so a block id determines the blocks before it; it
holds on the three public traces. It keeps one entry per distinct block id
and fails naming the line when an id appears with a different predecessor
or position. At a length that divides 512 nothing is checked.

The input must be an uncompressed regular file: directories, pipes and
`.zst`/`.zstd`/`.gz` files (any letter case) are rejected; decompress first.

#### Converting a Qwen-Bailian trace

The Qwen-Bailian usage traces (alibaba-edu/qwen-bailian-usagetraces-anon) are
JSON lines, one request per line:

```json
{"chat_id": 7, "parent_chat_id": 2, "timestamp": 61.25, "input_length": 791, "output_length": 532, "type": "text", "turn": 2, "hash_ids": [0, 1, 2]}
```

`timestamp` is in seconds from the start of the trace, and each `hash_ids`
entry names one 16-token prompt block. `type` and `turn` are not carried
into the request trace.

Chunk ids are keyed on the whole prefix. In `qwen_traceA` and `qwen_traceB`
a hash id names one block's content alone: the same id follows different
blocks in different requests, so equal ids do not imply an equal prefix. The
converter gives each distinct pair (id of the previous chunk, the chunk's
block ids) the next id from 0, in order of first appearance. Two requests
share a chunk id exactly when their block ids agree from the start of the
prompt through the end of that chunk. In `qwen_coder` and `qwen_thinking`
the ids are already prefix-chained, and this rule gives the same sharing as
keying a chunk on its last block id.

A chunk is `--chunk-tokens / 16` consecutive blocks (default 256 tokens);
`--chunk-tokens` must be a multiple of 16. Only full chunks are kept, and the
last block's length is clamped and counted as for Mooncake
(`input_beyond_blocks`, `input_short_of_blocks`). A full chunk holds only
full blocks, so the Mooncake case of one prefix with two chunk ids does not
arise.

`session_id` is the `req_id` of the first request of the request's
`parent_chat_id` chain, so the turns of one conversation share it. A parent
that is not an earlier line of the file starts a new session at the request
that names it (`kvtrace.converter.parent_missing`), and a repeated `chat_id`
is an error. `qwen_traceB` has no `parent_chat_id` links, so each of its
requests is its own session.

#### Converting the FreeInference agentic trace

The [FreeInference agentic trace](https://huggingface.co/datasets/harvardMadsys/freeinference_agentic_trace)
(CC BY 4.0) holds weeks of coding-agent sessions, described in W. Nixon,
M. Tian, Y. Zheng, H. S. Gunawi and J. Yang, "A Large-Scale Characterization
of Human-Driven Agentic Workloads", [arXiv 2612.11778](https://arxiv.org/abs/2612.11778).
Cite the paper if you use the converted traces. Each week has
`release/<week>/processed/requests.parquet`, one row per LLM request, and
`sessions.parquet` beside it. The converter reads one week's
`requests.parquet`:

```bash
cachesim convert -f freeinference \
    -i release/2026-06-07_2026-06-13/processed/requests.parquet \
    -o freeinference-2026-06-07.parquet
```

| Request trace column | From |
|----------------------|------|
| `timestamp`     | `start_ms` × 10^6 ns |
| `req_id`        | the row's index after sorting by `start_ms`, then `session_id`, then `step` (the file is ordered by session and step, not by arrival) |
| `input_tokens`  | sum of the `role_tokens` fields, the input's o200k tokens (not `prompt_tokens`, which is the provider's tokenizer) |
| `output_tokens` | `completion_tokens`; null is written as 0 and counted |
| `chunks`        | the last block id of each full group of `--chunk-tokens / 16` `block_ids`, renumbered densely in order of first appearance |
| `session_id`    | dense id per `session_id`, in order of its first request |

`block_ids` are week-local ids of 16-token blocks, equal exactly when the
blocks' chained prefix hashes are equal, so the last block id of a chunk
names the chunk's whole prefix. The converter checks this on every block
and counts the occurrences that break it in the footer: an id at a second
position (`chain_position_conflicts`), an id after a different id than
before (`chain_parent_conflicts`), and an id repeated in one request
(`blocks_repeated_in_request`); `chaining_violations` is the sum of the
first two. All are 0 in weeks 2026-06-07 and 2026-06-28. Only full chunks
are kept, as for Mooncake and Qwen-Bailian. Rows whose `role_tokens` sum is
not `16 × len(block_ids)` plus a partial block of 0 to 15 tokens are counted
(`input_not_matching_blocks`; 0 in both weeks). A null `session_id`,
`step`, `start_ms` or `block_ids`, or a repeated `(session_id, step)`, is an
error.

Subagent sessions (a `parent_session_id` in `sessions.parquet`) keep their
own session id by default. `--subagent-sessions root` gives them the id of
the top-level session their parent chain leads to, so a session router
keeps a subagent with the session that spawned it; it needs
`sessions.parquet`, which is read from beside the input or from
`--sessions <PATH>`. When `sessions.parquet` is found it is also used to
count subagent and SWE-Bench (harness `eval:swe-bench`) sessions and their
requests (`kvtrace.converter.subagent_*`, `swe_bench_*`). Every row is
written either way. The paper's published tallies cover top-level sessions
only and count SWE-Bench separately, so drop both before comparing a
converted week with them.

Block ids are local to a week: convert each week to its own file and do not
concatenate them. The footer records the source file's SHA-256 (and the
sessions file's, when read), the dataset URL, license and attribution
(`kvtrace.source.url`, `.license`, `.attribution`), and the converter's
counts. The converter holds the whole week in memory to sort it: on the
185 MB week 2026-06-28 it peaked at 1.1 GB.

#### Converting PrefixSim lcp traces (2026_prefixcache)

[harvardMadsys/2026_prefixcache](https://huggingface.co/datasets/harvardMadsys/2026_prefixcache)
(CC BY 4.0) accompanies Y. Liu, M. Yu and J. Yang, "When Fancy Eviction
Fails: Rethinking Cache Replacement For LLM Prefix Reuse",
[arXiv 2609.28870](https://arxiv.org/abs/2609.28870); cite the paper if you
use the converted traces. It has two block-level traces in the `lcp` format
of [PrefixSim](https://github.com/cacheMon/PrefixSim)
([`doc/lcp_format.md`](https://github.com/cacheMon/PrefixSim/blob/main/doc/lcp_format.md)):
`chutes.lcp.zst` (human chat and roleplay, agentic sessions and API calls
on the Chutes service, 2026-03-10 to 07-19, 130.9 days) and
`freeinference.lcp.zst` (the FreeInference gateway, 2026-07-11 to 07-17).
The converter reads the files itself and runs no PrefixSim code. A
zstd-compressed file is read directly with the feature `lcp-zstd` (on by
default; recognised by the zstd frame magic, not the name); without it,
decompress the file first.

```bash
cachesim convert -f lcp -i chutes.lcp.zst -o chutes.parquet
# Days 30 to 37 of chutes only, timestamps from 2026-03-10T00:00:00Z
cachesim convert -f lcp -i chutes.lcp.zst -o chutes-d30.parquet \
    --window-start 30d --window-end 37d --epoch-ns 1773100800000000000
```

| Request trace column | From |
|----------------------|------|
| `timestamp`     | (`start_time_us` − the smallest `start_time_us` in the file) × 1000 ns + `--epoch-ns` [default: 0] |
| `req_id`        | the index after sorting by `start_time_us`, ties in file order (the file is ordered by `complete_time_us`), among the requests written |
| `input_tokens`  | `input_length` |
| `output_tokens` | `output_length`; −1 (not recorded) is written as 0 and counted |
| `chunks`        | the id of every `--chunk-tokens / 16`-th block (default 256 tokens: blocks 16, 32, …), min(`n_blocks` / 16, `input_length` / 256) of them, each division rounded down |
| `session_id`    | `session_id`; 0 (none) is written as null |

Block ids in an lcp file are prefix-interned and dense (1 to
`n_unique_block`): two entries share an id exactly when the block and its
whole prefix are identical, so a chunk's last block id names the chunk's
whole prefix. The ids are kept as they are, not renumbered; one of 2^48 or
more is an error. A prompt's last block may be partial (`n_blocks` =
⌈`input_length` / 16⌉), hence the `input_length` cap: a 250-token prompt
has 16 blocks but no full 256-token chunk. The converter checks the
chaining on the chunk ids over the whole file and counts chunk ids seen
after two different parent chunk ids (`chain_parent_conflicts`) or at two
positions (`chain_position_conflicts`), and new block ids that are not one
above the largest so far (`block_density_violations`). A file whose header
`n_req` or `n_block` differs from what was read, or that ends inside a
record, is an error; the header's `n_session` and `n_unique_block` are
recorded beside the counted values.

Times in an lcp file are microseconds from the source's own origin, which is
not the start of the trace (freeinference's first arrival is at about 170
days), and the file does not record the calendar date. The converter
subtracts the smallest `start_time_us` and adds `--epoch-ns`.
`--window-start` and `--window-end` (a whole number with a unit `us`, `ms`,
`s`, `m`, `h` or `d`; no unit means seconds) keep the requests whose offset
from that first arrival is in `[start, end)`. The timestamps keep the same
origin, so a window does not start at the epoch.

What is lost: `complete_time_us` (a request's blocks become reusable at its
completion in PrefixSim; here every request is instantaneous),
`user_id`, `turn`, `type_id`, `chat_id`, `parent_chat_id`,
`session_next_req`, each block's `next_access_delta`, and each prompt's
partial last chunk.

The footer records the source file's SHA-256 (of the file as given), the
dataset URL, license and attribution, the header's stats
(`kvtrace.source.n_req`, `.n_block`, `.n_unique_block`, `.n_session`,
`.n_user`, `.max_blocks_per_req`), the origin, epoch and window, and the
counts. On the published files (256-token chunks, no window):

| | `chutes.lcp.zst` | `freeinference.lcp.zst` |
|---|---:|---:|
| SHA-256 | `da57f89c…bd99970b` | `39f75bbb…aa5d1f7` |
| requests (= `n_req`) | 515,817 | 327,548 |
| block entries (= `n_block`) | 603,642,254 | 656,240,179 |
| sessions (= `n_session`) | 402,221 | 222,934 |
| largest block id (= `n_unique_block`) | 139,518,804 | 39,578,367 |
| full chunks | 37,465,450 | 40,844,367 |
| distinct chunks | 8,686,183 | 2,445,045 |
| requests without a full chunk | 43,430 | 43,590 |
| chunk counts capped by `input_length` | 29,450 | 19,753 |
| `output_length` −1 | 12,268 | 0 |
| requests out of arrival order in the file | 165,653 | 71,229 |
| chaining conflicts, density violations | 0, 0 | 0, 0 |
| span | 130.9 days | 7.0 days |
| time, peak memory | 1 min 54 s, 1.0 GB | 42 s, 0.7 GB |

The converter holds the requests and their chunk ids in memory to sort
them.

#### Converting the LMCache agentic dataset

The [LMCache Agentic Dataset Collection](https://huggingface.co/datasets/sammshen/lmcache-agentic-traces)
(CC BY 4.0; revision `6e043b9e89865df3aec19fd5679286b683bfd70e`) holds
multi-turn agent sessions from SWE-bench Verified, GAIA and WildClaw, and
is the workload of ZipBack ([arXiv 2612.34404](https://arxiv.org/abs/2612.34404)).
Each row is one LLM request: `session_id`, `model`, `input` (the whole
OpenAI-format message list so far), `pre_gap` (seconds from the previous
response's last token to this request) and `output_length`. There are no
timestamps, token counts or block hashes, so the converter renders each
`input` with a chat template, tokenizes it, and assigns timestamps itself.
It needs the feature `lmcache-agentic` (on by default), and runs nothing from
the dataset.

```bash
# The five data/train-*.parquet files, and Qwen3-14B's tokenizer at a fixed
# revision (tokenizer.json and tokenizer_config.json, which holds the
# chat template).
cachesim convert -f lmcache-agentic -i lmcache-agentic-traces/data \
    -o swebench.parquet --source swebench --chunk-tokens 256 \
    --tokenizer Qwen3-14B/tokenizer.json \
    --tokenizer-name Qwen/Qwen3-14B \
    --tokenizer-revision 40c069824f4251a91eefaf281ebe4c544efd3e18
```

`-i` is a parquet file or a directory, whose `*.parquet` files are read in
name order. A session's turns are its rows in file order, so a session whose
rows are not contiguous is an error.

| Request trace column | From |
|----------------------|------|
| `timestamp`     | assigned (below) |
| `req_id`        | the request's index after sorting by timestamp, then session, then turn |
| `input_tokens`  | tokens of `input` rendered with the chat template (`add_generation_prompt=True`, no tools) and tokenized without added special tokens |
| `output_tokens` | `output_length` |
| `chunks`        | one id per full chunk of `--chunk-tokens` tokens: a SHA-256 chained over the chunk's and all earlier chunks' token ids, renumbered densely in order of first appearance |
| `session_id`    | the session's index among the written sessions, in file order |

Rendering follows `transformers`' `apply_chat_template`: Jinja with
`trim_blocks` and `lstrip_blocks` (minijinja with Python string methods),
`tools` and `documents` given as None, `bos_token`/`eos_token` from
`tokenizer_config.json`, and `tojson` as `json.dumps` with its
`ensure_ascii` (default false), `indent`, `separators` and `sort_keys`
arguments, floats written as Python's `repr`. Unlike Python, `tojson`
refuses a value nested deeper than 128 and an `indent` above 64 (an error,
not a crash), and accepts only a non-negative integer `indent`. With
`sort_keys`, keys are sorted as Python sorts them: strings as text, numbers
(and booleans, as 0 and 1) by value, and keys of both kinds, or `None` beside
another key, are an error. `--chat-template <PATH>` takes another
`tokenizer_config.json` or a file holding a template; `--chat-template-name`
and `--chat-template-revision` default to the tokenizer's. Null message fields are left out of the message.

A tool call's `function.arguments` is passed to the template as the
dataset's JSON string, as `transformers` does. vLLM (v0.31.0,
`chat_utils.py`) parses the string into an object before rendering. Qwen3's
template writes a string argument unquoted and unchanged, and an object with
`tojson` (as `json.dumps`), so the two renderings differ where the
dataset's JSON is not formatted as `json.dumps` writes it (`[60,150]`
against `[60, 150]`): of 128 sampled Sonnet rows, 86 would tokenize
differently. Separately, a template that applies `tojson` to the arguments
whatever their type writes a quoted string here and an object in vLLM. The
token counts and chunks here are `transformers`' rendering, not vLLM's. On
revision `6e043b9` with Qwen3-14B's tokenizer and template, the token counts
of 1,167 SWE-bench rows (every 20th row) equal those of a separate Python
rendering (jinja2 3.1.6, tokenizers 0.22.1).

`--source` (repeatable) selects the sources written, by the `session_id`
text before the first `__`; every row is read and counted either way. The
converter prints, and the footer records, the rows and sessions read per
source beside the README's figures, which do not agree with each other or
with the files: on revision `6e043b9` it reads 24,880 rows (README: 24,881
iterations; the datasets-server `size` endpoint: 24,880) and 767 sessions
(README: 787 in total, 764 in its table): swebench 665 (README 669), gaia 94
(85), wildclaw 8 (10).

**Prefix check.** For each request after a session's first, the converter
checks that the previous request's chunks are a prefix of this one's and
lists each request where they are not, with session and turn, by kind:
`data` (the messages do not extend the previous request's),
`response_not_in_input` (they do, but the first new message is not the
previous request's response, so the previous rendering's generation prompt
`<|im_start|>assistant\n` is not followed by it; the test: this rendering
does not start with the previous one, does start with the previous messages
rendered without the generation prompt, and the first new message is not an
`assistant` message), `template_rewrite` (the previous messages rendered
without the generation prompt are not a prefix of this rendering: the
template rewrites earlier turns; or they are and the first new message is
an `assistant` message: the template does not repeat its generation prompt
before the response, as DeepSeek-R1-Distill's, whose generation prompt ends
in `<think>\n` and whose history turns do not have it) and `tokenization`
(the text extends, the tokens do not). The list is printed and kept in the
footer (`kvtrace.converter.prefix_exceptions`, JSON, the first 1,000), with
a count per kind. Qwen3's template drops the reasoning of assistant turns
before the last user query, so it rewrites a turn whose new messages add a
user query after an assistant turn that had reasoning and came after the
previous last query; in the SWE-bench rows, tool output is a `user` message
(MiniMax, DeepSeek) or follows the last query (Sonnet), and the check found
no such turn. SWE-bench on revision `6e043b9` at 256-token chunks: 22,691
requests checked, 12 `response_not_in_input` (two `user` messages in a row:
the agent dropped a response that failed its tool-call check), and none of
the other kinds.

The list holds only the requests whose full chunks differ, so the number
of `response_not_in_input` entries depends on `--chunk-tokens`: a request
without the previous response diverges right after the previous
generation prompt, which is usually in the dropped partial chunk. The
converter also counts every checked request whose messages extend the
previous request's but whose rendering does not continue the previous
rendering, generation prompt included, while the rendering without the
generation prompt is a prefix and the first new message is not an
`assistant` message (the `response_not_in_input` test), whatever
the chunks: it prints the count and records it as
`kvtrace.converter.response_not_in_input`. In the SWE-bench rows, 1,779 of
the 22,691 checked requests lack the previous response.

**Timestamps** (`--timing`); session `s` starts at `s × --session-interval`
seconds (default 0: all at 0), and the requests are sorted by timestamp
before writing:

- `session-sequential` (default): request `n` of a session is at request
  `n − 1`'s timestamp plus `pre_gap(n)`, rounded to the nanosecond, with no
  assumed latency, so consecutive requests of a session are exactly
  `pre_gap` apart. These are not wall-clock times: a replayer should start a
  session's next request that gap after the previous one finishes.
- `open-loop`: request `n` is at request `n − 1`'s timestamp plus an assumed
  latency for request `n − 1` plus `pre_gap(n)`. The latency is
  `--latency-fixed` seconds plus new input tokens over `--prefill-rate` plus
  output tokens over `--decode-rate` (tokens/s; 0 leaves the term out); new
  input tokens are those after the longest common token prefix with the
  session's previous request.

The footer names the tokenizer, the chat template, their revisions and
files' SHA-256 (`kvtrace.converter.tokenizer*`, `chat_template*`), the
dataset URL, revision, license and attribution (`kvtrace.source.*`), and the
timing option with its parameters (`kvtrace.converter.timing`,
`timing_rule`, `session_offset`, `latency_*`). Without
`--dataset-revision`, every input must be a file of revision `6e043b9` by
name and SHA-256 (`kvtrace.source.revision_checked`). `--threads` (default
4) render and tokenize in parallel; the SWE-bench conversion above took
about 2.5 minutes with 8 threads and holds every request's chunk hashes in
memory to sort them.

#### Request trace format

| Column          | Arrow Type             | Nullable | Description                                         |
|-----------------|------------------------|----------|-----------------------------------------------------|
| `timestamp`     | `Timestamp(ns, UTC)`   | no       | Request arrival in nanoseconds since Unix epoch     |
| `req_id`        | `UInt64`               | no       | Request id (Mooncake, Bailian: index among non-empty lines; FreeInference: index in arrival order; LMCache agentic: index after sorting by the assigned timestamps) |
| `input_tokens`  | `UInt32`               | no       | Prompt length as the source gives it                |
| `output_tokens` | `UInt32`               | no       | Generated tokens                                    |
| `chunks`        | `List<UInt64>`         | no       | Full prefix chunk ids, in prefix order; each < 2^48. Version 2: a suffix of the prompt's chunks |
| `session_id`    | `UInt64`               | yes      | Session id, for sources that need reconstruction    |
| `local_chunks`  | `UInt32`               | no       | Version 2 only: prompt chunks the local tiers served, before `chunks` |
| `gpu_skip_chunks` | `UInt32`             | no       | Version 2 only: chunks at the start of `chunks` the GPU holds |
| `instance`      | `UInt32`               | no       | Version 2 only: engine instance the request was routed to |

The converters write version 1. Version 2 is for a trace filtered through
the local cache tiers (`docs/design/local-tiers.md`): `chunks` holds the
chunks after the first `local_chunks` of the prompt (element `i` is prompt
chunk `local_chunks + i`; an empty list means the local tiers served every
full chunk), `input_tokens` still counts the whole prompt, and the three
extra columns are present. `gpu_skip_chunks` is at most the length of
`chunks` and `instance` is below `kvtrace.tiers.instances`; the writer and
the reader check both. The reader accepts versions 1 and 2, sets the three
fields to 0 for version 1, and refuses any other version, a version 2 file
missing one of the three columns or the `kvtrace.tiers.*` keys, a tier
column that is not `UInt32`, and a null in one. The version 1 writer
refuses a request with a nonzero tier field. A reader that knows only
version 1 refuses a version 2 file instead of reading the suffix as the
whole prompt.

Chunk ids must be below 2^48 because an object id packs the chunk id with a
key slot and a rank into 64 bits (`chunk << 16 | slot << 12 | rank`); the
writer rejects larger ids, and the reader rejects them with the file, row
and `req_id`. Only `session_id` may be null; the reader rejects nulls in any
other column or in a `chunks` item. Files from other Parquet writers can be
read if they are uncompressed or compressed with snappy (pyarrow's default)
or zstd. gzip, lz4 and brotli codecs are not built in: such a file opens
(the footer is not compressed) and fails at the first batch read, with a
Parquet "Disabled feature at compile time" error.

Rows are in arrival order: each `timestamp` is at least the previous row's.
The writer rejects a request earlier than the one before it, and the reader
rejects such a row with the file, row and `req_id`, so a consumer can replay
the trace while reading it. Both checks (order, and a row's chunk count
against `kvtrace.max_chunks`) run as each row is read, so a consumer gets
the error at the offending row, after the rows before it. `convert -f
mooncake` and `convert -f bailian` fail on an input that is out of timestamp
order; the three traces in kvcache-ai/Mooncake `FAST25-release/traces/`
(conversation, toolagent, synthetic) and the four Qwen-Bailian files are in
order.

Footer key-value metadata: `kvtrace.format` = `requests`, `kvtrace.version` =
`1` (or `2`), `kvtrace.chunk_tokens` (every chunk's length),
`kvtrace.max_chunks` (the most chunks in any request's `chunks` list),
`kvtrace.created`,
`kvtrace.source.*` (source format, file name, SHA-256, block length),
`kvtrace.converter.*` (chunk id rule, session rule, the counts above),
`kvtrace.requests`
and `kvtrace.chunks`. A version 2 file also has `kvtrace.tiers.*`: `duration`
(`zero`), `instances`, `router`, `router_seed`, `policy`,
`gpu_capacity_tokens`, `cpu_bytes`, `disk_bytes`, the derived `gpu_chunks`,
`cpu_chunks` and `disk_chunks`, and the geometry the filter used under
`geometry.*` (`model`, `model_revision` and `model_config_sha256` when known,
`kv_bytes_per_token`, `state_bytes_per_sequence`, `mla`, `kv_heads` when
known, `tp`, `state_mode`, `state_layout`, and the derived `ranks` and
`kv_bytes_per_token_per_rank`).

#### Filtering through local tiers (`cachesim kv tiers`)

`cachesim kv tiers` replays a version 1 request trace against the local
cache tiers of one or more engine instances and writes a version 2 trace of
what reaches the remote KV store. The model is specified in
`docs/design/local-tiers.md`, from the source of vLLM v0.31.0 and LMCache
v0.5.5: vLLM's GPU prefix cache, then LMCache's CPU tier and optional disk
tier, then the remote, which all instances share. Each instance has its own
local tiers.

Per request, after routing it to an instance:

- `local_chunks` (`L`) is the prefix the CPU tier, then the disk tier,
  holds; the remote is not asked about those chunks, and `chunks` holds the
  rest of the prompt's full chunks.
- `gpu_skip_chunks` (`g`) counts the chunks at the start of `chunks` that the
  GPU holds. The engine still asks the remote about them (LMCache's lookup
  starts at the first chunk the local tiers miss) but does not load them.
- Disk and remote hits are loaded into the CPU tier, except chunks the GPU
  holds. Chunks the remote lacks are stored to CPU, disk and the remote.

Routers (`--router`):

- `round-robin` (default): request `i` goes to instance `i mod N`.
- `session`: a request with a `session_id` goes to the instance a fixed hash
  of the id selects (SplitMix64's first output with the id as seed, scaled to
  `0..N`); one without goes to the
  next instance of a round-robin counter that only such requests advance.
  Mooncake traces have no sessions, so `session` routes them as
  `round-robin` does.
- `prefix`: production-stack's prefix-aware router on chunk ids. A trie
  records which instances each prefix was sent to and is never trimmed; a
  request goes to an instance on the deepest trie node its chunks reach,
  chosen with a SplitMix64 generator seeded by `--router-seed`, and its
  chunks are recorded under that instance. Because every node then has one
  instance, the choice is random only for a request whose first chunk has
  not been seen, which may go to any instance; every later request with the
  same first chunk goes to the same one. If every request starts with the
  same chunk, for example a shared system prompt, `prefix` sends all of them
  to one instance and the others stay empty; this is the case for the
  Mooncake conversation trace. The summary prints the requests per instance.
  The same seed gives the same routing on every platform.

Capacities: `--gpu-capacity-tokens` is required (vLLM sizes its cache by
profiling; a deployment's value is `num_gpu_blocks × block_size`), and 0
turns the GPU tier off. `--cpu-bytes` (default 5 GiB, LMCache's
`max_local_cpu_size`) and `--disk-bytes` (default 0, off) are per worker and
are divided by one tensor-parallel rank's chunk size from the geometry
options, rounded down. A capacity that is not 0 but holds less than one
chunk is refused. The derived chunk capacities are printed and recorded
in the output (`kvtrace.tiers.*_chunks`).

The model treats every request as taking no time: each is served completely,
in arrival order, before the next on its instance, and nothing is pinned
between requests (`kvtrace.tiers.duration = zero`). The remote holds every
chunk ever stored. Zero duration can move local hits and remote traffic
either way (approximation A1). The unbounded remote overstates GETs and the
EXISTS requests of LMCache's lookup (the first of two possible rounds), and
understates PUTs, because a finite remote evicts chunks, which are then
stored again (A5). On the public Mooncake traces,
[`experiments/local-tiers`](experiments/local-tiers/README.md) measures both
in a model. The design document lists these and the other approximations (A1
to A10) with the direction of their error.

Refused, with no output written: an input that is already version 2,
hybrid geometry (the model covers LMCache's in-process connector, which
hybrid models do not use), a GPU tier that is on and smaller than the
trace's `kvtrace.max_chunks`, and a request whose `chunks` lists an id twice
(the error names the request; the Mooncake fixture in
`crates/kvtrace/tests/fixtures` has none).

The summary on stderr gives the capacities in chunks, the requests, the
chunks in and out, the chunks served by the CPU and disk tiers (chunks in
minus chunks out), the total of `gpu_skip_chunks`, the requests per instance,
and the number of requests whose load into the CPU tier or
store had more chunks than the CPU tier holds. For those requests the model
can differ from LMCache: for a store that does not fit, LMCache keeps the
first chunks and the model the last (approximation A6). When the CPU
tier is off, the summary says the count was not made and the footer records 0.

The output footer has the `kvtrace.tiers.*` keys, the input's
`kvtrace.source.*` and `kvtrace.converter.*` keys, `kvtrace.requests`,
`kvtrace.chunks` (chunks in the output), and `kvtrace.filter.input.file`,
`kvtrace.filter.input.sha256`, `kvtrace.filter.chunks_in`,
`kvtrace.filter.local_chunks`, `kvtrace.filter.gpu_skip_chunks`,
`kvtrace.filter.cpu_overflow_requests` and
`kvtrace.filter.instance_requests` (comma-separated, in instance order).

With every tier at 0 (`--gpu-capacity-tokens 0 --cpu-bytes 0 --disk-bytes
0`), `kv expand` of the output gives the same rows as `kv expand` of the
input, for any router and instance count; the tests check this.

#### Expanding to KV-cache objects (`cachesim kv expand`)

A version 2 (filtered) request trace expands to rows for its `chunks` column
only. `kv expand` refuses it unless the geometry given produces the same
objects per chunk at the same sizes as the recorded one, because the filter
converted byte capacities to chunks with that geometry; the model name is not
compared. The engine does not load the first `gpu_skip_chunks` entries of
`chunks` from the remote store, but their rows are GETs like the others, so a
replayer that counts hit bytes overstates them. `cachesim simulate` does not
report bytes, so its counts are not affected.

Objects (defaults follow LMCache v0.5.5):

- One object is one chunk across all layers (LMCache's default chunk is 256
  tokens, `lmcache/v1/config.py:90`). Its size is chunk tokens × KV bytes
  per token.
- `--tp N`: each tensor-parallel rank stores its own shard, so each chunk is
  N objects (LMCache's object key includes the worker id,
  `lmcache/utils.py:389-441`). A rank's KV share follows vLLM v0.31 (db9527a), which splits
  KV heads across ranks and replicates them once N reaches the head count
  (`vllm/model_executor/layers/linear.py:1053-1058`,
  `vllm/config/model.py:1625-1628`): with `h = num_key_value_heads` a rank
  holds 1/min(N, h) of the KV. vLLM requires `h % N == 0` when `N < h` and
  `N % h == 0` otherwise, and so does `kv expand`. With
  `--kv-bytes-per-token` there is no head count and the share is 1/N. The
  recurrent state is split by linear-attention value heads, which N must
  divide (`vllm/model_executor/layers/mamba/mamba_utils.py:295-299`), so a
  rank holds 1/N of it. N must also divide `num_attention_heads`
  (`linear.py:1052`) and, for hybrid models, the linear-attention
  convolution width `2 × linear_num_key_heads × linear_key_head_dim +
  linear_num_value_heads × linear_value_head_dim` (`mamba_utils.py:289-293`),
  as vLLM requires. A per-rank size that is not a whole number of bytes
  is an error, not rounded. MLA models (`kv_lora_rank` in the config) are
  stored by the first rank only, at full size (LMCache's
  `save_only_first_rank`, `cache_engine.py:116-119`). The divisors are recorded as
  `kvtrace.kv_tp_divisor` and `kvtrace.state_tp_divisor` (`none` for a
  model without recurrent state).
- Hybrid models (linear-attention layers with a recurrent state): see
  below.

#### Hybrid models

A hybrid model's linear-attention layers keep a recurrent state per
sequence instead of per-token KV. A snapshot is that state at one token
position, which a later request needs to resume computing from there.
vLLM's null block is block 0 of its block pool, a placeholder that belongs to
no request; a block-table entry with no block points at it.

Sizes and counts follow LMCache v0.5.5's multiprocess server
(`LMCacheMPConnector`, the only LMCache connector vLLM accepts for these
models; see the write rules below) with vLLM v0.31.0, from reading their
source. Nobody has run LMCache to check them.

- Block size: with prefix caching, vLLM ("align" mode) raises the attention
  block size until one layer's attention page is at least one layer's
  recurrent-state page (`vllm/platforms/interface.py:976-996`). With a
  16-token kernel alignment that is 544 tokens for Qwen3-Next-80B at TP 1,
  272 at TP 4, and 400 for Qwen3.8-27B at TP 8 (784 at TP 1). LMCache
  requires the chunk size to be a multiple of it
  (`lmcache/v1/kv_layer_groups.py:749-754`), and `kv expand` refuses any
  other chunk length. For a Mooncake trace the error names the
  `convert -f mooncake --chunk-tokens` value to use (544 for Qwen3-Next-80B
  at TP 1).
- Recurrent pages: vLLM registers each linear-attention layer as one row
  per block, the layer's convolution and recurrent state for one rank,
  unpadded (`vllm/v1/kv_cache_interface.py:295-311`, `1058-1062`). LMCache
  views a row as `block` tokens of `ceil(row / block)` bytes rounded up to
  16 (`lmcache/integration/vllm/kv_cache_group_edits.py:376-458`), and
  treats a linear-attention layer as a sliding window of one block
  (`lmcache/integration/vllm/kv_cache_groups.py:104-107`), so a chunk of
  any number of blocks holds one page per layer, its last block's
  (`kv_layer_groups.py:557-568`, `578-600`;
  `lmcache/v1/platform/cuda/cache_context.py:286-297`). A rank stores
  `linear layers × block × head` bytes of them per chunk, recorded as
  `kvtrace.state_bytes_per_object`, with the block as `kvtrace.block_tokens`.
  Convolution state is counted here and not in
  `kvtrace.state_bytes_per_sequence`.
- Explicit sizes (`--kv-bytes-per-token` with `--state-bytes`) have no
  block size: any chunk length is accepted and counts as one block,
  `kvtrace.block_tokens` is the chunk length, and each rank stores
  `state-bytes / tp` per chunk, without rounding or convolution state.
- `--state-layout separate` (the default for hybrid models; LMCache's
  `--separate-object-groups`, which its documentation requires for them,
  `docs/source/mp/hybrid_models.rst:123-128` and
  `docs/source/mp/configuration.rst:184`): the KV object is stored at every
  chunk and the recurrent pages as their own object at chunks with a
  snapshot. LMCache does not store an object group whose blocks in the
  chunk are all the null block
  (`lmcache/v1/multiprocess/modules/lmcache_driven_transfer.py:136-174`,
  applied at `1141-1150`). With two or more blocks per chunk it can also
  store a state object that holds the null block's bytes; see "Not
  modelled".
- `--state-layout combined` is the server's flag default
  (`lmcache/v1/multiprocess/config.py:401-407`): every chunk object holds the
  chunk's KV and its recurrent pages, whether or not they hold a snapshot
  (where they do not, LMCache copies the null block), so every write of an id
  has one size. Its lookup does not check for a snapshot
  (`kv_layer_groups.py:602-639`), so a hit can end at a chunk whose recurrent
  pages were copied from the null block, and vLLM then resumes from those
  bytes. What they are is undefined: with this layout LMCache's retrieve loads
  every chunk of the hit that vLLM's local cache does not already cover
  (`lmcache_driven_transfer.py:1434-1437`), which can write earlier chunks'
  recurrent pages into the null block. A consumer that requires a snapshot (the
  reuse rule below) reports fewer hits than LMCache would.
- `--state-mode steps` (default): vLLM keeps the state at the end of each
  scheduler step that ends on a block boundary (`vllm/config/cache.py:190-198`),
  and LMCache stores each step's completed chunks after the step, so a chunk
  holds a snapshot when a step ends at its last token. For one request
  alone (`Scheduler._mamba_block_aligned_split`,
  `vllm/v1/core/sched/scheduler.py:414-527`) steps advance by
  `--max-num-batched-tokens` rounded down to whole blocks, from where the
  prefill starts, and one ends at the prompt's last block boundary. The
  prompt length is the request's `input_tokens`: when it puts the last
  boundary past the last chunk in the trace (a tail after the last full
  chunk that holds a whole block, or a Mooncake request counted in
  `kvtrace.converter.input_beyond_blocks`, whose prompt runs past its hash
  ids), the last chunk gets a snapshot only if a step ends there.
  `per-request` puts one snapshot at each request's last chunk and
  `per-chunk` one at every chunk (an upper bound); neither is what vLLM's
  align mode does.
- `--max-num-batched-tokens` defaults to `2 × block - 1` (1,087 for
  Qwen3-Next-80B at TP 1), the value LMCache v0.5.5 recommends in its recipes
  for Qwen3.5, 3.6 and 3.8 (`docs/source/recipes/qwen3_5.rst:92-104`) and
  Kimi-Linear (`kimi_linear.rst:71-73`). Its general guide for hybrid models
  uses `block` (`docs/source/mp/hybrid_models.rst:231-252`), which places the
  same snapshots: each step advances one block, so every chunk through the
  prompt's last block boundary holds one. A deployment that sets no budget runs
  with vLLM's server default; pass it: 16384 on GPUs of 160 GiB or more, 8192
  on GPUs of 70 GiB or more that are not A100s, and 2048 otherwise
  (`vllm/engine/arg_utils.py:2858-2887`). Qwen3-Next-80B's bfloat16 weights
  take about 149 GiB, so one GPU that holds it at TP 1 is in the 160 GiB class.
  The budget used is recorded as `kvtrace.max_num_batched_tokens` (`none`
  outside `steps`). A budget below one block is an error, as in LMCache
  (`lmcache/integration/vllm/lmcache_mp_connector.py:332-340`).

Worked example, Qwen3-Next-80B at TP 1 with 544-token chunks: KV 544 ×
24,576 = 13,369,344 bytes; a linear layer's row is 49,152 + 1,048,576 =
1,097,728 bytes, `ceil(1,097,728 / 544)` = 2,018 rounds up to 2,032, so a
page is 2,032 × 544 = 1,105,408 bytes and 36 layers hold 39,794,688. With
`separate` the KV object is 13,369,344 bytes and the state object
39,794,688; every `combined` chunk object is 53,164,032.

Not modelled:

- Other requests in the same scheduler step. They share
  `max_num_batched_tokens`, so a request's steps can be shorter than alone
  and its snapshots fall elsewhere; that depends on the whole batch, not on
  the request. With the default budget a step is one block, the tail after
  the last block boundary, or none, so sharing does not move the snapshots.
- A hit in the remote store: `kv expand` starts each request's prefill at
  its first chunk in the file. A replayer that finds a hit passes it as
  `Prefill::hit_chunks` to `ObjectMapper::objects_with`, which places the
  snapshots after it; the iterator still lists the hit chunks' objects,
  without snapshots, and the replayer skips them.
- Separate state objects that hold the null block's bytes. With two or more
  blocks per chunk, LMCache tests a chunk for null on all its blocks
  (`lmcache_driven_transfer.py:1141-1150`) and then keeps only the last
  (`1152-1154`). When a step ends inside a chunk, on a block boundary that is not
  the chunk's end, and the next step completes the chunk without ending at
  its end, the interior block is real and the last is null, so LMCache
  stores a state object copied from the null block and its lookup counts it
  as present. For one request alone whose prefill starts at a chunk
  boundary, this needs a step of `floor(budget / block)` blocks that does
  not divide the blocks per chunk: Qwen3-Next-80B at TP 1, 1,088-token
  chunks and a budget of 8192 (15 blocks) gives such objects at chunk
  indexes 7 and 22 (from 0) of a 30-chunk prompt. In a shared batch, or
  after a hit in vLLM's local cache that ends inside a chunk, any step of
  two or more blocks can cause it. With the default budget no step is longer
  than one block and it does not happen.
- Chunks completed by generated tokens. LMCache also stores a chunk that
  decode fills (`lmcache/integration/vllm/lmcache_mp_metadata.py:188-280`),
  and decode leaves a snapshot at each block boundary. Request traces hold
  prompts only.
- Attention backends that split a block into smaller kernel blocks.
  FlashInfer, vLLM's first choice on compute capability 10.x
  (`vllm/platforms/cuda.py:158-166`), runs a 544-token block as 17 kernel
  blocks of 32 (`vllm/v1/attention/backends/flashinfer.py:447-449`,
  `vllm/v1/worker/utils.py:371-392`). LMCache's edit for split blocks
  matches only 5-D tensors (`kv_cache_group_edits.py:296-305`) and vLLM
  v0.31 registers 4-D ones (`vllm/v1/kv_cache_interface.py:361`), so from
  the source LMCache would store 32 of every 544 attention tokens.
  FlashAttention keeps the 544-token block, and the sizes here assume it.
- vLLM options and paths that change the block size or the steps: an
  attention backend whose kernel alignment is above 16 tokens,
  `mamba_cache_mode` "all", `prefix_match_unit` (fine-grained prefix hits,
  off by default), Eagle's block drop, and speculative decoding. The
  shared-prefix junction stop is on by default: when vLLM's local prefix
  cache has a longer attention hit than the hit both groups agree on, a step
  stops at its end rounded down to a block
  (`vllm/v1/core/sched/scheduler.py:496-507`,
  `vllm/v1/core/kv_cache_coordinator.py:970-973`). It depends on vLLM's
  local cache, so it is not modelled.

Columns of the expanded trace:

| Column              | Value                                                  |
|---------------------|--------------------------------------------------------|
| `timestamp`         | the request's timestamp                                |
| `obj_id`            | `chunk << 16 \| slot << 12 \| rank`                     |
| `obj_size`          | bytes of the object (the same on every row of an id)   |
| `next_access_vtime` | row index of the next access to the `obj_id`, or `-1`  |
| `op`                | `1` (GET) on every row                                 |
| `ttl`               | null                                                   |
| `key_size`          | null (the object has no key; the store makes one)     |
| `value_size`        | `obj_size`                                             |

Object ids are what the store keys objects on. With `combined`, LMCache has
one object group per chunk when `separate_object_groups` is off (the
default) and stores it as one object keyed by the chunk
(`kv_layer_groups.py:682-687`). So a chunk has one id per rank (slot 0)
whether or not a write carries a snapshot, at one size. With `separate`,
LMCache's key includes the object group (`lmcache/v1/distributed/api.py:548-556`),
so the state object has its own key (slot 1) next to the chunk's KV object
(slot 0). `kvtrace.multi_size_objects` counts ids written at more than one
size, which is 0.

Whether a write replaces a stored object depends on the store. LMCache has
two write rules:

- Insert-if-absent: the multiprocess store reserves only keys that are not
  present (`reserve_write(..., "new")`, `distributed/storage_manager.py:182-200`,
  `l1_manager.py:455-458`).
- SET: the in-process remote backends put every object they are given
  without checking whether the store holds the key
  (`storage_backend/remote_backend.py:263-270`, `323-331`).

For hybrid models only insert-if-absent applies in LMCache v0.5.5. vLLM
requires its hybrid KV cache manager (HMA) for hybrid SSM models and fails at
startup when the KV connector does not support it
(`vllm/config/vllm.py:2251-2270`). Only LMCache's multiprocess connector
declares that support (`lmcache/integration/vllm/lmcache_mp_connector.py:448`),
and it uses insert-if-absent; the in-process connector that reaches the SET
path does not (vLLM's `kv_connector/v1/lmcache_connector.py:68`; LMCache's
adapter reads only `block_ids[0]`, `vllm_v1_adapter.py:168-179`). The SET
examples here and below describe a store with that rule, not LMCache.

Under SET the combined layout can lose a stored snapshot. With per-request
state: A = [1, 2, 3] is stored, chunk 2 is evicted, B = [1, 2, 3, 4] misses
at chunk 2 and writes chunks 2-4, replacing chunk 3's object, which held a
snapshot, with one that does not; a repeat of A then reuses 0 chunks under
SET and 3 under insert-if-absent. The separate layout keeps chunk 3's state
object, and A reuses 3 chunks either way.

For a Mooncake trace, `chunk` is `block << 8 | sub-chunk`, so `obj_id` is
`block << 24 | sub-chunk << 16 | slot << 12 | rank`. Every row is a GET: on a
miss the engine computes the chunk and stores it, so writes in a replay come
from fill on miss. Rows follow the requests in order and each request's
prefix in order: per chunk, its rank objects, then its separate state
objects.

The rows are the objects each request writes: every chunk of its prefix.
Which stored objects a later request can reuse is up to the consumer:

- A chunk counts as present only if every storing rank's object is present,
  so without recurrent state the usable prefix is the minimum over ranks.
  MLA models have one storing rank (the first).
- For a model without recurrent state, the whole present prefix is usable.
- For a hybrid model, a prefix is usable only through the last present chunk
  whose stored object carries state: the linear-attention layers need the state
  where computation resumes. kvtrace's `ObjectMapper::lookup_ids` gives the ids
  to probe at a chunk: with `combined` the one id, and the consumer must
  remember whether the write that stored it carried state (`KvObject::kind`,
  `ObjectKind::carries_state()`); with `separate` the KV id and the state id.
  With `separate`, a prefix of n chunks is usable when the KV ids of its first
  n chunks and the state id of the n-th (`chunk_index` n - 1) are present on
  every storing rank, and the hit is the largest such n. That is not the
  minimum of the ranks' own usable prefixes: with the state only at chunk 5 on
  one rank and only at chunk 3 on another, there is no hit.
- Chunks that are present but not resumable: under SET they are not
  rewritten (they are inside the lookup's prefix hit); under
  insert-if-absent only absent keys are written, so the separate layout can
  add a snapshot to such a chunk and the combined layout cannot. With
  per-request state, A = [1, 2, 3] and then [1, 2] twice: the second [1, 2]
  reuses 2 chunks with `separate` under insert-if-absent, and nothing in
  the other three cases.

A replay of the expanded trace with the object-level engines applies none of
these rules: it counts any chunk hit as a hit and fills on a miss.

Model sizes come from one of:

- `--model <repo id>` (with optional `--revision`, default `main`; a single
  branch, tag or commit name, so `refs/pr/N` and names containing `/` are
  not accepted): fetch the
  model's `config.json` from Hugging Face. `HF_TOKEN`, if set, is sent as a
  bearer token for gated models. Fetched files are cached at
  `<cache>/<repo id>/<revision>/config.json`, where `<cache>` is
  `$HF_HOME/cachesim/configs`, else `$XDG_CACHE_HOME/cachesim/hf-configs`,
  else `~/.cache/cachesim/hf-configs` (`%LOCALAPPDATA%\cachesim\hf-configs`
  on Windows). A cached file is used without contacting the network, so later
  expansions work offline; delete it, or pass a commit hash as the
  revision, to fetch another version. Requires the `hf-fetch` cargo feature
  (on by default; build with `--no-default-features` to drop the HTTP
  client).
- `--model-config <path>`: a local `config.json`.
- `--kv-bytes-per-token <bytes>`, optionally with `--state-bytes <bytes>`.

From a config (fields read from `text_config` when present):

- Full-attention layers: the `full_attention` entries of `layer_types`, else
  `num_hidden_layers / full_attention_interval`, else `num_hidden_layers`.
  The remaining layers are linear-attention layers. Configs that cannot
  be sized are rejected: a `layer_types` entry other than
  `full_attention` or `linear_attention` (e.g. `sliding_attention`), a
  `sliding_window` without `layer_types` (unless `use_sliding_window` is
  false), and Mamba-style hybrids (`hybrid_override_pattern`,
  `layers_block_type`).
- KV bytes per token: full layers × `num_key_value_heads` × `head_dim`
  (default `hidden_size / num_attention_heads`) × 2 × dtype bytes; for MLA,
  full layers × (`kv_lora_rank` + `qk_rope_head_dim`) × dtype bytes. The
  dtype is `--kv-dtype`, else `torch_dtype`, else `dtype`, else bfloat16.
- State bytes per sequence: linear layers × `linear_num_value_heads` ×
  `linear_key_head_dim` × `linear_value_head_dim` × state dtype bytes. The
  state dtype is `mamba_ssm_dtype` when the config sets it (Qwen3.5 configs
  set float32, and vLLM copies it: `vllm/model_executor/models/config.py:819-843`
  at v0.31, db9527a). Otherwise it is the model dtype, not `--kv-dtype`:
  vLLM's `mamba_ssm_cache_dtype` "auto" uses the conv-state dtype, which
  defaults to the model dtype (`vllm/model_executor/layers/mamba/mamba_utils.py:98-110`),
  and Qwen3-Next takes that path (`models/qwen3_next.py:879-887`).
  Convolution state is not counted here (the hybrid objects above count
  it). Size products that overflow 64 bits are an error. Applying
  `mamba_ssm_dtype` whenever a config sets it is broader than vLLM, where
  only the Qwen3.5 config class copies it.

For example, Qwen/Qwen3-8B is 36 × 8 × 128 × 2 × 2 = 147,456 bytes per token.

Provenance is written to the footer as `kvtrace.*` metadata: the request
trace's source, converter and chunk keys, the request trace's file name and
SHA-256, the model id, revision and config SHA-256, derived sizes and layer
counts, TP degree and divisors, state mode and layout, request count, and the
`obj_id` layout. `kvtrace.format` is `objects` and `kvtrace.version` is `2`
(version 1 was the direct conversion, which kept partial chunks).

`kv expand` reads the request trace twice. The first pass builds the `obj_id`
column (8 bytes per row), which a reverse scan overwrites in place with
`next_access_vtime`; the scan's map of distinct objects is then freed. The
second pass regenerates the rows and streams them to the writer. The request
trace's SHA-256 must match before and after. An object larger than
`u32::MAX` bytes is an error.

Output handling (`convert -f mooncake`, `convert -f bailian`,
`convert -f freeinference` and `kv expand`), checked before
any work is done:

- An output that is the input file (same path, a symlink to it, or a hard
  link), a directory, or an existing read-only file is refused.
- An output that is a symlink is followed: the result is written to the file
  it links to, and the link is kept. A dangling symlink is refused.
- A device or pipe such as `/dev/null` is written directly.
- Otherwise the result is written to `.<name>.<pid>.<n>.tmp` in the
  destination's directory, flushed to disk, and renamed over the destination
  only on success. An ordinary error removes the temporary file and leaves
  an existing output unchanged; a killed run leaves the temporary file
  behind, to be deleted by hand.
- On Windows the final rename can fail if another process has the
  destination open.

## Code Architecture

The repository is a Cargo workspace of three crates:

```
crates/
├── cachetrace/          # Object-level trace format (library)
│   └── src/
│       ├── lib.rs       # Schema, TraceEntry, Op, TraceReader, TraceWriter, Error
│       └── import.rs    # libCacheSim binary, cache-trace CSV and Meta KV CSV importers (`import` feature)
├── kvtrace/             # KV-cache request traces and model geometry (library)
│   ├── src/
│   │   ├── lib.rs       # Error, re-exports, SHA-256 and timestamp helpers
│   │   ├── format.rs    # Request trace schema, Request, RequestReader, RequestWriter
│   │   ├── geometry.rs  # ModelSizes (config.json → sizes), Geometry, Sharding
│   │   ├── objects.rs   # Request → objects: ObjectMapper, KvObject, obj_id
│   │   ├── mooncake.rs  # Mooncake trace → request trace
│   │   ├── bailian.rs   # Qwen-Bailian trace → request trace, with sessions
│   │   ├── freeinference.rs # FreeInference agentic trace week → request trace, sorted into arrival order
│   │   ├── lcp.rs       # PrefixSim lcp block trace (plain or zstd, feature lcp-zstd) → request trace, sorted into arrival order, optional time window
│   │   ├── lmcache_agentic.rs # LMCache agentic dataset → request trace: chat template + tokenizer, chained chunk ids, prefix check, synthesized timestamps
│   │   ├── source.rs    # Converter input checks and SHA-256 of the input
│   │   ├── output.rs    # Output file refusal and temporary-file rename
│   │   ├── tiers.rs     # Local GPU, CPU and disk tiers of an instance; instances sharing a remote
│   │   ├── router.rs    # round-robin, session and prefix routers; SplitMix64
│   │   ├── filter.rs    # filter_to_parquet: request trace → version 2 trace (kv tiers)
│   │   └── hf.rs        # Hugging Face config.json fetch and cache (hf-fetch feature)
│   └── tests/fixtures/  # Mooncake and Qwen-Bailian traces, model configs
└── cachesim/            # Package `cachesim-rs`: library `cachesim`, binary `cachesim`
    ├── src/
    │   ├── lib.rs       # Policy enums, Error, re-exports of cachetrace and kvtrace
    │   ├── annotate.rs  # Compute next_access_vtime for a trace (annotate)
    │   ├── kv.rs        # Request trace → object-level trace (expand)
    │   ├── oracle.rs    # Belady and BeladySize oracle caches
    │   ├── simulator.rs # Cache simulation engine
    │   └── main.rs      # CLI (clap)
    └── tests/           # Integration tests
```

`cachetrace` and `kvtrace` do not depend on each other; `cachesim` depends on
both. A load generator can depend on `kvtrace` alone (with
`default-features = false` it has no HTTP client) to get the same object ids
and sizes the simulator uses, or on `cachetrace` alone to play back an
object-level trace.

Each crate has its own `Error`. A `cachetrace::Error` or `kvtrace::Error`
converts into the `cachesim::Error` variant of the same name (`Io`,
`Parquet`, `Arrow`, `InvalidFormat`, and from kvtrace `Fetch` and `Tiers`),
so `?` works across them. Both are `#[non_exhaustive]`; a variant added
later converts to `cachesim::Error::InvalidFormat` with its message until it
gets an arm of its own.

Publishing: `cachesim-rs` depends on `cachetrace` and `kvtrace` by version,
so both have to be published to crates.io before it.

### `cachetrace` crate

The trace format on its own, for programs that read or write object-level
traces without the simulator. `cachesim` re-exports it as `cachesim::trace`,
so every `cachesim::trace::*` item path from earlier releases still resolves.

`TraceEntry` is `#[non_exhaustive]`: a struct literal or `..base` outside the
crate does not compile (E0639), and a pattern needs `..` (E0638). Build one
with `TraceEntry::new(timestamp, obj_id, obj_size)` and assign the other
fields.

The trace functions and `TraceReader`'s iterator now return
`cachetrace::Error` (`cachesim::trace::Error`), not `cachesim::Error`.

The rule: code that writes or infers `cachesim::Error` as the error type of
a trace result, without a conversion in between, no longer compiles. That
covers:

- returning a trace result from a function declared to return
  `Result<_, cachesim::Error>` without `?` (E0308);
- a `let` annotated `Result<_, cachesim::Error>` (E0308);
- `match` or `matches!` on `cachesim::Error` variants of a trace result
  (E0308);
- combinators that unify error types, such as
  `Ok::<_, cachesim::Error>(()).and_then(|_| writer.finish())` (E0308);
- collecting the reader into `Result<_, cachesim::Error>` (E0277);
- passing the reader where `Iterator<Item = Result<TraceEntry,
  cachesim::Error>>` is required, including as a
  `Box<dyn Iterator<...>>` (E0271);
- `map_err` with a closure or function whose parameter is typed
  `cachesim::Error`, e.g. `.map_err(|e: cachesim::Error| ...)` (E0631);
- `?` in a function whose own error type wraps `cachesim::Error` through
  `From` (for example a thiserror `#[from] cachesim::Error` variant)
  (E0277): `?` applies one `From` conversion and there is none from
  `cachesim::trace::Error` to that type.

Still compiling: `?` into `cachesim::Error`, into `Box<dyn Error>` and into
anyhow-style error types; `unwrap`, `expect` and `Display` on the error.

One change shows only at run time. A trace error that reaches
`Box<dyn Error>` or `anyhow::Error` through `?` is now a
`cachesim::trace::Error`, so `downcast_ref::<cachesim::Error>()` returns
`None`, `is::<cachesim::Error>()` is false, and walking `source()` (or
anyhow's `chain()`) never finds a `cachesim::Error`. The `Display` and
`Debug` text and the `source()` text are unchanged. Remedies: downcast to
`cachesim::trace::Error`, or apply `.map_err(cachesim::Error::from)` before
the type is erased.

Separately, `cachesim::trace::Error` is a new item, so a glob import of
`cachesim::trace::*` together with any other glob that brings an `Error` into
scope makes a bare `Error` ambiguous (E0659): `cachesim::*`, `std::fmt::*`, or
`use super::*` in a test module whose parent defines `Error`. Name the type
by path.

The remedy for the conversions is `.map_err(cachesim::Error::from)` on the
trace result (or on each item of the reader), or a
`From<cachesim::trace::Error>` impl on the caller's own error type. Each case
above was checked with an external crate that compiles against the code
before the split and fails as listed against this one; the remedies were
checked to compile.

- **`TraceEntry`** — one cache request (the in-memory row type).
- **`trace_schema()`** — the Arrow schema of a trace file.
- **`TraceReader`** — opens a Parquet file and streams `Result<TraceEntry>` values
  one record batch at a time, so traces larger than memory replay at a fixed
  footprint. The footer's row count is available up front via `total_entries()`.
  `key_value_metadata()` returns the footer's key-value pairs (without
  `ARROW:schema`), for copying to another file.
- **`TraceWriter`** — buffers entries into Arrow `RecordBatch`es and writes
  them to a ZSTD-compressed Parquet file.
- **`TraceWriter::append_key_value_metadata()`** — add a key-value pair to
  the Parquet footer.
- **`Op`** — operation enum matching `req_op_e`, with `is_read()` /
  `is_write()` / `is_delete()` classification helpers.

With the `import` feature (on by default):

- **`convert_bin_to_parquet()`** — streaming conversion from libCacheSim binary
  format to Parquet.
- **`convert_cache_trace_to_parquet()`** — streaming conversion from
  pelikan-io/cache-trace CSV (with auto zstd decompression) to Parquet.
- **`convert_meta_kv_to_parquet()`** — two-pass conversion from Meta's
  key-value cache trace CSV (with auto zstd decompression) to Parquet.

`cachetrace = { version = "0.1", default-features = false }` gives the
schema, row type, reader and writer only: the importer code and cachetrace's
direct dependencies on `ahash` and `zstd` are left out. `ahash` and `zstd`
are still built, through `arrow` and `parquet` (Parquet's ZSTD codec needs
`zstd`), so the feature does not shrink the dependency tree by those two.

### `kvtrace` crate

- **`Request`**, **`RequestWriter`**, **`RequestReader`**, **`request_schema()`**,
  **`filtered_request_schema()`** (`format`) — the request trace format
  described above. `Request` is `#[non_exhaustive]`: build one with
  `Request::new(timestamp, req_id, input_tokens, output_tokens, chunks)`,
  which sets `session_id` to `None` and the tier fields to 0, then set
  fields. A struct literal or `..base` outside the crate does not compile
  (E0639), and a pattern needs `..` (E0638). `RequestWriter::create` writes version 1;
  `RequestWriter::create_filtered` writes version 2 with a
  **`TiersMetadata`** (configuration, capacities and a **`TiersGeometry`**
  from `TiersGeometry::from_geometry`). The reader checks
  `kvtrace.format`, `kvtrace.version` and `kvtrace.chunk_tokens`, rejects
  rows out of arrival order, and exposes the footer metadata, `version()`,
  and `tiers()` (the parsed `kvtrace.tiers.*` keys of a version 2 file).
  `open` accepts both versions, so a consumer that needs whole prompts has
  to check `version()`. `TiersGeometry::to_geometry` gives a `Geometry` for
  `ObjectMapper` from the footer alone, and `sizes_match` compares a
  geometry's object sizes with the recorded ones. `TiersGeometry` is for
  models without recurrent state: `from_geometry` refuses a hybrid
  geometry, and a footer that records state bytes is refused when read.
  `max_chunks()` gives the most chunks in any request, for sizing buffers
  before reading: from `kvtrace.max_chunks` when the footer has it (a row
  with more is an error), otherwise by reading the `chunks` column.
- **`ModelSizes`** (`geometry`) — KV bytes per token and recurrent-state bytes
  per sequence, from a Hugging Face `config.json` (`from_config_file()`,
  `from_config_bytes()`, `from_config()`) or given directly (`explicit()`).
- **`Geometry`** — sizes, TP degree, state mode and layout, step budget
  (`max_num_batched_tokens`, `None` for `2 × block - 1`), and provenance
  fields; `#[non_exhaustive]`, so build it with `Geometry::new(sizes)` and
  assign fields. `sharding()` checks the TP degree against the model and
  returns the per-rank **`Sharding`**; **`hybrid_layout(chunk_tokens)`**
  gives a hybrid model's **`HybridLayout`** (vLLM's block size and the
  recurrent pages a rank stores per chunk).
- **`ObjectMapper`** (`objects`) — built from a `Geometry` and a chunk length;
  `objects(&chunks)` yields each **`KvObject`** of a request (`obj_id`, `size`,
  `rank`, `kind`, `chunk_index`; for a version 2 request, `chunk_index` counts
  from the start of the suffix, and the prompt position is `local_chunks +
  chunk_index`) in prefix order: the objects the request writes. For a hybrid
  model in `steps` mode use **`objects_with(&chunks, prefill)`**: a
  **`Prefill`** (`first_chunk`, `hit_chunks`, `prompt_tokens`;
  `Prefill::of(&request)` for a request with no hit) places the chunks in the
  prompt, which decides where snapshots fall; `objects` assumes the prompt is
  exactly the chunks, with no hit. `max_num_batched_tokens()` gives the step
  budget used. **`lookup_ids(chunk, rank)`** gives the ids a lookup probes.
  **`obj_id()`**, **`obj_id_fields()`**, `SLOT_CHUNK`/`SLOT_STATE` and
  **`ObjectKind::key_slot()`** describe the id layout;
  **`ObjectKind::carries_state()`** marks the writes where a hybrid model's
  prefix can resume.
- **`mooncake::convert_mooncake()`** — Mooncake JSON lines to a request
  trace; **`mooncake::chunk_id()`** is the chunk id rule.
- **`bailian::convert_bailian()`** — Qwen-Bailian JSON lines to a request
  trace, with `session_id` from the `parent_chat_id` chain.
- **`freeinference::convert_freeinference()`** — a week's FreeInference
  `requests.parquet` to a request trace in arrival order, with the chaining
  of block ids checked and counted.
- **`lcp::convert_lcp()`** — a PrefixSim `lcp` file (plain, or zstd with
  feature `lcp-zstd`) to a request trace in arrival order, with the header
  checked, chunks capped by `input_length`, an optional time window, and the
  chaining of chunk ids counted.
- **`lmcache_agentic::convert_lmcache_agentic()`** (feature
  `lmcache-agentic`) — LMCache agentic dataset parquet files to a request
  trace: each row's messages rendered with a chat template and tokenized,
  chained chunk ids, the prefix check against the session's previous
  request, and timestamps from `pre_gap` (`Timing`).
- **`output::plan_output()`** — the output handling described above.
- **`LocalTiers`** (`tiers`) — the local cache tiers of one engine instance
  (vLLM's GPU prefix cache, LMCache's CPU and disk backends) as specified in
  `docs/design/local-tiers.md`. `serve(&request)` returns a **`Served`**:
  the chunks that reach the remote store, the local hit `L`, the GPU skip
  `g`, and the GPU, CPU and remote prefix hits. **`TierCapacities::from_config()`**
  converts a **`TierConfig`** (GPU tokens, CPU and disk bytes) to chunks with
  a `Geometry` and refuses hybrid geometry. `cpu()`, `disk()` and
  `gpu()` return the tiers (**`LruTier`**, **`GpuTier`**) for reading their
  contents. The remote is a **`Remote`** (the set of chunk ids ever stored)
  passed to `serve`, so that instances share it. **`Cluster`** holds the
  instances, one `Remote` and a **`Router`**; its `serve(&request)` routes
  the request and returns the instance and the `Served`.
- **`Router`**, **`RouterKind`** (`router`) — `round-robin`, `session` and
  `prefix`, as described under `kv tiers`; **`SplitMix64`** is the prefix
  router's generator and **`session_instance()`** the session hash. Both are
  defined in the crate, so routing does not change with the platform or Rust
  version.
- **`filter_to_parquet()`** (`filter`) — streams a version 1 request trace
  through a `Cluster` into a version 2 file, with **`FilterOptions`**
  (instances, router, seed, `TierConfig`) and a `Geometry`; returns a
  **`FilterSummary`**. `cachesim kv tiers` calls it.
- **`hf::fetch_config()`** — return a model's `config.json`, from the cache or
  downloaded. Built with the `hf-fetch` feature (default on).

### `cachesim` crate

`cachesim::trace` is `cachetrace` and `cachesim::kvtrace` is `kvtrace`.

#### `kv` module

- **`expand_to_parquet()`** — request trace + `Geometry` → object-level
  trace, as described above. A KV simulation mode that replays request
  traces directly belongs here.

#### `annotate` module

- **`annotate_next_access()`** — copies a trace with `next_access_vtime`
  computed from the request sequence; see "[`annotate` options](#annotate-options)".
  It returns an `AnnotateStats` (rows, unique objects, rows with a later
  access).

#### `synth` module

- **`generate()`** — writes a synthetic object-level trace from a
  `GenSpec`: a `Pattern` (sequential passes over an id range, or a seeded
  zipf stream), one op for every row (or a null op), and sizes chosen by
  object id. `cachesim gen` is its CLI; see "`gen` options" below.

#### `oracle` module

Offline-optimal eviction policies that use the `next_access_vtime` column
(future knowledge) to make perfect eviction decisions. These serve as
theoretical upper bounds when evaluating online policies.

- **`OraclePolicy::Belady`** — evict the object whose next access is farthest
  in the future. Optimal for minimizing miss count with uniform-size objects
  (Bélády, 1966).
- **`OraclePolicy::BeladySize`** — evict the object that maximizes
  `next_access_vtime × obj_size`. This frees the most *cache-byte-time* and
  is a better reference for variable-size workloads, biasing toward evicting
  large objects that will not be needed soon.
- **`OracleCache`** — byte-capacity cache backed by a `BTreeSet` priority
  queue. Supports `lookup` (hit + update oracle data), `contains`, `insert`
  (with eviction), and `remove`.

#### `simulator` module

- **`SimConfig`** — all knobs for a segcache run: cache size, segment size,
  hash power, eviction policy, default TTL, max object size.
  `SimConfig::default()` has a 64 MiB cache and hash power 20; a caller that
  changes `cache_size` sets `hash_power` too, usually to
  `default_hash_power(cache_size)`.
- **`check_segcache_heap()`** — whether segcache can build a cache of a given
  size and segment size; `simulate_segcache()` checks it first.
- **`default_hash_power()`** — the hash power `simulate` and `mrc` use when
  `--hash-power` is not given; see [Hash power](#hash-power).
- **`CuckooConfig`** — all knobs for a cuckoo-cache run: nitem, item size,
  max displacement depth (default 2), eviction policy, TTL settings, max
  object size.
- **`check_cuckoo_config()`** — whether cuckoo-cache can build a cache of
  `nitem` slots of `item_size` bytes (at least one slot, an item size above
  the 6-byte header, a total size of at most `isize::MAX` bytes);
  `simulate_cuckoo()` opens the trace, then checks it before it builds the
  cache, and returns an `InvalidInput` I/O error instead of the builder's
  panic. It does not check that the memory is available.
- **`SimResult`** — aggregate counters (hits, misses, inserts, insert failures,
  deletes, skipped) with `hit_rate()` / `miss_rate()`. `hash_table_full` is
  the part of `insert_failures` where segcache's hash table had no free slot
  for the key.
- **`simulate_segcache()`** — reads a Parquet trace, builds a `segcache::Segcache`
  instance, and replays every request:
  - *Read* ops → lookup; on miss, insert (demand-fetch).
  - *Write* ops → unconditional insert/overwrite.
  - *Delete* ops → remove.
  - Objects exceeding `max_obj_size` are skipped.
- **`simulate_cuckoo()`** — same replay loop but against a
  `cuckoo_cache::CuckooCache`. The cache uses fixed-size item slots with
  cuckoo hashing (D=4 candidate positions per key).
- **`simulate_oracle()`** — same replay loop but against an `OracleCache`.
  Only needs cache size and oracle policy (engine-specific knobs do not apply).
  It returns an error naming `cachesim annotate` when no row has
  `next_access_vtime >= 0` and a request found its object already cached (a
  read hit, or a write to a cached object). A trace with no repeated object
  has `-1` in every row and simulates normally. Some unannotated traces are
  not detected; see "[`oracle` engine](#oracle-engine)".

#### CLI (`main.rs`)

| Command     | Description                                                  |
|-------------|--------------------------------------------------------------|
| `simulate`  | Replay a Parquet trace against segcache, cuckoo, or oracle   |
| `mrc`       | Sweep cache sizes: one simulation per size, as a table and CSV |
| `convert`   | Import a trace to Parquet (binary, CSV, Meta CSV, Mooncake, Qwen-Bailian, FreeInference, the LMCache agentic dataset, or a PrefixSim lcp trace) |
| `annotate`  | Fill in `next_access_vtime` from the request sequence        |
| `info`      | Print summary statistics for a Parquet trace file            |
| `kv expand` | Expand a KV-cache request trace into an object-level trace   |
| `kv tiers`  | Filter a request trace through local cache tiers to what reaches the remote store |
| `gen`       | Write a synthetic object-level trace from a pattern          |

## Usage

```bash
# Convert a libCacheSim binary trace to Parquet
cachesim convert -i trace.oracleGeneral.bin -o trace.parquet

# Convert a pelikan-io/cache-trace CSV (zstd-compressed)
cachesim convert -i cluster001.zst -o cluster001.parquet -f cache-trace

# Convert a Meta key-value cache trace (202401 release)
cachesim convert -i kvcache_traces_1.csv -o meta-kv-1.parquet -f meta-kv

# Convert a Mooncake trace to a KV-cache request trace (256-token chunks)
cachesim convert -i conversation_trace.jsonl -o conv-requests.parquet -f mooncake

# Convert a Qwen-Bailian trace to a KV-cache request trace with sessions
cachesim convert -i qwen_coder_blksz_16.jsonl -o coder-requests.parquet -f bailian

# Convert one week of the FreeInference agentic trace (sessions.parquet beside it is read too)
cachesim convert -i 2026-06-07_2026-06-13/processed/requests.parquet -o fi-0607.parquet -f freeinference

# Convert a PrefixSim lcp block trace (2026_prefixcache's chutes; zstd is read directly)
cachesim convert -i chutes.lcp.zst -o chutes.parquet -f lcp

# Convert the SWE-bench sessions of the LMCache agentic dataset (Qwen3-14B tokenizer and template)
cachesim convert -i lmcache-agentic-traces/data -o swebench.parquet -f lmcache-agentic --source swebench \
    --tokenizer Qwen3-14B/tokenizer.json --tokenizer-name Qwen/Qwen3-14B --tokenizer-revision 40c069824f4251a91eefaf281ebe4c544efd3e18

# Expand it into KV-cache objects, model config from Hugging Face
cachesim kv expand -i conv-requests.parquet -o conv.parquet --model Qwen/Qwen3-8B

# Filter it through 4 instances' local tiers (GPU 200,000 tokens, the default
# 5 GiB CPU tier, round-robin), then expand what reaches the remote
cachesim kv tiers -i conv-requests.parquet -o conv-remote.parquet \
    --instances 4 --gpu-capacity-tokens 200000 --model Qwen/Qwen3-8B
cachesim kv expand -i conv-remote.parquet -o conv-remote-objects.parquet --model Qwen/Qwen3-8B

# Hybrid model, tensor parallel 8, offline with a local config.json, from a
# request trace with 400-token chunks (vLLM's block for this model at tp 8).
# Qwen3.8-27B has 4 KV heads, so each of the 8 ranks holds 1/4 of the KV
# (16,384 B/token): each rank's KV object is 6,553,600 B and its state
# object 19,353,600 B. The default budget, 2 x 400 - 1 = 799, puts a state
# object at every chunk.
cachesim kv expand -i requests-400.parquet -o tp8.parquet \
    --model-config config.json --model-name Qwen/Qwen3.8-27B --tp 8

# The same for a deployment on vLLM's server default budget (H100), with
# the combined layout: one 25,907,200 B object per chunk and rank.
cachesim kv expand -i requests-400.parquet -o tp8-combined.parquet \
    --model-config config.json --model-name Qwen/Qwen3.8-27B --tp 8 \
    --max-num-batched-tokens 8192 --state-layout combined

# Run a simulation (64 MB cache, FIFO eviction via segcache)
cachesim simulate -t trace.parquet -c 64M segcache -p fifo

# Run with S3-FIFO and a custom admission ratio
cachesim simulate -t trace.parquet -c 64M segcache -p s3-fifo --admission-ratio 0.15

# Run a cuckoo-cache simulation (64 MB cache, 128-byte item slots)
cachesim simulate -t trace.parquet -c 64M cuckoo --item-size 128

# Run cuckoo-cache with expire eviction policy
cachesim simulate -t trace.parquet -c 64M cuckoo -p expire --item-size 256

# Run a Belady (optimal) simulation as a reference baseline
cachesim simulate -t trace.parquet -c 64M oracle -p belady

# Run a size-aware optimal simulation
cachesim simulate -t trace.parquet -c 64M oracle -p belady-size

# Sweep cache sizes (one simulation per size, one after another)
cachesim mrc -t trace.parquet -s 64M,128M,1G --csv mrc.csv segcache -p fifo
cachesim mrc -t trace.parquet -s 64M,128M,1G oracle -p belady

# Fill in next_access_vtime (needed by the oracle engine for CSV imports)
cachesim annotate -i trace.parquet -o annotated.parquet

# Inspect a trace
cachesim info -t trace.parquet
```

### `annotate` options

```
-i, --input <INPUT>        Input object-level trace (Parquet)
-o, --output <OUTPUT>      Output trace
```

`next_access_vtime` is set to the zero-based row index of the next row with
the same `obj_id`, or `-1` if there is none. Every other column and the
file's key-value metadata are copied unchanged. A file with a column outside
the trace schema is refused, with the column named.

The output may not be the input file. It is written to a temporary file in
the output's directory and renamed into place, so a failed run leaves an
existing output unchanged.

The command makes two passes. The first reads only `obj_id`, last row group
first, and keeps a map with an entry per distinct object. It writes the
answers to an unnamed scratch file of 8 bytes per row, in the output's
directory (the system temporary directory when the output is written
directly, such as a device). The second pass streams the input and writes the
output. Memory is one row group plus the map.

`info` prints how many rows have `next_access_vtime >= 0`.

### Convert options

```
-i, --input <PATH>         Input trace file (required)
-o, --output <PATH>        Output Parquet file (required)
-f, --format <FORMAT>      oracle-general | oracle-general-op-ns | cache-trace | meta-kv | mooncake | bailian | freeinference
                           | lmcache-agentic | lcp [default: oracle-general]
```

The output may not be the input file.

Request trace options (`-f mooncake`, `-f bailian`, `-f freeinference`,
`-f lmcache-agentic`, `-f lcp`):

```
    --chunk-tokens <N>           Tokens per chunk [default: 256]; Mooncake: even,
                                 Bailian and FreeInference: a multiple of 16;
                                 LMCache agentic: 1 to 65536;
                                 lcp: a multiple of the file's block size
    --sessions <PATH>            FreeInference: the week's sessions.parquet
                                 [default: the one beside the input, if any]
    --subagent-sessions <MODE>   FreeInference: own | root [default: own]
```

lcp options (`-f lcp`):

```
    --epoch-ns <NS>                  added to every timestamp [default: 0]
    --window-start <DURATION>        keep arrivals at or after this offset from the
                                     first one, e.g. 30d (us, ms, s, m, h, d; no unit: s)
    --window-end <DURATION>          keep arrivals before this offset
```

LMCache agentic dataset options (`-f lmcache-agentic`; `-i` is a parquet
file or a directory of them):

```
    --tokenizer <PATH>               tokenizer.json (required)
    --tokenizer-name <NAME>          for the footer, e.g. Qwen/Qwen3-14B (required)
    --tokenizer-revision <REV>       for the footer (required)
    --chat-template <PATH>           tokenizer_config.json or a template file
                                     [default: tokenizer_config.json beside --tokenizer]
    --chat-template-name <NAME>      [default: --tokenizer-name]
    --chat-template-revision <REV>   [default: --tokenizer-revision]
    --dataset-revision <REV>         [default: 6e043b9e…, when every file matches it]
    --source <NAME>                  swebench | gaia | wildclaw; repeatable [default: all]
    --timing <MODE>                  session-sequential | open-loop [default: session-sequential]
    --session-interval <SECS>        between session starts [default: 0]
    --latency-fixed <SECS>           open-loop [default: 0]
    --prefill-rate <TOK/S>           open-loop, new input tokens [default: 0, no term]
    --decode-rate <TOK/S>            open-loop, output tokens [default: 0, no term]
    --threads <N>                    render and tokenize [default: 4]
```

### `kv expand` options

```
-i, --input <PATH>               Request trace (required)
-o, --output <PATH>              Output object-level trace (required)
```

Model geometry (one of `--model`, `--model-config`, `--kv-bytes-per-token`
is required):

```
    --model <REPO_ID>            Fetch config.json from Hugging Face (cached)
    --revision <REV>             Revision of --model [default: main]
    --model-config <PATH>        Local config.json
    --kv-bytes-per-token <N>     KV bytes per token, instead of a config
    --state-bytes <N>            Recurrent-state bytes per sequence, with --kv-bytes-per-token;
                                 each rank stores N / tp per chunk, any chunk length
    --kv-dtype <DTYPE>           Override the config's KV dtype
                                 (bfloat16, float16, float32, fp8, float8_e4m3fn)
    --model-name <NAME>          Model id for the metadata (with --model-config or explicit sizes)
    --tp <N>                     Tensor-parallel degree [default: 1]
    --state-mode <MODE>          steps | per-request | per-chunk [default: steps]
    --state-layout <LAYOUT>      separate | combined [default: separate]
    --max-num-batched-tokens <TOKENS>
                                 vLLM's step budget, for --state-mode steps
                                 [default: 2 x vLLM's block - 1]
```

### `kv tiers` options

```
-i, --input <PATH>               Version 1 request trace (required)
-o, --output <PATH>              Output version 2 request trace (required)
    --instances <N>              Engine instances [default: 1]
    --router <ROUTER>            round-robin | session | prefix [default: round-robin]
    --router-seed <SEED>         Seed of the prefix router's tie-breaks [default: 0]
    --gpu-capacity-tokens <N>    GPU prefix cache per instance, in tokens; 0 = off (required)
    --cpu-bytes <BYTES>          LMCache CPU tier per worker; K/M/G suffixes [default: 5G]
    --disk-bytes <BYTES>         LMCache disk tier per worker; 0 = off [default: 0]
    --policy <POLICY>            CPU and disk eviction policy: lru [default: lru]
```

The model geometry options are those of `kv expand`. Only dense and MLA
models are accepted: a hybrid config or `--state-bytes` above 0 is refused.
`--state-mode`, `--state-layout` and `--max-num-batched-tokens` have no
effect on dense and MLA objects; the mode and layout given are recorded in
`kvtrace.tiers.geometry.*`.

### `gen` options

`cachesim gen sequential` writes passes over `start, start + stride, ...,
start + (count - 1) * stride`; `cachesim gen zipf` writes `--requests` draws
over `--keys` objects with exponent `--theta`, rank 1 (the most popular) as
object id 0. Every row of a file has the one `--op`. An object's size is
`sizes[id % number of --size values]`, so every row of an object has one size
and repeating `--size` cycles sizes by id.

Row `i` has timestamp `i * --interval-ns`; a pattern whose last timestamp
would exceed `i64::MAX` is refused. `next_access_vtime` is computed as for `kv expand` (8 bytes per row
and a map entry per object while generating) unless `--no-next-access` writes
-1 everywhere. The pattern and its parameters are recorded in the footer as
`cachesim.gen.*` metadata, with `--op` as spelled on the command line.

The zipf stream is ChaCha8 (rand_chacha 0.10) from `--seed` driving
rand_distr 0.6's Zipf sampler: a seed writes the same rows on one platform,
but the sampler uses the platform's floating-point math library, so
rows can differ between operating systems.

The output is handled as for `kv expand`: a symlink is written through, a
directory is refused, a device such as `/dev/null` is written directly, and a
regular file is written to a temporary name beside it and renamed into place.
Unlike `kv expand`, `gen` refuses an existing regular file unless `--force` is
given, and a read-only file is refused even with `--force`. The output is
opened before any rows are generated, so a process killed while generating
leaves the temporary file.

```
sequential:
    --start <ID>                 First object id [default: 0]
    --count <N>                  Ids per pass (required)
    --stride <N>                 Step between ids [default: 1]
    --passes <N>                 Times the range is repeated [default: 1]
zipf:
    --keys <N>                   Objects in the key space (required)
    --theta <F>                  Zipf exponent (required)
    --requests <N>               Rows (required)
    --seed <N>                   ChaCha8 seed [default: 0]
both:
-o, --output <PATH>              Output object-level trace (required)
    --op <OP>                    get | set | del | none (required; none writes a null op,
                                 which `simulate` reads as a GET)
    --size <BYTES>               Object size; repeat to cycle sizes by id (required)
    --interval-ns <N>            Timestamp step between rows [default: 1000]
    --no-next-access             Write -1 for next_access_vtime
    --force                      Replace an existing regular file at --output
```

A fill of alternating 4 KiB and 1 MiB objects, then a delete of the 1 MiB
ones, as two files to replay one after the other:

```bash
cachesim gen sequential -o fill.parquet --op set --count 2000 --size 4096 --size 1048576
cachesim gen sequential -o punch.parquet --op del --start 1 --stride 2 --count 1000 \
    --size 4096 --size 1048576
```

### `mrc` options

```
-t, --trace <PATH>         Parquet trace file (required)
-s, --sizes <SIZES>        Comma-separated cache sizes with K/M/G suffixes (required)
    --csv <PATH>           Also write the curve as CSV
```

The engine subcommands and their options are the ones `simulate` takes. The
table on stdout has `hit_rate`, `miss_rate`, `hits`, `misses` and
`insert_failures` for each size. The CSV columns are
`cache_size,hit_rate,miss_rate,requests,hits,misses,inserts,insert_failures,deletes,skipped`.

The CSV may not be the trace file. It is written to a temporary file and
replaces `--csv` only when every size has finished, so a failed sweep leaves
an existing file as it was.

Before the first simulation, `mrc` refuses a segcache size that is not a
nonzero multiple of `--segment-size` or has more than 262,142 segments. It
also refuses a cuckoo size that is smaller than `--item-size` or whose item
slots total more than `isize::MAX` bytes, and an `--item-size` of 6 or less.
Other engine errors stop the sweep at the size that causes them. A
`--max-displace` above 6 prints one warning before the sweep (see
[`cuckoo` engine](#cuckoo-engine)).

Without `--hash-power`, segcache derives the hash power for each size (see
[Hash power](#hash-power)), and each size's progress line on stderr gives the
power and whether it was derived or given. A size with failed inserts prints a
warning on stderr with the count, its share of all inserts and the cause; the
warning is not part of the table or the CSV.

Segcache and cuckoo can give different hit counts from run to run on the same
trace and options once they evict or expire objects. Eviction can happen in a
cache larger than the working set: overwritten objects take segcache space
until their segment is evicted, and cuckoo evicts when it cannot free one of
an object's four slots.

- Segcache `fifo` and `cte` rank segments by creation time, read from a clock
  with one-second resolution. Segments created in the same second tie, so the
  eviction order depends on where the run's second boundaries fall.
- Segcache `s3-fifo` uses the same clock to find the oldest segment of a pool.
  Its results can vary when it evicts from the main pool, or when the trace
  has several TTLs.
- Segcache `random` and cuckoo `random` (the cuckoo default) draw from a
  generator seeded from system entropy. So does segcache `random-fifo`, but it
  draws only the TTL bucket, so the draw matters only with more than one TTL.
- Segcache `util` ranks segments by live bytes. With more than 8 segments it
  does not rerank on every eviction, and it also reranks when at least two
  seconds have passed on that clock, so its results can vary.

Without TTLs, segcache `none` and `random-fifo` and cuckoo `expire` give the
same result every time. TTL expiry in both engines uses wall time, so a run
with TTLs, from the trace or `--default-ttl`, can vary under any policy. The
oracle ignores TTLs and gives the same result every time.

### Simulate options

Shared options (before the engine subcommand):

```
-t, --trace <PATH>         Parquet trace file (required)
-c, --cache-size <SIZE>    Cache size with K/M/G suffix [default: 64M]
```

#### `segcache` engine

```
-p, --policy <POLICY>      Eviction policy [default: fifo]
-s, --segment-size <N>     Segment size in bytes [default: 1048576]
    --hash-power <N>       Hash table holds at most 2^N objects, 7 to 40
                           [default: derived from the cache size]
    --default-ttl <SECS>   Default TTL, 0 = none [default: 0]
    --max-obj-size <N>     Skip objects larger than N bytes [default: 1048576]
    --admission-ratio <F>  S3-FIFO admission-pool ratio [default: 0.10]
```

| Policy | Description |
|--------|-------------|
| `none` | No eviction; inserts fail when full |
| `random` | Random segment eviction |
| `random-fifo` | Random TTL bucket, FIFO within |
| `fifo` | First-in first-out |
| `cte` | Closest-to-expiration |
| `util` | Least-utilized segment |
| `s3-fifo` | S3-FIFO: small, main, and ghost FIFO queues |

#### Hash power

A segcache hash table of power N has 2^N slots, one per object, in 2^(N-3)
buckets of eight 8-byte slots, so it holds at most 2^N objects and takes
2^(N+3) bytes. Each key may use a slot in either of two buckets, and an insert
fails when both are full, which happens before every slot is used.

Without `--hash-power`, the power is the smallest N with 2^N >= cache size /
64, from 16 to 35: a table with at least one slot per 64 bytes of heap. The
power rounds up, so the table takes between an eighth and a quarter of the
cache size (more below 2 MiB, because the power is at least 16). 16 MiB gives 18,
64 MiB 20, 1 GiB 24 and 64 GiB 30, an 8 GiB table. 35 covers the largest heap
segcache's locations can address: 2^18 - 2 segments of 8 MiB, just under
2 TiB. The table is allocated and zeroed when the cache is built, so all of it
is resident memory even when the trace fills little of the heap. A smaller
`--hash-power` reduces this. On Linux segcache also makes the whole heap
resident when the cache is built, so the machine needs memory for the full
cache size; on macOS heap pages become resident as objects are written.
Traces of objects under about 100 bytes can still fill the table; the warning
says so, and a `--hash-power` one to four steps larger fixes it.

`simulate` prints the power on stderr with `(derived from the cache size)` or
`(--hash-power)`. When inserts fail, `simulate` and `mrc` print a warning on
stderr. It counts the failures that found no free hash table slot, which a
larger `--hash-power` reduces, apart from the rest: objects larger than a
segment, too few segments, or `-p none` with a full cache. With cuckoo,
inserts fail only for an object whose item header, 8-byte key and value do
not fit `--item-size`.

#### `cuckoo` engine

```
-p, --policy <POLICY>      Eviction policy [default: random]
    --item-size <N>        Fixed byte size per item slot, above 6 [default: 64]
    --max-displace <N>     Max displacement depth before eviction [default: 2]
    --max-ttl <SECS>       Max TTL the cache accepts [default: 2592000]
    --default-ttl <SECS>   Default TTL, 0 = none [default: 0]
    --max-obj-size <N>     Skip objects larger than N bytes [default: 1048576]
```

| Policy | Description |
|--------|-------------|
| `random` | Randomly select a candidate slot for eviction |
| `expire` | Prefer evicting items nearest to expiration |

The number of item slots is `cache_size / item_size`. Each slot holds a
6-byte item header, the 8-byte key and the value; an object that does not fit
fails to insert (counted as an insert failure). `simulate` and `mrc` refuse an
`--item-size` of 6 or less, and a cache size that holds no item, with an error
that names `--item-size`.

When all of an insert's four candidate slots are occupied (which can happen
in a cache with free slots), it tries to free one by moving its occupant to
one of the occupant's up to three other slots (fewer when hashes collide),
searching depth first up to `--max-displace` levels; when that fails it
evicts a candidate. On a full cache each level costs about 3 times the one
before, and a depth above 6 prints a warning on stderr that the run may not
finish. No upper limit is enforced, and a very large depth can also overflow
the stack. The default, 2, is cuckoo-cache's own. On the trace
from `cachesim gen zipf --keys 20000 --theta 0.9 --requests 200000 --seed 1
--op get --size 40` (one run per depth; random eviction varies between runs):

- With a 256K cache, depth 2 ran in 0.06 s and depth 8 in 27 s, both at a
  hit rate between 64.0% and 64.2%.
- With a 1152000-byte cache, the hit rate was 88.8% at depth 0, 90.4% at
  depth 2, 90.5% at depths 3 and 4, and 90.5% at depth 8, so the hit rate
  changed little beyond depth 3 or 4.

#### `oracle` engine

```
-p, --policy <POLICY>      Oracle eviction policy [default: belady]
```

| Policy | Description |
|--------|-------------|
| `belady` | Optimal: evict farthest future access |
| `belady-size` | Optimal (size-aware): evict max(distance × size) |

Oracle policies use `next_access_vtime` from the trace and ignore
segcache-specific options (segment size, hash power, TTL). A trace converted
from CSV has `-1` in every row; run `cachesim annotate` on it first. The
engine refuses such a trace when it requests an object that is still in the
cache (a read hit or a write to a cached object), and the error names
`cachesim annotate`. A trace with no repeated object has `-1` in every row
legitimately and is simulated.

The check misses a trace in which no request found its object in the cache,
because the object had been evicted or deleted, or was larger than the cache.
A value of `i64::MAX` counts as annotated.

## Building

```bash
cargo build --release            # target/release/cachesim
cargo test --workspace
```

## License

Apache-2.0
