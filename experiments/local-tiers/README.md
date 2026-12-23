# T7: local-tier filtering on the Mooncake traces

This is T7 of `docs/design/local-tiers.md`. It was run with `cachesim kv tiers`
on this machine; no SystemsLab job was submitted. Every number below is in a
CSV under `results/`, and the file is named next to each table. Model
geometry, capacities and constants are in `results/geometry.csv`.

## Question

How much remote-store traffic do vLLM's GPU prefix cache and LMCache's local
CPU tier remove on the three Mooncake traces? How much do two of the model's
approximations change that answer: A1 (zero request duration) and A5 (an
unbounded remote)?

"Remote traffic" means what a remote store sees, counted by the design's
rules ("What it computes") for a consumer with an unbounded remote and a
per-key connector:

- EXISTS: `min(r + 1, m)` per request, where `m` is the length of the output
  `chunks` and `r` is the remote prefix hit (0 when `m = 0`);
- second-round EXISTS (`exists2`): `r - g` when `L > 0` and `r > g`;
- GET: `max(0, r - g)`;
- PUT: `m - r`.

`batched_exists` is the number of requests that ask the remote at all, which
is the EXISTS count with a batched connector. GET and PUT bytes are the
counts times 37,748,736 bytes, the size of one chunk (Qwen3-8B at TP 1 has one
object per chunk). `local_chunks` is `L` summed over requests and
`gpu_skip_chunks` is `g` summed.

## Inputs

| Input | Identity |
|-------|----------|
| Traces | github.com/kvcache-ai/Mooncake, commit `7edef3e44903c6414ce0ad900871b7caec9c05dd`, `FAST25-release/traces/`. The files last changed in `3cca71daccf2a7afb8fe3f0295358f70e3a69fdb` |
| `conversation_trace.jsonl` | SHA-256 `b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df` |
| `toolagent_trace.jsonl` | SHA-256 `48a2db1a13d3bc05e6330140c64f604ba366df20d3c9e128b5c35a01c1fa5f71` |
| `synthetic_trace.jsonl` | SHA-256 `bd070915a98fc0ed264d7cfef2ce746002eb3076a695ec31ba2674c0111ec131` |
| Conversion | `cachesim convert -f mooncake --chunk-tokens 256` |
| Model | `crates/kvtrace/tests/fixtures/models/qwen3-8b.json` (`--model-config`), TP 1: 147,456 KV bytes per token, 37,748,736 bytes per chunk |
| cachesim | this branch; the scripts build it with `cargo build --release` |
| Independent model | `tiers_model.py`, copied unchanged (SHA-256 `c30e5831ef5bd5a0d1a147ee49c2a62fd15cafd41652f7fad3f4499305542e5c`) from the review of the `kv tiers` change; extended in `model_ext.py` |

Input statistics (`results/inputs.csv`):

| Trace | Requests | Chunks in | Distinct chunks | max_chunks | Span (s) | Input tokens/s |
|-------|----------|-----------|-----------------|------------|----------|----------------|
| conversation | 12,031 | 559,542 | 348,284 | 492 | 3,537 | 40,937 |
| toolagent | 23,608 | 782,217 | 329,993 | 492 | 3,537 | 57,376 |
| synthetic | 3,993 | 237,347 | 81,770 | 747 | 1,022 | 59,876 |

Every conversation request starts with chunk 0. Toolagent requests start
with one of 4 chunks. Synthetic has 1,250 distinct first chunks, and 982 of
its requests have no full chunk.

GPU capacities (`capacities.py`; not measured on a GPU): vLLM's default
`gpu_memory_utilization` of 0.92, times the total memory vLLM's profiling log
commonly reports for the card (79.19 GiB for an H100 80 GB, 139.8 GiB for an
H200 141 GB; not read from a device here), less 16,381,549,654 bytes of BF16
weights (the Hugging Face API's `totalFileSize` for Qwen/Qwen3-8B at revision
`b968826d9c46dd6066d109eabc6255188de91218`), less an assumed 4 GiB for
activations, CUDA graphs and non-torch memory, divided by 147,456 bytes per
token and rounded down to 16-token blocks. H100: 390,288 tokens (1,524
chunks). H200: 796,320 tokens (3,110 chunks). Both hold the largest
`max_chunks`, 747 chunks.

The CPU tier is 5 GiB (LMCache's default) unless stated; 5 GiB is 142 chunks.
The disk tier is off in every run.

## Predictions

The predictions are in `predictions.md`, committed in `c24b6b4` before any
result. One smoke-test run (conversation, GPU off, CPU 5 GiB) was made before
they were written, and its totals were seen, so P2.2 at 5 GiB is not blind.
Outcome of each:

| Prediction | Outcome |
|------------|---------|
| P1.1 zero capacity: `kv expand` rows equal the input's | held |
| P1.2 GPU only: `chunks`, `local_chunks` unchanged | held |
| P1.3 the command equals `tiers_model.py` on every run | held |
| P1.4 counting gives Example 1 and 2 totals | held |
| P2.1 `local_chunks` does not fall as CPU rises | held |
| P2.2 conversation: below 10% at 5 GiB, below 20% at 20 GiB | held |
| P2.3 ceilings within the stated ranges | held; each ceiling equals its distinct-chunk bound exactly, which was not predicted |
| P2.4 conversation within 1% of its ceiling only at 1 TiB or more | held (8 TiB) |
| P2.5 toolagent and synthetic above conversation at 5 GiB | wrong for synthetic |
| P2.6 the command at an unlimited CPU equals the independent ceiling | held |
| P2.7 PUT equals the distinct-chunk count at every CPU size | held |
| P3.1 GPU lowers GET | held |
| P3.2 GPU changes EXISTS by less than 5% | wrong: +11.4% on conversation, +95.7% on toolagent |
| P3.3 H200 removes more GETs than H100 | held |
| P4.1 conversation `prefix` uses one instance | held |
| P4.2 toolagent `prefix` uses at most 4 instances, grouped by first chunk | held (3 instances) |
| P4.3 round-robin within one request of N/4 | held |
| P4.4 `prefix` serves more locally than round-robin on synthetic and toolagent | held |
| P4.5 round-robin 4 × 5 GiB serves less than 1 × 20 GiB | held |
| P5.1 zero duration reproduces the command | held |
| P5.2 duration does not raise `local_chunks` and does not lower PUT | wrong for `local_chunks` on conversation and toolagent; PUT part held |
| P5.3 duration changes `local_chunks`, GET, PUT by under 5% on conversation and toolagent | wrong |
| P6.1 a distinct-chunk-sized remote reproduces the command | held |
| P6.2 GET falls and PUT rises as the remote shrinks | held |
| P6.3 `local_chunks` rises as the remote shrinks, by under 5% | wrong: with the GPU off it falls slightly; with the GPU on it rises from 22 to 5,191 on conversation |

## Results

### Part 1: controls (`results/controls.csv`, `results/examples.csv`)

Zero capacity, on all three traces, with round-robin, session and prefix
routers at 1 and 4 instances (18 runs): `kv expand` of the output has the same
rows as `kv expand` of the input (559,542, 782,217 and 237,347 rows; compared
as Arrow tables, metadata excluded). `local_chunks` and `gpu_skip_chunks` are
0.

GPU only (H100 capacity, CPU off): `chunks` equals the input's on every
request of all three traces and `local_chunks` is 0. `gpu_skip_chunks` is
24,895 (conversation), 278,160 (toolagent) and 17,533 (synthetic).

Every command run on a Mooncake trace in this experiment (87 runs: 21 here,
39 in Part 2, 15 in Part 3, 12 in Part 4) was replayed through
`tiers_model.py`, and every request's `chunks`, `local_chunks`,
`gpu_skip_chunks` and `instance`, and the footer totals, matched. A stage
fails if one does not.

The counting run on the command's output for the design's two examples:

| Example | Arm | EXISTS | 2nd round | GET | PUT | kv expand rows | Design |
|---------|-----|--------|-----------|-----|-----|----------------|--------|
| 1 | filter | 7 | 0 | 1 | 7 | 10 | 7 / 1 / 7, 10 rows |
| 1 | control | 11 | 0 | 7 | 7 | 14 | 11 / 7 / 7, 14 rows |
| 2 | filter | 5 | 2 | 2 | 7 | 10 | 5 (+2) / 2 / 7, 10 rows |
| 2 | control | 22 | 0 | 20 | 7 | 27 | 22 / 20 / 7, 27 rows |

The per-request EXISTS, GET and PUT also match the design's tables.

### Part 2: CPU sweep, one instance, GPU off (`results/sweep.csv`)

Fraction of chunks in served by the CPU tier (`local_frac`):

| CPU | conversation | toolagent | synthetic |
|-----|--------------|-----------|-----------|
| 0 | 0 | 0 | 0 |
| 1 GiB | 0.0231 | 0.1418 | 0.0003 |
| 5 GiB | 0.0407 | 0.2951 | 0.0023 |
| 20 GiB | 0.0432 | 0.3502 | 0.0252 |
| 50 GiB | 0.0441 | 0.3553 | 0.0681 |
| 100 GiB | 0.0489 | 0.3597 | 0.1177 |
| 200 GiB | 0.0661 | 0.3730 | 0.1900 |
| 500 GiB | 0.1713 | 0.4538 | 0.3642 |
| 1 TiB | 0.2633 | 0.5193 | 0.5354 |
| 2 TiB | 0.3367 | 0.5658 | 0.6410 |
| 4 TiB | 0.3699 | 0.5772 | 0.6555 |
| 8 TiB | 0.3764 | 0.5780 | 0.6555 |
| 16 TiB | 0.3776 | 0.5781 | 0.6555 |
| ceiling | 0.3776 | 0.5781 | 0.6555 |

The ceiling is the chunks an unlimited local tier serves: for each request,
the longest prefix found among the chunks of earlier requests, computed
independently of the command (`common.ceiling`). It is 211,258, 452,224 and
155,577 chunks, which is chunks in minus distinct chunks on each trace: every
repeated chunk in these traces is part of a repeated prefix. At 16 TiB (more
than every trace's distinct chunks) the command gives exactly the ceiling.

Conversation's curve has two steps. 1 to 5 GiB captures the shared first
chunks; it then stays between 4.07% and 4.89% from 5 to 100 GiB, and rises
from 200 GiB, where the CPU starts to hold earlier turns of a conversation. It
is within 1% of its ceiling at 8 TiB (0.9969 of it) and not at 4 TiB (0.9798).
Toolagent is at half its ceiling by 5 GiB. Synthetic serves 0.23% at 5 GiB and
needs about 2 TiB to approach its ceiling.

Remote counts at three CPU sizes:

| Trace | CPU | EXISTS | 2nd round | GET | PUT | GET TiB | PUT TiB |
|-------|-----|--------|-----------|-----|-----|---------|---------|
| conversation | 0 | 222,921 | 0 | 211,258 | 348,284 | 7.25 | 11.96 |
| conversation | 5 GiB | 200,170 | 176,186 | 188,507 | 348,284 | 6.47 | 11.96 |
| conversation | 20 GiB | 198,740 | 187,077 | 187,077 | 348,284 | 6.42 | 11.96 |
| toolagent | 0 | 472,072 | 0 | 452,224 | 329,993 | 15.53 | 11.33 |
| toolagent | 5 GiB | 241,215 | 164,216 | 221,367 | 329,993 | 7.60 | 11.33 |
| toolagent | 20 GiB | 198,135 | 174,935 | 178,287 | 329,993 | 6.12 | 11.33 |
| synthetic | 0 | 157,930 | 0 | 155,577 | 81,770 | 5.34 | 2.81 |
| synthetic | 5 GiB | 157,378 | 5 | 155,025 | 81,770 | 5.32 | 2.81 |
| synthetic | 20 GiB | 151,951 | 163 | 149,598 | 81,770 | 5.14 | 2.81 |

PUT is the distinct-chunk count at every CPU size, as the design predicts for
an unbounded remote. When the CPU tier holds the shared first chunk, most
requests have `L > 0` and `r > g`, so almost every GET is repeated in a second
EXISTS round: at 5 GiB on conversation, 176,186 second-round EXISTS against
188,507 GETs.

The design's real-trace check (conversation; 0, 1, 5, 20 GiB; GPU off):
`local_chunks` is 0, 12,947, 22,751 and 24,181, rising with capacity, and the
0 GiB point equals the control. The curve is not flat, so the hit-counter
check the design asks for in that case did not apply.

### Part 3: GPU on (`results/gpu.csv`, `results/diag-gpu-cpu.csv`, `results/summary.csv`)

One instance, CPU 5 GiB:

| Trace | GPU | local_chunks | gpu_skip_chunks | EXISTS | 2nd round | GET | PUT | GET TiB |
|-------|-----|--------------|-----------------|--------|-----------|-----|-----|---------|
| conversation | off | 22,751 | 0 | 200,170 | 176,186 | 188,507 | 348,284 | 6.47 |
| conversation | H100 | 22 | 24,873 | 222,899 | 0 | 186,363 | 348,284 | 6.40 |
| conversation | H200 | 22 | 28,446 | 222,899 | 0 | 182,790 | 348,284 | 6.28 |
| toolagent | off | 230,857 | 0 | 241,215 | 164,216 | 221,367 | 329,993 | 7.60 |
| toolagent | H100 | 124 | 278,036 | 471,948 | 0 | 174,064 | 329,993 | 5.98 |
| toolagent | H200 | 54 | 282,244 | 472,018 | 0 | 169,926 | 329,993 | 5.83 |
| synthetic | off | 552 | 0 | 157,378 | 5 | 155,025 | 81,770 | 5.32 |
| synthetic | H100 | 476 | 17,057 | 157,454 | 1 | 138,044 | 81,770 | 4.74 |
| synthetic | H200 | 458 | 29,624 | 157,472 | 0 | 125,495 | 81,770 | 4.31 |

Relative to GPU off, the H100 GPU lowers GET by 1.1% (conversation), 21.4%
(toolagent) and 11.0% (synthetic), and the H200 by 3.0%, 23.2% and 19.1%.

Turning the GPU on removes almost all CPU hits: `local_chunks` falls from
22,751 to 22 on conversation and from 230,857 to 124 on toolagent. EXISTS
rises by 11.4% and 95.7%, to 22 and 124 below the value with the CPU tier
off (222,921 and 472,072 with CPU 0), the 22 and 124 being the remaining
local chunks. In the model, the CPU tier stops serving once the GPU is
on, and GET falls only by what the GPU itself skips.

The mechanism, from the design's steps: a prefix hit in the CPU needs `c[0]`
in the CPU. Step 5 writes to the CPU only chunks loaded after
`max(Lc, G)`, and step 6 only chunks the remote lacks. The shared first chunk
is in the remote after the first request and in the GPU from then on
(`G >= 1`), so after its first CPU eviction nothing writes it back. With the
GPU off, `c[0]` was in the CPU at lookup for 11,393 of 12,031 conversation
requests; with the H100 GPU, for 11 (`diag-gpu-cpu.csv`; toolagent 20,345
against 19). The command and the independent model agree on this; it follows
from the design and is not an implementation difference. Whether LMCache
behaves this way when it runs was not tested here (see Limits).

### Part 4: four instances, 5 GiB CPU each (`results/instances.csv`)

| Trace | Router | GPU | Requests per instance | local_chunks | gpu_skip | EXISTS | GET | PUT |
|-------|--------|-----|-----------------------|--------------|----------|--------|-----|-----|
| conversation | round-robin | off | 3008 3008 3008 3007 | 22,745 | 0 | 200,176 | 188,513 | 348,284 |
| conversation | prefix (one instance) | off | 0 0 0 12031 | 22,751 | 0 | 200,170 | 188,507 | 348,284 |
| conversation | round-robin | H100 | 3008 3008 3008 3007 | 174 | 27,923 | 222,747 | 183,161 | 348,284 |
| conversation | prefix (one instance) | H100 | 0 0 0 12031 | 22 | 24,873 | 222,899 | 186,363 | 348,284 |
| toolagent | round-robin | off | 5902 5902 5902 5902 | 229,465 | 0 | 242,607 | 222,759 | 329,993 |
| toolagent | prefix (three instances) | off | 3449 9203 0 10956 | 276,335 | 0 | 195,737 | 175,889 | 329,993 |
| toolagent | round-robin | H100 | 5902 5902 5902 5902 | 366 | 280,920 | 471,706 | 170,938 | 329,993 |
| toolagent | prefix (three instances) | H100 | 3449 9203 0 10956 | 255,408 | 23,896 | 216,664 | 172,920 | 329,993 |
| synthetic | round-robin | off | 999 998 998 998 | 594 | 0 | 157,336 | 154,983 | 81,770 |
| synthetic | prefix | off | 1062 1048 956 927 | 2,555 | 0 | 155,375 | 153,022 | 81,770 |
| synthetic | round-robin | H100 | 999 998 998 998 | 460 | 14,153 | 157,470 | 140,964 | 81,770 |
| synthetic | prefix | H100 | 1062 1048 956 927 | 2,404 | 47,310 | 155,526 | 105,863 | 81,770 |

On conversation, `prefix` sends all 12,031 requests to one instance because
every request starts with chunk 0; its rows are the one-instance results
(identical to Part 3's), not a four-instance result. On toolagent, `prefix`
uses three instances: the 18 requests with the fourth first chunk went to the
same instance as those with chunk 0 (10,956 requests together). Only synthetic gives a four-instance
`prefix` result.

Round-robin with four 5 GiB instances serves about what one 5 GiB instance
serves (conversation 22,745 against 22,751; toolagent 229,465 against
230,857), and less than one 20 GiB instance (24,181; 273,937; 5,979 on
synthetic against 594). Toolagent with `prefix` and the GPU on keeps its CPU
hits (255,408), unlike every other GPU-on run on conversation and toolagent.
I do not know why; it was not investigated.

### Part 5: A1, request duration (`results/a1.csv`, `results/summary.csv`)

`model_ext.py` adds a duration
`d = input_tokens / prefill_rate + output_tokens / decode_rate` to each
request. Lookups and loads happen at arrival; stores, the remote PUT and the
GPU update happen at arrival plus `d`. While a request runs, its CPU lookup
hits stay pinned, and in the GPU its present chunks stay pinned and its
missing chunks reserve slots. There is no queueing: when pins and
reservations leave nothing to evict, the GPU goes over capacity and
`gpu_overcommit` counts it. The rates are assumptions, not measurements:

| Setting | Prefill tokens/s | Decode tokens/s |
|---------|------------------|-----------------|
| zero | none | none |
| prefill | 10,000 | none |
| prefill+decode | 10,000 | 50 |
| slow | 2,500 | 25 |

A diagnostic, `prefill+decode-pins-not-held`, releases the CPU pins at
arrival, as at zero duration.

The zero setting reproduced the command exactly (every request's `chunks`,
`L`, `g`, `instance`), and its remote counts equal the counts from replaying
the command's output, in all 12 configurations (3 traces × 4 configurations).

Relative change from zero duration, GPU off, one instance:

| Trace | Setting | local_chunks | EXISTS | GET | PUT |
|-------|---------|--------------|--------|-----|-----|
| conversation | prefill | +3.0% | −0.35% | −0.37% | +0.01% |
| conversation | prefill+decode | +5.7% | −0.79% | −0.84% | +0.08% |
| conversation | slow | +6.1% | −1.74% | −1.86% | +0.60% |
| conversation | prefill+decode, pins not held | −2.8% | +0.18% | +0.19% | +0.08% |
| toolagent | prefill | +3.7% | −3.6% | −3.9% | +0.03% |
| toolagent | prefill+decode | +4.4% | −4.4% | −4.8% | +0.12% |
| toolagent | slow | +15.1% | −15.4% | −16.8% | +0.67% |
| toolagent | prefill+decode, pins not held | +0.55% | −0.68% | −0.74% | +0.12% |
| synthetic | prefill | −2.5% | −0.38% | −0.39% | +0.75% |
| synthetic | prefill+decode | −9.4% | −0.40% | −0.41% | +0.84% |
| synthetic | slow | +2.5% | −1.96% | −2.0% | +3.8% |

With the GPU off, duration raises local hits on conversation and toolagent
and lowers EXISTS and GET; that is the opposite of the direction the design
gives for A1. The diagnostic attributes most of the rise to the held pins:
releasing them at arrival takes conversation from +5.7% to −2.8% and
toolagent from +4.4% to +0.55%. A pinned shared-prefix chunk cannot be evicted
while any request that hit it is running, so the hot prefix stays in the CPU.
PUT rises at every setting by the PUTs of chunks that a request still in
flight had already stored (`dup_put`: 279 on conversation at prefill+decode,
2,102 at slow).

With the GPU on, duration changes the result far more. Conversation, one
instance, H100: `local_chunks` goes from 22 to 24,048 at prefill+decode and
EXISTS falls 10.9%; toolagent goes from 124 to 263,486 at slow and EXISTS
falls 56.3%. These runs have large `gpu_overcommit` counts (13,737 and 47,113):
in-flight requests hold more chunks than the GPU has, so the shared prefix is
evicted from the GPU, `G` drops to 0, the load writes `c[0]` back into the CPU,
and the CPU tier serves again (Part 3's mechanism, reversed). At these rates
one instance receives 4 to 6 times the 10,000 prefill tokens/s assumed (input
tokens/s above), so a real instance would queue requests, which the model does
not do; the one-instance GPU-on rows at prefill+decode and slow describe an
overloaded instance and are not an estimate for a deployment. The
four-instance rows overcommit less (11 times on conversation at
prefill+decode) and still move: conversation `local_chunks` from 174 to 17,657,
EXISTS −8.0%.

### Part 6: A5, finite remote (`results/a5.csv`, `results/a5-exists-touch.csv`)

`model_ext.py` replaces the ever-stored set with an LRU of `remote_chunks`
chunks. A GET moves its chunk to the most-recent end and a PUT inserts there.
In `a5.csv` an EXISTS leaves recency unchanged; in `a5-exists-touch.csv` each
EXISTS hit also moves its chunk. Which a real store does depends on the store;
it was not checked for any store here. Sizes are fractions of each trace's
distinct-chunk count; the 1.0 size reproduced the command exactly (and its
counts equal the replay counts) in all 12 configurations under both rules.

Conversation, one instance, EXISTS leaves recency alone:

| Remote | Remote GiB | local_chunks (GPU off) | GET | PUT | re-PUT | local_chunks (H100) | EXISTS (H100) | GET (H100) |
|--------|------------|------------------------|-----|-----|--------|---------------------|---------------|------------|
| 0.01 | 122.4 | 22,702 | 7,102 | 529,738 | 181,454 | 5,191 | 36,079 | 4,689 |
| 0.05 | 612.2 | 22,722 | 88,985 | 447,835 | 99,551 | 1,059 | 122,161 | 86,602 |
| 0.1 | 1,224.4 | 22,737 | 136,866 | 399,939 | 51,655 | 433 | 170,779 | 134,618 |
| 0.25 | 3,061.1 | 22,750 | 181,045 | 355,747 | 7,463 | 166 | 215,264 | 178,876 |
| 0.5 | 6,122.2 | 22,751 | 186,605 | 350,186 | 1,902 | 144 | 220,834 | 184,423 |
| 1.0 | 12,244.4 | 22,751 | 188,507 | 348,284 | 0 | 22 | 222,899 | 186,363 |

A smaller remote turns GETs into PUTs: at 1% of the distinct chunks (122 GiB),
conversation's GET falls from 188,507 to 7,102 and PUT rises from 348,284 to
529,738, of which 181,454 are re-PUTs of evicted chunks. GET falls and PUT
rises monotonically with every configuration on every trace.

With the GPU off, the local result barely moves: `local_chunks` changes by
−0.22% on conversation and −0.01% on toolagent at the 1% remote, and not at
all on synthetic. It falls rather than rises: more re-stored chunks pass
through the CPU and evict the shared prefix.

With the GPU on, `local_chunks` rises as the remote shrinks (conversation 22 to
5,191; toolagent 124 to 31,907), but only under the rule that an EXISTS does
not refresh recency. The shared first chunk is always in the GPU, so it is
never fetched; with EXISTS not refreshing it, it ages out of the remote, is
PUT again, and step 6 writes it back to the CPU. In `a5-exists-touch.csv` the
GPU-on `local_chunks` is 22 and 124 at every remote size, and GET and PUT are
close to the other rule's.

## What was measured and what was inferred

Measured, in the model, deterministic (one run each; no run-to-run noise
exists, and the full regeneration gave the same tables):

- every table above, on the three pinned traces, for the stated
  configurations;
- that the command and `tiers_model.py` agree on every request of every run;
- that both extensions reduce to the command at zero duration and at a
  remote of the distinct-chunk count.

Inferred from reading the model, not from measurement:

- the mechanisms given for Part 3 (CPU tier starved of the shared prefix when
  the GPU is on), Part 5 (held pins protect the hot prefix; the diagnostic
  supports it) and Part 6 (the GPU-held prefix ages out of an LRU remote when
  EXISTS does not refresh it; the EXISTS-refresh variant supports it).

Not measured: anything about a real deployment. No vLLM, LMCache or remote
store was run. The GPU capacities and the prefill and decode rates are
assumptions. The numbers say what the model does with these traces, not what
a cluster serving them would send to its remote.

## Limits

- The GPU-on result in Part 3 rests on the design's step 5 (loads skip chunks
  the GPU holds, so they are not written to the CPU). If LMCache's retrieve
  writes masked chunks to the CPU, or a deployment's GPU evicts the shared
  prefix (A1 and A2 both make that likelier), the CPU tier serves again.
  Part 5 shows how sensitive this is: modest concurrency brings the CPU hits
  back.
- A1's model has no queueing and does not model CPU buffers held by puts in
  flight or other requests' allocations (A6). The one-instance traces are
  above the assumed per-instance prefill rate.
- A1 uses one duration for both visibility and pins. In LMCache the stores
  happen during prefill, and the lookup pins end at the request's next save,
  so visibility and pins in a real engine are shorter than prefill + decode.
- A5's result with the GPU on depends on whether an EXISTS refreshes recency
  in the remote; the two variants bracket it.
- Qwen3-8B's `max_position_embeddings` is 40,960 (its Hugging Face
  `config.json` at the revision above). The traces have prompts up
  to 126,195 tokens (conversation, toolagent) and 191,378 (synthetic), which a
  Qwen3-8B deployment serves only with RoPE scaling enabled.
- A2, A3, A4 and A6 to A10 are not estimated here. The disk tier was off.
- Mooncake's partial last blocks are dropped by the converter (A10), so
  reuse is understated equally for local and remote.

## Reproducing

From a clean checkout, with `/usr/bin/python3` and pyarrow in the user site
directory:

```bash
experiments/local-tiers/run.sh /path/outside/the/repo
```

It downloads the traces at the pinned commit if absent, checks their SHA-256,
builds `cachesim` with `cargo build --release`, and runs the stages
`prepare examples controls sweep gpu instances a1 a5 a5x diag summary`
(about 6 minutes here). Each stage can be run alone:
`run.sh DATA STAGE...`. Every `cachesim` command line is appended to
`DATA/commands.log`. The tables are rewritten in `experiments/local-tiers/results/`;
`git diff experiments/local-tiers/results` is empty when the numbers
reproduce.
