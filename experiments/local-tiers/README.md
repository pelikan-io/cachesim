# Local-tier filtering on the Mooncake traces

The experiment that `docs/design/local-tiers.md` lists under Validation for
the Mooncake traces, run with `cachesim kv tiers`. Every number below is in a
CSV under `results/`, and the file is named next to each table. Model
geometry, GPU and CPU capacities, and the constants and assumptions they are
computed from are in `results/geometry.csv`.

A chunk is 256 tokens of a prompt, the converter's default. The model is
Qwen3-8B at tensor parallelism 1 (TP 1: the KV cache is not split across
GPUs), so one chunk is one stored object of 37,748,736 bytes. Terms used in
the summary (`local_chunks`, the two EXISTS rounds, GET and PUT) are defined
under Terms.

## Summary

All of these are results of the model (the design's steps, implemented by
`cachesim kv tiers` and by the independent `tiers_model.py`, which agree on
every request). No vLLM, LMCache or remote store was run.

- GPU off, one instance, the 5 GiB CPU tier (142 chunks) serves 4.07% of the
  chunks in on conversation, 29.5% on toolagent and 0.23% on synthetic.
  On all three traces, with the GPU off or the H100, 199 to 375 requests load
  more chunks than the CPU tier can free (220 on conversation with the GPU
  off); by a reading of the LMCache source those loads cannot complete, so
  these figures may not be reachable in LMCache at that size (Part 3).
- With the H100 GPU on, the 5 GiB CPU tier serves almost nothing on
  conversation (22 chunks, against 22,751 with the GPU off) and toolagent (124
  against 230,857). This happens when the CPU tier is no larger than the
  largest burst of chunks written or refreshed in it between two lookups of a
  shared prefix that the GPU still holds. Conversation recovers at 20 GiB;
  toolagent recovers mostly at 50 GiB and fully at 100 GiB (Part 3). The
  collapse is a model result that agrees with a reading of the LMCache v0.5.5
  and vLLM v0.31.0 source; it has not been confirmed by running LMCache.
  Its mechanism comes from LMCache's lookup and store rules and does not
  carry over to vLLM's own CPU offloading (`OffloadingConnector`). By a
  reading of the source at v0.26.0 and v0.31.0, that path starts its CPU
  lookup after the GPU hit, and a request with no CPU hit offers all its full
  prompt chunks to the CPU tier, including those the GPU holds. How many
  chunks that tier would serve on these traces was not measured.
- What the remote sees at 5 GiB, one instance, GPU off against H100: GET
  falls 1.1% on conversation, 21.4% on toolagent and 11.0% on synthetic.
  EXISTS over both rounds falls 40.8% on conversation and rises 16.4% on
  toolagent. PUT equals the distinct-chunk count in every run with an
  unbounded remote and zero duration (11.96 TiB on conversation).
- A1 is the design's approximation that a request takes no time. With the GPU
  on, giving requests a prefill and decode time (the prefill+decode and slow
  settings of Part 5) brings CPU hits back in the model on conversation and
  toolagent (synthetic's did not collapse with the GPU on). The model holds a
  request's CPU pins until the request ends, and in-flight requests reserve
  GPU slots and push the shared prefix out of the GPU. On conversation the
  held pins alone account for it: with a GPU that never evicts, the values
  change by at most 0.6%. On toolagent with one instance, at prefill+decode
  the GPU alone gives 118,105 of the 144,498 chunks, and at slow neither alone
  gives more than 37,719 of 263,486. LMCache releases the pins before the
  store, and vLLM refuses a request that does not fit (both read in the
  source, not run), so the rows with held pins overstate the effect. At every
  setting the assumed prefill rate is below the trace's input rate per
  instance, so no A1 row estimates a deployment (Part 5).
- A5 is the design's approximation that the remote is unbounded. A smaller
  remote turns GETs into PUTs. At 1% of the distinct chunks (122.4 GiB),
  conversation's GET falls from 188,507 to 7,102 and PUT rises from 348,284 to
  529,738 (Part 6).
- Chunks held in the CPU tier after a request's first CPU miss (CACHESIM-88,
  `stranded.md`). They occupy up to 41.6% of the tier on average with the GPU
  off, but cost at most 0.535% of remote GET. A tail-first recency order
  lowers GET by under 0.3% wherever no request overflows the tier.
- CPU-tier eviction by session next arrival on Qwen-Bailian (CACHESIM-78,
  `session-eviction.md`). With the GPU off, an offline bound is 21% to 332%
  above LRU's CPU hits and chunk-level Belady reaches 99.5% or more of that
  gap. A session-level oracle takes 79% to 95% of it on traceA but falls
  below LRU on coder at 10 to 50 GiB, where reuse crosses sessions; a
  session EWMA beats LRU in 11 of 12 arms.
- Revisit-distance write admission (CACHESIM-73, `revisit.md`, predictions in
  `revisit-predictions.md`), on four Qwen-Bailian files. With its turnover
  gate it raised GPU-off local chunks on every high-turnover arm of
  `qwen_traceA` (+0.26% to +28.70%) and lowered them on 7 of 7 arms of
  `qwen_thinking` and 8 of 9 of `qwen_coder`. Without the gate it lowered
  them on every low-turnover arm (−22.66% to −71.06%). The H100 CPU-tier
  collapse appears on Bailian: one-instance H100 GET is the same within 27
  chunks from 5 to 50 GiB on all four files.
- Quick-demotion CPU-tier eviction (CACHESIM-87, `quick-demotion.md`,
  predictions in `quick-demotion-predictions.md`). With the GPU off, S3-FIFO
  raises local chunks over LRU in 19 of 20 arms (−3.5% on thinking at 50 GiB
  to +180% on coder at 5 GiB; +47.7% on `qwen_traceB` at 5 GiB) and ARC in
  20 of 20, taking up to 78.6% of the gap to the offline bound. With the
  H100, both lower remote GET on every Bailian arm, by up to 68% (ARC on
  traceB at 50 GiB), where LRU's GET is the same within 2 chunks from 5 to
  50 GiB.

## Question

How much remote-store traffic do vLLM's GPU prefix cache and LMCache's local
CPU tier remove on the three Mooncake traces? How much do two of the model's
approximations change that answer: A1 (zero request duration) and A5 (an
unbounded remote)?

## Terms

A request's prompt is the chunk list `c[0..n)`; `c[0]` is its first chunk.
For one request:

- `G`: the GPU prefix hit, the number of leading chunks of `c` the GPU tier
  holds (capped at `(input_tokens - 1) / 256`, rounded down).
- `Lc`: the CPU prefix hit. With the disk tier off, as in every run here,
  `L = Lc`: the chunks served by the CPU tier, so the remote is not asked
  about them. `local_chunks` is `L` summed over requests.
- `r`: the remote prefix hit on `c[L..n)`.
- `g = max(0, G - L)`: chunks after `L` that the GPU holds, which the engine
  does not load from the remote. `gpu_skip_chunks` is `g` summed.

Step numbers are those of "Steps for one request" in the design: step 3 is
the CPU lookup, step 5 the loads from the remote (they write chunks
`c[max(Lc, G)..L + r)` into the CPU tier), step 6 the stores (they write the
chunks the remote lacks, `c[L + r..n)`, into the CPU tier and the remote),
step 7 the GPU update.

What a remote store sees is counted by the design's rules ("What it
computes") for a consumer with an unbounded remote and a per-key connector,
where `m` is the number of chunks in the output `chunks` (`n - L`):

- EXISTS (first round): `min(r + 1, m)` per request, 0 when `m = 0`;
- second-round EXISTS (`exists2`): `r - g` when `L > 0` and `r > g`;
- EXISTS total (`exists_total`): the sum of the two rounds;
- GET: `max(0, r - g)`;
- PUT: `m - r`.

The first round is the lookup's existence check on the chunks after the local
hit. The second round happens when the hits span the CPU tier and the remote:
LMCache's retrieve then checks the backends again for the chunks it will fetch
(the design's `get_block_mapping`). A re-PUT (Part 6) is a PUT of a chunk the
remote held before and has since evicted.

`batched_exists` is the number of requests that ask the remote at all, which
is the EXISTS count with a batched connector. GET and PUT bytes are the
counts times 37,748,736 bytes, the size of one chunk (Qwen3-8B at TP 1 has one
object per chunk).

## Inputs

| Input | Identity |
|-------|----------|
| Traces | github.com/kvcache-ai/Mooncake, commit `7edef3e44903c6414ce0ad900871b7caec9c05dd`, `FAST25-release/traces/`. The files last changed in `3cca71daccf2a7afb8fe3f0295358f70e3a69fdb` |
| `conversation_trace.jsonl` | SHA-256 `b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df` |
| `toolagent_trace.jsonl` | SHA-256 `48a2db1a13d3bc05e6330140c64f604ba366df20d3c9e128b5c35a01c1fa5f71` |
| `synthetic_trace.jsonl` | SHA-256 `bd070915a98fc0ed264d7cfef2ce746002eb3076a695ec31ba2674c0111ec131` |
| Conversion | `cachesim convert -f mooncake --chunk-tokens 256` |
| Model | `crates/kvtrace/tests/fixtures/models/qwen3-8b.json` (`--model-config`), TP 1: 147,456 KV bytes per token, 37,748,736 bytes per chunk |
| cachesim | the crates at commit `e83a3ea`; the scripts build them with `cargo build --release` |
| Independent model | `tiers_model.py`, SHA-256 `c30e5831ef5bd5a0d1a147ee49c2a62fd15cafd41652f7fad3f4499305542e5c`, written from the design document without reference to the Rust code; extended in `model_ext.py` |

Input statistics (`results/inputs.csv`):

| Trace | Requests | Chunks in | Distinct chunks | max_chunks | Span (s, rounded) | Input tokens/s |
|-------|----------|-----------|-----------------|------------|----------|----------------|
| conversation | 12,031 | 559,542 | 348,284 | 492 | 3,537 | 40,937 |
| toolagent | 23,608 | 782,217 | 329,993 | 492 | 3,537 | 57,376 |
| synthetic | 3,993 | 237,347 | 81,770 | 747 | 1,022 | 59,876 |

Every conversation request starts with chunk 0. Toolagent requests start
with one of 4 chunks. Synthetic has 1,250 distinct first chunks, and 982 of
its requests have no full chunk.

GPU capacities (`capacities.py`; not measured on a GPU): vLLM's default
`gpu_memory_utilization` of 0.92, times an assumed total memory of 79.19 GiB
for an H100 80 GB and 139.8 GiB for an H200 141 GB (no source is cited for
these two values and they were not read from a device), less 16,381,549,654
bytes of BF16 weights (the Hugging Face API's `totalFileSize` for
Qwen/Qwen3-8B at revision `b968826d9c46dd6066d109eabc6255188de91218`), less an
assumed 4 GiB for activations, CUDA graphs and non-torch memory, divided by
147,456 bytes per token and rounded down to 16-token blocks. H100: 390,288
tokens (1,524 chunks). H200: 796,320 tokens (3,110 chunks). Both hold the
largest `max_chunks`, 747 chunks.

The CPU tier is 5 GiB (LMCache's default) unless stated; 5 GiB is 142 chunks.
The disk tier is off in every run.

## Predictions

The predictions are in `predictions.md`, committed before any result (the
commit is in the pull request that added this directory). One smoke-test run
(conversation, GPU off, CPU 5 GiB) was made before they were written, and its
totals were seen. That run informed P2.1 and P2.2 at the 5 GiB point, the
conversation half of P2.5, and the value P4.1 compares against, so those are
not blind. Outcome of each:

| Prediction | Outcome |
|------------|---------|
| P1.1 zero capacity: `kv expand` rows equal the input's | held |
| P1.2 GPU only: `chunks`, `local_chunks` unchanged | held |
| P1.3 the command equals `tiers_model.py` on every run | held on every Mooncake run; the scripts do not compare the four example runs |
| P1.4 counting gives Example 1 and 2 totals | held |
| P2.1 `local_chunks` does not fall as CPU rises | held |
| P2.2 conversation: below 10% at 5 GiB, below 20% at 20 GiB | held |
| P2.3 ceilings within the stated ranges | held; each ceiling equals its distinct-chunk bound exactly, which was not predicted |
| P2.4 conversation within 1% of its ceiling only at 1 TiB or more | held (8 TiB) |
| P2.5 toolagent and synthetic above conversation at 5 GiB | wrong for synthetic |
| P2.6 the command at an unlimited CPU equals the independent ceiling | held |
| P2.7 PUT equals the distinct-chunk count at every CPU size | held |
| P3.1 GPU lowers GET | held |
| P3.2 GPU changes EXISTS by less than 5% | wrong. Scored on the first EXISTS round: +11.4% on conversation, +95.7% on toolagent. Over both rounds: −40.8% and +16.4% |
| P3.3 H200 removes more GETs than H100 | held |
| P4.1 conversation `prefix` uses one instance | held |
| P4.2 toolagent `prefix` uses at most 4 instances, grouped by first chunk | held (3 instances) |
| P4.3 round-robin within one request of N/4 | held |
| P4.4 `prefix` serves more locally than round-robin on synthetic and toolagent | held |
| P4.5 round-robin 4 × 5 GiB serves less than 1 × 20 GiB | held |
| P5.1 zero duration reproduces the command | held |
| P5.2 duration does not raise `local_chunks` and does not lower PUT | wrong for `local_chunks` on all three traces (synthetic: +2.5% at slow with the GPU off, +15.5% to +23.9% with one instance and the H100); the PUT part held |
| P5.3 duration changes `local_chunks`, GET, PUT by under 5% on conversation and toolagent | wrong. With the GPU off the largest change is −16.8% (toolagent GET at slow) and `local_chunks` rises up to 15.1%; with the GPU on `local_chunks` goes from 124 to 263,486 (toolagent, slow) |
| P6.1 a distinct-chunk-sized remote reproduces the command | held |
| P6.2 GET falls and PUT rises as the remote shrinks | held |
| P6.3 `local_chunks` rises as the remote shrinks, by under 5% | wrong: with the GPU off it falls slightly on conversation and toolagent and does not change on synthetic; with the GPU on it rises from 22 to 5,191 on conversation |

## Results

### Part 1: controls (`results/controls.csv`, `results/examples.csv`)

Zero capacity, on all three traces, with round-robin, session and prefix
routers at 1 and 4 instances (18 runs): `kv expand` of the output has the same
rows as `kv expand` of the input (559,542, 782,217 and 237,347 rows; compared
as Arrow tables, metadata excluded). `local_chunks` and `gpu_skip_chunks` are
0.

GPU only (H100 capacity, CPU off): `chunks` equals the input's on every
request of all three traces and `local_chunks` is 0. `gpu_skip_chunks` is
24,895 (conversation), 278,160 (toolagent) and 17,533 (synthetic). The stage
exits non-zero if any control fails.

Every command run on a Mooncake trace in this experiment (each row of
`controls.csv`, `sweep.csv`, `cpu-gpu.csv`, `gpu.csv` and `instances.csv`) was
replayed through `tiers_model.py`, and every request's `chunks`,
`local_chunks`, `gpu_skip_chunks` and `instance`, and the footer totals,
matched. A stage fails if one does not.

The counting run on the command's output for the design's two examples. The
filter arm is the request trace passed through `kv tiers` with the
example's tiers; the control arm is the unfiltered trace, every chunk sent to
the remote:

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
from 200 GiB. Which requests the hits above 200 GiB come from was not checked;
earlier turns of the same conversation are a guess. It is within 1% of its
ceiling at 8 TiB (0.9969 of it) and not at 4 TiB (0.9798). Toolagent is at
half its ceiling by 5 GiB. Synthetic serves 0.23% at 5 GiB and needs about 2
TiB to approach its ceiling.

Remote counts at three CPU sizes:

| Trace | CPU | EXISTS | 2nd round | EXISTS total | GET | PUT | GET TiB | PUT TiB |
|-------|-----|--------|-----------|--------------|-----|-----|---------|---------|
| conversation | 0 | 222,921 | 0 | 222,921 | 211,258 | 348,284 | 7.25 | 11.96 |
| conversation | 5 GiB | 200,170 | 176,186 | 376,356 | 188,507 | 348,284 | 6.47 | 11.96 |
| conversation | 20 GiB | 198,740 | 187,077 | 385,817 | 187,077 | 348,284 | 6.42 | 11.96 |
| toolagent | 0 | 472,072 | 0 | 472,072 | 452,224 | 329,993 | 15.53 | 11.33 |
| toolagent | 5 GiB | 241,215 | 164,216 | 405,431 | 221,367 | 329,993 | 7.60 | 11.33 |
| toolagent | 20 GiB | 198,135 | 174,935 | 373,070 | 178,287 | 329,993 | 6.12 | 11.33 |
| synthetic | 0 | 157,930 | 0 | 157,930 | 155,577 | 81,770 | 5.34 | 2.81 |
| synthetic | 5 GiB | 157,378 | 5 | 157,383 | 155,025 | 81,770 | 5.32 | 2.81 |
| synthetic | 20 GiB | 151,951 | 163 | 152,114 | 149,598 | 81,770 | 5.14 | 2.81 |

PUT is the distinct-chunk count at every CPU size, as the design predicts for
an unbounded remote. When the CPU tier holds a shared first chunk, most
requests have `L > 0` and `r > g`, so most GETs are repeated in a second
EXISTS round: at 5 GiB, 176,186 second-round EXISTS against 188,507 GETs on
conversation and 164,216 against 221,367 on toolagent. Synthetic, with no
first chunk most requests share, has 5. As a result the 5 GiB CPU tier alone
raises conversation's EXISTS total from 222,921 to 376,356, while it lowers
the first round from 222,921 to 200,170.

The design's real-trace check (conversation; 0, 1, 5, 20 GiB; GPU off):
`local_chunks` is 0, 12,947, 22,751 and 24,181, rising with capacity, and the
0 GiB point equals the control. The curve is not flat, so the hit-counter
check the design asks for in that case did not apply.

### Part 3: GPU on (`results/gpu.csv`, `results/cpu-gpu.csv`, `results/request-size.csv`, `results/diag-gpu-cpu.csv`, `results/summary.csv`)

One instance, CPU 5 GiB:

| Trace | GPU | local_chunks | gpu_skip_chunks | EXISTS | 2nd round | EXISTS total | GET | PUT | GET TiB |
|-------|-----|--------------|-----------------|--------|-----------|--------------|-----|-----|---------|
| conversation | off | 22,751 | 0 | 200,170 | 176,186 | 376,356 | 188,507 | 348,284 | 6.47 |
| conversation | H100 | 22 | 24,873 | 222,899 | 0 | 222,899 | 186,363 | 348,284 | 6.40 |
| conversation | H200 | 22 | 28,446 | 222,899 | 0 | 222,899 | 182,790 | 348,284 | 6.28 |
| toolagent | off | 230,857 | 0 | 241,215 | 164,216 | 405,431 | 221,367 | 329,993 | 7.60 |
| toolagent | H100 | 124 | 278,036 | 471,948 | 0 | 471,948 | 174,064 | 329,993 | 5.98 |
| toolagent | H200 | 54 | 282,244 | 472,018 | 0 | 472,018 | 169,926 | 329,993 | 5.83 |
| synthetic | off | 552 | 0 | 157,378 | 5 | 157,383 | 155,025 | 81,770 | 5.32 |
| synthetic | H100 | 476 | 17,057 | 157,454 | 1 | 157,455 | 138,044 | 81,770 | 4.74 |
| synthetic | H200 | 458 | 29,624 | 157,472 | 0 | 157,472 | 125,495 | 81,770 | 4.31 |

Relative to GPU off, the H100 GPU lowers GET by 1.1% (conversation), 21.4%
(toolagent) and 11.0% (synthetic), and the H200 by 3.0%, 23.2% and 19.0%.

EXISTS, H100 against GPU off: the first round rises by 11.4% on conversation
and 95.7% on toolagent, and the total over both rounds falls by 40.8% on
conversation and rises by 16.4% on toolagent. At 5 GiB with the GPU on there is
almost no second round, because the second round needs `L > 0`.

With the GPU on, the 5 GiB CPU tier serves almost nothing: `local_chunks` falls
from 22,751 to 22 on conversation and from 230,857 to 124 on toolagent. The
mechanism, from the design's steps: a CPU hit needs `c[0]` in the CPU tier.
With the GPU on, `c[0]` is in the GPU at almost every lookup (12,030 of 12,031
conversation requests, `diag-gpu-cpu.csv`), so `G >= 1`. Step 5 then writes to
the CPU only chunks from `max(Lc, G)` on, and step 6 only chunks the remote
lacks; `c[0]` is in the remote after the first request. So while the GPU holds
`c[0]`, nothing writes it back into the CPU tier after an eviction. It is
written back when a request arrives and the GPU no longer holds it, which is
rare here (the GPU lacks it at 26 of 23,608 toolagent requests, 4 of them the
first use of a first chunk). `c[0]` is evicted when about as
many chunks as the tier holds are written into it, or refreshed by hits on
other prefixes, between two lookups of `c[0]`. A later chunk of the shared
prefix can be evicted by a smaller burst (`c[1]` at a largest write of 141
chunks, in the request-size rows below). With the GPU off, `G = 0`, the next
load writes `c[0]` back, and the tier recovers after each eviction. `c[0]` was
in the CPU at lookup for 11,393 of 12,031 conversation requests with the GPU
off and for 11 with the H100 (toolagent 20,345 against 19).

The condition is therefore a CPU tier no larger than the largest burst of
chunks written or refreshed in it between two lookups of a shared prefix that
the GPU still holds. The CPU sweep
with the H100 on shows it (`cpu-gpu.csv`; one instance; EXISTS is the total
over both rounds):

| Trace | CPU | CPU chunks | local_chunks, GPU off | local_chunks, H100 | EXISTS, GPU off | EXISTS, H100 | GET, GPU off | GET, H100 |
|-------|-----|------------|-----------------------|--------------------|-----------------|--------------|--------------|-----------|
| conversation | 5 GiB | 142 | 22,751 | 22 | 376,356 | 222,899 | 188,507 | 186,363 |
| conversation | 10 GiB | 284 | 23,810 | 22 | 383,129 | 222,899 | 187,448 | 186,363 |
| conversation | 15 GiB | 426 | 24,063 | 194 | 385,113 | 222,727 | 187,195 | 186,363 |
| conversation | 20 GiB | 568 | 24,181 | 24,173 | 385,817 | 385,111 | 187,077 | 186,363 |
| conversation | 30 GiB | 853 | 24,331 | 24,315 | 385,517 | 384,969 | 186,927 | 186,363 |
| conversation | 50 GiB | 1,422 | 24,681 | 24,681 | 384,817 | 384,603 | 186,577 | 186,363 |
| conversation | 100 GiB | 2,844 | 27,345 | 27,345 | 379,489 | 379,489 | 183,913 | 183,913 |
| toolagent | 5 GiB | 142 | 230,857 | 124 | 405,431 | 471,948 | 221,367 | 174,064 |
| toolagent | 10 GiB | 284 | 259,976 | 244 | 385,121 | 471,828 | 192,248 | 174,064 |
| toolagent | 15 GiB | 426 | 269,219 | 1,009 | 377,350 | 471,067 | 183,005 | 174,064 |
| toolagent | 20 GiB | 568 | 273,937 | 23,557 | 373,070 | 621,456 | 178,287 | 174,064 |
| toolagent | 30 GiB | 853 | 276,448 | 33,525 | 370,231 | 611,516 | 175,776 | 174,064 |
| toolagent | 50 GiB | 1,422 | 277,899 | 268,304 | 368,323 | 377,667 | 174,325 | 174,064 |
| toolagent | 100 GiB | 2,844 | 281,326 | 281,326 | 361,545 | 361,545 | 170,898 | 170,898 |
| synthetic | 5 GiB | 142 | 552 | 476 | 157,383 | 157,455 | 155,025 | 138,044 |
| synthetic | 10 GiB | 284 | 1,847 | 1,866 | 156,090 | 156,071 | 153,730 | 138,044 |
| synthetic | 15 GiB | 426 | 3,561 | 3,639 | 154,513 | 154,301 | 152,016 | 138,044 |
| synthetic | 20 GiB | 568 | 5,979 | 5,206 | 152,114 | 152,735 | 149,598 | 138,044 |
| synthetic | 30 GiB | 853 | 8,364 | 7,683 | 149,582 | 150,260 | 147,213 | 138,044 |
| synthetic | 50 GiB | 1,422 | 16,168 | 14,975 | 141,886 | 143,051 | 139,409 | 137,974 |
| synthetic | 100 GiB | 2,844 | 27,943 | 27,943 | 130,104 | 130,104 | 127,634 | 127,634 |

On conversation every request looks up `c[0]`, so the burst between two lookups
is what one request writes: at most 490 chunks (`max_cpu_write` in
`request-size.csv`). The collapse holds at 15 GiB (426 chunks) and is gone at
20 GiB (568 chunks). On toolagent, four first chunks share one CPU tier, so
requests with the other prefixes also write and refresh chunks between two
lookups of a given prefix; the collapse is partial at 20 and 30 GiB, and
`local_chunks` with the H100 is 268,304 against 277,899 with the GPU off at 50
GiB and equal at 100 GiB. Synthetic has no prefix that most requests share, and
with the H100 its CPU hits stay close to the GPU-off values at every size (the
largest absolute gap is at 50 GiB, 14,975 against 16,168; the largest relative
gap is 13.8%, at 5 GiB).

The same condition, tested by request size (`request-size.csv`; one
instance, 5 GiB; the trace restricted to requests of at most N chunks; run
through `tiers_model.py`, not the command):

| Trace | N | Requests | local_chunks, GPU off | local_chunks, H100 | Largest write, H100 | Requests evicting a `c[0]`, H100 | Requests evicting a `c[1]`, H100 |
|-------|---|----------|-----------------------|--------------------|---------------------|----------------------------------|----------------------------------|
| conversation | 100 | 10,688 | 21,375 | 21,375 | 98 | 0 | 0 |
| conversation | 142 | 11,346 | 22,691 | 22,691 | 140 | 0 | 0 |
| conversation | 143 | 11,357 | 22,702 | 12,025 | 141 | 0 | 1 |
| conversation | 144 | 11,364 | 22,702 | 6,504 | 142 | 1 | 1 |
| conversation | 200 | 11,649 | 22,717 | 48 | 198 | 1 | 1 |
| conversation | all | 12,031 | 22,751 | 22 | 490 | 1 | 1 |
| toolagent | 100 | 22,409 | 251,408 | 19,521 | 98 | 18 | 18 |
| toolagent | 142 | 23,012 | 242,430 | 3,158 | 140 | 20 | 20 |
| toolagent | 143 | 23,021 | 242,318 | 1,246 | 141 | 20 | 20 |
| toolagent | 144 | 23,028 | 242,180 | 1,246 | 142 | 20 | 20 |
| toolagent | 200 | 23,275 | 236,932 | 88 | 198 | 21 | 21 |
| toolagent | all | 23,608 | 230,857 | 124 | 490 | 26 | 26 |

The largest write is the most chunks one request writes into the CPU tier (its
loads and stores). An eviction column counts the requests during which a chunk
that is some request's `c[0]` (or `c[1]`, not counting chunks that are also a
`c[0]`) was in the CPU tier before the request and not after it; on
conversation these are chunks 0 and 1, which every request starts with.

With requests of at most 142 chunks, no conversation request writes more than
140 chunks, the shared prefix stays, and conversation gives 22,691 with and
without the GPU. With 143-chunk requests the largest write is 141: `c[0]`
stays but `c[1]` is evicted once, which halves the GPU-on figure. With
144-chunk requests the largest write is 142, the tier's size, `c[0]` is
evicted once, and the figure halves again. Toolagent's GPU-on figure is low
already at 100 chunks, where the largest write is 98: requests with its other
prefixes write and refresh chunks between two lookups of a given prefix, so
the prefixes evict each other.

The command and the independent model agree on every row of `gpu.csv` and
`cpu-gpu.csv`; the collapse follows from the design's steps and is not an
implementation difference. The LMCache v0.5.5 and vLLM v0.31.0 source was
read for this and does not contradict the collapse. Neither program was run,
so it is not confirmed (see Limits).
Design approximation A6 (which chunks of an oversized store are kept) was
ruled out as the cause: in LMCache the store starts after the lookup hit, so
the shared first chunk is not in it and is evicted either way.

Loads larger than the CPU tier (`diag-gpu-cpu.csv`, one instance, 5 GiB).
In the model, 218 conversation requests load more than 142 chunks with the
GPU off, and 220 load more than the tier can free while their own CPU hits
are pinned (142 minus `Lc`); with the H100, both counts are 218. Toolagent:
200 and 201 with the GPU off, 199 with the H100. Synthetic: 375 with the GPU
off, 319 with the H100. The model streams such a load chunk by chunk. By the
source reading, LMCache allocates every buffer of a load before releasing any
and waits for buffers without a limit, so such a load cannot complete; the
request then times out and fails. The 5 GiB figures, with the GPU on or off
and on all three traces, may therefore not be reachable in LMCache at that
size. This was read in the source, not run.

### Part 4: four instances, 5 GiB CPU each (`results/instances.csv`, `results/instances-per-instance.csv`)

| Trace | Router | GPU | Requests per instance | local_chunks | gpu_skip | EXISTS | EXISTS total | GET | PUT |
|-------|--------|-----|-----------------------|--------------|----------|--------|--------------|-----|-----|
| conversation | round-robin | off | 3008 3008 3008 3007 | 22,745 | 0 | 200,176 | 378,639 | 188,513 | 348,284 |
| conversation | prefix (one instance) | off | 0 0 0 12031 | 22,751 | 0 | 200,170 | 376,356 | 188,507 | 348,284 |
| conversation | round-robin | H100 | 3008 3008 3008 3007 | 174 | 27,923 | 222,747 | 222,887 | 183,161 | 348,284 |
| conversation | prefix (one instance) | H100 | 0 0 0 12031 | 22 | 24,873 | 222,899 | 222,899 | 186,363 | 348,284 |
| toolagent | round-robin | off | 5902 5902 5902 5902 | 229,465 | 0 | 242,607 | 407,941 | 222,759 | 329,993 |
| toolagent | prefix (three instances) | off | 3449 9203 0 10956 | 276,335 | 0 | 195,737 | 360,700 | 175,889 | 329,993 |
| toolagent | round-robin | H100 | 5902 5902 5902 5902 | 366 | 280,920 | 471,706 | 471,706 | 170,938 | 329,993 |
| toolagent | prefix (three instances) | H100 | 3449 9203 0 10956 | 255,408 | 23,896 | 216,664 | 216,853 | 172,920 | 329,993 |
| synthetic | round-robin | off | 999 998 998 998 | 594 | 0 | 157,336 | 157,337 | 154,983 | 81,770 |
| synthetic | prefix | off | 1062 1048 956 927 | 2,555 | 0 | 155,375 | 155,429 | 153,022 | 81,770 |
| synthetic | round-robin | H100 | 999 998 998 998 | 460 | 14,153 | 157,470 | 157,471 | 140,964 | 81,770 |
| synthetic | prefix | H100 | 1062 1048 956 927 | 2,404 | 47,310 | 155,526 | 155,530 | 105,863 | 81,770 |

On conversation, `prefix` sends all 12,031 requests to one instance because
every request starts with chunk 0; its rows are the one-instance results
(identical to Part 3's), not a four-instance result. On toolagent, `prefix`
uses three instances: the requests with the fourth first chunk went to the
same instance as those with chunk 0 (10,956 requests together). Only
synthetic gives a four-instance `prefix` result.

With the GPU off, round-robin with four 5 GiB instances serves about what one 5
GiB instance serves (conversation 22,745 against 22,751; toolagent 229,465
against 230,857), and less than one 20 GiB instance (24,181; 273,937; 5,979 on
synthetic against 594).

Toolagent with `prefix` and the GPU on keeps most of its CPU hits (255,408).
Per instance (`instances-per-instance.csv`): instances 0 and 1 receive one
prefix each, and their longest prompts are 28 and 118 chunks, so no request
there can fill a 142-chunk tier and the shared chunk stays. Their
`local_chunks` barely change when the GPU is turned on (34,493 to 34,491 and
221,007 to 220,897). Instance 3 has prompts up to 492 chunks and collapses
(20,835 to 20). This is Part 3's condition again, per instance.

### Part 5: A1, request duration (`results/a1.csv`, `results/a1-gpu-noevict.csv`, `results/a1-load.csv`, `results/summary.csv`)

No row in this part estimates a deployment. The model has no queueing, and
at every setting the trace offers more input tokens per second to an
instance than the assumed prefill rate (`a1-load.csv`): for one instance, 4
to 6 times the rate at 10,000 tokens/s and 16 to 24 times at the slow
setting; for four instances, 1.0 to 1.5 times and 4 to 6 times. In-flight
requests therefore pile up in a way a real engine would prevent by queueing.
The rows measure how sensitive the model is to duration.

`model_ext.py` adds a duration
`d = input_tokens / prefill_rate + output_tokens / decode_rate` to each
request. Lookups and loads happen at arrival; stores, the remote PUT and the
GPU update happen at arrival plus `d`. While a request runs, its CPU lookup
hits stay pinned, and in the GPU its present chunks stay pinned and its
missing chunks reserve slots. When pins and reservations leave nothing to
evict, the GPU goes over its capacity and `gpu_overcommit` counts it. The
rates are assumptions, not measurements:

| Setting | Prefill tokens/s | Decode tokens/s |
|---------|------------------|-----------------|
| zero | none | none |
| prefill | 10,000 | none |
| prefill+decode | 10,000 | 50 |
| slow | 2,500 | 25 |

This model differs from the engines in two ways that matter below. First,
it holds a request's CPU pins until the request ends, decode included;
LMCache releases them before the request's first store
(`vllm_v1_adapter.py:1137-1139`, by the source reading). The diagnostic
settings marked "pins not held" release them at arrival, as at zero duration.
Second, it adds a request's chunks to the GPU only at completion and lets the
GPU hold more than its capacity. vLLM caches blocks when it schedules them
and refuses a request that does not fit
(`v1/core/kv_cache_manager.py:534-536`, `:608-612`, by the same reading).

The zero setting reproduced the command exactly (every request's `chunks`,
`L`, `g`, `instance`), and its remote counts equal the counts from replaying
the command's output, in all 12 configurations (3 traces × 4 configurations).

Relative change from zero duration, one instance, GPU off:

| Trace | Setting | local_chunks | EXISTS | EXISTS total | GET | PUT |
|-------|---------|--------------|--------|--------------|-----|-----|
| conversation | prefill | +3.0% | −0.35% | +1.4% | −0.37% | +0.01% |
| conversation | prefill+decode | +5.7% | −0.79% | +2.4% | −0.84% | +0.08% |
| conversation | slow | +6.1% | −1.7% | +1.4% | −1.9% | +0.60% |
| conversation | prefill+decode, pins not held | −2.8% | +0.18% | −0.70% | +0.19% | +0.08% |
| conversation | slow, pins not held | −2.5% | −0.76% | −2.0% | −0.81% | +0.60% |
| toolagent | prefill | +3.7% | −3.5% | −0.85% | −3.9% | +0.03% |
| toolagent | prefill+decode | +4.4% | −4.4% | +0.24% | −4.8% | +0.12% |
| toolagent | slow | +15.1% | −15.4% | −7.0% | −16.8% | +0.67% |
| toolagent | prefill+decode, pins not held | +0.55% | −0.68% | −1.9% | −0.74% | +0.12% |
| toolagent | slow, pins not held | +0.48% | −1.4% | −2.7% | −1.5% | +0.67% |
| synthetic | prefill | −2.5% | −0.38% | −0.38% | −0.39% | +0.75% |
| synthetic | prefill+decode | −9.4% | −0.40% | −0.40% | −0.41% | +0.84% |
| synthetic | slow | +2.5% | −2.0% | −2.0% | −2.0% | +3.8% |
| synthetic | prefill+decode, pins not held | −12.3% | −0.39% | −0.39% | −0.40% | +0.84% |
| synthetic | slow, pins not held | −1.4% | −1.9% | −1.9% | −2.0% | +3.8% |

With the GPU off and pins held, duration raises local hits on conversation
and toolagent and lowers the first-round EXISTS and GET. On conversation the
direction depends on the pin choice: with pins released at arrival,
`local_chunks` falls by 2.8% at prefill+decode. On toolagent with one instance,
releasing the pins reduces the rise there from 4.4% to 0.55%. A pinned
shared-prefix chunk cannot be evicted while any request that hit it is
running, so with pins held the hot prefix stays in the CPU. PUT rises at
every setting by the PUTs of chunks that another in-flight request also
stores (`dup_put`: 279 on conversation at prefill+decode, 2,102 at slow).

With the GPU on, `local_chunks` and EXISTS, against zero duration
(`gpu_overcommit` is the number of times the GPU went over capacity).
Selected rows; all are in `a1.csv`, including synthetic, whose CPU hits did not
collapse with the GPU on:

| Trace | Instances | Setting | local_chunks | EXISTS | EXISTS total | GET | gpu_overcommit |
|-------|-----------|---------|--------------|--------|--------------|-----|----------------|
| conversation | 1 | zero | 22 | 222,899 | 222,899 | 186,363 | 0 |
| conversation | 1 | prefill | 56 | −0.02% | −0.02% | +0.01% | 691 |
| conversation | 1 | prefill+decode | 24,048 | −10.9% | +72.9% | +0.20% | 13,737 |
| conversation | 1 | prefill+decode, pins not held | 102 | −0.16% | −0.16% | +0.20% | 13,737 |
| conversation | 1 | slow | 24,146 | −11.8% | +71.2% | −0.73% | 24,024 |
| conversation | 1 | slow, pins not held | 132 | −0.99% | −0.99% | −0.67% | 24,024 |
| conversation | 4 | zero | 174 | 222,747 | 222,887 | 183,161 | 0 |
| conversation | 4 | prefill | 38 | +0.05% | −0.01% | +0.21% | 0 |
| conversation | 4 | prefill+decode | 17,657 | −8.0% | +53.5% | +0.13% | 11 |
| conversation | 4 | prefill+decode, pins not held | 118 | −0.10% | −0.16% | +0.13% | 11 |
| toolagent | 1 | zero | 124 | 471,948 | 471,948 | 174,064 | 0 |
| toolagent | 1 | prefill | 5,659 | −1.2% | −1.2% | +1.0% | 971 |
| toolagent | 1 | prefill+decode | 144,498 | −30.7% | +6.2% | +14.0% | 26,566 |
| toolagent | 1 | prefill+decode, pins not held | 118,105 | −25.1% | −24.9% | +15.9% | 26,566 |
| toolagent | 1 | slow | 263,486 | −56.3% | −19.6% | +5.8% | 47,113 |
| toolagent | 1 | slow, pins not held | 37,719 | −8.4% | −8.4% | +7.1% | 47,113 |
| toolagent | 4 | zero | 366 | 471,706 | 471,706 | 170,938 | 0 |
| toolagent | 4 | prefill | 136 | +0.03% | +0.03% | −0.16% | 0 |
| toolagent | 4 | prefill+decode | 11,046 | −2.3% | +19.8% | +0.69% | 154 |
| toolagent | 4 | slow | 80,404 | −17.4% | +18.5% | +3.9% | 6,777 |

At prefill only, `local_chunks` stays at 56 (one instance) and 38 (four) on
conversation, and falls from 366 to 136 on toolagent with four instances.
Toolagent with one instance rises from 124 to 5,659, 2.5% of its GPU-off
value of 230,857; with a GPU that never evicts it is 50, so that rise comes
from eviction in the GPU.

At prefill+decode the CPU hits come back on conversation (22 to 24,048 with
one instance, 174 to 17,657 with four), and the cause is the held CPU pins,
not the GPU. With one instance `c[0]` is in the GPU at 12,021 of 12,031
arrivals; a GPU of 400,000 chunks, which never evicts and never overcommits,
gives the same 24,048 (`a1-gpu-noevict.csv`, and 17,657 with four instances);
releasing the CPU pins at arrival gives 102 (four instances: 118 instead of
17,657). The same holds at slow: the never-evicting GPU gives 24,288 against
24,146 with one instance and 24,272 against 24,272 with four. With pins held,
`c[0]` stays pinned in the CPU tier while any request that hit it is in
flight. With one instance it is in the CPU tier at 12,021 of the 12,031
arrivals (`first_in_cpu`), so after the first requests it is not evicted. With
four instances at prefill+decode it is there at 9,151.

On toolagent both causes can contribute, and how much each gives depends on
the setting and the instance count (`a1.csv`, `a1-gpu-noevict.csv`):

| Instances | Setting | Both (pins held, H100) | GPU only (pins not held, H100) | Pins only (pins held, never-evicting GPU) | Neither |
|-----------|---------|------------------------|--------------------------------|-------------------------------------------|---------|
| 1 | prefill+decode | 144,498 | 118,105 | 22,373 | 532 |
| 1 | slow | 263,486 | 37,719 | 24,877 | 744 |
| 4 | prefill+decode | 11,046 | 1,924 | 11,638 | 719 |
| 4 | slow | 80,404 | 28,718 | 24,235 | 2,219 |

With one instance at prefill+decode eviction from the GPU gives most of the
hits: in-flight requests reserve its slots, the shared prefix is evicted from
the GPU (`c[0]` is in the GPU at 16,279 of 23,608 arrivals, against 23,582 at
zero duration), `G` drops to 0, the load writes `c[0]` back into the CPU, and
Part 3's mechanism no longer applies. With four instances at prefill+decode
the held pins alone give about the same value (11,638 against 11,046). At
slow each cause alone gives at most about 14% of the value with both on one
instance (37,719 of 263,486) and at most 36% on four (28,718 of 80,404).

Two choices in `model_ext.py` differ from the engines as read in the source.
It holds the CPU pins until the request ends; LMCache releases them before the
store. It lets the GPU go over capacity and caches chunks at completion; vLLM
refuses a request that does not fit and caches blocks when it schedules them.
With the pins released and requests waiting for GPU space
(`a1-concurrency.md`), `local_chunks` is lower than in the pins-held rows on
conversation and toolagent at prefill+decode and slow, and on toolagent with
one instance at prefill. Those pins-held rows therefore overstate the effect
of duration in this model. On toolagent, three pins-not-held rows are lower
than with waiting: one instance at prefill+decode and slow, and four instances
at slow. The conversation rows with pins not held (102 and 118 at
prefill+decode) are closer to what the source reading implies; there the
never-evicting GPU gives the same values, so the GPU overcommit does not
affect them.

Part 5's model has no limit on running requests and no queue.
`a1-concurrency.md` adds both, and a rule that makes a request wait for GPU
space instead of overcommitting (`model_conc.py`, stage `a1c`; predictions in
`a1-concurrency-predictions.md`). With that rule, pins not held, one H100
instance and no slot limit, toolagent's `local_chunks` is 4,191 at prefill,
131,882 at prefill+decode and 120,686 at slow, against 5,553, 118,105 and
37,719 with overcommit. The return of toolagent's CPU hits therefore does not
need an overcommitted GPU.

### Part 6: A5, finite remote (`results/a5.csv`, `results/a5-exists-touch.csv`, `results/a5-pin-stores.csv`)

`model_ext.py` replaces the ever-stored set with an LRU of `remote_chunks`
chunks. A GET moves its chunk to the most-recent end and a PUT inserts there.
In `a5.csv` an EXISTS leaves recency unchanged; in `a5-exists-touch.csv` each
EXISTS hit also moves its chunk. Which a real store does depends on the store;
it was not checked for any store here. Sizes are fractions of each trace's
distinct-chunk count; the 1.0 size reproduced the command exactly (and its
counts equal the replay counts) in all 12 configurations under both rules.

Conversation, one instance, EXISTS leaves recency alone:

| Remote | Remote GiB | local_chunks (GPU off) | GET | PUT | re-PUT | local_chunks (H100) | EXISTS (H100) | EXISTS total (H100) | GET (H100) |
|--------|------------|------------------------|-----|-----|--------|---------------------|---------------|---------------------|------------|
| 0.01 | 122.4 | 22,702 | 7,102 | 529,738 | 181,454 | 5,191 | 36,079 | 37,081 | 4,689 |
| 0.05 | 612.2 | 22,722 | 88,985 | 447,835 | 99,551 | 1,059 | 122,161 | 126,747 | 86,602 |
| 0.1 | 1,224.4 | 22,737 | 136,866 | 399,939 | 51,655 | 433 | 170,779 | 172,880 | 134,618 |
| 0.25 | 3,061.1 | 22,750 | 181,045 | 355,747 | 7,463 | 166 | 215,264 | 216,502 | 178,876 |
| 0.5 | 6,122.2 | 22,751 | 186,605 | 350,186 | 1,902 | 144 | 220,834 | 222,043 | 184,423 |
| 1.0 | 12,244.4 | 22,751 | 188,507 | 348,284 | 0 | 22 | 222,899 | 222,899 | 186,363 |

A smaller remote turns GETs into PUTs: at 1% of the distinct chunks (122.4
GiB), conversation's GET falls from 188,507 to 7,102 and PUT rises from
348,284 to 529,738, of which 181,454 are re-PUTs of evicted chunks. GET falls
and PUT rises monotonically with every configuration on every trace.

With the GPU off, the local result barely moves: `local_chunks` changes by
−0.22% on conversation and −0.01% on toolagent at the 1% remote, and not at
all on synthetic. It falls rather than rises, for this reason: a smaller
remote turns loads into stores, and a request's CPU hits are pinned during
its loads (step 5) but not during its stores (step 6), so a store can evict
the request's own hits, including `c[0]`. Keeping the hits pinned during the
stores removes the effect at every remote size (`a5-pin-stores.csv`, one
instance, GPU off):

| Trace | Remote | local_chunks, design | local_chunks, hits pinned during stores |
|-------|--------|----------------------|-----------------------------------------|
| conversation | 0.01 | 22,702 | 24,061 |
| conversation | 0.05 | 22,722 | 24,061 |
| conversation | 0.1 | 22,737 | 24,061 |
| conversation | 1.0 | 22,751 | 24,061 |
| toolagent | 0.01 | 230,835 | 231,371 |
| toolagent | 0.05 | 230,845 | 231,371 |
| toolagent | 0.1 | 230,850 | 231,371 |
| toolagent | 1.0 | 230,857 | 231,371 |

Pinning during the stores also changes the value at the 1.0 remote, so it is
a diagnostic and does not reproduce the command.

With the GPU on and one instance, `local_chunks` rises as the remote
shrinks on conversation (22 to 5,191) and toolagent (124 to 31,907), and only
under the rule that an EXISTS does not refresh recency. With four instances
it also rises overall (174 to 5,203; 366 to 31,199), though toolagent's is
not monotonic (974 at the 0.5 remote, 752 at 0.25). The shared first chunk
is almost always in the GPU at lookup (12,030 of 12,031 conversation
requests, 23,582 of 23,608 toolagent requests, `first_in_gpu`), so it is
almost never fetched; with EXISTS not refreshing it, it ages out of the
remote, is PUT again, and step 6 writes it back to the CPU. In
`a5-exists-touch.csv` the GPU-on `local_chunks` on these two traces stays at
its 1.0-remote value (22, 174, 124 and 366) at every remote size. Synthetic,
which has no prefix most requests share, moves little under either rule:
with the H100 it goes from 476 to 576 with one instance and from 460 to 594
with four, under both. GET and PUT under
the two rules are close (toolagent, one instance, H100, 1% remote: GET 4,526
and 4,780, PUT 504,769 and 499,277), but EXISTS is not: 265,826 under the
first rule and 303,048 when an EXISTS refreshes recency.

## What was measured and what was inferred

Measured, in the model, deterministic (one run each; no run-to-run noise
exists, and the full regeneration gave the same tables):

- every table above, on the three pinned traces, for the stated
  configurations;
- that the command and `tiers_model.py` agree on every request of every
  command run on a Mooncake trace;
- that both extensions reduce to the command at zero duration and at a
  remote of the distinct-chunk count. These checks do not exercise
  overlapping requests (at zero duration none overlap) or remote eviction
  (`remote_evictions` is 0 in all 12 rows at the 1.0 remote);
- the diagnostics: the CPU sweep with the GPU on, the request-size
  restriction, the per-instance rows, the pins-not-held and never-evicting
  GPU rows of A1, and the pinned-stores rows of A5.

Inferred from reading the model, and supported by the diagnostics:

- the mechanism of the Part 3 collapse (the shared prefix is evicted from the
  CPU tier by a burst of writes and refreshes about as large as the tier and is
  not written back while the GPU holds it), supported by the CPU sweep and the
  request-size rows;
- the Part 5 mechanisms (held CPU pins on conversation; held pins and eviction
  from the GPU on toolagent), supported by the pins-not-held and never-evicting
  GPU rows;
- the Part 6 mechanisms (stores evicting unpinned hits with the GPU off; the
  GPU-held prefix ageing out of an LRU remote when EXISTS does not refresh
  it), supported by the pinned-stores rows and the EXISTS-refresh variant.

Read in the LMCache v0.5.5 and vLLM v0.31.0 source and not run: that LMCache
would show the same collapse; that it releases CPU pins before the store; that
it cannot complete a load larger than the free CPU tier; and how vLLM's GPU
cache admits and evicts blocks.

Read in the vLLM v0.26.0 and v0.31.0 source and not run: the lookup and store
rules of `OffloadingConnector`.

Not measured: anything about a real deployment. No vLLM, LMCache or remote
store was run. The GPU capacities and the prefill and decode rates are
assumptions. The numbers say what the model does with these traces, not what
a cluster serving them would send to its remote.

## Limits

- The GPU-on result in Part 3 rests on the design's step 5 (loads skip chunks
  the GPU holds, so they are not written to the CPU) and on a CPU tier no
  larger than the largest burst written or refreshed between two lookups of a
  shared prefix that the GPU still holds. If LMCache's retrieve writes masked
  chunks to the CPU, or a deployment's GPU evicts the shared prefix, the CPU
  tier serves again. In Part 5 the CPU hits return with the GPU on when CPU
  pins are held through decode, and on toolagent also when in-flight requests
  push the shared prefix out of the GPU. In Part 6 some return when the remote
  is small and an EXISTS does not refresh recency. The GPU-on
  result in Part 3 does not describe vLLM's `OffloadingConnector`, whose lookup
  and store rules differ (Summary).
- The CPU figures at 5 GiB, with the GPU on or off and on all three traces,
  include requests whose loads, by the source reading, LMCache could not
  complete (Part 3); the model streams those loads.
- A1's model has no queueing, holds CPU pins until the request ends (LMCache
  releases them before the store), adds chunks to the GPU only at completion
  and lets it overcommit (vLLM does neither), and does not model CPU buffers
  held by puts in flight or other requests' allocations (A6). Every setting
  offers more load per instance than the assumed prefill rate.
- A1 uses one duration for both visibility and pins. In LMCache the stores
  happen during prefill, so visibility in a real engine is shorter than
  prefill + decode.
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
builds `cachesim` with `cargo build --release`, and runs the stages `prepare
examples controls sweep cpugpu gpu instances perinst a1 a1g a5 a5x a5p diag
sizes summary a1c stranded session revisit quick` (`a1c` is described in `a1-concurrency.md`,
`stranded` in `stranded.md`, `session` in `session-eviction.md`, `revisit` in
`revisit.md`, `quick` in `quick-demotion.md`; `stranded` needs only the
downloaded traces, `session` downloads three Qwen-Bailian files, and
`revisit` and `quick` download all four into `DATA/bailian`). With the
traces already downloaded, the build and the stages other than `a1c` took
13.5 minutes on a shared machine at load averages of 100 to 160. A subset
of stages runs with `run.sh DATA STAGE...`, given what each reads: every stage
after `examples` needs `prepare`; `a1`, `a1c`, `a5`, `a5x` and `a5p` read the outputs
of `gpu` and `instances`; `perinst` reads those of `instances`; and `summary`
reads the tables of `prepare`, `sweep`, `gpu`, `a1`, `a5` and `a5x`. The data
directory is refused if it resolves to the repository or a path inside it,
compared by inode as well as by name, so a path that differs only in letter
case is refused too. Every `cachesim` command line is appended to
`DATA/commands.log`. The tables are rewritten in
`experiments/local-tiers/results/`; `git diff experiments/local-tiers/results`
is empty when the numbers reproduce.
