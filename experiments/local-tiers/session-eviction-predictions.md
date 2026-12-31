# CPU-tier eviction by session next arrival: predictions (CACHESIM-78)

Written before the policies and the runner exist, and committed before any
result of them. Not edited afterwards; `session-eviction.md` reports which
held. Background: project doc `research/cachesim-76-copack-agents` (arXiv
2612.35695, "CoPack-Agents", policy `auto_belady`).

## Question

On Qwen-Bailian traces with sessions, how many CPU-tier hits could any
eviction order add over LRU, and how much of that does a session
next-arrival estimate take, with and without knowledge of the future?

## Setup

- Python model only: `tiers_model.Model` subclassed in `model_session.py`,
  which passes the request timestamp and its index; `tiers_model.py` is not
  changed. No SystemsLab host, no GPU, no LMCache or vLLM.
- CPU tier only changes. GPU tier, store rule, pins (`c[:Lc]` during
  loads) and the remote are as in `tiers_model.py`; disk tier off; one
  instance.
- Traces: `qwen_traceA`, `qwen_thinking`, `qwen_coder` (`_blksz_16.jsonl`,
  alibaba-edu/qwen-bailian-usagetraces-anon at 5f7439c), converted with
  `cachesim convert -f bailian --chunk-tokens 256`.
- CPU tier 5, 10, 20, 50 GiB = 142, 284, 568, 1,422 chunks (Qwen3-8B TP 1,
  37,748,736 bytes per 256-token chunk); GPU off and H100 (390,288 tokens,
  1,524 chunks).

## Policies

As in the task body. Choices the body leaves open, fixed here:

- Time is the request trace's `timestamp` in ns; differences are taken in
  ns and converted to seconds as floats.
- Recency (LRU order, every "then LRU" tie-break) is the order of
  `tiers_model.Tier`: a chunk moves to the most-recent end when it is
  touched on a CPU hit or actually inserted. An insert of a resident chunk
  changes nothing, as in `Tier.insert`.
- `belady`: "next containing request" of a chunk at request `i` is the
  smallest request index `j > i` whose chunks contain it. The tie-break
  index is the chunk's position in the last request that contained it
  (chunk ids are prefix-keyed, so the position is fixed).
- `session-ewma`, `session-oracle`: ETA rounding is
  `floor(10 × ETA + 0.5)`. The thresholds (12, 4, 1.2 s) compare the
  unrounded ETA.
- `wa`: the trailing window holds events at times `>= now - 3600 s`;
  accesses of the current request are recorded before it is served, so
  they are in the window. `t` is in seconds.
- `min-bound`: next use of reference `p` is the position of the next
  reference to the same chunk after `p`, or infinity. On a miss with the
  cache full, the incoming chunk is dropped if its next use is at least the
  furthest resident next use; otherwise the resident chunk with the
  furthest next use is evicted.

## Judging (from the task body)

On the GPU-off arms, by `local_chunks`. An arm counts if `min-bound - lru`
is at least 1% of `lru` local chunks and at least 0.1% of chunks in.

In every counted arm:

- (a) `session-oracle` > `lru`;
- (b) `session-ewma` > `lru`;
- (c) `session-ewma` <= `session-oracle`.

Each claim is judged separately per trace: refuted if it fails in at least
half of that trace's counted arms, held otherwise; the number of failed
arms is reported. A trace with no counted arm is a null for every claim.

H100 arms are reported, not judged, with remote GET and `gpu_skip_chunks`
beside `local_chunks`.

## My expectations (not part of the judging rule)

Reasoning from CACHESIM-86's measured reuse times (block reuse P50: traceA
84.8 s, thinking 6.2 s, coder 9.1 s) and rates (5.98, 1.50, 5.98 QPS):

E1. Every arm counts on all three traces: LRU at 142 to 1,422 chunks holds
a few seconds to a few minutes of inserts, against reuse times of tens of
seconds, so an offline order has room to add at least 1% of `lru` hits.

E2. (a) holds on all three traces. Chunks with no later request in their
sessions are evicted first, and on these traces a large share of
sessions has one request (`parent_chat_id == -1` on 53.65%, 88.90%, 61.39%
of requests).

E3. (b) holds on traceA and coder; on thinking it is a coin toss, because
88.90% of its requests start a session, so most sessions have no gap and
take the global estimate.

E4. (c) holds on all three traces.

E5. `session-oracle` takes less than half of the `min-bound - lru` gap in
every GPU-off arm, and `belady` takes more than `session-oracle` in most.

E6. H100 arms: the extra `local_chunks` of every policy over `lru` changes
remote GET by much less than it changes `local_chunks`, as on Mooncake
(CACHESIM-62 `cpu-gpu.csv`), because most CPU hits are chunks the GPU also
holds.

## Controls

1. Mooncake `conversation` (no sessions; every chunk has no owner, so
   bucket -1, LRU): `session-ewma` and `session-oracle` give the same
   per-request output as `lru`, at 5 and 50 GiB with the GPU off and at
   5 GiB with the H100.
2. CPU capacity = the trace's distinct chunk count (no evictions), GPU off
   and H100, every Bailian trace: `lru`, `belady`, `session-ewma`,
   `session-oracle` and `wa` give the same per-request output and 0
   evictions.
3. Every `lru` arm reproduces `cachesim kv tiers` request by request
   (`chunks`, `local_chunks`, `gpu_skip_chunks`, `instance`) and its
   `kvtrace.filter.cpu_overflow_requests` footer.
4. One arm of each new policy (`belady`, `session-ewma`, `session-oracle`,
   `wa`, and `min-bound`) run twice gives an identical digest of every
   request's output and every counter. This is the noise floor; it must be
   0.
5. On at least 100 random tiny traces (seeded):
   - `min-bound` equals the most resident references any sequence of
     evict and bypass choices reaches on the serialized replay (exhaustive
     search);
   - `min-bound` is at least the best `local_chunks` over every sequence
     of eviction choices in the model, GPU off and GPU on;
   - `belady` matches, request by request, a naive implementation that
     rescans the trace at each eviction;
   - mutation: `belady` with the next containing request searched from
     `i + 2` (one request shifted) fails the naive match on at least one
     trace, and `min-bound` with next use searched from `p + 2` (one
     reference shifted) fails the exhaustive match on at least one trace.

## Budget

At most 4 hours of CPU. One 5 GiB `session-ewma` arm on `qwen_coder` and
one `wa` arm are timed first; if the projected total exceeds 4 hours, 10 GiB
is dropped, then 20 GiB. Any arm over 20 minutes stops the run.
