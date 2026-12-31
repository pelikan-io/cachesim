# Quick-demotion CPU-tier eviction (S3-FIFO, ARC) against LRU: predictions (CACHESIM-87)

Written before the policies and the runner exist, and committed before any
result of them. Not edited afterwards; `quick-demotion.md` reports which
held. Background: project doc `research/cachesim-79-fancy-eviction` (arXiv
2609.28870, "When Fancy Eviction Fails").

## Question

Does a quick-demotion eviction order raise CPU-tier prefix hits over LRU in
the local-tier model, and on which traces and CPU sizes?

## Setup

- Python model only: `tiers_model.Model` subclassed in
  `model_quick.py`; `tiers_model.py` is not changed (SHA-256
  `c30e5831…542e5c`, pinned in README.md). No SystemsLab host, no GPU, no
  LMCache or vLLM.
- CPU tier only changes. GPU tier, store rule, remote and pins are as in
  `tiers_model.py`; disk tier off; one instance.
- Traces: `qwen_traceB`, `qwen_traceA`, `qwen_thinking`, `qwen_coder`
  (`_blksz_16.jsonl`, alibaba-edu/qwen-bailian-usagetraces-anon at
  5f7439c51ec248a0c585f7d90a41a6f57773b912, Git LFS) and Mooncake
  `conversation_trace.jsonl` (kvcache-ai/Mooncake at 7edef3e, as in
  `run.sh`), converted with `cachesim convert -f bailian` / `-f mooncake`,
  `--chunk-tokens 256`, release build. SHA-256 of the downloaded files,
  checked before writing this:

  | file | SHA-256 |
  |---|---|
  | qwen_traceB_blksz_16.jsonl | 68e3f98e2d601d60d0abf4b89bc8a3654372abab7b1cde6373a13d0054379d59 |
  | qwen_traceA_blksz_16.jsonl | 07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17 |
  | qwen_thinking_blksz_16.jsonl | 41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906 |
  | qwen_coder_blksz_16.jsonl | 3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff |
  | conversation_trace.jsonl | b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df |

- CPU tier 5, 10, 20, 50 GiB = 142, 284, 568, 1,422 chunks (Qwen3-8B TP 1,
  37,748,736 bytes per 256-token chunk); GPU off and H100 (390,288 tokens,
  1,524 chunks). 5 traces x 4 CPU sizes x 2 GPU x 3 policies = 120 arms.
- `min-bound`: CACHESIM-78's definition (`model_session.min_bound`: Belady
  with bypass on the serialized chunk references, in a cache of the CPU
  tier's size), computed here for all five traces. For the three session
  traces it is checked against the values CACHESIM-78 recorded in
  `results/session-eviction-judge.csv`; a difference is reported.

## Policies

As in the task body. Choices the body leaves open, fixed here:

- Access = `Tier.touch`, which `Model.serve` calls only on `c[0..Lc)`, in
  reverse prefix order. Insert = `Tier.insert`, called for remote loads
  (with pins `c[0..Lc)`) and new stores (no pins), in prefix order.
- If every resident chunk is pinned when an insert needs an eviction, the
  insert is dropped with no state change (checked before any eviction
  step, so no S-to-M move or `p` update happens either).
- `s3fifo`: the S queue's target is `max(1, floor(C/10))`. "The chosen
  queue has no evictable chunk" is checked at every step of the eviction
  loop: if an eviction from S has moved every evictable chunk of S to M
  without evicting one, the loop evicts from M; if M has none, from S.
  Moves from S to M are not counted as evictions. When an id is added to a
  full ghost, the oldest ghost id is dropped. With C = 1 the ghost has
  size 0.
- `arc`: p starts at 0; δ1 = 1 if |B1| >= |B2| else |B2|/|B1| (a float),
  δ2 likewise; p = min(p + δ1, C), max(p − δ2, 0). REPLACE takes T1 when
  |T1| >= 1 and (x in B2 and |T1| == p, or |T1| > p), else T2. A chunk
  taken from T1 goes to the MRU end of B1, from T2 to B2, including when
  the list ARC named had no evictable chunk and the other list was used.
  Case IV.A with |T1| = C deletes the LRU evictable chunk of T1 with no
  ghost entry.
- Counters: CPU inserts = absent chunks actually added; CPU evictions =
  resident chunks removed. `stranded_seen` = resident chunks in
  `c[Lc+1..n)` at lookup, before any touch or insert, summed.

## Judging (from the task body)

On the GPU-off arms, by `local_chunks`. An arm counts if `min-bound - lru`
is at least 1% of `lru` and at least 0.1% of chunks in. Gain = (`s3fifo` −
`lru`) / `lru` (if `lru` is 0 and `s3fifo` > 0 the gain is +infinity).

- P1, `qwen_traceB` at 5 GiB: held if gain >= 5%; refuted if gain <= 0;
  otherwise inconclusive. Untested if the arm does not count.
- P2, per trace: tested only where the 5 GiB arm counts and its gain is
  > 0. Held if the 50 GiB gain is smaller than the 5 GiB gain; refuted if
  equal or larger. The 50 GiB arm need not count.
- P3, at 5 GiB: held if `qwen_traceB`'s gain is larger than that of every
  session trace (traceA, thinking, coder) whose arm counts; refuted
  otherwise. Untested if the traceB arm or every session-trace arm does
  not count. Mooncake does not enter P3.
- `arc` is reported, not judged. H100 arms are reported, not judged, with
  remote GET and `gpu_skip_chunks` beside `local_chunks`.

## My expectations (not part of the judging rule)

E1. P1 holds. On traceB every request is its own session and reuse is of
shared prefixes (system prompts) across requests. In a 142-chunk tier, LRU
loses those prefixes to every long one-off prompt; S3-FIFO sends the one-off
chunks through a 14-chunk S queue and evicts from M only when S is under its
target, so hot prefixes that were hit twice stay in M.

E2. P2 holds on every trace where it is tested: at 1,422 chunks LRU holds
the hot prefixes too.

E3. P3 holds. On the session traces much of the reuse is a session's next
turn reading its own history once; under S3-FIFO such chunks enter S, are
read at most once there, and leave S before the next turn when the tier is
small. I expect `s3fifo` below `lru` on at least one session trace at 5 GiB.

E4. Both policies evict the oldest-inserted chunks of a fresh store first,
which is `c[L+r]`, the head of the new part of the prefix, as LRU also does
(CACHESIM-88). I expect `stranded_seen` for `s3fifo` to be of the same order
as `lru`'s, not much lower.

E5. `arc` lands between `lru` and `s3fifo` on traceB at 5 GiB.

E6. H100 arms: as in CACHESIM-62 and CACHESIM-78, the change in remote GET
is much smaller than the change in `local_chunks`, because most CPU hits
with the GPU on are chunks the GPU also holds.

## Controls (from the task body)

1. CPU capacity = the trace's distinct chunk count (no evictions), GPU off
   and H100, every trace: `lru`, `s3fifo`, `arc` give the same per-request
   output and 0 evictions.
2. Every `lru` arm reproduces `cachesim kv tiers` request by request
   (`chunks`, `local_chunks`, `gpu_skip_chunks`, `instance`) and its
   `kvtrace.filter.cpu_overflow_requests` footer.
3. One `s3fifo` and one `arc` arm (`qwen_thinking`, 5 GiB, GPU off) run
   twice give identical digests of every request's output and every
   counter. This is the noise floor; it must be 0.
4. On at least 100 seeded random tiny traces, GPU off and on, `s3fifo` and
   `arc` match a naive reference implementation (lists, written separately
   from the paper pseudocode) request by request and in final tier, queue
   and ghost state. The mutation `s3fifo` promoting from S at freq > 0
   instead of freq > 1 fails that match on at least one trace.
5. Every policy's `local_chunks` <= `min-bound` in every GPU-off arm.

## Budget

At most 3 hours of CPU. One 5 GiB `s3fifo` arm on `qwen_coder` is timed
first; if the projected total exceeds 3 hours, 10 GiB is dropped, then
20 GiB. Any arm over 20 minutes stops the run.
