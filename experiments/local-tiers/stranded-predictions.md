# Stranded CPU-tier chunks and a tail-first recency order: predictions (CACHESIM-88)

Written before the model variant and the runner exist, and committed before
any result of them. Not edited afterwards; `stranded.md` reports which held.
Background: project doc `research/cachesim-83-head-first-eviction`, section
"A related gap in CACHESIM's own model".

## Question

How much of the CPU tier is held by chunks that sit after the first CPU miss
of the requests that reference them? Does a tail-first recency order (evict
the last chunk of a prefix first) raise local hits and reduce remote GET?

## Terms

As in `README.md` (Terms): `c[0..n)`, `G`, `Lc`, `L = Lc` (disk off), `r`,
`g = max(0, G - L)`; GET for a request is `max(0, r - g)`, the chunks
`c[max(L, G)..L + r)`.

## Metrics

Per request, from the CPU tier's contents at lookup (before step 3's touches
and before any insert):

- `stranded_seen`: chunks of `c[Lc+1..n)` resident in the CPU tier. Summed
  over the run, and divided by chunks in.
- `stranded_get`: resident chunks among `c[max(Lc+1, G)..L+r)`, chunks the
  request GETs from the remote although the CPU tier holds them. Summed, and
  divided by remote GET.
- `stranded_gpu`: resident chunks among `c[Lc+1..G)`; the GPU holds them, so
  they cost no GET.
- `stranded_put`: resident chunks among `c[L+r..n)` (reported for
  completeness; predicted 0 on Mooncake, whose chunk ids are prefix hashes, so
  a chunk after the remote's first miss is new).

At the end of the run: `end_stranded_share`, the share of resident CPU chunks
for which some earlier chunk of the last request that referenced them is not
resident. Also `stranded_share_mean`, the same share sampled after every
500th request and averaged (an addition to the task's metrics).

Counts: `local_chunks`, `gpu_skip_chunks`, remote GET (and EXISTS, PUT), CPU
inserts, CPU evictions, `cpu_overflow_requests`.

## Arms

- `lmcache`: `tiers_model.Model` unchanged (LMCache v0.5.5's order as the
  design records it).
- `tail-first`: a subclass of `tiers_model.Model` in `model_stranded.py`.
  After `serve` has done its lookups, inserts and touches, every CPU-resident
  chunk of the request is moved to the most-recent end in reverse prefix
  order (`c[n-1]` first, `c[0]` last), so `c[0]` is most recent and `c[n-1]`
  least recent. This applies between requests only: evictions inside one
  `serve` keep the current order. It also refreshes chunks held after the
  first miss, which LMCache leaves in place. It is a deviation from LMCache,
  and its result estimates a patch to LMCache, not a configuration.
- Traces: Mooncake conversation, toolagent, synthetic, converted with
  `cachesim convert -f mooncake --chunk-tokens 256` as in CACHESIM-62.
  Qwen-Bailian `qwen_coder` is not run: CACHESIM-73 and CACHESIM-78 have not
  run, so no converted copy exists.
- CPU tier 5, 10, 20, 50 GiB (142, 284, 568, 1,422 chunks); GPU off and H100
  (1,524 chunks, 390,288 tokens); one instance; Qwen3-8B TP 1, 256-token
  chunks; disk off; unbounded remote. 3 × 4 × 2 × 2 = 48 arms.

## Judging rule (from the task body)

Judge only GPU-off arms where `cpu_overflow_requests` is 0 in both orders.

- Works if, in at least one such arm, `stranded_get` is at least 1% of GET
  and `tail-first` lowers GET by at least 1% against `lmcache`.
- Refuted if no such arm has `tail-first` lowering GET by at least 1%.
- Otherwise neither.

H100 arms are reported, not judged.

## Predictions

P1. Judged arms. CACHESIM-62 reports 626 and 178 overflow requests on
conversation at 5 and 10 GiB with the GPU off, and requests of up to 492
(conversation, toolagent) and 747 (synthetic) chunks. I expect the judged
arms to be conversation and toolagent at 20 and 50 GiB and synthetic at
50 GiB only.

P2. `lmcache`, GPU off: `stranded_get` at least 1% of GET in at least one
judged arm. Reason: the CPU tier evicts the oldest inserted chunks, which
are the heads of the newest requests' stored runs, so the request at the
eviction boundary keeps a tail behind a missing head.

P3. `tail-first`, GPU off, judged arms: `stranded_seen` is 0 and
`end_stranded_share` is 0. Reason: between requests every request's chunks
are ordered so that the tail goes first, and a request in a judged arm never
evicts its own chunks.

P4. `tail-first` GET against `lmcache`, GPU off, judged arms:
- conversation: GET changes by less than 1%. Reason: CACHESIM-62's
  `local_chunks` on conversation moves only from 4.07% to 4.41% of chunks in
  between 5 and 50 GiB, so few same-prefix requests return while their
  chunks are still in a tier of this size.
- toolagent: GET falls by between 1% and 5% at 20 GiB.
- synthetic: GET changes by less than 1%.

P5. Verdict by the rule: works (on toolagent). Low confidence; a refutation
is as plausible.

P6. H100 arms, both orders: `stranded_gpu` is nonzero even with no eviction,
because chunks `c[Lc..G)` are not loaded into the CPU tier (step 5 starts at
`max(Lc, G)`), so loaded chunks after them are resident behind a missing
chunk from the start. `tail-first` does not remove this.

## Controls

C1. A CPU tier that never evicts (capacity = the trace's distinct-chunk
count), GPU off: CPU evictions 0, every stranded count 0, and identical
per-request output and totals for both orders. With the H100 on, identical
output for both orders; stranded counts not predicted to be 0 (P6).

C2. Every `lmcache` arm reproduces `cachesim kv tiers` request by request
(`chunks`, `local_chunks`, `gpu_skip_chunks`, `instance`) and its
`kvtrace.filter.cpu_overflow_requests` footer, as in CACHESIM-62.

C3. Each arm run twice gives identical output (a digest of every request's
output and every counter). The model is deterministic; the noise floor must
be 0.

C4. Mutation, on a hand-built trace (CPU 3 chunks, GPU off) with counts and
eviction sequences computed by hand before running:
(a) the count started at `c[Lc+2]` instead of `c[Lc+1]` fails the expected
`stranded_seen`;
(b) `tail-first` touching in forward order (`c[0]` first) fails the expected
eviction sequence.
Both unmutated checks pass.

C5. GPU off, `local_chunks + GET` equals the ceiling in both orders: 211,258
conversation, 452,224 toolagent, 155,577 synthetic.

### Hand-built trace for C4

CPU 3 chunks, GPU off, one instance, every request 1,024 input tokens.
Requests: R1 `[1, 2, 3]`, R2 `[4]`, R3 `[1, 2, 3]`, R4 `[5]`.

`lmcache` (recency order oldest first):
- R1: stores 1, 2, 3. Order 1, 2, 3.
- R2: stores 4, evicts 1. Order 2, 3, 4.
- R3: `Lc = 0`; resident at lookup in `c[1..3)`: 2, 3, so `stranded_seen` 2.
  `r = 3`, GET 3, `stranded_get` 2. Loads 1 (evicts 2), 2 (evicts 3),
  3 (evicts 4). Order 1, 2, 3.
- R4: stores 5, evicts 1. Resident 2, 3, 5.
- Totals: `stranded_seen` 2, `stranded_get` 2, `local_chunks` 0, GET 3,
  evictions in order `[1, 2, 3, 4, 1]`. End: 2 and 3 were last referenced by
  R3, whose `c[0] = 1` is not resident; 5 by R4 at position 0. Share 2/3.
- Mutation (a), counting from `c[Lc+2]`: R3 counts only 3, total 1, not 2.

`tail-first`:
- R1: stores 1, 2, 3; reorder: 3, 2, 1.
- R2: stores 4, evicts 3. Order 2, 1, 4; reorder leaves 2, 1, 4.
- R3: `Lc = 2`; `c[3..3)` is empty, `stranded_seen` 0. Touch 2 then 1:
  order 4, 2, 1. `r = 1` (chunk 3), GET 1. Load 3 with 1, 2 pinned:
  evicts 4. Order 2, 1, 3; reorder: 3, 2, 1.
- R4: stores 5, evicts 3. Resident 2, 1, 5.
- Totals: `stranded_seen` 0, `local_chunks` 2, GET 1, evictions `[3, 4, 3]`,
  end share 0.
- Mutation (b), forward touches: after R1 the order is 1, 2, 3, and R2 evicts
  1, so the sequence starts `[1, ...]`, not `[3, 4, 3]`.
