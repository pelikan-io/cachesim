# Revisit-distance write admission for the CPU tier: predictions (CACHESIM-73)

Written before the model variant and the runner exist, and committed before
any result of them. Not edited afterwards; `revisit.md` reports which held.
Background: project doc `research/cachesim-71-kv-revisit` (arXiv 2612.36911,
"KV Revisit"), and `research/cachesim-80-kvcache-in-the-wild` for the
first-visit prediction.

## Question

Does revisit admission raise CPU-tier hits on traces with sessions, and only
where native write turnover is high?

## Terms

As in `README.md` (Terms): `c[0..n)`, `G`, `Lc`, `L = Lc` (disk off), `r`,
`g = max(0, G - L)`; remote GET for a request is `max(0, r - g)`.

## The rule

Per instance (each instance has its own CPU tier, so its own C, D, session
state and gate):

- C: full prompt chunks (`len(chunks)`) of every request routed to the
  instance, whether or not it hits or writes.
- Per session s: mark Mₛ (none until the session's first completion) and
  allowance gₛ (starts 0).
- D = CPU tier capacity in chunks.
- At admission, after routing and before any lookup: (1) Δ = C − Mₛ,
  undefined if s has no mark; (2) C += len(chunks); (3) decide: no mark → no
  write; Δ < D → write; D ≤ Δ < 2D → write if gₛ = 1, and set gₛ = 0;
  Δ ≥ 2D → no write.
- At completion (A1: right after the request is served, before the next
  request): Mₛ = C, and gₛ = 1 if this request had a defined Δ < D, else 0.
- A null `session_id` bypasses the rule (native write) and still advances C.
- Turnover gate: t₀ = timestamp of the trace's first request. Samples at
  t₀ + 5k s, k = 0, 1, ..., while t₀ + 5k s ≤ the last request's timestamp,
  on every instance. A sample at t takes ρ = (CPU-tier inserts by requests
  with timestamp in [max(t₀, t − 60 s), t)) / D (inserts are whole chunks of
  equal size, so the byte ratio of the task is this chunk ratio). ρ ≥ 1
  turns the rule on for requests with timestamp in [t, t + 60 s). A sample
  at a request's timestamp is taken before that request is served. While the
  gate is off, admission is native; C, Mₛ and gₛ keep updating.
- "No write": steps 5 and 6 do not insert into the CPU tier. The remote
  ever-stored set is updated as before; lookups and touches are unchanged.
  Counting step 5 inserts (CPU copies of chunks loaded from the remote) in ρ,
  and suppressing them, extends the paper, which has no remote store.

Completion times from the CACHESIM-68 concurrency model are optional in the
task and are not run here: every arm is A1.

## Arms

- Policies:
  - `native`: `tiers_model.Model`'s store rule.
  - `revisit-gate`: the rule with the gate.
  - `revisit-nogate`: the rule applied to every request (gate always on).
  - `revisit-fvw-gate`, `revisit-fvw-nogate`: "revisit, first visit
    writes". A request whose session has no mark writes as native; the
    distance cutoff, allowance and gate are as in `revisit-*`.
- CPU tier 5, 10, 20, 50, 100 GiB (142, 284, 568, 1,422, 2,844 chunks of
  37,748,736 bytes: Qwen3-8B, TP 1, 256-token chunks). GPU off, and H100
  (390,288 tokens, 1,524 chunks, from `capacities.py`, as in CACHESIM-62).
  One instance, and four instances with the `session` router (seed 0).
  Disk off.
- Traces: `qwen_traceA`, `qwen_thinking`, `qwen_coder`, and `qwen_traceB` as
  the no-history case, from github.com/alibaba-edu/qwen-bailian-usagetraces-anon
  at 5f7439c51ec248a0c585f7d90a41a6f57773b912, converted with
  `cachesim convert -f bailian --chunk-tokens 256`.

## Metrics, per arm

CPU-tier inserts (chunks actually added), `local_chunks`, `gpu_skip_chunks`,
remote GET (replayed from the arm's output as in `common.replay`), the share
of 5 s samples (over all instances) at which native ρ ≥ 1, the largest native
ρ, the share of requests served with the gate on, and `local_chunks` on
requests whose session has exactly one earlier request on the same instance
(turn-2 reads). For `qwen_traceB`, `local_chunks` on gate-on and gate-off
requests separately.

## Predictions

Judged on GPU-off arms only, by `local_chunks`; each (trace, instances, CPU)
is one arm, so each trace has up to 10 arms per prediction. H100 arms are
reported, not judged. `qwen_traceB` is outside P1 to P3.

- P1 (from the paper's 57.57% / 17.50% result). Arms whose native ρ ≥ 1 at
  some sample: the arm holds if `revisit-gate` has fewer CPU inserts and more
  `local_chunks` than `native`. Refuted for a trace if at least half of its
  arms fail; held otherwise; untested if the trace has no such arm (then its
  largest native ρ is reported).
- P2 (from the paper's 47.17% prefill increase without the gate). Arms whose
  native ρ < 1 at every sample: the arm holds if `revisit-nogate` has fewer
  `local_chunks` than `native`. Refuted for a trace if at least half of its
  arms fail; held otherwise; untested if the trace has no such arm (then its
  smallest per-arm maximum native ρ is reported).
- P3 (competing, from arXiv 2506.02634 via CACHESIM-80: most reuse on these
  traces is read by or written by a session's first request). Arms whose
  native ρ ≥ 1 at some sample: judged twice, once per pair.
  - P3-gate: the arm holds if `revisit-gate` has fewer `local_chunks` than
    `revisit-fvw-gate`.
  - P3-nogate: the arm holds if `revisit-nogate` has fewer `local_chunks`
    than `revisit-fvw-nogate`. This pair isolates the first-visit rule; the
    gated pair also differs in gate state, so the share of requests served
    with the gate on is reported for both arms.
  Each is refuted for a trace if at least half of its arms fail.

What I expect, for the record: P3 holds on all three traces, because
CACHESIM-86 measured that 70 to 86% of chunk hits on these files have a first
writer that is a first visit, and P1 then fails on traces where those
cross-session hits dominate (`qwen_thinking`, `qwen_coder`). I do not have an
expectation for which arms reach native ρ ≥ 1.

### `qwen_traceB` (no history, outside P1 to P3)

Every request is its own session with a non-null id, so every request is a
first visit.

- `revisit-nogate`: no chunk is ever written, so CPU inserts and
  `local_chunks` are exactly 0 at every arm.
- `revisit-fvw-*`: Δ is never defined, so every request writes: identical to
  `native` at every arm.
- `revisit-gate`: no value predicted. Writes stop while the gate is on;
  resident chunks keep hitting. `local_chunks` on gate-on and gate-off
  requests is reported separately.

## Controls

1. Mooncake `conversation` (no sessions, every `session_id` null): every
   revisit arm identical to `native`, request by request, at the same
   (GPU, instances, CPU) arms as above.
2. `revisit-gate` and `revisit-fvw-gate` at every arm whose native ρ < 1 at
   every sample: identical to `native`, request by request. If no Bailian arm
   has native ρ < 1 everywhere, the control is reported as not exercised.
3. Every `native` arm reproduces `cachesim kv tiers` request by request
   (chunks, `local_chunks`, `gpu_skip_chunks`, instance) and in the footer's
   `cpu_overflow_requests`.
4. Every arm runs twice; the two runs are identical (digest over per-request
   outputs and totals).
5. A hand-built trace with a worked answer for the rule and the gate (Δ,
   allowance, first visit, null session, gate on at ρ ≥ 1 for 60 s, sample
   before request at equal timestamps); and a mutation of each part (cutoff
   `Δ <= D`, no allowance, sample after the request) seen to fail it.
6. The `native` policy of the new subclass equals `tiers_model.Model` run
   directly, request by request, at every arm.

The model is deterministic, so a run-to-run noise floor does not apply:
control 4 measures it as zero. Differences between arms are exact counts.
