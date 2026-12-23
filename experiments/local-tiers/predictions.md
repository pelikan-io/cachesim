# T7 predictions

Written before the runs below and committed before any result. They are not
edited afterwards; the results doc reports which were wrong.

One run was made before these were written, as a smoke test of the command:
conversation trace, one instance, GPU off, CPU 5 GiB. Its summary showed
22,751 local chunks of 559,542 chunks in, and 626 requests that load or store
more chunks than the CPU tier holds. Predictions P2.1 and P2.2 at the 5 GiB
point are therefore not blind.

Input statistics computed before writing these (from the converted traces,
not from any filter run):

| Trace | Requests | Chunks in | Distinct chunks | max_chunks | Span (s) | Distinct first chunks |
|-------|----------|-----------|-----------------|------------|----------|-----------------------|
| conversation | 12,031 | 559,542 | 348,284 | 492 | 3,537 | 1 (chunk 0 in every request) |
| toolagent | 23,608 | 782,217 | 329,993 | 492 | 3,537 | 4 (10,938 / 9,203 / 3,449 / 18 requests) |
| synthetic | 3,993 | 237,347 | 81,770 | 747 | 1,022 | 1,250, plus 982 requests with no full chunk |

A chunk is 37,748,736 bytes (Qwen3-8B, TP 1, 256 tokens). 5 GiB holds 142
chunks. The upper bound on chunks any local tier can serve is chunks in minus
distinct chunks, because a chunk's first appearance cannot hit.

## Part 1: controls

- P1.1 With every tier at zero capacity, `kv expand` of the output produces
  the same rows as `kv expand` of the input, on all three traces, for
  round-robin, session and prefix with 1 and 4 instances. Refuted by any
  differing row.
- P1.2 With only the GPU on (H100 capacity, below), `chunks` and
  `local_chunks` equal the input's (`local_chunks` = 0) on every request of
  all three traces, and `gpu_skip_chunks` is nonzero in total. Refuted by any
  request whose `chunks` differs or whose `local_chunks` is not 0.
- P1.3 The independent Python model (`tiers_model.py`) gives the same
  `chunks`, `local_chunks`, `gpu_skip_chunks` and `instance` as the command on
  every request of every run in this experiment. Refuted by one difference.
- P1.4 The remote counting reproduces the design's Example 2 totals (filter:
  EXISTS 5 plus 2 second-round, GET 2, PUT 7; control: EXISTS 22, GET 20,
  PUT 7) and Example 1 totals (filter 7/1/7, control 11/7/7) when run on the
  command's output for those traces. Refuted by any differing total.

## Part 2: CPU sweep, one instance, GPU off

- P2.1 `local_chunks` total does not decrease as CPU capacity rises, on all
  three traces, and the 0 GiB point is 0. Refuted by a decrease at any step.
- P2.2 Conversation: at 5 GiB, `local_chunks` is below 10% of chunks in; at
  20 GiB below 20%.
- P2.3 Conversation ceiling (unlimited local tier) is between 30% and 37.8%
  of chunks in (37.8% is the distinct-chunk bound). Toolagent's ceiling is
  between 45% and 57.8%; synthetic's between 50% and 65.5%.
- P2.4 Conversation's curve reaches within 1% of its ceiling only at 1 TiB or
  more. Reasoning: about 98 new chunks a second (3.5 GiB/s) arrive, and a
  multi-turn conversation's next turn comes tens of seconds to minutes later.
- P2.5 Toolagent and synthetic serve a larger fraction of chunks in locally
  at 5 GiB than conversation does, because a few prefixes recur across many
  requests.
- P2.6 The command at a CPU capacity of at least the distinct-chunk count
  gives exactly the ceiling computed independently (the longest prefix of
  each request found in the set of chunks of earlier requests). Refuted by
  any difference.
- P2.7 With an unbounded remote, PUT is identical at every CPU capacity and
  equals the distinct-chunk count (the design's PUT paragraph). Refuted by
  any difference.

## Part 3: GPU on

GPU capacities used: 390,288 tokens (1,524 chunks) for an H100 80 GB and
796,320 tokens (3,110 chunks) for an H200 141 GB, derived in
`capacities.py`. CPU at the 5 GiB default.

- P3.1 Adding the GPU tier lowers GET count and GET bytes relative to GPU off
  at the same CPU size, on all three traces. Refuted by an increase or no
  change.
- P3.2 Adding the GPU tier changes EXISTS by less than 5% relative to GPU off
  at the same CPU size. The GPU removes no EXISTS directly; it changes them
  only through the loads it suppresses, which are fewer chunks promoted to
  the CPU tier. `local_chunks` with the GPU on is at most its GPU-off value.
- P3.3 The H200 capacity removes more GETs than the H100 capacity.

## Part 4: four instances, 5 GiB CPU each, GPU off

- P4.1 Conversation: `prefix` sends all 12,031 requests to one instance (every
  request starts with chunk 0), so its result equals the one-instance 5 GiB
  run. It is reported as one instance, not four.
- P4.2 Toolagent: `prefix` uses at most 4 instances, with requests grouped by
  first chunk (10,938 / 9,203 / 3,449 / 18 if all four first chunks land on
  different instances).
- P4.3 `round-robin` gives each instance within one request of N/4.
- P4.4 On synthetic, where `prefix` spreads requests, `prefix` serves more
  chunks locally than `round-robin`. On toolagent too.
- P4.5 `round-robin` with 4 × 5 GiB serves fewer chunks locally than one
  instance with 20 GiB (the same total capacity), on all three traces.

## Part 5: A1, request duration

Settings, applied to one instance, GPU off, CPU 5 GiB, and to GPU H100 plus
CPU 5 GiB:

- zero: chunks visible at arrival (must equal the command);
- prefill only: duration = input_tokens / 10,000 tokens/s;
- prefill + decode: input_tokens / 10,000 + output_tokens / 50 tokens/s;
- slow: input_tokens / 2,500 + output_tokens / 25 tokens/s.

- P5.1 The zero setting reproduces the command exactly on every request and
  its remote counts equal the counts from replaying the command's output.
- P5.2 A nonzero duration does not raise `local_chunks` and does not lower
  PUT (chunks stored by requests still in flight are PUT again).
- P5.3 The change in `local_chunks`, GET and PUT is below 5% relative at every
  setting on conversation and toolagent. Reasoning: a conversation's next turn
  arrives after the previous one has finished, and shared prefixes are
  stored by an early request long before most later ones arrive.
  Refuted by a change of 5% or more.

## Part 6: A5, finite LRU remote

Same two local configurations, zero duration. Remote sizes as fractions of the
distinct-chunk count, plus the distinct-chunk count itself.

- P6.1 A remote of at least the distinct-chunk count reproduces the command
  exactly, including the remote counts.
- P6.2 As the remote shrinks, GET falls and PUT rises, monotonically.
- P6.3 `local_chunks` rises as the remote shrinks (chunks the remote evicted
  are re-stored into the CPU), by less than 5% relative at every size tested.
