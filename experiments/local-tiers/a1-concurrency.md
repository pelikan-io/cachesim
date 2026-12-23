# A1 with bounded concurrency: running slots, a FIFO queue and wait-for-space

Approximation A1 in `docs/design/local-tiers.md` is zero request duration.
Part 5 of `README.md` measured A1 with `model_ext.py`, which gives each
request a duration but has no limit on running requests and no queue, and
lets the GPU go over capacity when pins and reservations leave nothing to
evict. This part adds both limits to the model and measures how far local
hits move from the zero-duration value. The project doc
research/cachesim-5-kv-trace-replay (arXiv 2612.07778) is the background: that
paper's simulator found fewer hits per offered block at 128 workers than at
1, but drops a request that cannot allocate, and with the request waiting
instead its own counterexample gives the same result at both widths.

Every number here is a result of the Python model. No vLLM, LMCache or remote
store was run. The numbers are in `results/a1-concurrency.csv` (pins not
held, the main setting), `results/a1-concurrency-pins-held.csv` (diagnostic),
`results/a1-concurrency-controls.csv`, `results/a1-concurrency-predictions.csv`
and `results/a1-concurrency-claims.csv`.

## Question

With CPU pins not held, how much do local chunks over offered chunks and the
remote EXISTS, GET and PUT counts change when each instance runs at most `W`
requests, the rest wait in FIFO order, and (as a separate switch) a request
that cannot get GPU space waits at the head of the queue instead of
overcommitting?

## Predictions

The predictions are in `a1-concurrency-predictions.md`, committed before the
model change and before any run, and not edited since. "Deviation" is local
chunks minus the zero-duration value of the same trace and configuration, as
a share of offered chunks (`chunks_out + local_chunks`, which equals chunks
in). Unless a prediction says otherwise it is for pins not held, switch 2 on,
and every duration setting.

## Method

### Model

`model_conc.py` extends `model_ext.ExtModel`:

- Switch 1, slots: each instance runs at most `W` requests. A request is
  routed at arrival and joins its instance's FIFO queue. When it starts, it
  does steps 2 to 5 (GPU lookup, local lookup, remote lookup, loads) against
  the state at that time, and it completes at start plus its duration. The
  duration is `model_ext.py`'s: input tokens / prefill rate + output tokens /
  decode rate. Each running request keeps the full rates.
- Switch 2, wait-for-space: the request at the head of the queue starts only
  when the GPU's free slots plus the entries no running request pins (other
  than the request's own present chunks) are at least the number of its
  chunks the GPU does not hold. Until then it blocks the requests behind it.
  The CPU tier never makes a request wait; loads and stores larger than it
  are counted by `load_over_cpu` and `cpu_overflow_requests` as before.
- Event order: completions at times up to an arrival's time are done first,
  in order of completion time and then trace order. Each completion starts
  whatever its instance's queue can then start, at the completion time.
- `model_ext.arrive` was split into routing and `_start`, so both models run
  the same lookup code. `results/a1.csv` regenerates unchanged from the split
  code.

Added counters: `gpu_overcommit_requests` (requests that overcommitted at
least once; `gpu_overcommit` still counts events), queue wait (start minus
arrival, p50, p99 and max over all requests, nearest rank), `max_queue`
(largest number waiting at one instance), `waited_requests` (wait above 0)
and `space_blocked` (requests held at the head by switch 2 with a slot free,
at least once).

Slot load is, for the busiest instance, (input tokens/s ÷ prefill rate +
output tokens/s ÷ decode rate) ÷ `W`, with the decode term left out at the
prefill setting; tokens per second are over the trace's span. An arm whose
slot load is above 1 is marked `overloaded`: at the assumed rates its busiest
instance is offered more work than its `W` slots serve. At unbounded `W` the table gives the
numerator (`offered_slots`) and no flag. Switch 2 can also limit throughput,
so the queue wait is reported for every arm.

### Arms

`W` in 1, 2, 4, 8, 16, 32 and unbounded, each with switch 2 off and on. Duration
settings: zero, prefill (10,000 tokens/s), prefill+decode (10,000 and 50
tokens/s), slow (2,500 and 25). Configurations: one instance with the GPU off
and with the H100 (1,524 chunks), CPU 5 GiB (142 chunks); four instances,
round-robin, with the same. Traces: conversation, toolagent and synthetic
from the Mooncake repository at the commit `run.sh` pins. Every arm ran with
pins not held and with pins held: 1,344 runs, one per arm. The zero-duration
arms are included for controls 2 and 3.

### Controls (`results/a1-concurrency-controls.csv`)

All passed, checked by `run_conc.controls`:

| Control | Arms | Failed |
|---------|------|--------|
| 1. Switch 2 off, `W` unbounded reproduces every `a1.csv` row (pins held and not held), in every column both tables have | 72 | 0 |
| 2. Zero duration, switch 2 off, every `W`: each request's `chunks`, `local_chunks`, `gpu_skip_chunks` and `instance` equal the command's, and the remote counts equal those replayed from the command's output | 168 | 0 |
| 3. One instance, W=1, every setting, switch 2 off and on: the same per-request and remote-count comparison | 96 | 0 |
| 4. Switch 2 on: `gpu_overcommit` is 0 | 672 | 0 |
| Repeat: toolagent, one H100 instance, prefill+decode, W=8, switch 2 on, pins not held, run a second time in the parent process (the first run is in a pool worker) | 1 | 0 (identical in every column) |

What the controls do not test: at zero duration each request completes before
the next arrives, so control 2 never fills a slot or the queue; it checks that
the split lookup code reproduces the command. At W=1 with one instance
nothing else runs, so control 3 never holds a request for GPU space. Control
4 carries information only in the H100 arms with a duration; the GPU-off and
zero-duration arms cannot overcommit. No control checks that switch 2 never
holds a request that would fit; that rests on reading `_fits` against
`_gpu_evict_until`.

### Noise floor

None: the model is deterministic. The repeat above is identical in every
column, so the floor is 0 for every metric here.

## Results

### Measured

One run per arm. Every number below comes from
`experiments/local-tiers/run.sh DATA prepare gpu instances a1c` (the `a1c`
stage alone once the other three have run), and is in the CSV named. No
SystemsLab experiment was used; there are no experiment ids.

#### Predictions (`results/a1-concurrency-predictions.csv`)

| Prediction | Result | Numbers |
|------------|--------|---------|
| 1. GPU off, all traces, 1 and 4 instances: \|deviation\| ≤ 0.3% at every `W` | Held | Largest −0.258% (toolagent, one instance, prefill, W=8), over 126 arms |
| 2. Four instances, W=1, GPU off and H100: \|deviation\| ≤ 0.1% | Held | Largest 0.001%, over 18 arms |
| 3. Toolagent, one H100 instance, unbounded `W`: switch 2 on at most half the switch-2-off deviation | Refuted at both settings | prefill+decode: 15.083% off, 16.844% on; slow: 4.806% off, 15.413% on. Switch 2 raised the deviation |
| 4a. Toolagent, one H100 instance, prefill+decode: deviation ≥ 1% at W=8 | Refuted | 0.112% |
| 4b. The same: deviation non-decreasing in `W` within 0.05% per step | Held | 0.0, 0.003, 0.002, 0.112, 1.818, 12.859, 16.844% for W = 1 to unbounded; the only fall is 0.001% (W=2 to 4) |
| 5. H100, conversation and synthetic, 1 and 4 instances, both switches: \|deviation\| ≤ 0.2% | Held | Largest 0.159% (synthetic, one instance, slow, W=32, switch 2 on), over 168 arms |

#### Where the deviation is large (`a1-concurrency-claims.csv`, K2 to K4)

- Over every main-setting arm with a duration except toolagent with the H100,
  the largest |deviation| is 0.258% (K2). With the GPU off it is the same arm
  (K2a); with the H100 on conversation and synthetic it is 0.159% (K2b), and
  on conversation and synthetic over every configuration it is also 0.159%
  (K2c).
- Toolagent with the H100, both instance counts, every setting and both
  switches: at W ≤ 8 the largest |deviation| is 0.319% (one instance,
  prefill, W=8, switch 2 off) (K3).
- Every main-setting arm with |deviation| above 1% is toolagent with the H100
  at W = 16, 32 or unbounded; there are 18 such arms (K4). With one instance
  at prefill+decode and slow, every arm at W ≥ 16 is at least 1.5% (K4a). At
  prefill the one-instance toolagent deviation is at most 0.694% at every `W`
  (K4b).
- At unbounded `W`, toolagent with the H100 ranges from −0.029% to 16.844%
  over both instance counts, every setting and both switches (K9b); with one
  instance, switch 2 on, at prefill+decode and slow it is 15.413% to 16.844%
  (K9a).

Toolagent with the H100 (`results/a1-concurrency.csv`). Slot load in
parentheses is the unbounded numerator. Wait in seconds; the trace spans
3,537 s.

One instance:

| Setting | W | Slot load | Deviation, switch 2 off | Deviation, switch 2 on | Wait p50 / p99 / max, off | Wait p50 / p99 / max, on | Max queue off / on | Overcommit events / requests, off |
|---|---|---|---|---|---|---|---|---|
| prefill | 1 | 5.738 | 0.0% | 0.0% | 8,679 / 16,592 / 16,755 | 8,679 / 16,592 / 16,755 | 19,864 / 19,864 | 0 / 0 |
| prefill | 4 | 1.434 | 0.043% | 0.043% | 777 / 1,520 / 1,536 | 777 / 1,520 / 1,536 | 7,372 / 7,373 | 2 / 2 |
| prefill | 8 | 0.717 | 0.319% | 0.268% | 0.627 / 3.378 / 5.629 | 0.636 / 4.061 / 9.725 | 45 / 56 | 318 / 210 |
| prefill | 32 | 0.179 | 0.665% | 0.52% | 0.0 / 0.0 / 0.485 | 0.0 / 1.01 / 8.841 | 16 / 48 | 941 / 719 |
| prefill | unbounded | (5.74) | 0.694% | 0.52% | 0.0 / 0.0 / 0.0 | 0.0 / 1.01 / 8.841 | 0 / 48 | 971 / 741 |
| prefill+decode | 1 | 30.051 | 0.0% | 0.0% | 51,734 / 101,790 / 102,741 | the same | 22,897 / 22,897 | 0 / 0 |
| prefill+decode | 4 | 7.513 | 0.002% | 0.002% | 11,539 / 22,815 / 23,030 | the same | 20,560 / 20,560 | 0 / 0 |
| prefill+decode | 8 | 3.756 | 0.116% | 0.112% | 4,837 / 9,651 / 9,744 | 4,837 / 9,653 / 9,746 | 17,469 / 17,469 | 18 / 15 |
| prefill+decode | 16 | 1.878 | 1.5% | 1.818% | 1,489 / 3,070 / 3,102 | 1,537 / 3,129 / 3,161 | 11,102 / 11,278 | 1,243 / 931 |
| prefill+decode | 32 | 0.939 | 8.701% | 12.859% | 2.454 / 17.038 / 20.77 | 322 / 548 / 554 | 154 / 3,482 | 23,985 / 14,629 |
| prefill+decode | unbounded | (30.05) | 15.083% | 16.844% | 0.0 / 0.0 / 0.0 | 241 / 331 / 338 | 0 / 2,191 | 26,566 / 16,168 |
| slow | 1 | 71.577 | 0.0% | 0.0% | 126,397 / 247,286 / 249,603 | the same | 23,296 / 23,296 | 0 / 0 |
| slow | 8 | 8.947 | 0.142% | 0.159% | 14,165 / 27,835 / 28,099 | 14,168 / 27,847 / 28,111 | 21,055 / 21,055 | 44 / 33 |
| slow | 16 | 4.474 | 1.795% | 1.915% | 6,152 / 12,157 / 12,275 | 6,369 / 12,441 / 12,560 | 18,464 / 18,722 | 2,180 / 1,543 |
| slow | 32 | 2.237 | 4.858% | 11.551% | 2,143 / 4,322 / 4,365 | 3,750 / 6,779 / 6,837 | 13,191 / 16,795 | 32,302 / 18,251 |
| slow | unbounded | (71.58) | 4.806% | 15.413% | 0.0 / 0.0 / 0.0 | 3,613 / 6,369 / 6,419 | 0 / 16,657 | 47,113 / 23,601 |

Four instances, round-robin (observation; no prediction above W=1):

| Setting | W | Slot load | Deviation, switch 2 off | Deviation, switch 2 on | Wait p50 / p99 / max, off | Wait p50 / p99 / max, on | Overcommit events / requests, off |
|---|---|---|---|---|---|---|---|
| prefill | 1 | 1.488 | 0.0% | 0.0% | 758 / 1,681 / 1,725 | the same | 0 / 0 |
| prefill | unbounded | (1.49) | −0.029% | −0.029% | 0.0 / 0.0 / 0.0 | the same | 0 / 0 |
| prefill+decode | 4 | 1.896 | 0.018% | 0.018% | 1,481 / 3,074 / 3,162 | the same | 0 / 0 |
| prefill+decode | 8 | 0.948 | 0.122% | 0.128% | 4.976 / 33.125 / 44.899 | 4.995 / 33.125 / 44.899 | 34 / 30 |
| prefill+decode | unbounded | (7.58) | 0.199% | 0.174% | 0.0 / 0.0 / 0.0 | 0.0 / 0.0 / 8.559 | 154 / 117 |
| slow | 8 | 2.268 | 0.245% | 0.232% | 2,131 / 4,319 / 4,474 | 2,132 / 4,323 / 4,487 | 62 / 48 |
| slow | 16 | 1.134 | 2.078% | 2.248% | 144 / 454 / 487 | 190 / 566 / 598 | 2,272 / 1,608 |
| slow | 32 | 0.567 | 3.59% | 5.632% | 0.0 / 0.0 / 3.774 | 0.0 / 32.73 / 55.237 | 6,774 / 4,556 |
| slow | unbounded | (18.14) | 3.625% | 5.655% | 0.0 / 0.0 / 0.0 | 0.0 / 32.614 / 55.237 | 6,777 / 4,557 |

#### Switch 2 (claims K1, K5)

- With the GPU off, switch 2 on and off give the same row in every column, for
  pins held and not held (K1). Every GPU-off statement therefore covers both.
- Toolagent with the H100 at W = 32 and unbounded, prefill+decode and slow:
  switch 2 raised the deviation in six of the eight arms and lowered it in
  the two four-instance prefill+decode arms, from 0.199% to 0.174% (K5).
- Toolagent, one H100 instance, unbounded `W`: switch 2 on made 23,459 of
  23,608 requests wait at prefill+decode (8,494 held for GPU space) and 23,572 at
  slow (8,394); `max_in_flight` fell from 72 to 65 and from 120 to 73
  (`waited_requests`, `space_blocked` and `max_in_flight` in
  `results/a1-concurrency.csv`).

#### Overload and queue wait (claims K6)

- 268 of the 432 main-setting arms with a duration and a bounded `W` are
  overloaded (slot load above 1). Their max wait ranges from 102 s to
  249,603 s (K6).
- With one instance at prefill+decode and slow, every arm at W ≤ 16 is
  overloaded, with slot load 1.102 to 71.577 (K6a). For toolagent the first
  `W` that is not overloaded is 32 at prefill+decode (0.939) and none of the
  bounded widths at slow (2.237 at W=32).
- Every arm with slot load at least 2 has a max wait longer than its trace's
  span (the smallest ratio is 1.05) (K6b).

#### Remote counts (claims K7)

Relative change from zero duration, main setting, every arm with a duration:

| Scope | EXISTS | GET | PUT |
|-------|--------|-----|-----|
| Every arm except toolagent with the H100: largest \|change\| | −2.26% (conversation, 4 instances, H100, slow, W=16, switch 2 on) | +10.99% (synthetic, 1 instance, H100, slow, W=16, switch 2 off) | +3.79% (synthetic, 4 instances, GPU off, slow, W=16) |
| Toolagent with the H100: range | −27.98% to +0.03% | −0.30% to +21.90% | 0.00% to +1.59% |

Toolagent, one H100 instance, prefill+decode, switch 2 on:

| W | local_chunks | EXISTS | GET | PUT |
|---|---|---|---|---|
| zero duration | 124 | 471,948 | 174,064 | 329,993 |
| 1 | 124 | 471,948 (+0.00%) | 174,064 (+0.00%) | 329,993 (+0.00%) |
| 8 | 998 | 471,036 (−0.19%) | 174,602 (+0.31%) | 330,031 (+0.01%) |
| 16 | 14,344 | 457,607 (−3.04%) | 178,213 (+2.38%) | 330,115 (+0.04%) |
| 32 | 100,708 | 371,119 (−21.36%) | 201,936 (+16.01%) | 330,239 (+0.07%) |
| unbounded | 131,882 | 339,889 (−27.98%) | 212,179 (+21.90%) | 330,295 (+0.09%) |

#### Pins held, diagnostic (`results/a1-concurrency-pins-held.csv`, claims K8)

Kept apart from the main setting: LMCache releases the CPU pins before the
first store (README Part 5), so these rows overstate the effect.

One H100 instance, switch 2 on, deviation %:

| Trace | Setting | W=1 | W=2 | W=4 | W=8 | W=16 | W=32 | unbounded |
|---|---|---|---|---|---|---|---|---|
| conversation | prefill+decode | 0.0 | 4.296 | 4.295 | 4.294 | 4.296 | 4.301 | 4.294 |
| conversation | slow | 0.0 | 4.296 | 4.295 | 4.311 | 4.293 | 4.297 | 4.294 |
| toolagent | prefill+decode | 0.0 | 0.021 | 0.078 | 2.903 | 5.666 | 24.502 | 28.605 |
| toolagent | slow | 0.0 | 0.002 | 0.396 | 3.219 | 7.22 | 27.69 | 29.301 |
| synthetic | prefill+decode | 0.0 | 0.001 | 0.101 | 0.051 | 0.042 | −0.014 | −0.014 |
| synthetic | slow | 0.0 | −0.008 | 0.032 | 0.067 | 0.062 | 0.108 | 0.108 |

- Conversation, one H100 instance, pins held: 4.296% at W=2 with switch 2 on
  at both settings (table above), and 4.293% to 4.311% over both settings and
  both switches at W ≥ 8 (K8a). With pins not held and switch 2 on, the same
  arms are at most 0.018% (table under Pins held is for switch 2 on; the
  pins-not-held values are in `results/a1-concurrency.csv`).
- Switch 2 on gives `gpu_overcommit` 0 with pins held too (K8c).
- In every duration arm the pins-held deviation is at least the pins-not-held
  deviation of the same arm less 0.0515% of offered chunks. The six arms below
  it by more than 0.05% are all synthetic, one H100 instance, switch 2 on (K8).

### Inferred

Each of these rests on reading the model, not on a separate measurement.

- At W=1 with one instance the model serves requests one at a time in arrival
  order, which is what the command does (control 3 confirms it per request).
  In the toolagent one-instance arms at prefill+decode and slow with W ≤ 8,
  the instance is overloaded (slot load 3.756 to 71.577), the queue reaches
  17,469 to 23,296 requests, and requests run close to one after another. The
  deviation staying near 0 there is consistent with those arms being close
  to the serial case rather than to an engine that keeps up with the trace. In the toolagent rows the deviation
  rises at the widths where slot load approaches 1 (W=16 to 32 at
  prefill+decode), but it also rises from W=8 to 16 at slow while both are
  overloaded (0.159% to 1.915%), so width and overload are not separated by
  these arms.
- Why switch 2 raises the one-instance toolagent deviation is not
  established. Measured alongside it, at prefill+decode, unbounded `W`
  (`first_in_gpu` and `first_in_cpu` in `results/a1-concurrency.csv`): the
  first chunk is in the GPU at 18,578 starts with switch 2 on against
  16,279 off, and in the CPU at 6,986 against 5,939. Prediction 3's basis was
  that removing the overcommit removes Part 5's mechanism (the shared prefix
  evicted from an overcommitted GPU); with switch 2 on there is no overcommit
  and the deviation is larger, so a different path produces the CPU hits.
  One candidate, not tested: requests released together at one completion
  start against the same state before any of them stores.
- For toolagent with one H100 instance, switch 2 at unbounded `W` is itself a
  throughput limit: 23,459 and 23,572 of 23,608 requests wait, and at slow the
  p50 wait (3,613 s) exceeds the trace span. Those two arms are overloaded by
  GPU space rather than by slots.

### Measured in the model, and what it does not say about vLLM

The rows measure this model's sensitivity to the slot limit and the
wait-for-space rule. They are not estimates of vLLM with LMCache:

- Each running request keeps the full prefill and decode rates, so an
  instance's capacity grows linearly with `W`. vLLM shares one GPU's compute
  among the running batch. A deployment sized to keep up would have slot load
  at or below 1 with the rate shared, which no arm models.
- The GPU tier still takes a request's chunks only at completion, and the
  wait-for-space rule counts reservations for all missing chunks at start.
  vLLM allocates and caches blocks as it schedules them and can preempt.
  These were read in the source for Part 5, not run.
- vLLM's `max_num_seqs` plays the role of `W`; its value in a deployment was
  not looked up for this experiment.

## Conclusion

The model is deterministic; the noise floor for every metric is 0 (one arm
run twice, identical in every column). All claims rest on one run per arm,
1,344 arms, from `run.sh DATA prepare gpu instances a1c`.

- Significant: deviation of local chunks (local chunks minus zero-duration
  local chunks, as a share of offered chunks), conversation and synthetic,
  every configuration, setting, `W` and switch, pins not held, is at most
  0.159% in absolute value (K2c); the noise floor is 0.
- Significant: the same deviation with the GPU off, every trace, is at most
  0.258% in absolute value (K2a); the noise floor is 0.
- Significant: toolagent, one H100 instance, pins not held, switch 2 on,
  deviation differs by 16.844 percentage points between W=1 (0.0%) and
  unbounded (16.844%) at prefill+decode, and is at most 0.159% at W ≤ 8 at
  prefill+decode and slow (K9); the noise floor is 0.
- Valid for deviation comparison across `W`: control 3 reproduces the
  command at W=1 per request; arms with slot load above 1 are overloaded,
  and every one-instance arm at W ≤ 16 at prefill+decode and slow is one of
  them (K6a), so across those widths width and overload change together.
- Significant: toolagent, one H100 instance, unbounded `W`, switch 2 on
  against off, deviation differs by +1.761 percentage points at
  prefill+decode (15.083% to 16.844%) and +10.607 at slow (4.806% to
  15.413%); the noise floor is 0.
- Valid for that comparison: switch 2 on has `gpu_overcommit` 0 in every arm
  (control 4), and these two unbounded arms queue (p50 wait 241 s and
  3,613 s).
- Significant: remote EXISTS, toolagent, one H100 instance, prefill+decode,
  switch 2 on, differs by −27.98% at unbounded `W` and −0.19% at W=8 from
  zero duration; GET by +21.90% and +0.31%; PUT by +0.09% and +0.01%; the
  noise floor is 0.
- Significant: remote counts outside toolagent with the H100 differ from zero
  duration by at most 2.26% (EXISTS), 10.99% (GET) and 3.79% (PUT) in
  absolute value; the noise floor is 0.

Answer to the question: with pins not held, bounding `W` and adding the queue
leaves local chunks within 0.26% of offered chunks of the zero-duration value
on every trace except toolagent with the H100. There, deviation is at most
0.319% at W ≤ 8 (K3). With one instance at prefill+decode and slow it is at
least 1.5% from W=16 (K4a) and reaches 15.413% to 16.844% at unbounded `W`
with switch 2 on (K9a). At prefill+decode and slow, switch 2 makes it larger
at W=32 and unbounded, except with four instances at prefill+decode (K5). Predictions 1, 2, 4b and
5 held; 3 and 4a were refuted.

## Differences from earlier measurements

- `results/a1.csv` (Part 5) is reproduced exactly by switch 2 off at
  unbounded `W` (control 1); the 15.083% and 4.806% in prediction 3 are those
  rows.
- Part 5 attributed the toolagent one-instance GPU-on hits to the
  overcommitted GPU. With switch 2 on there is no overcommit and the
  one-instance unbounded deviation is larger (16.844% and 15.413%), so the
  overcommit is not needed for them in this model. Why is open (Inferred).

## Limits

- One trace family (Mooncake), one model geometry (Qwen3-8B, TP 1), one CPU
  size (5 GiB), one GPU size, round-robin routing only.
- Rates are assumptions, not measured, and are not shared among running
  requests.
- The GPU and CPU behaviour at completion is `model_ext.py`'s; see Part 5.

## How the general statements were checked

Every sentence above that covers more than one trace, instance count, width
or setting is a row of `results/a1-concurrency-claims.csv` (K1 to K9b) or
`results/a1-concurrency-predictions.csv`, computed by `run_conc.claims` and
`run_conc.predictions` over every row it covers; the stage fails if a claim
with a pass condition does not hold. The specific values in the tables are
copied from `results/a1-concurrency.csv` and
`results/a1-concurrency-pins-held.csv`.

## Reproducing

```bash
experiments/local-tiers/run.sh /path/outside/the/repo prepare gpu instances a1c
```

`a1c` reads the converted traces and the command outputs of `gpu` and
`instances`. It runs the 1,344 arms in a pool of up to 8 processes (about
2.5 minutes wall time on a shared 16-core machine), checks the controls,
predictions and claims, and exits nonzero if a control or a checked claim
fails.
