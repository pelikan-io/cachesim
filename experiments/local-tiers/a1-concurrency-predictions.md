# A1 with bounded concurrency: predictions

Written before the model change and before any run of it, and committed
before any result. They are not edited afterwards; `a1-concurrency.md`
reports which held and which were refuted.

## Question

With CPU pins not held, how much do local chunks over offered chunks and the
remote EXISTS, GET and PUT counts change when each instance runs at most `W`
requests, the rest wait in FIFO order, and (as a separate switch) a request
that cannot get GPU space waits at the head of the queue instead of
overcommitting?

## Model change

- Switch 1, slot limit: each instance runs at most `W` requests; arrivals
  beyond that wait in a per-instance FIFO queue. A request's lookup (steps
  2-5) happens when it starts, against the state at that time. Routing
  happens at arrival.
- Switch 2, wait-for-space: a request at the head of the queue starts only
  when the GPU can take its missing chunks without overcommit; until then it
  blocks the requests behind it. With switch 2 off, behaviour is
  `model_ext.py`'s (overcommit and count).
- Switch 2 waits for GPU space only. Every request fits the H100 tier (at
  most 747 of 1,524 chunks), so none waits forever. Loads and stores larger
  than the CPU tier (142 chunks at 5 GiB) are streamed as in `model_ext.py`
  and counted by `load_over_cpu` and `cpu_overflow_requests`; they do not
  exempt a request from waiting.
- Rate: each running request keeps the full prefill and decode rates, so an
  instance's assumed capacity is `W` times the prefill rate. Slot load =
  (input tokens/s ÷ prefill rate + output tokens/s ÷ decode rate) ÷ `W`, per
  instance, leaving out decode at the prefill setting; arms above 1 are
  overloaded.
- `hold_pins=False` is the main setting; `hold_pins=True` is a diagnostic.

## Arms

`W` in 1, 2, 4, 8, 16, 32 and unbounded, each with switch 2 off and on.
Duration settings zero, prefill (10,000 tokens/s), prefill+decode (10,000
and 50 tokens/s), slow (2,500 and 25). Configurations: one instance with GPU
off and with H100, CPU 5 GiB; four instances round-robin with the same.
Traces: conversation, toolagent, synthetic.

## Controls

1. Switch 2 off, `W` unbounded: every `a1.csv` row (pins held and pins not
   held) is reproduced exactly.
2. Zero duration, switch 2 off: every `W` gives the command's numbers
   exactly.
3. One instance, W=1: every duration setting, with switch 2 off and on,
   gives the command's numbers exactly.
4. Switch 2 on: `gpu_overcommit` is 0 in every arm.

## Predictions

"Deviation" is local chunks minus the zero-duration value of the same trace
and configuration, as a share of offered chunks (`chunks_out +
local_chunks`). Pins not held, switch 2 on, unless stated. Each prediction
holds for every duration setting unless stated.

1. GPU off, one and four instances, all traces: |deviation| is at most 0.3%
   at every `W`. Basis: the unbounded pins-not-held rows are within 0.26%,
   and without a GPU and with CPU pins ending at arrival, `W` changes only
   when stores become visible. Refuted if any arm exceeds 0.3%.
2. Four instances, W=1, GPU off and H100, all traces: |deviation| is at most
   0.1%. Basis: each instance serves its requests one at a time in arrival
   order, so only the shared remote's timing differs from the command.
   Refuted above 0.1%.
3. H100, one instance, toolagent: at unbounded `W`, switch 2 on gives a
   smaller deviation than switch 2 off (15.08% at prefill+decode, 4.81% at
   slow), by at least half. Refuted if the reduction is less than half at
   either setting (prefill+decode or slow; `a1.csv` has no prefill row with
   pins not held).
4. a. H100, one instance, toolagent, prefill+decode: deviation is at least
   1% at W=8. Refuted if it is under 1%.
   b. The same configuration: deviation is non-decreasing in `W`, within a
   tolerance of 0.05% of offered chunks between neighbouring arms. Refuted
   if any step falls by more.
5. H100, one and four instances, conversation and synthetic: |deviation| is
   at most 0.2% at every `W` and both switch-2 settings. Basis: the
   unbounded pins-not-held rows are within 0.09%. Refuted above 0.2%.

Toolagent with four H100 instances has no prediction above W=1; it is
reported as an observation.

## Noise floor

None: the model is deterministic. One arm is run twice to check it.
