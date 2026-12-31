# Stranded CPU-tier chunks and a tail-first recency order (CACHESIM-88)

Background: project doc `research/cachesim-83-head-first-eviction`, section
"A related gap in CACHESIM's own model". Predictions:
`stranded-predictions.md`, committed in 070882c before the model variant
(620c83c) and before any result. Everything here is a result of the Python
model. No LMCache, vLLM or remote store was run, and no SystemsLab host was
used.

## Question

How much of the CPU tier is held by chunks that sit after the first CPU miss
of the requests that reference them? Does a tail-first recency order (evict
the last chunk of a prefix first) raise local hits and reduce remote GET?

## Answer

- Measured: the stranded chunks rarely cost a GET. In every GPU-off arm with
  the `lmcache` order, `stranded_get` is at most 0.535% of remote GET
  (synthetic, 10 GiB). In the five judged arms it is at most 0.280%
  (synthetic, 50 GiB). `stranded_seen` is at most 0.576% of chunks in over
  all 48 arms.
- Measured: stranded chunks do occupy the CPU tier. Averaged over samples
  taken every 500 requests, the share of resident chunks that sit behind a
  non-resident earlier chunk of their last request is 23.5%, 24.7% and 41.6%
  at 5 GiB with the GPU off (conversation, toolagent, synthetic), falling to
  4.4%, 4.3% and 4.8% at 50 GiB. With the H100 at 5 and 10 GiB it is 99.9%
  to 100% on conversation and toolagent. This is the CACHESIM-62 collapse,
  where `c[0]` is missing from the CPU tier. On synthetic it is 44.0% and
  17.0%.
- Measured: `tail-first` lowers GET by 0.003% to 0.283% in the judged arms.
  No judged arm reaches 1%. By the rule in the task body the prediction is
  refuted.
- Measured: in the judged arms `tail-first` leaves no stranded chunks.
  `stranded_seen`, the end share and the mean share are all 0.
- Inferred: the tier holds many stranded chunks but they are seldom looked
  up, because few requests that extend those prefixes arrive while the
  chunks are still resident. Reordering them therefore changes few lookups.

## Method

- Model: `tiers_model.Model` unchanged. Its SHA-256 is
  `c30e5831ef5bd5a0d1a147ee49c2a62fd15cafd41652f7fad3f4499305542e5c`, as
  README.md pins it.
- `model_stranded.py`:
  - `Counted` subclasses `Model`. It adds counters and does not change
    `serve`.
  - `TailFirst` subclasses `Counted`. After `Model.serve` it calls
    `cpu.touch(x)` for `x` in `reversed(c)`, so `c[0]` ends most recent and
    `c[n-1]` least recent. This happens between requests only; evictions
    inside one `serve` keep `tiers_model`'s order.
  - `TailFirst` deviates from LMCache in two ways. It reorders the request's
    resident chunks. It also refreshes resident chunks held after the first
    miss, which LMCache leaves in place. A gain from it estimates the effect
    of a patch to LMCache: LMCache's `cache_policy` accepts LRU, LFU, FIFO
    and MRU only.
- Metrics, per request, from the CPU tier's contents at lookup (before
  touches and inserts):
  - `stranded_seen`: resident chunks in `c[Lc+1..n)`.
  - `stranded_get`: resident chunks in `c[max(Lc+1, G)..L+r)`.
  - `stranded_gpu`: resident chunks in `c[Lc+1..G)`. The GPU holds these, so
    they cost no GET.
  - `stranded_put`: resident chunks in `c[L+r..n)`. It is 0 in every arm.
- End share: the share of resident CPU chunks for which some earlier chunk
  of the last request that referenced them is not resident, measured at the
  end of the run. Mean share: the same share sampled after every 500th
  request and averaged. The mean share is an addition to the task's metrics.
- Remote counts: GET, EXISTS and PUT come from `common.replay` over the
  model's per-request output, as in CACHESIM-62.
- Arms: 48 in total.
  - Traces: Mooncake conversation, toolagent and synthetic, converted with
    `cachesim convert -f mooncake --chunk-tokens 256`.
  - CPU tier: 5, 10, 20 and 50 GiB (142, 284, 568 and 1,422 chunks).
  - GPU: off, or H100 (390,288 tokens, 1,524 chunks).
  - Fixed in every arm: one instance, Qwen3-8B at TP 1, 256-token chunks,
    disk off, unbounded remote.
  - Orders: `lmcache` and `tail-first`.
  - The control C1 arms add 12 more model runs.
- Qwen-Bailian `qwen_coder` was not run. CACHESIM-73 and CACHESIM-78 have
  not run, so no converted copy exists.
- Command: `experiments/local-tiers/run.sh DATA_DIR stranded`, which runs
  `/usr/bin/python3 -I stranded.py DATA_DIR target/release/cachesim`.
  - `stranded.py` runs each model arm twice and compares the two runs.
  - For each `lmcache` arm it runs `cachesim kv tiers -i T -o O
    --gpu-capacity-tokens {0|390288} --cpu-bytes {chunks × 37748736}
    --disk-bytes 0 --instances 1 --router round-robin --router-seed 0
    --model-config crates/kvtrace/tests/fixtures/models/qwen3-8b.json
    --model-name Qwen/Qwen3-8B --tp 1`.
  - The whole script was run twice: once directly with 6 worker processes
    (1 min 39 s wall, 6 min 50 s CPU), and once through `run.sh`. The second
    run's `results/stranded.csv` is byte-identical to the first. Each arm
    therefore has 4 runs.
- Build: `cachesim` was built with `cargo build --release` at 620c83c. The
  Rust code is unchanged from main e85f1d0.

## Controls (`results/stranded-controls.csv`)

All controls hold, and the script exits non-zero if any does not.

- C1, no eviction (CPU capacity = the trace's distinct-chunk count: 348,284,
  329,993 and 81,770 chunks):
  - CPU evictions are 0 on all three traces, with the GPU off and with the
    H100.
  - Every stranded count is 0.
  - Both orders give the same digest of every request's output and every
    counter.
  - The H100 arm gives the same digest as the GPU-off arm. A CPU tier that
    never evicts holds every chunk ever stored, so `Lc >= G` on every
    request.
- C2: in all 30 `lmcache` arms (the 24 sweep arms and 6 C1 arms), the
  `cachesim kv tiers` output equals the model on every request. The
  compared fields are `chunks`, `local_chunks`, `gpu_skip_chunks`,
  `instance`, and the `kvtrace.filter.cpu_overflow_requests` footer.
- C3: in all 60 arms, the two runs give identical totals and per-request
  outputs. The whole-script rerun gave an identical CSV. The noise floor is
  0 for every metric.
- C4, hand-built trace (CPU 3 chunks, GPU off; requests `[1,2,3]`, `[4]`,
  `[1,2,3]`, `[5]`; expected values worked by hand in
  `stranded-predictions.md`):
  - Both unmutated orders give the expected values:
    - `lmcache`: `stranded_seen` 2, `stranded_get` 2, evictions
      `[1,2,3,4,1]`, end share 2/3.
    - `tail-first`: `stranded_seen` 0, local 2, GET 1, evictions `[3,4,3]`,
      end share 0.
  - (a) Starting the count at `c[Lc+2]` gives `stranded_seen` 1 and
    `stranded_get` 1, so the check fails.
  - (b) A `tail-first` that touches in forward order gives evictions
    `[1,2,3,4,1]`, so the check fails. On this trace it equals `lmcache`.
- C5: with the GPU off, `local_chunks + GET` equals the ceiling in all 30
  GPU-off runs, both orders: 211,258 conversation, 452,224 toolagent and
  155,577 synthetic.

## Results (`results/stranded.csv`, `results/stranded-judge.csv`)

Every number below is the model's output and is identical in all 4 runs of
its arm.

Column definitions:

- `end share`: the end-of-run stranded share.
- `mean share`: the sampled mean share.
- `overflow`: `cpu_overflow_requests`.

PUT is 348,284, 329,993 and 81,770 in every arm (conversation, toolagent,
synthetic). `stranded_put` is 0 in every arm.

GPU off:

| Trace | CPU GiB | Order | stranded_seen | over chunks in | stranded_get | over GET | stranded_gpu | end share | mean share | local_chunks | gpu_skip_chunks | GET | CPU inserts | CPU evictions | overflow |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| conversation | 5 | lmcache | 23 | 0.004% | 23 | 0.012% | 0 | 10.6% | 23.5% | 22,751 | 0 | 188,507 | 536,791 | 536,649 | 626 |
| conversation | 5 | tail-first | 1 | 0.000% | 1 | 0.001% | 0 | 0.0% | 7.8% | 22,778 | 0 | 188,480 | 536,763 | 536,621 | 626 |
| conversation | 10 | lmcache | 1 | 0.000% | 1 | 0.001% | 0 | 1.4% | 23.3% | 23,810 | 0 | 187,448 | 535,732 | 535,448 | 178 |
| conversation | 10 | tail-first | 1 | 0.000% | 1 | 0.001% | 0 | 0.0% | 7.7% | 23,810 | 0 | 187,448 | 535,731 | 535,447 | 178 |
| conversation | 20 | lmcache | 64 | 0.011% | 64 | 0.034% | 0 | 8.3% | 7.1% | 24,181 | 0 | 187,077 | 535,361 | 534,793 | 0 |
| conversation | 20 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 24,246 | 0 | 187,012 | 535,296 | 534,728 | 0 |
| conversation | 50 | lmcache | 64 | 0.011% | 64 | 0.034% | 0 | 4.7% | 4.4% | 24,681 | 0 | 186,577 | 534,861 | 533,439 | 0 |
| conversation | 50 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 24,755 | 0 | 186,503 | 534,787 | 533,365 | 0 |
| conversation | no-evict | lmcache | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 211,258 | 0 | 0 | 348,284 | 0 | 0 |
| conversation | no-evict | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 211,258 | 0 | 0 | 348,284 | 0 | 0 |
| toolagent | 5 | lmcache | 794 | 0.102% | 794 | 0.359% | 0 | 7.0% | 24.7% | 230,857 | 0 | 221,367 | 551,360 | 551,218 | 543 |
| toolagent | 5 | tail-first | 1 | 0.000% | 1 | 0.001% | 0 | 0.0% | 11.3% | 232,804 | 0 | 219,420 | 549,412 | 549,270 | 542 |
| toolagent | 10 | lmcache | 61 | 0.008% | 61 | 0.032% | 0 | 2.1% | 16.8% | 259,976 | 0 | 192,248 | 522,241 | 521,957 | 150 |
| toolagent | 10 | tail-first | 1 | 0.000% | 1 | 0.001% | 0 | 0.0% | 5.3% | 260,284 | 0 | 191,940 | 521,932 | 521,648 | 150 |
| toolagent | 20 | lmcache | 2 | 0.000% | 2 | 0.001% | 0 | 0.5% | 11.8% | 273,937 | 0 | 178,287 | 508,280 | 507,712 | 0 |
| toolagent | 20 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 273,987 | 0 | 178,237 | 508,230 | 507,662 | 0 |
| toolagent | 50 | lmcache | 3 | 0.000% | 3 | 0.002% | 0 | 4.7% | 4.3% | 277,899 | 0 | 174,325 | 504,318 | 502,896 | 0 |
| toolagent | 50 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 277,905 | 0 | 174,319 | 504,312 | 502,890 | 0 |
| toolagent | no-evict | lmcache | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 452,224 | 0 | 0 | 329,993 | 0 | 0 |
| toolagent | no-evict | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 452,224 | 0 | 0 | 329,993 | 0 | 0 |
| synthetic | 5 | lmcache | 747 | 0.315% | 747 | 0.482% | 0 | 30.3% | 41.6% | 552 | 0 | 155,025 | 236,795 | 236,653 | 495 |
| synthetic | 5 | tail-first | 548 | 0.231% | 548 | 0.354% | 0 | 30.3% | 28.6% | 756 | 0 | 154,821 | 236,152 | 236,010 | 495 |
| synthetic | 10 | lmcache | 822 | 0.346% | 822 | 0.535% | 0 | 65.1% | 12.4% | 1,847 | 0 | 153,730 | 235,500 | 235,216 | 25 |
| synthetic | 10 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 2,691 | 0 | 152,886 | 234,656 | 234,372 | 25 |
| synthetic | 20 | lmcache | 488 | 0.206% | 488 | 0.326% | 0 | 0.0% | 9.0% | 5,979 | 0 | 149,598 | 231,368 | 230,800 | 9 |
| synthetic | 20 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 6,478 | 0 | 149,099 | 230,869 | 230,301 | 9 |
| synthetic | 50 | lmcache | 390 | 0.164% | 390 | 0.280% | 0 | 0.1% | 4.8% | 16,168 | 0 | 139,409 | 221,179 | 219,757 | 0 |
| synthetic | 50 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 16,562 | 0 | 139,015 | 220,785 | 219,363 | 0 |
| synthetic | no-evict | lmcache | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 155,577 | 0 | 0 | 81,770 | 0 | 0 |
| synthetic | no-evict | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 155,577 | 0 | 0 | 81,770 | 0 | 0 |

GPU h100:

| Trace | CPU GiB | Order | stranded_seen | over chunks in | stranded_get | over GET | stranded_gpu | end share | mean share | local_chunks | gpu_skip_chunks | GET | CPU inserts | CPU evictions | overflow |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| conversation | 5 | lmcache | 25 | 0.005% | 0 | 0.000% | 25 | 100.0% | 100.0% | 22 | 24,873 | 186,363 | 534,647 | 534,505 | 626 |
| conversation | 5 | tail-first | 30 | 0.005% | 0 | 0.000% | 30 | 100.0% | 100.0% | 22 | 24,873 | 186,363 | 534,647 | 534,505 | 626 |
| conversation | 10 | lmcache | 97 | 0.017% | 0 | 0.000% | 97 | 100.0% | 100.0% | 22 | 24,873 | 186,363 | 534,647 | 534,363 | 177 |
| conversation | 10 | tail-first | 97 | 0.017% | 0 | 0.000% | 97 | 100.0% | 100.0% | 22 | 24,873 | 186,363 | 534,647 | 534,363 | 177 |
| conversation | 20 | lmcache | 66 | 0.012% | 0 | 0.000% | 66 | 8.3% | 7.1% | 24,173 | 722 | 186,363 | 534,647 | 534,079 | 0 |
| conversation | 20 | tail-first | 2 | 0.000% | 0 | 0.000% | 2 | 0.0% | 0.0% | 24,238 | 657 | 186,363 | 534,647 | 534,079 | 0 |
| conversation | 50 | lmcache | 76 | 0.014% | 0 | 0.000% | 76 | 4.7% | 4.4% | 24,681 | 214 | 186,363 | 534,647 | 533,225 | 0 |
| conversation | 50 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 24,768 | 127 | 186,363 | 534,647 | 533,225 | 0 |
| conversation | no-evict | lmcache | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 211,258 | 0 | 0 | 348,284 | 0 | 0 |
| conversation | no-evict | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 211,258 | 0 | 0 | 348,284 | 0 | 0 |
| toolagent | 5 | lmcache | 97 | 0.012% | 0 | 0.000% | 97 | 100.0% | 100.0% | 124 | 278,036 | 174,064 | 504,057 | 503,915 | 542 |
| toolagent | 5 | tail-first | 97 | 0.012% | 0 | 0.000% | 97 | 100.0% | 100.0% | 124 | 278,036 | 174,064 | 504,057 | 503,915 | 542 |
| toolagent | 10 | lmcache | 97 | 0.012% | 0 | 0.000% | 97 | 100.0% | 99.9% | 244 | 277,916 | 174,064 | 504,057 | 503,773 | 150 |
| toolagent | 10 | tail-first | 97 | 0.012% | 0 | 0.000% | 97 | 100.0% | 99.9% | 244 | 277,916 | 174,064 | 504,057 | 503,773 | 150 |
| toolagent | 20 | lmcache | 27 | 0.003% | 0 | 0.000% | 27 | 13.9% | 18.5% | 23,557 | 254,603 | 174,064 | 504,057 | 503,489 | 0 |
| toolagent | 20 | tail-first | 3 | 0.000% | 0 | 0.000% | 3 | 9.9% | 5.6% | 23,582 | 254,578 | 174,064 | 504,057 | 503,489 | 0 |
| toolagent | 50 | lmcache | 3 | 0.000% | 0 | 0.000% | 3 | 4.7% | 4.9% | 268,304 | 9,856 | 174,064 | 504,057 | 502,635 | 0 |
| toolagent | 50 | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.5% | 269,927 | 8,233 | 174,064 | 504,057 | 502,635 | 0 |
| toolagent | no-evict | lmcache | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 452,224 | 0 | 0 | 329,993 | 0 | 0 |
| toolagent | no-evict | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 452,224 | 0 | 0 | 329,993 | 0 | 0 |
| synthetic | 5 | lmcache | 870 | 0.367% | 0 | 0.000% | 870 | 90.1% | 44.0% | 476 | 17,057 | 138,044 | 219,814 | 219,672 | 439 |
| synthetic | 5 | tail-first | 673 | 0.284% | 0 | 0.000% | 673 | 90.1% | 28.6% | 684 | 16,849 | 138,044 | 219,814 | 219,672 | 439 |
| synthetic | 10 | lmcache | 800 | 0.337% | 0 | 0.000% | 800 | 12.0% | 17.0% | 1,866 | 15,667 | 138,044 | 219,814 | 219,530 | 25 |
| synthetic | 10 | tail-first | 193 | 0.081% | 0 | 0.000% | 193 | 0.7% | 0.1% | 2,549 | 14,984 | 138,044 | 219,814 | 219,530 | 25 |
| synthetic | 20 | lmcache | 1,367 | 0.576% | 0 | 0.000% | 1,367 | 33.8% | 9.4% | 5,206 | 12,327 | 138,044 | 219,814 | 219,246 | 9 |
| synthetic | 20 | tail-first | 385 | 0.162% | 0 | 0.000% | 385 | 0.4% | 0.0% | 6,464 | 11,069 | 138,044 | 219,814 | 219,246 | 9 |
| synthetic | 50 | lmcache | 927 | 0.391% | 35 | 0.025% | 892 | 10.3% | 3.5% | 14,975 | 2,628 | 137,974 | 219,741 | 218,319 | 0 |
| synthetic | 50 | tail-first | 486 | 0.205% | 0 | 0.000% | 486 | 0.5% | 0.0% | 15,732 | 1,801 | 138,044 | 219,814 | 218,392 | 0 |
| synthetic | no-evict | lmcache | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 155,577 | 0 | 0 | 81,770 | 0 | 0 |
| synthetic | no-evict | tail-first | 0 | 0.000% | 0 | 0.000% | 0 | 0.0% | 0.0% | 155,577 | 0 | 0 | 81,770 | 0 | 0 |

Judging:

| Trace | GPU | CPU GiB | overflow (lmcache / tail-first) | judged | stranded_get / GET (lmcache) | GET lmcache | GET tail-first | change |
|---|---|---|---|---|---|---|---|---|
| conversation | off | 5 | 626 / 626 | no | 0.012% | 188,507 | 188,480 | -27 (-0.014%) |
| conversation | off | 10 | 178 / 178 | no | 0.001% | 187,448 | 187,448 | +0 (+0.000%) |
| conversation | off | 20 | 0 / 0 | yes | 0.034% | 187,077 | 187,012 | -65 (-0.035%) |
| conversation | off | 50 | 0 / 0 | yes | 0.034% | 186,577 | 186,503 | -74 (-0.040%) |
| conversation | h100 | 5 | 626 / 626 | no | 0.000% | 186,363 | 186,363 | +0 (+0.000%) |
| conversation | h100 | 10 | 177 / 177 | no | 0.000% | 186,363 | 186,363 | +0 (+0.000%) |
| conversation | h100 | 20 | 0 / 0 | no | 0.000% | 186,363 | 186,363 | +0 (+0.000%) |
| conversation | h100 | 50 | 0 / 0 | no | 0.000% | 186,363 | 186,363 | +0 (+0.000%) |
| toolagent | off | 5 | 543 / 542 | no | 0.359% | 221,367 | 219,420 | -1,947 (-0.880%) |
| toolagent | off | 10 | 150 / 150 | no | 0.032% | 192,248 | 191,940 | -308 (-0.160%) |
| toolagent | off | 20 | 0 / 0 | yes | 0.001% | 178,287 | 178,237 | -50 (-0.028%) |
| toolagent | off | 50 | 0 / 0 | yes | 0.002% | 174,325 | 174,319 | -6 (-0.003%) |
| toolagent | h100 | 5 | 542 / 542 | no | 0.000% | 174,064 | 174,064 | +0 (+0.000%) |
| toolagent | h100 | 10 | 150 / 150 | no | 0.000% | 174,064 | 174,064 | +0 (+0.000%) |
| toolagent | h100 | 20 | 0 / 0 | no | 0.000% | 174,064 | 174,064 | +0 (+0.000%) |
| toolagent | h100 | 50 | 0 / 0 | no | 0.000% | 174,064 | 174,064 | +0 (+0.000%) |
| synthetic | off | 5 | 495 / 495 | no | 0.482% | 155,025 | 154,821 | -204 (-0.132%) |
| synthetic | off | 10 | 25 / 25 | no | 0.535% | 153,730 | 152,886 | -844 (-0.549%) |
| synthetic | off | 20 | 9 / 9 | no | 0.326% | 149,598 | 149,099 | -499 (-0.334%) |
| synthetic | off | 50 | 0 / 0 | yes | 0.280% | 139,409 | 139,015 | -394 (-0.283%) |
| synthetic | h100 | 5 | 439 / 439 | no | 0.000% | 138,044 | 138,044 | +0 (+0.000%) |
| synthetic | h100 | 10 | 25 / 25 | no | 0.000% | 138,044 | 138,044 | +0 (+0.000%) |
| synthetic | h100 | 20 | 9 / 9 | no | 0.000% | 138,044 | 138,044 | +0 (+0.000%) |
| synthetic | h100 | 50 | 0 / 0 | no | 0.025% | 137,974 | 138,044 | +70 (+0.051%) |

## Predictions scored

| Prediction | Outcome |
|---|---|
| P1: the judged arms are conversation and toolagent at 20 and 50 GiB, and synthetic at 50 GiB | held. Synthetic still has 9 overflow requests at 20 GiB |
| P2: `lmcache`, GPU off: `stranded_get` is at least 1% of GET in some judged arm | wrong. The largest judged value is 0.280%, and the largest over all GPU-off arms is 0.535% |
| P3: `tail-first`, judged arms: `stranded_seen` 0 and end share 0 | held. The mean share is 0 too |
| P4: conversation GET changes by less than 1% | held (−0.035%, −0.040%) |
| P4: toolagent GET falls 1% to 5% at 20 GiB | wrong (−0.028%) |
| P4: synthetic GET changes by less than 1% | held (−0.283%) |
| P5: verdict "works" | wrong. The verdict is refuted |
| P6: with the H100, `stranded_gpu` is nonzero even with no eviction | wrong. It is 0 at no eviction. The reasoning missed that step 6 stores every new chunk in the CPU tier, so a tier that never evicts holds every chunk ever seen. With `lmcache`, `stranded_gpu` is nonzero in every evicting H100 arm |

## Verdict

By the rule in the task body: refuted. There are five judged arms, the
GPU-off arms with `cpu_overflow_requests` 0 in both orders. No judged arm
has `tail-first` lowering GET by 1% or more. The largest reduction is 0.283%
(synthetic, 50 GiB). The other half of the "works" condition also fails:
`stranded_get` reaches at most 0.280% of GET in a judged arm.

## Measured and inferred

Measured: every number in the tables above. They come from `stranded.py` at
620c83c, through the command under Method, with 4 runs per arm, all
identical. There is no SystemsLab experiment id. The run identifier is
commit ceb58a4, which adds `results/stranded*.csv`, together with the
command.

Inferred, each with what it rests on:

- Why stranded chunks are common in the tier but rarely looked up. Reasoning
  from the model's order: LMCache's order evicts a request's oldest stored
  chunks first, which are the head of its stored run. That leaves the tail
  of the most recently evicted request resident and behind a missing chunk.
  Those tail chunks are themselves the next oldest, so they leave soon after.
  A later request finds them only if it extends the same prefix within that
  window. CACHESIM-62's `local_chunks` on conversation moves only from 4.07%
  to 4.41% of chunks in between 5 and 50 GiB. That figure is consistent with
  few same-prefix requests arriving within one tier turnover. It was not
  measured per request here.
- In the judged arms, the conversation and synthetic GET reductions (65, 74
  and 394 chunks) are close to the `lmcache` arms' `stranded_get` (64, 64
  and 390). On toolagent they are not close (50 and 6, against 2 and 3).
  Only the totals were compared. No per-request attribution was made.
- With the H100 on, the two orders differ only in how chunks split between
  `local_chunks` and `gpu_skip_chunks`. GET is unchanged in 11 of 12
  H100 comparisons (synthetic at 50 GiB: +70). For example, toolagent at
  50 GiB gains 1,623 local chunks and loses 1,623 GPU skips. This rests on
  the H100 tables. That a CPU hit only replaces a GPU skip here is read from
  the model: GET is `r - g` and `local + g + GET` is fixed per request.
- The arms with nonzero overflow (5 and 10 GiB, and synthetic at 20 GiB)
  were not judged. Toolagent at 5 GiB has the largest reduction, −0.880%
  of GET. It is still below 1%, so judging the overflow arms would not
  change the verdict. In five of those seven arms `tail-first` still leaves
  stranded chunks (mean share 0% to 28.6% with the GPU off), because a request
  that loads or stores more than the tier holds evicts its own head inside
  `serve`.
- None of this has been checked against LMCache itself. The `lmcache` order
  is the order `docs/design/local-tiers.md` records from reading LMCache
  v0.5.5 (`local_cpu_backend.py`). C2 shows the model and the Rust filter
  agree. It does not show that LMCache behaves this way.

## Conclusion

Every claim below rests on the 4 runs per arm of `stranded.py` at 620c83c.
The noise floor is 0 in every metric (C3: every repeat identical).

- Significant: GET differs by −65 chunks (−0.035%, total over the run)
  between `tail-first` and `lmcache` on conversation at 20 GiB with the GPU
  off; the noise floor is 0 chunks. The difference is real in the model and
  below the 1% threshold.
- Significant: GET differs by −74 (−0.040%) on conversation at 50 GiB, −50
  (−0.028%) on toolagent at 20 GiB, −6 (−0.003%) on toolagent at 50 GiB,
  and −394 (−0.283%) on synthetic at 50 GiB, all with the GPU off; the noise
  floor is 0 chunks.
- Valid for GET comparison: `cpu_overflow_requests` is 0 in both orders in
  those five arms. In the other GPU-off arms it is not 0, so they are
  reported and not compared.
- Significant: `stranded_get` is 64, 64, 2, 3 and 390 chunks (0.034%,
  0.034%, 0.001%, 0.002% and 0.280% of GET) with `lmcache` in those five
  arms, and 0 with `tail-first`; the noise floor is 0 chunks.
- Significant: the mean stranded share of resident CPU chunks differs by
  −7.1, −4.4, −11.8, −4.3 and −4.8 percentage points (`lmcache` →
  `tail-first`, mean over samples every 500 requests) in those five arms;
  the noise floor is 0 points.
- Significant: `local_chunks` differs by +65, +74, +50, +6 and +394 chunks
  in those five arms. By C5 this mirrors the GET change. The noise floor is
  0.
- Prediction: refuted by the rule in the task body.

Read in deployment terms (inferred): a tail-first CPU order patched into
LMCache would remove under 0.3% of remote GETs on these traces at CPU sizes
where no request overflows the tier. It is not worth a patch on this
evidence.

## Differences from earlier measurements

- All 24 `lmcache` arms agree with the same arms in `results/cpu-gpu.csv`
  on six fields: `local_chunks`, `gpu_skip_chunks`, GET, PUT, total EXISTS
  and `cpu_overflow_requests`. Two examples: conversation, GPU off, 5 GiB, local 22,751, GET 188,507,
  overflow 626; toolagent, H100, 5 GiB, local 124. They also agree with
  CACHESIM-62's collapse figures, 22 and 124 local chunks with the H100 at
  5 GiB.
- README's summary gives 220 conversation requests at 5 GiB, GPU off, that
  load more chunks than the CPU tier can free. That counts loads only
  (`diag-gpu-cpu.csv`). `cpu_overflow_requests` (626) also counts requests
  that store more chunks than the tier holds. The two numbers count different
  things, so they do not disagree.

## Follow-up

None filed. The result does not call for a code change. Research doc
`research/cachesim-83-head-first-eviction` can cite this as the
measurement of its "related gap" section.

## Files

- `stranded-predictions.md`: the predictions (070882c).
- `model_stranded.py`: `Counted` and `TailFirst`.
- `stranded.py`: the runner, the controls and the judging.
- `results/stranded.csv`: one row per arm.
- `results/stranded-judge.csv`: the per-arm judging inputs.
- `results/stranded-controls.csv`: C1 to C5.
