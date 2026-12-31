# CPU-tier eviction by session next arrival against LRU (CACHESIM-78)

Background: project doc `research/cachesim-76-copack-agents` (arXiv
2612.35695, CoPack-Agents, policy `auto_belady`). Predictions:
`session-eviction-predictions.md`, committed in 7b4d413 before the policies
(288ba8b) and before any result. Everything here is a result of the Python
local-tier model. No vLLM, LMCache or remote store was run, and no
SystemsLab host was used, so there are no SystemsLab experiment ids: each
number below cites the command and the result CSV that hold it.
`tiers_model.py` (SHA-256 `c30e5831…542e5c`, as pinned in README.md) and
the Rust code are unchanged.

## Question

On Qwen-Bailian traces with sessions, how many CPU-tier hits could any
eviction order add over LRU, and how much of that does a session
next-arrival estimate take, with and without knowledge of the future?

## Answer

- Measured: an eviction order can add a lot over LRU. With the GPU off,
  `min-bound - lru` is 87% to 185% of `lru` local chunks on traceA, 21% to
  75% on thinking and 42% to 332% on coder. Every one of the 12 GPU-off
  arms counts under the rule.
- Measured: `belady` (evict the chunk whose next request is furthest) takes
  99.5% to 100.0% of that gap in all 12 GPU-off arms.
- Measured: `session-oracle` takes 79% to 95% of the gap on traceA, but
  -31% to 48% on thinking and -90% to 10% on coder. It is below `lru` in
  2 of 4 thinking arms and 3 of 4 coder arms.
- Measured: `session-ewma` takes 24% to 37% of the gap on traceA, -16% to
  51% on thinking and 0.5% to 55% on coder; it is above `lru` in 11 of 12
  arms (below on thinking at 50 GiB).
- Measured: `wa` takes -26% to 16% of the gap; it is below `lru` in 4 of 12
  arms.
- Verdicts by the rule in the task body (GPU off, `local_chunks`, all 12
  arms counted):

  | trace | (a) oracle > lru | (b) ewma > lru | (c) ewma <= oracle |
  |---|---|---|---|
  | traceA | held, 0 of 4 arms failed | held, 0 of 4 | held, 0 of 4 |
  | thinking | refuted, 2 of 4 failed (5, 10 GiB) | held, 1 of 4 failed (50 GiB) | refuted, 2 of 4 failed (5, 10 GiB) |
  | coder | refuted, 3 of 4 failed (10, 20, 50 GiB) | held, 0 of 4 | refuted, 4 of 4 failed |

  No trace is a null. Coder's (b) at 50 GiB holds by 670 chunks (0.2% of
  `lru`).
- Measured (post-hoc diagnostic, `session-eviction-diag.csv`): on coder at
  5 GiB, `session-oracle` evicts 644,228 chunks as "no active owner"
  (bucket -1), and 323,075 of them (50.1%) are referenced again later, every
  one first by a session that had never referenced the chunk. On thinking
  that share is 29.9% (45,928 of 153,656), on traceA 4.0% (6,773 of
  171,122).
- Inferred: the owner rule fails where reuse crosses sessions. A chunk's
  owners are only the sessions that already referenced it, so a shared
  prefix (a system prompt) whose past sessions are over goes first, and the
  next new session that sends it misses. CACHESIM-86 measured that 52.9%
  (coder) and 66.5% (thinking) of ideal chunk hits come from a session that
  had never touched the chunk, against 12.2% on traceA; the oracle wins on
  traceA and loses on the other two. `session-ewma` keeps every session
  active for twice its estimate after each request, so it holds such
  chunks for a while, which is why it beats the oracle on coder and
  thinking. This rests on the diagnostic counts and the CACHESIM-86
  figures, not on an arm that removes bucket -1.

## Method

- Model: `model_session.py` subclasses `tiers_model.Model`; its CPU tier is
  a `tiers_model.Tier` subclass whose victim choice is the policy's.
  `serve(c, T, session, ts, idx)` sets the policy's state for the request
  and calls `Model.serve` unchanged. GPU tier, store rule, pins (`c[:Lc]`
  during loads) and the remote are `tiers_model`'s; one instance; disk off.
- Policies (definitions in the task body; choices it left open are in
  `session-eviction-predictions.md`, "Policies"): `lru`; `belady`;
  `session-ewma`; `session-oracle`; `wa`. `min-bound` is computed on the
  serialized chunk references, Belady with bypass, in a cache of the CPU
  tier's size (`model_session.min_bound`).
- Traces: `qwen_traceA`, `qwen_thinking`, `qwen_coder`
  (`_blksz_16.jsonl`, alibaba-edu/qwen-bailian-usagetraces-anon at
  5f7439c51ec248a0c585f7d90a41a6f57773b912, Git LFS, fetched 2026-12-31),
  converted with `cachesim convert -f bailian --chunk-tokens 256` (release
  build of this branch). Control 1 uses Mooncake `conversation_trace.jsonl`
  at the commit pinned in `run.sh`.

  | trace | SHA-256 | requests | chunks in | distinct chunks | sessions | sessions with more than one request |
  |---|---|---|---|---|---|---|
  | qwen_traceA | 07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17 | 43,058 | 370,844 | 163,070 | 23,101 | 9,012 |
  | qwen_thinking | 41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906 | 10,812 | 195,968 | 107,002 | 9,612 | 509 |
  | qwen_coder | 3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff | 43,011 | 944,790 | 320,072 | 26,406 | 6,693 |
  | conversation (Mooncake) | b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df | 12,031 | 559,542 | 348,284 | none | none |

- Arms: 3 traces x CPU 5, 10, 20, 50 GiB (142, 284, 568, 1,422 chunks) x
  GPU off and H100 (390,288 tokens, 1,524 chunks) x 5 policies = 120 arms;
  Qwen3-8B TP 1, 256-token chunks; one instance; disk off.
- Runs: the model is deterministic, so one run per arm; control 4 is the
  noise floor.
- Commands, from `experiments/local-tiers` with `DATA` outside the repository:
  `/usr/bin/python3 -I session_eviction.py tiny` (control 5, C6),
  `… session_eviction.py time DATA BIN`,
  `… session_eviction.py sweep DATA BIN 6` (arms, controls 1 to 4, judging),
  `… session_diag.py DATA` (post-hoc diagnostic). `run.sh DATA session`
  runs `tiny` and `sweep` after downloading and checking the files.
- Budget: the timing stage measured 9.45 s CPU for the 5 GiB
  `session-ewma` arm on coder and 6.33 s for the 5 GiB `wa` arm, so no CPU
  size was dropped. The sweep took 1,252 s user CPU (786 s wall, 6
  processes), the diagnostic 705 s, plus about 400 s for a first diagnostic
  run that I stopped because its no-bucket-100 variant scanned every owner
  and was slow. Total about 40 minutes of CPU, against 4 hours. The slowest
  arm was `session-oracle` on coder at 50 GiB, 110 s.

## Controls (`results/session-eviction-controls.csv`)

All hold.

1. Mooncake conversation, no sessions: `session-ewma` and
   `session-oracle` give per-request output identical to `lru` (same
   digest, same eviction count) at 5 and 50 GiB with the GPU off and at
   5 GiB with the H100.
2. CPU capacity = distinct chunk count (163,070, 107,002, 320,072): 0
   evictions and identical per-request output for all five policies, on
   every trace, GPU off and H100.
3. All 24 `lru` arms reproduce `cachesim kv tiers` request by request
   (`chunks`, `local_chunks`, `gpu_skip_chunks`, `instance`) and its
   `kvtrace.filter.cpu_overflow_requests` footer: 0 differences.
4. `belady`, `session-ewma`, `session-oracle`, `wa` and `min-bound` on
   thinking, 5 GiB, GPU off, run twice: identical digests. The noise floor
   is 0 chunks.
5. 200 seeded random tiny traces (3 to 7 requests, 3 to 6 chunk ids,
   capacity 1 to 3, GPU off and on with capacity at least the longest
   request):
   - `min-bound` equals the exhaustive search over evict and bypass choices
     on the serialized replay in 200 of 200;
   - `min-bound` >= the best `local_chunks` over every sequence of
     eviction choices in the model, GPU off 200 of 200, GPU on 200 of 200;
   - `belady` matches a naive implementation that rescans the trace at each
     eviction, request by request and in final tier order, GPU off and on,
     200 of 200;
   - mutation: `belady` with the next request searched from `i + 2` fails
     that match on 35 of 200 traces; `min-bound` with next use searched from
     `p + 2` fails the exhaustive match on 24 of 200;
   - added: the heap versions of `session-ewma` and `session-oracle` match
     a version that recomputes every key at every eviction, 800 of 800 runs;
   - coverage: 344 of 400 `belady` runs evict; on 161 traces `min-bound` >
     `lru`.
   - added on the sweep: no arm, GPU off or on, has `local_chunks` above
     `min-bound` (0 of 120).
6. Added (C6): hand-worked checks of the bucket boundaries (ETA 12.0, 11.96,
   4.0, 1.2, 1.19 s), the EWMA after gaps of 10 s and 4 s (8.2 s, session
   and global), a session with no gap taking the global estimate, and a
   session going inactive just past twice its estimate.

## Results

### Measured

Every number is from one deterministic run of the model (`session-eviction.csv`,
`session-eviction-judge.csv`, `session-eviction-verdicts.csv`; command
`session_eviction.py sweep`). Share of gap = (policy - `lru`) /
(`min-bound` - `lru`), local chunks.

#### GPU off

| trace | CPU GiB | policy | local | gpu_skip | remote GET | CPU inserts | CPU evictions | min-bound | share of gap |
|---|---|---|---|---|---|---|---|---|---|
| traceA | 5 | lru | 32,538 | 0 | 175,236 | 338,306 | 338,164 | 60,837 |  |
| traceA | 5 | belady | 60,702 | 0 | 147,072 | 310,137 | 309,995 | 60,837 | 99.5% |
| traceA | 5 | session-ewma | 43,034 | 0 | 164,740 | 327,398 | 327,256 | 60,837 | 37.1% |
| traceA | 5 | session-oracle | 54,974 | 0 | 152,800 | 315,290 | 315,148 | 60,837 | 79.3% |
| traceA | 5 | wa | 36,884 | 0 | 170,890 | 333,708 | 333,566 | 60,837 | 15.4% |
| traceA | 10 | lru | 34,920 | 0 | 172,854 | 335,924 | 335,640 | 75,789 |  |
| traceA | 10 | belady | 75,680 | 0 | 132,094 | 295,153 | 294,869 | 75,789 | 99.7% |
| traceA | 10 | session-ewma | 46,795 | 0 | 160,979 | 323,545 | 323,261 | 75,789 | 29.1% |
| traceA | 10 | session-oracle | 69,416 | 0 | 138,358 | 300,304 | 300,020 | 75,789 | 84.4% |
| traceA | 10 | wa | 41,577 | 0 | 166,197 | 329,041 | 328,757 | 75,789 | 16.3% |
| traceA | 20 | lru | 37,942 | 0 | 169,832 | 332,902 | 332,334 | 98,240 |  |
| traceA | 20 | belady | 98,172 | 0 | 109,602 | 272,660 | 272,092 | 98,240 | 99.9% |
| traceA | 20 | session-ewma | 52,664 | 0 | 155,110 | 317,310 | 316,742 | 98,240 | 24.4% |
| traceA | 20 | session-oracle | 91,638 | 0 | 116,136 | 277,917 | 277,349 | 98,240 | 89.1% |
| traceA | 20 | wa | 47,821 | 0 | 159,953 | 322,493 | 321,925 | 98,240 | 16.4% |
| traceA | 50 | lru | 48,504 | 0 | 159,270 | 322,340 | 320,918 | 138,185 |  |
| traceA | 50 | belady | 138,160 | 0 | 69,614 | 232,682 | 231,260 | 138,185 | 100.0% |
| traceA | 50 | session-ewma | 69,772 | 0 | 138,002 | 299,617 | 298,195 | 138,185 | 23.7% |
| traceA | 50 | session-oracle | 133,346 | 0 | 74,428 | 237,090 | 235,668 | 138,185 | 94.6% |
| traceA | 50 | wa | 61,021 | 0 | 146,753 | 309,101 | 307,679 | 138,185 | 14.0% |
| thinking | 5 | lru | 38,919 | 0 | 50,047 | 157,049 | 156,907 | 68,137 |  |
| thinking | 5 | belady | 68,049 | 0 | 20,917 | 127,917 | 127,775 | 68,137 | 99.7% |
| thinking | 5 | session-ewma | 53,823 | 0 | 35,143 | 141,760 | 141,618 | 68,137 | 51.0% |
| thinking | 5 | session-oracle | 29,863 | 0 | 59,103 | 165,507 | 165,365 | 68,137 | -31.0% |
| thinking | 5 | wa | 36,458 | 0 | 52,508 | 158,486 | 158,344 | 68,137 | -8.4% |
| thinking | 10 | lru | 50,334 | 0 | 38,632 | 145,634 | 145,350 | 76,742 |  |
| thinking | 10 | belady | 76,711 | 0 | 12,255 | 119,256 | 118,972 | 76,742 | 99.9% |
| thinking | 10 | session-ewma | 58,949 | 0 | 30,017 | 136,057 | 135,773 | 76,742 | 32.6% |
| thinking | 10 | session-oracle | 47,796 | 0 | 41,170 | 147,881 | 147,597 | 76,742 | -9.6% |
| thinking | 10 | wa | 51,343 | 0 | 37,623 | 144,047 | 143,763 | 76,742 | 3.8% |
| thinking | 20 | lru | 62,003 | 0 | 26,963 | 133,965 | 133,397 | 83,803 |  |
| thinking | 20 | belady | 83,793 | 0 | 5,173 | 112,175 | 111,607 | 83,803 | 100.0% |
| thinking | 20 | session-ewma | 63,932 | 0 | 25,034 | 130,933 | 130,365 | 83,803 | 8.8% |
| thinking | 20 | session-oracle | 64,349 | 0 | 24,617 | 131,535 | 130,967 | 83,803 | 10.8% |
| thinking | 20 | wa | 62,169 | 0 | 26,797 | 133,312 | 132,744 | 83,803 | 0.8% |
| thinking | 50 | lru | 73,143 | 0 | 15,823 | 122,825 | 121,403 | 88,452 |  |
| thinking | 50 | belady | 88,451 | 0 | 515 | 107,517 | 106,095 | 88,452 | 100.0% |
| thinking | 50 | session-ewma | 70,686 | 0 | 18,280 | 124,651 | 123,229 | 88,452 | -16.0% |
| thinking | 50 | session-oracle | 80,443 | 0 | 8,523 | 115,525 | 114,103 | 88,452 | 47.7% |
| thinking | 50 | wa | 73,309 | 0 | 15,657 | 122,299 | 120,877 | 88,452 | 1.1% |
| coder | 5 | lru | 68,042 | 0 | 556,676 | 876,748 | 876,606 | 294,199 |  |
| coder | 5 | belady | 293,448 | 0 | 331,270 | 651,309 | 651,167 | 294,199 | 99.7% |
| coder | 5 | session-ewma | 192,299 | 0 | 432,419 | 751,820 | 751,678 | 294,199 | 54.9% |
| coder | 5 | session-oracle | 91,593 | 0 | 533,125 | 851,222 | 851,080 | 294,199 | 10.4% |
| coder | 5 | wa | 46,790 | 0 | 577,928 | 890,134 | 889,992 | 294,199 | -9.4% |
| coder | 10 | lru | 156,536 | 0 | 468,182 | 788,254 | 787,970 | 356,132 |  |
| coder | 10 | belady | 355,901 | 0 | 268,817 | 588,876 | 588,592 | 356,132 | 99.9% |
| coder | 10 | session-ewma | 252,353 | 0 | 372,365 | 691,929 | 691,645 | 356,132 | 48.0% |
| coder | 10 | session-oracle | 118,955 | 0 | 505,763 | 824,711 | 824,427 | 356,132 | -18.8% |
| coder | 10 | wa | 104,097 | 0 | 520,621 | 835,992 | 835,708 | 356,132 | -26.3% |
| coder | 20 | lru | 260,982 | 0 | 363,736 | 683,808 | 683,240 | 404,108 |  |
| coder | 20 | belady | 403,997 | 0 | 220,721 | 540,777 | 540,209 | 404,108 | 99.9% |
| coder | 20 | session-ewma | 281,190 | 0 | 343,528 | 662,656 | 662,088 | 404,108 | 14.1% |
| coder | 20 | session-oracle | 152,269 | 0 | 472,449 | 791,721 | 791,153 | 404,108 | -76.0% |
| coder | 20 | wa | 253,761 | 0 | 370,957 | 688,918 | 688,350 | 404,108 | -5.0% |
| coder | 50 | lru | 332,450 | 0 | 292,268 | 612,340 | 610,918 | 470,908 |  |
| coder | 50 | belady | 470,874 | 0 | 153,844 | 473,915 | 472,493 | 470,908 | 100.0% |
| coder | 50 | session-ewma | 333,120 | 0 | 291,598 | 609,307 | 607,885 | 470,908 | 0.5% |
| coder | 50 | session-oracle | 208,174 | 0 | 416,544 | 735,933 | 734,511 | 470,908 | -89.8% |
| coder | 50 | wa | 344,057 | 0 | 280,661 | 600,203 | 598,781 | 470,908 | 8.4% |

#### GPU h100

| trace | CPU GiB | policy | local | gpu_skip | remote GET | CPU inserts | CPU evictions |
|---|---|---|---|---|---|---|---|
| traceA | 5 | lru | 1,116 | 48,784 | 157,874 | 320,944 | 320,802 |
| traceA | 5 | belady | 60,442 | 1,332 | 146,000 | 309,034 | 308,892 |
| traceA | 5 | session-ewma | 42,290 | 10,628 | 154,856 | 317,580 | 317,438 |
| traceA | 5 | session-oracle | 50,036 | 9,635 | 148,103 | 310,496 | 310,354 |
| traceA | 5 | wa | 11,780 | 38,337 | 157,657 | 320,446 | 320,304 |
| traceA | 10 | lru | 28,261 | 21,639 | 157,874 | 320,944 | 320,660 |
| traceA | 10 | belady | 75,662 | 112 | 132,000 | 295,054 | 294,770 |
| traceA | 10 | session-ewma | 45,591 | 9,736 | 152,447 | 315,081 | 314,797 |
| traceA | 10 | session-oracle | 69,051 | 3,619 | 135,104 | 296,999 | 296,715 |
| traceA | 10 | wa | 31,543 | 20,109 | 156,122 | 318,882 | 318,598 |
| traceA | 20 | lru | 31,316 | 18,584 | 157,874 | 320,944 | 320,376 |
| traceA | 20 | belady | 98,172 | 0 | 109,602 | 272,660 | 272,092 |
| traceA | 20 | session-ewma | 51,980 | 8,416 | 147,378 | 309,729 | 309,161 |
| traceA | 20 | session-oracle | 91,255 | 3,464 | 113,055 | 274,715 | 274,147 |
| traceA | 20 | wa | 42,908 | 12,229 | 152,637 | 315,177 | 314,609 |
| traceA | 50 | lru | 44,330 | 5,571 | 157,873 | 320,943 | 319,521 |
| traceA | 50 | belady | 138,160 | 0 | 69,614 | 232,682 | 231,260 |
| traceA | 50 | session-ewma | 68,733 | 6,619 | 132,422 | 294,060 | 292,638 |
| traceA | 50 | session-oracle | 132,736 | 3,240 | 71,798 | 234,393 | 232,971 |
| traceA | 50 | wa | 60,597 | 4,378 | 142,799 | 305,186 | 303,764 |
| thinking | 5 | lru | 1,602 | 72,622 | 14,742 | 121,744 | 121,602 |
| thinking | 5 | belady | 52,892 | 22,892 | 13,182 | 120,138 | 119,996 |
| thinking | 5 | session-ewma | 38,648 | 35,920 | 14,398 | 121,333 | 121,191 |
| thinking | 5 | session-oracle | 12,967 | 62,475 | 13,524 | 120,461 | 120,319 |
| thinking | 5 | wa | 1,774 | 72,450 | 14,742 | 121,744 | 121,602 |
| thinking | 10 | lru | 6,903 | 67,321 | 14,742 | 121,744 | 121,460 |
| thinking | 10 | belady | 72,772 | 5,979 | 10,215 | 117,215 | 116,931 |
| thinking | 10 | session-ewma | 42,891 | 32,236 | 13,839 | 120,656 | 120,372 |
| thinking | 10 | session-oracle | 21,191 | 56,094 | 11,681 | 118,535 | 118,251 |
| thinking | 10 | wa | 7,291 | 66,933 | 14,742 | 121,744 | 121,460 |
| thinking | 20 | lru | 21,402 | 52,822 | 14,742 | 121,744 | 121,176 |
| thinking | 20 | belady | 83,473 | 405 | 5,088 | 112,085 | 111,517 |
| thinking | 20 | session-ewma | 48,562 | 26,950 | 13,454 | 120,206 | 119,638 |
| thinking | 20 | session-oracle | 28,913 | 51,692 | 8,361 | 115,166 | 114,598 |
| thinking | 20 | wa | 20,776 | 53,448 | 14,742 | 121,740 | 121,172 |
| thinking | 50 | lru | 71,231 | 3,020 | 14,715 | 121,717 | 120,295 |
| thinking | 50 | belady | 88,451 | 0 | 515 | 107,517 | 106,095 |
| thinking | 50 | session-ewma | 58,828 | 18,078 | 12,060 | 118,783 | 117,361 |
| thinking | 50 | session-oracle | 75,026 | 6,741 | 7,199 | 114,161 | 112,739 |
| thinking | 50 | wa | 70,272 | 4,588 | 14,106 | 121,026 | 119,604 |
| coder | 5 | lru | 1,323 | 335,582 | 287,813 | 607,885 | 607,743 |
| coder | 5 | belady | 158,071 | 181,806 | 284,841 | 603,602 | 603,460 |
| coder | 5 | session-ewma | 60,370 | 277,139 | 287,209 | 606,719 | 606,577 |
| coder | 5 | session-oracle | 46,937 | 300,610 | 277,171 | 595,821 | 595,679 |
| coder | 5 | wa | 6,267 | 331,890 | 286,561 | 606,210 | 606,068 |
| coder | 10 | lru | 9,148 | 327,758 | 287,812 | 607,883 | 607,599 |
| coder | 10 | belady | 344,024 | 15,019 | 265,675 | 585,128 | 584,844 |
| coder | 10 | session-ewma | 226,432 | 119,170 | 279,116 | 598,913 | 598,629 |
| coder | 10 | session-oracle | 75,149 | 291,345 | 258,224 | 576,219 | 575,935 |
| coder | 10 | wa | 15,295 | 324,621 | 284,802 | 604,533 | 604,249 |
| coder | 20 | lru | 33,831 | 303,077 | 287,810 | 607,881 | 607,313 |
| coder | 20 | belady | 403,997 | 0 | 220,721 | 540,777 | 540,209 |
| coder | 20 | session-ewma | 252,185 | 111,732 | 260,801 | 580,191 | 579,623 |
| coder | 20 | session-oracle | 105,159 | 290,195 | 229,364 | 547,526 | 546,958 |
| coder | 20 | wa | 42,481 | 298,122 | 284,115 | 603,855 | 603,287 |
| coder | 50 | lru | 293,907 | 43,003 | 287,808 | 607,880 | 606,458 |
| coder | 50 | belady | 470,874 | 0 | 153,844 | 473,915 | 472,493 |
| coder | 50 | session-ewma | 284,348 | 96,590 | 243,780 | 562,277 | 560,855 |
| coder | 50 | session-oracle | 157,849 | 287,241 | 179,628 | 498,114 | 496,692 |
| coder | 50 | wa | 333,620 | 19,114 | 271,984 | 591,606 | 590,184 |

#### GPU off: differences from `lru`, local chunks (5, 10, 20, 50 GiB)

| trace | belady | session-ewma | session-oracle | wa |
|---|---|---|---|---|
| traceA | +28,164 / +40,760 / +60,230 / +89,656 | +10,496 / +11,875 / +14,722 / +21,268 | +22,436 / +34,496 / +53,696 / +84,842 | +4,346 / +6,657 / +9,879 / +12,517 |
| thinking | +29,130 / +26,377 / +21,790 / +15,308 | +14,904 / +8,615 / +1,929 / -2,457 | -9,056 / -2,538 / +2,346 / +7,300 | -2,461 / +1,009 / +166 / +166 |
| coder | +225,406 / +199,365 / +143,015 / +138,424 | +124,257 / +95,817 / +20,208 / +670 | +23,551 / -37,581 / -108,713 / -124,276 | -21,252 / -52,439 / -7,221 / +11,607 |

#### H100: differences from `lru`, remote GET (5, 10, 20, 50 GiB)

| trace | belady | session-ewma | session-oracle | wa |
|---|---|---|---|---|
| traceA | -11,874 / -25,874 / -48,272 / -88,259 | -3,018 / -5,427 / -10,496 / -25,451 | -9,771 / -22,770 / -44,819 / -86,075 | -217 / -1,752 / -5,237 / -15,074 |
| thinking | -1,560 / -4,527 / -9,654 / -14,200 | -344 / -903 / -1,288 / -2,655 | -1,218 / -3,061 / -6,381 / -7,516 | 0 / 0 / 0 / -609 |
| coder | -2,972 / -22,137 / -67,089 / -133,964 | -604 / -8,696 / -27,009 / -44,028 | -10,642 / -29,588 / -58,446 / -108,180 | -1,252 / -3,010 / -3,695 / -15,824 |

H100 observations (measured, same runs):

- `lru` GET with the H100 does not move with CPU size: 157,873 to 157,874
  on traceA, 14,715 to 14,742 on thinking, 287,808 to 287,813 on coder,
  while `lru` local chunks rise (traceA 1,116 to 44,330). This is the
  CACHESIM-62 pattern on Mooncake, now on Bailian: the `lru` CPU hits with
  the GPU on are chunks the GPU also holds.
- Every policy lowers GET against `lru` in every H100 arm except `wa` on
  thinking at 5 to 20 GiB (equal). `session-oracle` lowers GET on coder
  in all four H100 arms (by 10,642 to 108,180) although it is below `lru`
  on GPU-off local chunks at 10 to 50 GiB.
- `belady` is not a bound with the GPU on: `session-oracle` GET is below
  `belady` GET on coder at 5 GiB (277,171 against 284,841) and 10 GiB
  (258,224 against 265,675).
- `belady` with the H100 gives output identical to GPU off on traceA and
  coder at 20 and 50 GiB and on thinking at 50 GiB (same digest).
  `session-eviction-diag.csv` counts the requests whose GPU prefix is longer
  than their CPU prefix in those arms: 0, so the GPU tier changes nothing
  there.

#### Post-hoc diagnostic (`session-eviction-diag.csv`, `session_diag.py`)

Added after the results; not in the predictions and not judged. GPU off.
Evictions by the bucket of the evicted chunk, and, of bucket -1 victims,
how many a later request references.

| trace | GiB | policy | bucket -1 | bucket 2 | buckets 3-5 | bucket 100 | bucket -1 referenced later |
|---|---|---|---|---|---|---|---|
| traceA | 5 | session-ewma | 7,946 | 318,732 | 245 | 48 | 3,259 |
| traceA | 5 | session-oracle | 171,122 | 144,026 | 0 | 0 | 6,773 (4.0%) |
| traceA | 50 | session-oracle | 168,613 | 67,055 | 0 | 0 | 6,383 (3.8%) |
| thinking | 5 | session-ewma | 4,028 | 131,053 | 3,621 | 2,828 | 1,365 |
| thinking | 5 | session-oracle | 153,656 | 10,550 | 1,159 | 0 | 45,928 (29.9%) |
| thinking | 50 | session-oracle | 114,103 | 0 | 0 | 0 | 8,481 (7.4%) |
| coder | 5 | session-ewma | 247 | 554,464 | 66,125 | 130,532 | 186 |
| coder | 5 | session-oracle | 644,228 | 202,903 | 3,949 | 0 | 323,075 (50.1%) |
| coder | 50 | session-oracle | 630,669 | 103,842 | 0 | 0 | 311,476 (49.4%) |

Bucket 1 (ETA unknown) holds 0 to 310 evictions in every arm. For
`session-oracle`, every bucket -1 victim referenced later is referenced
first by a session not yet among its owners (by construction: no owner has
a later request). For `session-ewma` on coder at 5 GiB, 17.4% of evictions
(130,532) are of chunks with two or more active owners.

### Inferred

- I1. On thinking and coder, `session-oracle` loses to `lru` because bucket
  -1 evicts first the chunks whose past owners have no later request, and
  about half of those (coder) are shared prefixes the next new session
  sends. Rests on the diagnostic counts above and CACHESIM-86's measured
  share of ideal chunk hits with no earlier access from the reader's
  session (traceA 12.18%, thinking 66.51%, coder 52.90%). Not tested by an
  arm that changes bucket -1.
- I2. `session-ewma` beats `session-oracle` on thinking and coder because
  its 2 x estimate window keeps a finished session active for a while, so
  its chunks sit in bucket 2 or above and are ordered by ETA then LRU
  instead of being evicted first. Rests on the bucket counts (ewma's bucket
  -1 share is 0.03% to 34% of evictions; the oracle's is 54% to 100%).
- I3. The gap to `min-bound` is reachable with future knowledge at chunk
  level: `belady` takes at least 99.5% of it. So the gap that the session
  policies leave is not a limit of any CPU eviction order in this model; it
  is information a session-level signal does not carry (cross-session
  reuse). Rests on the `belady` and `min-bound` columns.
- I4. With the H100, a policy's effect on remote GET is not predicted by its
  GPU-off local chunks: `session-oracle` on coder is below `lru` with the
  GPU off and well below `lru` GET with the GPU on. I have not decomposed
  why; one candidate is that `lru`'s GPU-on GET is pinned by the c[0]
  collapse (CACHESIM-62), which any order that does not evict by recency
  alone escapes.
- I5. These are results of the model's store rule and LMCache-like pins.
  They do not say what `auto_belady` does in vLLM's native offloading path,
  whose store and lookup rules differ (`research/cachesim-74-vllm-native-offload`).

## Predictions, as filed, against the results

- Judged claims: see the verdict table in Answer. (a) held on traceA,
  refuted on thinking and coder; (b) held on all three; (c) held on traceA,
  refuted on thinking and coder.
- E1 (every arm counts): held, 12 of 12.
- E2 ((a) holds on all three traces): refuted on thinking and coder.
- E3 ((b) holds on traceA and coder, thinking a coin toss): held on all
  three; thinking failed in 1 of 4 arms.
- E4 ((c) holds on all three): refuted on thinking and coder.
- E5 (`session-oracle` takes less than half the gap in every arm; `belady`
  more than `session-oracle` in most): the first part is refuted on traceA
  (79% to 95%); the second held in 12 of 12.
- E6 (H100: extra local chunks change GET much less than local chunks):
  held at 5 GiB (traceA `belady`: local +59,326, GET -11,874), refuted at
  50 GiB (traceA `belady`: local +93,830, GET -88,259; `session-oracle`:
  +88,406 and -86,075).

## Conclusion

The noise floor for every metric is 0 (control 4: the model is
deterministic and repeats give identical digests). No SystemsLab
experiment was run; each claim rests on the single run of each arm in
`results/session-eviction.csv`, produced by `session_eviction.py sweep` at
commit 2f291d5.

- Valid for local_chunks comparison: every `lru` arm reproduces
  `cachesim kv tiers` request by request (control 3), and no arm exceeds
  `min-bound` (control 5).
- Significant: GPU-off local chunks, `min-bound` - `lru` is +15,309 to
  +226,157 chunks per arm (21% to 332% of `lru`); the noise floor is 0
  chunks.
- Significant: GPU-off local chunks, `belady` - `lru` is +15,308 to
  +225,406 chunks, 99.5% to 100.0% of the gap; the noise floor is 0 chunks.
- Significant: GPU-off local chunks, `session-oracle` - `lru` is +22,436
  to +84,842 chunks on traceA (79% to 95% of the gap), -9,056 to +7,300 on
  thinking and -124,276 to +23,551 on coder; the noise floor is 0 chunks.
- Significant: GPU-off local chunks, `session-ewma` - `lru` is +10,496 to
  +21,268 on traceA, -2,457 to +14,904 on thinking and +670 to +124,257 on
  coder; the noise floor is 0 chunks. The coder 50 GiB difference (+670,
  0.2%) is outside a floor of 0 but small.
- Significant: GPU-off local chunks, `wa` - `lru` is -52,439 to +12,517
  chunks; the noise floor is 0 chunks.
- Valid for remote GET comparison with the H100: GET is computed by
  `common.replay` on each arm's output, the same function for every
  policy.
- Significant: H100 remote GET, every policy - `lru` is between -133,964
  and 0 chunks per arm (none above `lru`); `session-oracle` -1,218 to
  -108,180, `session-ewma` -344 to -44,028; the noise floor is 0 chunks.

Answer to the question: an eviction order could add 21% to 332% of `lru`'s
CPU hits on these traces, and future knowledge at chunk level (`belady`)
takes nearly all of it. A session next-arrival order with future knowledge
(`session-oracle`) takes most of it on traceA, where reuse stays within a
session, and does worse than LRU on coder and on thinking at small tiers,
where reuse crosses sessions. Without future knowledge (`session-ewma`) it
beats LRU in 11 of 12 GPU-off arms, by 0.2% to 183% of `lru`.

## Differences from earlier measurements

- The paper reports `auto_belady` against ARC and Low-Q (makespan,
  NVMe reads), not against LRU and not as a hit rate; none of its numbers
  is comparable with these. Its runs had per-agent `cache_salt` (Q4) or few
  shared evictions (0.5% SHARED in T4); Bailian has cross-session prefix
  sharing, which is where the owner rule fails here (I1).
- CACHESIM-62 on Mooncake found the same flat `lru` GET with the GPU on;
  Bailian shows it too. Not a difference.
- CACHESIM-73 (`experiments/cachesim-73-revisit-admission`) ran the same
  traces, sizes and geometry with one instance. Its native arms match the
  `lru` arms here: GPU-off local chunks 32,538 / 48,504 (traceA 5 / 50 GiB),
  38,919 / 73,143 (thinking), 68,042 / 332,450 (coder), and H100 GET
  157,874, 14,742 and 287,813 at 5 GiB. With the GPU off, local chunks +
  GET is 207,774 on traceA for every policy here too. Its finding that a
  session rule loses on thinking and coder because their reuse crosses
  sessions points the same way as I1, from a different rule (write
  admission rather than eviction order).

## Limits

- One model, no engine. A1 (zero duration): no queue, so the paper's
  THINKING term has no counterpart and only the next-arrival part is used.
- `session-ewma`'s 2 x estimate activity rule stands in for the paper's
  CLOSED phase; it is a choice of the task, and another rule could do
  better or worse.
- `wa` is fitted online over a trailing hour; the PR fits once on the
  first hour. Where a category's accesses have left the window while its
  reuses have not, priority is 0 (a case the task body does not cover).
- The traces are two hours long; sessions cut by the window start or end
  are counted as they appear.
- No arm removes bucket -1 or bucket 100, so I1 and I2 are inferences from
  counts.

## Follow-up

- Not filed: a session policy that counts cross-session owners (for
  example, a chunk referenced by a session that is still active, or by
  more than one session ever, kept out of bucket -1). Whether to file it
  is the lead's call; it would be a new design, not in the paper.

## Reproducing

```bash
experiments/local-tiers/run.sh /path/outside/the/repo session
cd experiments/local-tiers && /usr/bin/python3 -I session_diag.py /path/outside/the/repo
```

`run.sh` downloads the three Bailian files and the Mooncake traces if
absent, checks their SHA-256, builds `cachesim`, and runs
`session_eviction.py all`; it fails if a control does not hold. The tables
in `results/session-eviction*.csv` are rewritten; `git diff` is empty when
they reproduce.
