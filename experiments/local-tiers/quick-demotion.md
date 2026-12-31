# Quick-demotion CPU-tier eviction (S3-FIFO, ARC) against LRU (CACHESIM-87)

Background: project doc `research/cachesim-79-fancy-eviction` (arXiv
2609.28870, "When Fancy Eviction Fails"). Predictions:
`quick-demotion-predictions.md`, committed in 71815a8 before the policies
(4afb204) and before any result. Everything here is a result of the Python
local-tier model. No vLLM, LMCache or remote store was run, and no
SystemsLab host was used, so there are no SystemsLab experiment ids: each
number cites the command and the result CSV that hold it.
`tiers_model.py` (SHA-256 `c30e5831…542e5c`, as pinned in README.md) and
the Rust code are unchanged.

## Question

Does a quick-demotion eviction order raise CPU-tier prefix hits over LRU in
the model, and on which traces and CPU sizes?

## Answer

- Measured: yes, on almost every arm. With the GPU off, `s3fifo` has more
  local chunks than `lru` in 19 of 20 arms and `arc` in 20 of 20. The one
  loss is `s3fifo` on thinking at 50 GiB (−3.5%).
- Measured: the gain is largest at the smallest tier on every Bailian trace:
  at 5 GiB, `s3fifo` +47.7% on traceB, +21.7% traceA, +29.9% thinking,
  +180.1% coder, and +13.2% on Mooncake conversation. At 50 GiB: +15.4%,
  +12.3%, −3.5%, +3.4%, +26.5%.
- Measured: `s3fifo` and `arc` take 65% to 79% of the `min-bound − lru` gap
  on traceB at every size, 51% to 58% on coder at 5 and 10 GiB, and 0.6% to
  42% elsewhere (`arc` on thinking at 50 GiB 13.7%; `s3fifo` there −16.9%).
- Measured: on coder at 5 GiB `arc` (199,494) and `s3fifo` (190,568) are
  close to CACHESIM-78's `session-ewma` (192,299) with no session
  information; on traceA and thinking at 5 GiB `session-ewma` is higher
  (43,034 and 53,823 against `s3fifo` 39,589 and 50,572).
- Measured, H100: both policies lower remote GET on all 32 Bailian arms.
  With `lru`, one-instance H100 GET does not change with CPU size (traceB
  47,323 at 5 to 20 GiB, 47,321 at 50 GiB; the CACHESIM-73 finding). With
  `arc` it falls from 41,756 at 5 GiB to 15,015 at 50 GiB on traceB (−11.8%
  and −68.3% against `lru`); on coder −2.4% to −11.8%; on traceA and
  thinking at most −3.8% (`s3fifo`, thinking 50 GiB).
- Verdicts by the rule in the task body (GPU off, `local_chunks`; every one
  of the 20 GPU-off arms counts):

  | prediction | verdict | numbers |
  |---|---|---|
  | P1, traceB 5 GiB gain >= 5% | held | gain +47.65% |
  | P2, traceB | held | 5 GiB +47.65%, 50 GiB +15.35% |
  | P2, traceA | held | +21.67%, +12.35% |
  | P2, thinking | held | +29.94%, −3.53% |
  | P2, coder | held | +180.07%, +3.42% |
  | P2, conversation (Mooncake) | refuted | +13.23%, +26.54% |
  | P3, traceB gain largest at 5 GiB | refuted | traceB +47.65% < coder +180.07% (traceA +21.67%, thinking +29.94%) |

- Inferred: the gain comes from keeping chunks referenced twice or more
  apart from chunks referenced once. On traceB 97.3% of distinct chunks are
  referenced once (46.1% of references); a once-referenced chunk enters
  S3-FIFO's 14-chunk S queue (or ARC's T1) and leaves it without displacing
  M (T2). This rests on the diagnostic counts (`quick-demotion-diag.csv`)
  and the policies' definitions, not on an arm that removes the split.
- Inferred: coder's LRU at 5 GiB is not a single-request flush: no coder
  request is longer than 100 chunks against a 142-chunk tier, and LRU's
  local chunks more than double from 5 to 10 GiB (68,042 to 156,536). I
  have not measured what LRU evicts there.

## Method

- Model: `model_quick.py`. `Quick` subclasses `tiers_model.Model` and
  replaces the CPU tier with `LruTier` (`tiers_model.Tier` plus counters),
  `S3FifoTier` or `ArcTier`. `Model.serve` is unchanged: it calls `touch`
  on `c[0..Lc)` in reverse prefix order (an access), and `insert` on remote
  loads (pins `c[0..Lc)`) and on new stores, in prefix order. GPU tier,
  store rule, remote and pins are `tiers_model`'s; one instance; disk off.
- Policies: as in the task body; choices it left open are in
  `quick-demotion-predictions.md`, "Policies".
- `min-bound`: `model_session.min_bound` (CACHESIM-78's definition), for all
  five traces. For the three session traces it equals CACHESIM-78's
  recorded value at all 12 sizes.
- Traces (`results/quick-demotion-inputs.csv`, `quick-demotion-diag.csv`):

  | trace | SHA-256 | requests | chunks in | distinct chunks | referenced once (share of distinct) |
  |---|---|---|---|---|---|
  | qwen_traceB | 68e3f98e2d601d60d0abf4b89bc8a3654372abab7b1cde6373a13d0054379d59 | 172,800 | 529,140 | 250,990 | 97.3% |
  | qwen_traceA | 07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17 | 43,058 | 370,844 | 163,070 | 54.3% |
  | qwen_thinking | 41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906 | 10,812 | 195,968 | 107,002 | 85.7% |
  | qwen_coder | 3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff | 43,011 | 944,790 | 320,072 | 60.8% |
  | conversation (Mooncake) | b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df | 12,031 | 559,542 | 348,284 | 74.7% |

  Bailian files: alibaba-edu/qwen-bailian-usagetraces-anon at
  5f7439c51ec248a0c585f7d90a41a6f57773b912 (`_blksz_16.jsonl`, Git LFS,
  fetched 2026-12-31). Mooncake: kvcache-ai/Mooncake at 7edef3e, as in
  `run.sh`. Converted with `cachesim convert -f bailian` / `-f mooncake`
  `--chunk-tokens 256`, release build of this branch.
- Arms: 5 traces x CPU 5, 10, 20, 50 GiB (142, 284, 568, 1,422 chunks) x
  GPU off and H100 (390,288 tokens, 1,524 chunks) x 3 policies = 120 arms;
  Qwen3-8B TP 1, 256-token chunks.
- Runs: the model is deterministic, so one run per arm; control 3 is the
  noise floor.
- Commands, from `experiments/local-tiers`, `DATA` outside the repository:
  `/usr/bin/python3 -I quick_demotion.py tiny` (control 4, C6),
  `… quick_demotion.py time DATA BIN`, `… quick_demotion.py sweep DATA BIN 6`
  (arms, controls 1, 2, 3, 5, judging), `… quick_demotion.py diag DATA BIN`
  (post-hoc diagnostic, added after the sweep). `run.sh DATA quick` runs
  all of them after downloading the files.
- Budget: the timing stage measured 2.67 s CPU for the 5 GiB `s3fifo` arm on
  coder (2.81 s for `arc`), so no CPU size was dropped. The sweep took 251 s
  user CPU (55 s wall, 6 processes); the slowest arm took 2.96 s. Total
  under 10 minutes of CPU, against 3 hours.

## Controls (`results/quick-demotion-controls.csv`)

All hold.

1. CPU capacity = distinct chunk count (250,990, 163,070, 107,002, 320,072,
   348,284): 0 evictions and identical per-request output digests for
   `lru`, `s3fifo` and `arc`, on every trace, GPU off and H100 (10 of 10).
2. All 40 `lru` arms reproduce `cachesim kv tiers` request by request
   (`chunks`, `local_chunks`, `gpu_skip_chunks`, `instance`) and its
   `kvtrace.filter.cpu_overflow_requests` footer: 0 differences. The `lru`
   local chunks also equal CACHESIM-78's on the 12 shared GPU-off arms.
3. `s3fifo` and `arc` on thinking, 5 GiB, GPU off, run twice: identical
   digests of every request's output and every counter
   (`5d0f64b4c503394a`, `6a1096102969c99f`). The noise floor is 0 chunks.
   A second run of `quick_demotion.py all` gave a byte-identical
   `quick-demotion.csv` except the `cpu_seconds` column, which is CPU time
   and differs between runs (so `git diff results` is not empty for this
   stage).
4. 300 seeded random tiny traces (5 to 40 requests, prefixes of 1 to 5
   documents plus fresh suffix ids, CPU capacity 1 to 12), GPU off and on
   (600 runs per policy):
   - `s3fifo` matches the naive list implementation `NaiveS3Fifo` request
     by request, in final S, M, frequencies and ghost, and in inserts,
     evictions and `stranded_seen`: 600 of 600;
   - `arc` matches `NaiveArc` the same way (T1, T2, B1, B2, p): 600 of 600;
   - mutation: `s3fifo` promoting from S at freq > 0 fails the match on 206
     of 300 traces (seen failing);
   - added mutation: `arc` with δ always 1 fails on 56 of 300;
   - coverage: S-to-M promotion in 381 of 600 `s3fifo` runs, a ghost hit in
     392; a B1 hit in 287 of 600 `arc` runs, a B2 hit in 234; an insert into
     a full tier with pins held in 712 of 1,200 runs, an insert dropped
     because every resident chunk was pinned in 69, an eviction in 1,168.
   - The naive implementations were written by the same author in the same
     session as the dict versions, from the papers' pseudocode, and share
     the choices fixed in the predictions file. The match shows the dict
     versions implement those choices; it does not check the choices.
5. No GPU-off arm has `local_chunks` above `min-bound` (0 of 60).
6. Added (C6): hand-worked S3-FIFO and ARC cases: promotion at freq 2 and
   ghost entry at freq 1; ghost reinsertion into M; S exhausted by
   promotions and a pin, so M evicts; an insert dropped with every resident
   chunk pinned; ARC Case IV.A with |T1| = c, Case IV.B REPLACE from T1,
   Case II raising p and REPLACE from T2.

## Results

### Measured

Every number is from one deterministic run of the model
(`results/quick-demotion.csv`, `quick-demotion-judge.csv`,
`quick-demotion-verdicts.csv`; command `quick_demotion.py sweep`). Gain vs
lru = (policy − `lru`) / `lru`; share of gap = (policy − `lru`) /
(`min-bound` − `lru`), local chunks. `stranded_seen` = resident chunks in
`c[Lc+1..n)` at lookup, summed over requests.

#### GPU off

| trace | CPU GiB | policy | local | gpu_skip | remote GET | CPU inserts | CPU evictions | stranded_seen | min-bound | gain vs lru | share of gap |
|---|---|---|---|---|---|---|---|---|---|---|---|
| traceB | 5 | lru | 127,101 | 0 | 151,049 | 402,039 | 401,897 | 574 | 219,857 |  |  |
| traceB | 5 | s3fifo | 187,670 | 0 | 90,480 | 339,486 | 339,344 | 2,155 | 219,857 | +47.7% | 65.3% |
| traceB | 5 | arc | 188,953 | 0 | 89,197 | 339,561 | 339,419 | 704 | 219,857 | +48.7% | 66.7% |
| traceB | 10 | lru | 155,904 | 0 | 122,246 | 373,236 | 372,952 | 352 | 245,825 |  |  |
| traceB | 10 | s3fifo | 225,332 | 0 | 52,818 | 303,073 | 302,789 | 791 | 245,825 | +44.5% | 77.2% |
| traceB | 10 | arc | 225,611 | 0 | 52,539 | 303,262 | 302,978 | 319 | 245,825 | +44.7% | 77.5% |
| traceB | 20 | lru | 190,171 | 0 | 87,979 | 338,969 | 338,401 | 163 | 263,259 |  |  |
| traceB | 20 | s3fifo | 247,006 | 0 | 31,144 | 281,902 | 281,334 | 260 | 263,259 | +29.9% | 77.8% |
| traceB | 20 | arc | 247,590 | 0 | 30,560 | 281,350 | 280,782 | 258 | 263,259 | +30.2% | 78.6% |
| traceB | 50 | lru | 228,551 | 0 | 49,599 | 300,589 | 299,167 | 18 | 275,023 |  |  |
| traceB | 50 | s3fifo | 263,644 | 0 | 14,506 | 265,449 | 264,027 | 48 | 275,023 | +15.4% | 75.5% |
| traceB | 50 | arc | 264,166 | 0 | 13,984 | 264,958 | 263,536 | 33 | 275,023 | +15.6% | 76.6% |
| traceA | 5 | lru | 32,538 | 0 | 175,236 | 338,306 | 338,164 | 19 | 60,837 |  |  |
| traceA | 5 | s3fifo | 39,589 | 0 | 168,185 | 331,242 | 331,100 | 15 | 60,837 | +21.7% | 24.9% |
| traceA | 5 | arc | 39,678 | 0 | 168,096 | 331,166 | 331,024 | 0 | 60,837 | +21.9% | 25.2% |
| traceA | 10 | lru | 34,920 | 0 | 172,854 | 335,924 | 335,640 | 9 | 75,789 |  |  |
| traceA | 10 | s3fifo | 40,630 | 0 | 167,144 | 330,214 | 329,930 | 0 | 75,789 | +16.4% | 14.0% |
| traceA | 10 | arc | 40,214 | 0 | 167,560 | 330,630 | 330,346 | 0 | 75,789 | +15.2% | 13.0% |
| traceA | 20 | lru | 37,942 | 0 | 169,832 | 332,902 | 332,334 | 19 | 98,240 |  |  |
| traceA | 20 | s3fifo | 42,708 | 0 | 165,066 | 328,102 | 327,534 | 34 | 98,240 | +12.6% | 7.9% |
| traceA | 20 | arc | 42,325 | 0 | 165,449 | 328,495 | 327,927 | 24 | 98,240 | +11.6% | 7.3% |
| traceA | 50 | lru | 48,504 | 0 | 159,270 | 322,340 | 320,918 | 75 | 138,185 |  |  |
| traceA | 50 | s3fifo | 54,494 | 0 | 153,280 | 316,305 | 314,883 | 45 | 138,185 | +12.3% | 6.7% |
| traceA | 50 | arc | 50,061 | 0 | 157,713 | 320,348 | 318,926 | 449 | 138,185 | +3.2% | 1.7% |
| thinking | 5 | lru | 38,919 | 0 | 50,047 | 157,049 | 156,907 | 949 | 68,137 |  |  |
| thinking | 5 | s3fifo | 50,572 | 0 | 38,394 | 144,318 | 144,176 | 1,136 | 68,137 | +29.9% | 39.9% |
| thinking | 5 | arc | 51,071 | 0 | 37,895 | 144,343 | 144,201 | 683 | 68,137 | +31.2% | 41.6% |
| thinking | 10 | lru | 50,334 | 0 | 38,632 | 145,634 | 145,350 | 997 | 76,742 |  |  |
| thinking | 10 | s3fifo | 57,054 | 0 | 31,912 | 138,412 | 138,128 | 510 | 76,742 | +13.4% | 25.4% |
| thinking | 10 | arc | 56,806 | 0 | 32,160 | 138,335 | 138,051 | 919 | 76,742 | +12.9% | 24.5% |
| thinking | 20 | lru | 62,003 | 0 | 26,963 | 133,965 | 133,397 | 414 | 83,803 |  |  |
| thinking | 20 | s3fifo | 63,215 | 0 | 25,751 | 132,294 | 131,726 | 489 | 83,803 | +2.0% | 5.6% |
| thinking | 20 | arc | 64,025 | 0 | 24,941 | 130,987 | 130,419 | 1,014 | 83,803 | +3.3% | 9.3% |
| thinking | 50 | lru | 73,143 | 0 | 15,823 | 122,825 | 121,403 | 200 | 88,452 |  |  |
| thinking | 50 | s3fifo | 70,558 | 0 | 18,408 | 124,998 | 123,576 | 438 | 88,452 | -3.5% | -16.9% |
| thinking | 50 | arc | 75,233 | 0 | 13,733 | 120,396 | 118,974 | 354 | 88,452 | +2.9% | 13.7% |
| coder | 5 | lru | 68,042 | 0 | 556,676 | 876,748 | 876,606 | 6,712 | 294,199 |  |  |
| coder | 5 | s3fifo | 190,568 | 0 | 434,150 | 743,854 | 743,712 | 10,858 | 294,199 | +180.1% | 54.2% |
| coder | 5 | arc | 199,494 | 0 | 425,224 | 743,531 | 743,389 | 1,893 | 294,199 | +193.2% | 58.1% |
| coder | 10 | lru | 156,536 | 0 | 468,182 | 788,254 | 787,970 | 5,584 | 356,132 |  |  |
| coder | 10 | s3fifo | 258,809 | 0 | 365,909 | 679,656 | 679,372 | 6,710 | 356,132 | +65.3% | 51.2% |
| coder | 10 | arc | 259,471 | 0 | 365,247 | 684,098 | 683,814 | 1,356 | 356,132 | +65.8% | 51.6% |
| coder | 20 | lru | 260,982 | 0 | 363,736 | 683,808 | 683,240 | 1,883 | 404,108 |  |  |
| coder | 20 | s3fifo | 311,249 | 0 | 313,469 | 632,281 | 631,713 | 1,342 | 404,108 | +19.3% | 35.1% |
| coder | 20 | arc | 308,164 | 0 | 316,554 | 635,306 | 634,738 | 1,382 | 404,108 | +18.1% | 33.0% |
| coder | 50 | lru | 332,450 | 0 | 292,268 | 612,340 | 610,918 | 216 | 470,908 |  |  |
| coder | 50 | s3fifo | 343,824 | 0 | 280,894 | 600,069 | 598,647 | 950 | 470,908 | +3.4% | 8.2% |
| coder | 50 | arc | 362,824 | 0 | 261,894 | 581,621 | 580,199 | 356 | 470,908 | +9.1% | 21.9% |
| conversation | 5 | lru | 22,751 | 0 | 188,507 | 536,791 | 536,649 | 23 | 36,536 |  |  |
| conversation | 5 | s3fifo | 25,762 | 0 | 185,496 | 533,780 | 533,638 | 22 | 36,536 | +13.2% | 21.8% |
| conversation | 5 | arc | 24,061 | 0 | 187,197 | 535,481 | 535,339 | 22 | 36,536 | +5.8% | 9.5% |
| conversation | 10 | lru | 23,810 | 0 | 187,448 | 535,732 | 535,448 | 1 | 45,734 |  |  |
| conversation | 10 | s3fifo | 24,173 | 0 | 187,085 | 535,369 | 535,085 | 0 | 45,734 | +1.5% | 1.7% |
| conversation | 10 | arc | 25,859 | 0 | 185,399 | 533,683 | 533,399 | 0 | 45,734 | +8.6% | 9.3% |
| conversation | 20 | lru | 24,181 | 0 | 187,077 | 535,361 | 534,793 | 64 | 60,695 |  |  |
| conversation | 20 | s3fifo | 24,409 | 0 | 186,849 | 535,133 | 534,565 | 32 | 60,695 | +0.9% | 0.6% |
| conversation | 20 | arc | 25,899 | 0 | 185,359 | 533,643 | 533,075 | 0 | 60,695 | +7.1% | 4.7% |
| conversation | 50 | lru | 24,681 | 0 | 186,577 | 534,861 | 533,439 | 64 | 93,734 |  |  |
| conversation | 50 | s3fifo | 31,232 | 0 | 180,026 | 528,310 | 526,888 | 0 | 93,734 | +26.5% | 9.5% |
| conversation | 50 | arc | 26,977 | 0 | 184,281 | 532,565 | 531,143 | 0 | 93,734 | +9.3% | 3.3% |

#### H100 (1,524 GPU chunks)

| trace | CPU GiB | policy | local | gpu_skip | remote GET | GET vs lru | CPU inserts | CPU evictions | stranded_seen |
|---|---|---|---|---|---|---|---|---|---|
| traceB | 5 | lru | 48,806 | 182,021 | 47,323 | +0 | 298,313 | 298,171 | 244 |
| traceB | 5 | s3fifo | 101,514 | 133,150 | 43,486 | -3,837 | 294,476 | 294,334 | 408 |
| traceB | 5 | arc | 119,193 | 117,201 | 41,756 | -5,567 | 292,746 | 292,604 | 47 |
| traceB | 10 | lru | 89,607 | 141,220 | 47,323 | +0 | 298,313 | 298,029 | 342 |
| traceB | 10 | s3fifo | 139,512 | 98,210 | 40,428 | -6,895 | 291,418 | 291,134 | 296 |
| traceB | 10 | arc | 164,460 | 77,319 | 36,371 | -10,952 | 287,361 | 287,077 | 114 |
| traceB | 20 | lru | 102,797 | 128,030 | 47,323 | +0 | 298,313 | 297,745 | 390 |
| traceB | 20 | s3fifo | 207,526 | 35,516 | 35,108 | -12,215 | 286,094 | 285,526 | 208 |
| traceB | 20 | arc | 211,512 | 36,766 | 29,872 | -17,451 | 280,862 | 280,294 | 62 |
| traceB | 50 | lru | 211,222 | 19,607 | 47,321 | +0 | 298,311 | 296,889 | 155 |
| traceB | 50 | s3fifo | 249,046 | 12,967 | 16,137 | -31,184 | 267,059 | 265,637 | 182 |
| traceB | 50 | arc | 259,698 | 3,437 | 15,015 | -32,306 | 266,001 | 264,579 | 112 |
| traceA | 5 | lru | 1,116 | 48,784 | 157,874 | +0 | 320,944 | 320,802 | 98 |
| traceA | 5 | s3fifo | 30,801 | 19,209 | 157,764 | -110 | 320,834 | 320,692 | 58 |
| traceA | 5 | arc | 33,336 | 17,482 | 156,956 | -918 | 320,026 | 319,884 | 20 |
| traceA | 10 | lru | 28,261 | 21,639 | 157,874 | +0 | 320,944 | 320,660 | 44 |
| traceA | 10 | s3fifo | 31,932 | 18,367 | 157,475 | -399 | 320,545 | 320,261 | 41 |
| traceA | 10 | arc | 33,820 | 17,155 | 156,799 | -1,075 | 319,869 | 319,585 | 15 |
| traceA | 20 | lru | 31,316 | 18,584 | 157,874 | +0 | 320,944 | 320,376 | 133 |
| traceA | 20 | s3fifo | 39,856 | 10,831 | 157,087 | -787 | 320,157 | 319,589 | 81 |
| traceA | 20 | arc | 40,414 | 10,809 | 156,551 | -1,323 | 319,621 | 319,053 | 40 |
| traceA | 50 | lru | 44,330 | 5,571 | 157,873 | +0 | 320,943 | 319,521 | 226 |
| traceA | 50 | s3fifo | 42,518 | 10,270 | 154,986 | -2,887 | 317,961 | 316,539 | 176 |
| traceA | 50 | arc | 42,655 | 9,660 | 155,459 | -2,414 | 318,432 | 317,010 | 129 |
| thinking | 5 | lru | 1,602 | 72,622 | 14,742 | +0 | 121,744 | 121,602 | 982 |
| thinking | 5 | s3fifo | 7,095 | 67,222 | 14,649 | -93 | 121,651 | 121,509 | 764 |
| thinking | 5 | arc | 4,568 | 69,805 | 14,593 | -149 | 121,595 | 121,453 | 147 |
| thinking | 10 | lru | 6,903 | 67,321 | 14,742 | +0 | 121,744 | 121,460 | 2,064 |
| thinking | 10 | s3fifo | 8,886 | 65,429 | 14,651 | -91 | 121,649 | 121,365 | 1,277 |
| thinking | 10 | arc | 5,155 | 69,255 | 14,556 | -186 | 121,558 | 121,274 | 111 |
| thinking | 20 | lru | 21,402 | 52,822 | 14,742 | +0 | 121,744 | 121,176 | 2,269 |
| thinking | 20 | s3fifo | 11,223 | 63,125 | 14,618 | -124 | 121,620 | 121,052 | 1,354 |
| thinking | 20 | arc | 6,617 | 67,900 | 14,449 | -293 | 121,451 | 120,883 | 139 |
| thinking | 50 | lru | 71,231 | 3,020 | 14,715 | +0 | 121,717 | 120,295 | 400 |
| thinking | 50 | s3fifo | 16,284 | 58,529 | 14,153 | -562 | 121,142 | 119,720 | 1,444 |
| thinking | 50 | arc | 9,837 | 64,826 | 14,303 | -412 | 121,287 | 119,865 | 557 |
| coder | 5 | lru | 1,323 | 335,582 | 287,813 | +0 | 607,885 | 607,743 | 4,646 |
| coder | 5 | s3fifo | 12,305 | 325,678 | 286,735 | -1,078 | 606,807 | 606,665 | 3,522 |
| coder | 5 | arc | 162,281 | 181,444 | 280,993 | -6,820 | 601,065 | 600,923 | 149 |
| coder | 10 | lru | 9,148 | 327,758 | 287,812 | +0 | 607,883 | 607,599 | 15,566 |
| coder | 10 | s3fifo | 158,400 | 190,688 | 275,630 | -12,182 | 595,702 | 595,418 | 2,333 |
| coder | 10 | arc | 198,472 | 155,248 | 270,998 | -16,814 | 591,070 | 590,786 | 322 |
| coder | 20 | lru | 33,831 | 303,077 | 287,810 | +0 | 607,881 | 607,313 | 38,618 |
| coder | 20 | s3fifo | 195,275 | 158,037 | 271,406 | -16,404 | 591,478 | 590,910 | 2,957 |
| coder | 20 | arc | 213,866 | 143,743 | 267,109 | -20,701 | 587,181 | 586,613 | 412 |
| coder | 50 | lru | 293,907 | 43,003 | 287,808 | +0 | 607,880 | 606,458 | 12,561 |
| coder | 50 | s3fifo | 248,647 | 117,658 | 258,413 | -29,395 | 578,017 | 576,595 | 2,980 |
| coder | 50 | arc | 275,091 | 95,868 | 253,759 | -34,049 | 573,691 | 572,269 | 2,623 |
| conversation | 5 | lru | 22 | 24,873 | 186,363 | +0 | 534,647 | 534,505 | 25 |
| conversation | 5 | s3fifo | 24,061 | 834 | 186,363 | +0 | 534,647 | 534,505 | 22 |
| conversation | 5 | arc | 24,061 | 834 | 186,363 | +0 | 534,647 | 534,505 | 22 |
| conversation | 10 | lru | 22 | 24,873 | 186,363 | +0 | 534,647 | 534,363 | 97 |
| conversation | 10 | s3fifo | 24,157 | 738 | 186,363 | +0 | 534,647 | 534,363 | 0 |
| conversation | 10 | arc | 25,859 | 644 | 184,755 | -1,608 | 533,039 | 532,755 | 0 |
| conversation | 20 | lru | 24,173 | 722 | 186,363 | +0 | 534,647 | 534,079 | 66 |
| conversation | 20 | s3fifo | 24,173 | 722 | 186,363 | +0 | 534,647 | 534,079 | 66 |
| conversation | 20 | arc | 25,875 | 628 | 184,755 | -1,608 | 533,039 | 532,471 | 2 |
| conversation | 50 | lru | 24,681 | 214 | 186,363 | +0 | 534,647 | 533,225 | 76 |
| conversation | 50 | s3fifo | 28,508 | 430 | 182,320 | -4,043 | 528,680 | 527,258 | 1,948 |
| conversation | 50 | arc | 26,805 | 374 | 184,079 | -2,284 | 532,363 | 530,941 | 2 |

Request sizes and once-referenced chunks per trace
(`results/quick-demotion-diag.csv`, `quick_demotion.py diag`, post-hoc):
traceB p50 2 chunks, p99 24, max 259; traceA 4, 56, 348; thinking 14, 97,
201; coder 17, 56, 100; conversation 26, 333, 492. Requests longer than the
5 GiB tier (142 chunks): 14, 17, 10, 0, 685.

### Inferred

- The gain mechanism (once-referenced chunks kept out of M/T2), as stated in
  the Answer. It rests on the diagnostic counts and on the definitions.
  Thinking has 85.7% once-referenced distinct chunks and a smaller gain than
  coder (60.8%), so the once-referenced share alone does not rank the gains.
- H100: with the GPU on, `local_chunks` includes chunks the GPU also holds,
  so it is not the statistic to compare (`results/cpu-gpu.csv`, CACHESIM-62);
  remote GET is. On thinking at 20 and 50 GiB both policies have fewer
  local chunks than `lru` and also fewer GETs, which is that effect.
- `stranded_seen`: `s3fifo` leaves more stranded chunks than `lru` on traceB
  and coder at 5 GiB (2,155 against 574; 10,858 against 6,712), `arc` fewer
  on coder (1,893). Both are below 6% of `local_chunks` in those arms, so
  stranding does not decide the comparison there.
- Real LMCache v0.5.5 offers LRU, LFU, FIFO and MRU for its CPU tier
  (`docs/design/local-tiers.md` §4), not S3-FIFO or ARC; vLLM's native
  offloading offers ARC (`research/cachesim-74-vllm-native-offload`). These
  results say what the model's CPU tier would gain from such an order, not
  what any released engine gets.

## Predictions against my expectations

From `quick-demotion-predictions.md`, "My expectations" (not judged):

- E1 (P1 holds): held.
- E2 (P2 holds wherever tested): held on the four Bailian traces, refuted on
  conversation, whose `s3fifo` gain is +13.2%, +1.5%, +0.9%, +26.5% at 5,
  10, 20, 50 GiB, not monotone in size.
- E3 (P3 holds; `s3fifo` below `lru` on a session trace at 5 GiB): wrong
  on both counts. Coder has the largest gain, and `s3fifo` is above `lru`
  on every session trace at 5 GiB.
- E4 (`s3fifo` `stranded_seen` of the same order as `lru`'s): it is 0.8 to
  3.8 times `lru`'s at 5 GiB on the Bailian traces; not lower, as expected.
- E5 (`arc` between `lru` and `s3fifo` on traceB 5 GiB): wrong; `arc`
  188,953 is above `s3fifo` 187,670.
- E6 (H100 GET changes much less than local chunks): held; on traceB 5 GiB
  `arc` adds 70,387 local chunks and removes 5,567 GETs.

## Differences from earlier measurements

- The paper (Figure 11, To-B, 24 GiB of Qwen3-Coder-30B = 262,144 tokens):
  S3-FIFO and ARC 0.491 against LRU 0.403, +21.8% relative. The nearest arm
  here is 50 GiB (1,422 chunks, 364,032 tokens): local chunks / chunks in =
  0.498 (`s3fifo`), 0.499 (`arc`), 0.432 (`lru`), +15.4% and +15.6%. The
  sizes, granularity (256-token chunks against 16-token blocks), hit
  definition (prefix to the first miss against every resident block) and
  model differ, so these are not expected to agree; the direction does.
- The paper reports LRU catching up at 60 to 462 GiB on its Qwen traces. At
  50 GiB here the gain is still +3.4% (coder) to +15.4% (traceB), and on
  thinking LRU is ahead of `s3fifo`. Larger tiers were not run.
- CACHESIM-78's `lru` and `min-bound` values on the three session traces
  are reproduced exactly.

## Conclusion

Every claim rests on the sweep (`quick_demotion.py sweep`, one run per arm,
results in `results/quick-demotion.csv`); there are no SystemsLab
experiment ids. The noise floor is 0 chunks (control 3).

- Significant: GPU-off local chunks, `s3fifo` against `lru`, differ by
  +60,569 chunks (+47.7%) on traceB at 5 GiB and by −2,585 (−3.5%) to
  +122,526 (+180.1%) across the 20 arms; the noise floor is 0 chunks.
- Significant: GPU-off local chunks, `arc` against `lru`, differ by +1,557
  (+3.2%, traceA 50 GiB) to +131,452 (+193.2%, coder 5 GiB) across the 20
  arms; the noise floor is 0 chunks.
- Significant: H100 remote GET, `arc` against `lru`, differs by −32,306
  GETs (−68.3%) on traceB at 50 GiB and by −149 to −34,049 on every Bailian
  arm; `s3fifo` by −91 to −31,184; the noise floor is 0 GETs.
- Valid for local-chunk comparison: every GPU-off arm counts under the
  rule (`min-bound − lru` >= 1% of `lru` and >= 0.1% of chunks in), and no
  policy exceeds `min-bound`.

Verdicts: P1 held; P2 held on traceB, traceA, thinking and coder, refuted
on conversation; P3 refuted.

## Follow-up

None filed. The result does not call for a code change in this repository:
`cachesim kv tiers` models LMCache v0.5.5, which has no S3-FIFO or ARC.
If the Rust tiers are to model vLLM native offloading with `arc`, that is a
new task for the lead to decide.
