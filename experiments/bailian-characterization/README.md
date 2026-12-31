# Qwen-Bailian files against arXiv 2506.02634 (CACHESIM-86)

`characterize.py` reads the four public Qwen-Bailian JSONL files and
writes per-file statistics to `results/results.md` and
`results/results.csv`. The definitions are in the script's docstring; the
block and chunk keys follow `crates/kvtrace/src/bailian.rs`, keyed on the
whole prefix.

## Inputs

github.com/alibaba-edu/qwen-bailian-usagetraces-anon at
5f7439c51ec248a0c585f7d90a41a6f57773b912, fetched from
`media.githubusercontent.com` (Git LFS) on 2026-12-31.

| file | bytes | SHA-256 |
|---|---|---|
| qwen_traceA_blksz_16.jsonl | 56,354,493 | 07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17 |
| qwen_traceB_blksz_16.jsonl | 96,209,982 | 68e3f98e2d601d60d0abf4b89bc8a3654372abab7b1cde6373a13d0054379d59 |
| qwen_thinking_blksz_16.jsonl | 27,901,454 | 41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906 |
| qwen_coder_blksz_16.jsonl | 132,054,902 | 3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff |

## Reproduce

```bash
D=$(mktemp -d)            # a new empty directory for the downloads
S=5f7439c51ec248a0c585f7d90a41a6f57773b912
for f in qwen_traceA qwen_traceB qwen_thinking qwen_coder; do
  curl -sSfL -o $D/${f}_blksz_16.jsonl \
    https://media.githubusercontent.com/media/alibaba-edu/qwen-bailian-usagetraces-anon/$S/${f}_blksz_16.jsonl
done
shasum -a 256 $D/*.jsonl
python3 -I characterize.py results $D/qwen_traceA_blksz_16.jsonl $D/qwen_traceB_blksz_16.jsonl \
  $D/qwen_thinking_blksz_16.jsonl $D/qwen_coder_blksz_16.jsonl
```

It takes about 45 s and is deterministic, so a run count does not apply.

Checks on the script: on a five-request hand-built fixture (a first visit,
its next turn, a second session sharing one block, a parent missing from the
file, and its child), every block metric equals the value worked out by
hand. On `qwen_traceA`, an independent count keyed on the SHA-1 of each
prefix gives the same block hits (3,636,823 of 6,253,601) and chunk hits
(207,774 of 370,844).

## Measured, all four files

Values from `results/results.md`. Blocks are 16-token `hash_ids` entries;
chunks are 256 tokens (16 blocks), full chunks only.

| | traceA | traceB | thinking | coder |
|---|---|---|---|---|
| requests | 43,058 | 172,800 | 10,812 | 43,011 |
| first / last timestamp (s) | 0 / 7,199.5 | 0 / 7,200.0 | 0 / 7,191.7 | 0 / 7,198.9 |
| mean QPS | 5.98 | 24.00 | 1.50 | 5.98 |
| `parent_chat_id == -1` | 53.65% | 100% | 88.90% | 61.39% |
| parents not an earlier line | 0 | 0 | 0 | 0 |
| `turn` P50 / P90 / max | 1 / 4 / 37 | 1 / 1 / 1 | 1 / 2 / 16 | 1 / 5 / 54 |
| `turn` ≠ chain depth | 0 | 0 | 0 | 0 |
| `type` | text 73.7%, search 19.0%, image 3.8%, file 3.5% | api 87.3%, text 12.7% | thinking | coder |
| ideal hit, blocks | 58.16% | 54.24% | 46.29% | 66.54% |
| ideal hit, blocks, accesses from 3,600 s | 61.42% | 53.96% | 38.54% | 67.73% |
| ideal hit, chunks | 56.03% | 52.57% | 45.40% | 66.12% |
| ideal hit, chunks, accesses from 3,600 s | 59.56% | 51.93% | 37.87% | 67.32% |
| reuse time P50 / P80 / P90, blocks (s) | 84.8 / 300.1 / 579.5 | 3.2 / 25.9 / 81.9 | 6.2 / 48.6 / 199.0 | 9.1 / 169.8 / 455.6 |
| reuses within 10 s / 600 s, blocks | 24.0% / 90.4% | 67.2% / 97.6% | 56.9% / 96.5% | 50.8% / 92.1% |
| lifespan P50 / P90 / P99, all blocks (s) | 0 / 1,053 / 2,940 | 0 / 0 / 3,543 | 0 / 61 / 2,229 | 0 / 1,120 / 4,937 |
| reused blocks (of distinct) | 1,196,155 of 2,616,778 | 128,912 of 4,482,110 | 247,038 of 1,726,171 | 2,026,287 of 5,162,917 |
| lifespan P50 / P90 / P99, reused blocks (s) | 340 / 1,785 / 3,411 | 1,687 / 6,784 / 7,185 | 180 / 1,562 / 6,502 | 359 / 2,696 / 5,997 |
| first-turn next-turn probability | 0.390 | 0 | 0.053 | 0.254 |
| same, first turns before the last 600 s | 0.401 | 0 | 0.055 | 0.265 |

Item 6, share of ideal hits. A first visit is a request whose
`parent_chat_id` is -1 or names no earlier line; in these four files no
parent is missing, so it is the same as `parent_chat_id == -1`.

| | traceA | traceB | thinking | coder |
|---|---|---|---|---|
| blocks: (a) reader is a first visit | 15.62% | 100% | 67.39% | 52.95% |
| blocks: (b) first writer is a first visit | 72.76% | 100% | 86.38% | 83.02% |
| blocks: (c) every earlier access by a first visit | 24.97% | 100% | 69.55% | 56.03% |
| blocks: (d) first writer in another session | 27.75% | 100% | 71.74% | 60.18% |
| blocks: (e) no earlier access from the reader's session | 15.63% | 100% | 67.39% | 52.95% |
| chunks: (a) | 12.18% | 100% | 66.51% | 52.90% |
| chunks: (b) | 70.25% | 100% | 85.82% | 82.58% |
| chunks: (c) | 26.72% | 100% | 69.84% | 57.17% |
| chunks: (d) | 21.24% | 100% | 70.42% | 59.46% |
| chunks: (e) | 12.18% | 100% | 66.51% | 52.90% |

(e) is not in the task list; it is the share of hits that no rule keyed on
the reader's own session can produce, because the session never touched the
block before. On `qwen_traceB` every request is a first visit, so (a) to (e)
are 100% by construction.

## Against the paper (one day of the source trace, v5 text)

Paper numbers are as listed in CACHESIM-86 and
`research/cachesim-80-kvcache-in-the-wild`; they come from the paper's text,
not from its figures. Measured numbers are from the files, 16-token blocks
unless stated.

### qwen_traceA against Trace A

| item | paper (Trace A) | measured (qwen_traceA) | difference |
|---|---|---|---|
| 2. single-turn share (`parent_chat_id == -1`) | 54% | 53.65% | 0.35 points lower |
| 2. parents not an earlier line | not stated | 0 | none to compare |
| 3. median turn | 1 | 1 | none |
| 3. P90 turn | 5 | 4 | 1 lower |
| 3. longest session | 232 turns | 37 turns | 195 lower; a two-hour window cannot hold most of a 232-turn session |
| 3. `turn` = chain depth | not stated | 0 mismatches, no cut chains | none to compare |
| 4. Text share | 78% | 73.7% | 4.3 points lower |
| 4. multi-turn ratio by type | 47-51% for all but Multimodal | text 48.2%, search 46.0%, file 50.5%, image 8.4% | search 1 point below the range; others inside it; image (Multimodal) low in both |
| 5. ideal hit ratio | 62% | 58.16% (61.42% from 3,600 s); chunks 56.03% (59.56%) | 3.8 points lower over the file, 0.6 points lower over the second hour |
| 6. share of hits on single-turn requests | not stated | (a) 15.6%, (c) 25.0% | none to compare |
| 7. reuses within 10 min | 80% | 90.4% | 10.4 points higher |
| 7. lifespan P90 | 612 s | 1,053 s over all blocks; 1,785 s over reused blocks | 1.7x higher over all blocks, 2.9x over reused blocks |
| 7. longest lifespan | 800 min | 120.0 min | the window caps it at 120 min |
| 8. first-turn next-turn probability | mean 0.5 | 0.390 overall; text 0.410, search 0.422, file 0.456, image 0.045 | 0.11 lower overall; I don't know whether the paper's mean is over requests, categories or time |

### qwen_traceB against Trace B

| item | paper (Trace B) | measured (qwen_traceB) | difference |
|---|---|---|---|
| 2. multi-turn ratio | below 0.1% | 0% (every `parent_chat_id` is -1) | consistent |
| 3. turn | not stated (implied 1) | 1 on every line | none |
| 4. type | API only, no type information | api 87.3%, text 12.7% | the file has a `text` type on 21,864 requests that the paper does not describe |
| 5. ideal hit ratio | 54% | 54.24% (53.96% from 3,600 s); chunks 52.57% (51.93%) | 0.2 points higher |
| 6. hits on single-turn requests | 97% | 100% | by construction: every request is a first visit, so this does not test the paper's 97% |
| 7. reuses within 10 s | 80% | 67.2% | 12.8 points lower |
| 7. lifespan P90 | 0.3 s | 0 s over all blocks (2.9% of distinct blocks are reused); 6,784 s over reused blocks | over all blocks, both are under a second; if the paper's population is all blocks, its 0.3 s needs more than 10% of blocks reused, against 2.9% here |
| 7. longest lifespan | 1,200 min | 120.0 min | the window caps it at 120 min |
| 8. next-turn probability | not stated | 0 | none |

### What the differences say

Measured, not inferred:

- The ideal hit ratios match the paper once the first hour is treated as
  warm-up: 61.4% against 62% on traceA, 54.0% against 54% on traceB. Over the
  whole file traceA is 3.8 points lower, and the second-hour figure shows
  that most of that is the empty cache at time 0.
- Session structure on traceA matches: first-turn share, median turn and the
  per-type multi-turn ratios are within about 1 point of the paper, except
  the longest session.
- No file has a parent that is not an earlier line, and `turn` equals chain
  depth on every request. On traceA, 73.1% of requests in the first 600 s
  are first visits against 52.7% after; on coder 74.5% against 60.5%.

Inferred, not measured:

- The sample appears to contain only sessions that start inside the window
  (or to have renumbered turns so that they do): a window cut out of a
  continuous trace would contain continuations of earlier sessions, and the
  raised first-visit share in the first 10 minutes is what dropping them
  would produce. I don't know which of the two the publishers did.
- The traceA reuse-time and lifespan differences go in opposite directions
  (reuse shorter than the paper's, lifespan longer). The two-hour window caps
  both at 7,200 s, which pushes both down, so the window does not explain the
  longer lifespan. I don't know the paper's lifespan population (all blocks or
  reused blocks), its hash granularity (4 tokens) changes which blocks count,
  and the paper counts output blocks that the files do not hash; any of these
  could account for it.
- The traceB reuse-time difference (67% within 10 s against 80%) is what
  thinning requests out of the source would produce, since thinning
  lengthens the gap between two requests that share a prompt. Against that,
  uniform thinning would also lower the ideal hit ratio, and traceB's
  matches the paper's. The README of the files does not say whether they
  were thinned. 24 QPS is the file's rate; the paper does not give the
  source cluster's. I don't know the cause.

## Use of the paper's numbers for these files

The paper's ideal hit ratios (62%, 54%), Trace A's session structure
(first-turn share, median and P90 turn, per-type multi-turn ratios) and Trace
B's absence of sessions hold for the files, so those can be used to predict
results on them, with the files' second-hour hit ratio as the comparable
figure. The paper's time statistics cannot: traceA's reuse times are shorter
and its lifespans longer than the paper's, traceB has fewer reuses within
10 s, and the window caps every lifespan at 120 minutes. The paper's 97%
single-turn hit share for Trace B is not tested by the files, since they
contain only first visits. For CACHESIM-73 and CACHESIM-78 use the measured
values above, not the paper's, for anything time-dependent.
