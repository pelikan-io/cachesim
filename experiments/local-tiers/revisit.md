# Revisit-distance write admission for the CPU tier on Qwen-Bailian (CACHESIM-73)

Predictions: `revisit-predictions.md` (commit d036c43, before any code or
result). Model: `model_revisit.py`. Runner: `revisit.py`. Tables:
`results/revisit.csv` (every arm), `results/revisit-table.md` (the same,
as markdown, from `revisit_table.py`), `results/revisit-judge.csv`,
`results/revisit-verdicts.csv`, `results/revisit-controls.csv`,
`results/revisit-inputs.csv`. Background: project doc
`research/cachesim-71-kv-revisit` (arXiv 2612.36911).

## Question

Does revisit admission raise CPU-tier hits on traces with sessions, and only
where native write turnover is high?

## Answer

No, not on these traces in general. With the gate, revisit raised
`local_chunks` and cut CPU inserts on every high-turnover GPU-off arm of
`qwen_traceA` (9 of 9), and lowered `local_chunks` on `qwen_thinking` (0 of
7 held) and on `qwen_coder` (1 of 9 held). The "only where turnover is high"
half held: without the gate, revisit lowered `local_chunks` on all 5
low-turnover arms (by 22.66% to 71.06%). Letting a session's first visit
write (`revisit-fvw-*`) gave more `local_chunks` than revisit on every
ungated high-turnover arm of all three traces; with the gate, on
`qwen_thinking` (5 of 7) and `qwen_coder` (9 of 9) but not on `qwen_traceA`
(2 of 9).

## Method

- Model: `model_revisit.Revisit` subclasses `tiers_model.Model` (SHA-256
  `c30e5831ef5bd5a0d1a147ee49c2a62fd15cafd41652f7fad3f4499305542e5c`,
  unchanged). It wraps the router so the admission decision is made after
  routing and before any lookup, and switches the CPU tier's `insert` off
  for a request that is not admitted. Lookups, touches, eviction, the GPU
  tier and the remote set are `tiers_model`'s. Completion is A1 (right after
  the request). The CACHESIM-68 concurrency model was not run; the task makes
  it optional.
- Rule and gate exactly as in `revisit-predictions.md`. ρ counts CPU-tier
  inserts of both step 5 (copies of chunks loaded from the remote) and step 6,
  and "no write" suppresses both. The paper has no remote store, so this
  extends it.
- Under A1 the step-3 clearing of gₛ has no effect: the completion that
  follows immediately sets gₛ from Δ, and a request that spent the allowance
  had Δ ≥ D, so gₛ = 0 either way. The clearing matters only with
  overlapping requests of one session, which A1 does not have.
- Arms: 5 policies × 5 CPU sizes (5, 10, 20, 50, 100 GiB = 142, 284, 568,
  1,422, 2,844 chunks of 37,748,736 bytes) × GPU off / H100 (390,288 tokens,
  1,524 chunks) × 1 instance (round-robin) / 4 instances (`session` router,
  seed 0) × 5 traces = 500 arms. Disk off. Qwen3-8B, TP 1, 256-token chunks.
- Inputs (`results/revisit-inputs.csv`), github.com/alibaba-edu/qwen-bailian-usagetraces-anon
  at 5f7439c51ec248a0c585f7d90a41a6f57773b912, converted with
  `cachesim convert -f bailian --chunk-tokens 256`; Mooncake conversation at
  7edef3e4 with `-f mooncake`:

| trace | SHA-256 of the JSONL | requests | full chunks | sessions | multi-request sessions | span (s) |
|---|---|---|---|---|---|---|
| qwen_traceA | 07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17 | 43,058 | 370,844 | 23,101 | 9,012 | 7,199.5 |
| qwen_thinking | 41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906 | 10,812 | 195,968 | 9,612 | 509 | 7,191.7 |
| qwen_coder | 3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff | 43,011 | 944,790 | 26,406 | 6,693 | 7,198.9 |
| qwen_traceB | 68e3f98e2d601d60d0abf4b89bc8a3654372abab7b1cde6373a13d0054379d59 | 172,800 | 529,140 | 172,800 | 0 | 7,200.0 |
| conversation (Mooncake) | b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df | 12,031 | 559,542 | null for all | | 3,537.0 |

Session counts are the converter's `kvtrace.converter.sessions` and
`kvtrace.converter.multi_request_sessions`.

- Runs. R1: `/usr/bin/python3 -I revisit.py DATA cachesim 12` at the tree of
  commit aa4ef8c less the C1m control. R2: `./run.sh DATA revisit` at
  aa4ef8c (with C1m). Each run runs every arm twice (control 4).
  `results/revisit.csv` from R1 and R2 is byte-identical. The model is
  deterministic, so the noise floor is 0 for every count; control 4 measures
  it.

## Controls (`results/revisit-controls.csv`, R2)

| control | case | expected | observed | holds |
|---|---|---|---|---|
| C1 | Mooncake conversation, 80 revisit arms (4 policies × 20 arms) | identical to native, request by request, and same CPU inserts | 0 differ | yes |
| C1m | the same at GPU off, 1 instance, 5 GiB, with the null-session bypass removed (mutation) | differs | revisit-gate: local 21,196 against 22,751, inserts 21,487 against 536,791; revisit-nogate: local 0, inserts 0 | yes |
| C2 | 14 Bailian arms with native ρ < 1 at every sample, revisit-gate and revisit-fvw-gate | identical to native; gate never on | 0 differ | yes |
| C3 | 100 native arms against `cachesim kv tiers` (chunks, `local_chunks`, `gpu_skip_chunks`, instance, `cpu_overflow_requests`) | 0 differences | 0 | yes |
| C4 | 500 arms run twice | identical digest over outputs, totals, decisions and ρ samples | 0 differ | yes |
| C5 | hand-built rule trace (11 requests, D = 2) and gate trace (4 requests) | worked answers | pass | yes |
| C5 mutations | cutoff Δ ≤ D; no allowance; sample after a request at the same timestamp | fail | fail at request 10; at request 3; gate decisions and ρ differ | yes |
| C6 | 100 native arms against `tiers_model.Model` run directly | 0 differences | 0 | yes |

C2's 14 arms: `qwen_traceA` ×4 100 GiB (off, H100); `qwen_thinking` ×1 100
GiB (off, H100), ×4 50 and 100 GiB (off, H100); `qwen_coder` ×4 100 GiB
(off, H100); `qwen_traceB` ×4 50 and 100 GiB (off, H100). C2's comparison can
see a difference: at the same arms `revisit-nogate` differs from native
(for example `qwen_traceA` off ×4 100 GiB, 121,699 against 157,351).

Cross-checks with earlier records: Mooncake conversation, GPU off, 5 GiB,
native gives 22,751 local chunks, as in `experiments/cachesim-62-local-tiers`.
With the GPU off, `local_chunks + GET` is the same for every policy and arm of
a trace (207,774 on `qwen_traceA`, CACHESIM-86's chunk hit count; 88,966,
624,718, 278,150; 211,258 on conversation, CACHESIM-62's ceiling), so on
GPU-off arms a rise in `local_chunks` is the same fall in remote GET.

## Verdicts (`results/revisit-verdicts.csv`, GPU-off arms)

An arm is high turnover if the native arm has ρ ≥ 1 at some sample on some
instance.

| trace | P1 gate on, high turnover | P2 gate off, low turnover | P3-gate | P3-nogate |
|---|---|---|---|---|
| qwen_traceA | held: 9 held, 0 failed | held: 1, 0 | refuted: 2, 7 | held: 9, 0 |
| qwen_thinking | refuted: 0, 7 | held: 3, 0 | held: 5, 2 | held: 7, 0 |
| qwen_coder | refuted: 1, 8 | held: 1, 0 | held: 9, 0 | held: 9, 0 |

No trace was untested. My expectation in the predictions file (P3 holds on
all three, P1 fails on `qwen_thinking` and `qwen_coder`) was right on P1 and
wrong on P3-gate for `qwen_traceA`.

### GPU off, per arm (`results/revisit-judge.csv`)

`local` columns are `local_chunks`. ρ max and the ρ ≥ 1 share are the native
arm's, over every 5 s sample on every instance. Gate-on share is the share of
requests served with the gate on.

| trace | inst | GiB | native ρ max | native ρ ≥ 1 share | native inserts | gate inserts | native local | revisit-gate | revisit-nogate | fvw-gate | fvw-nogate | gate-on share, revisit / fvw |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| qwen_traceA | 1 | 5 | 36.75 | 0.9993 | 338,306 | 16,378 | 32,538 | 34,167 | 30,129 | 34,657 | 34,657 | 0.951 / 1.000 |
| qwen_traceA | 1 | 10 | 18.27 | 0.9979 | 335,924 | 25,013 | 34,920 | 39,353 | 33,835 | 37,597 | 37,597 | 0.922 / 0.999 |
| qwen_traceA | 1 | 20 | 9.04 | 0.9931 | 332,902 | 42,923 | 37,942 | 46,272 | 39,074 | 41,799 | 41,799 | 0.870 / 0.997 |
| qwen_traceA | 1 | 50 | 3.54 | 0.8833 | 322,340 | 96,490 | 48,504 | 62,423 | 50,823 | 57,644 | 60,281 | 0.686 / 0.818 |
| qwen_traceA | 1 | 100 | 1.71 | 0.3299 | 297,111 | 207,318 | 73,733 | 82,619 | 70,604 | 80,851 | 88,741 | 0.267 / 0.284 |
| qwen_traceA | 4 | 5 | 12.59 | 0.9922 | 336,907 | 44,410 | 33,937 | 40,283 | 37,212 | 37,615 | 37,657 | 0.865 / 0.995 |
| qwen_traceA | 4 | 10 | 6.25 | 0.9333 | 330,106 | 80,464 | 40,738 | 52,055 | 46,756 | 48,321 | 49,217 | 0.747 / 0.922 |
| qwen_traceA | 4 | 20 | 3.08 | 0.5941 | 311,448 | 153,181 | 59,396 | 71,134 | 63,232 | 67,152 | 73,783 | 0.483 / 0.539 |
| qwen_traceA | 4 | 50 | 1.14 | 0.0014 | 255,145 | 253,869 | 115,699 | 116,001 | 96,838 | 116,016 | 118,393 | 0.003 / 0.003 |
| qwen_traceA | 4 | 100 | 0.40 | 0 | 213,493 | 213,493 | 157,351 | 157,351 | 121,699 | 157,351 | 152,093 | 0 / 0 |
| qwen_thinking | 1 | 5 | 23.99 | 0.9993 | 157,049 | 13,994 | 38,919 | 38,683 | 3,676 | 40,680 | 40,680 | 0.919 / 0.997 |
| qwen_thinking | 1 | 10 | 10.90 | 0.9951 | 145,634 | 22,880 | 50,334 | 49,117 | 7,312 | 50,563 | 50,562 | 0.858 / 0.994 |
| qwen_thinking | 1 | 20 | 5.21 | 0.8110 | 133,965 | 40,865 | 62,003 | 60,110 | 13,560 | 59,614 | 59,580 | 0.726 / 0.945 |
| qwen_thinking | 1 | 50 | 2.00 | 0.2724 | 122,825 | 85,109 | 73,143 | 72,239 | 19,789 | 72,219 | 70,411 | 0.289 / 0.430 |
| qwen_thinking | 1 | 100 | 0.99 | 0 | 116,770 | 116,770 | 79,198 | 79,198 | 22,918 | 79,198 | 77,037 | 0 / 0 |
| qwen_thinking | 4 | 5 | 8.21 | 0.7693 | 147,635 | 43,492 | 48,333 | 43,248 | 11,490 | 47,728 | 47,894 | 0.730 / 0.924 |
| qwen_thinking | 4 | 10 | 3.68 | 0.3998 | 133,498 | 70,916 | 62,470 | 58,307 | 16,657 | 60,689 | 59,574 | 0.473 / 0.667 |
| qwen_thinking | 4 | 20 | 1.75 | 0.0645 | 124,436 | 105,776 | 71,532 | 70,635 | 20,133 | 71,240 | 69,567 | 0.126 / 0.174 |
| qwen_thinking | 4 | 50 | 0.67 | 0 | 119,016 | 119,016 | 76,952 | 76,952 | 22,310 | 76,952 | 75,805 | 0 / 0 |
| qwen_thinking | 4 | 100 | 0.32 | 0 | 116,182 | 116,182 | 79,786 | 79,786 | 23,502 | 79,786 | 79,014 | 0 / 0 |
| qwen_coder | 1 | 5 | 70.18 | 0.9993 | 876,748 | 38,990 | 68,042 | 93,626 | 39,809 | 114,231 | 114,231 | 0.958 / 1.000 |
| qwen_coder | 1 | 10 | 31.81 | 0.9986 | 788,254 | 40,706 | 156,536 | 151,225 | 69,503 | 217,466 | 217,466 | 0.957 / 0.999 |
| qwen_coder | 1 | 20 | 13.71 | 0.9979 | 683,808 | 54,684 | 260,982 | 208,409 | 84,682 | 293,822 | 293,822 | 0.939 / 0.998 |
| qwen_coder | 1 | 50 | 4.85 | 0.9965 | 612,340 | 108,909 | 332,450 | 278,703 | 98,995 | 348,621 | 348,621 | 0.850 / 0.997 |
| qwen_coder | 1 | 100 | 2.31 | 0.9903 | 574,395 | 195,970 | 370,395 | 336,595 | 112,602 | 379,581 | 380,927 | 0.683 / 0.888 |
| qwen_coder | 4 | 5 | 21.30 | 0.9983 | 821,228 | 62,024 | 123,562 | 115,059 | 70,213 | 161,157 | 161,157 | 0.940 / 0.999 |
| qwen_coder | 4 | 10 | 9.46 | 0.9976 | 736,990 | 96,805 | 207,800 | 184,913 | 83,103 | 238,716 | 238,716 | 0.889 / 0.998 |
| qwen_coder | 4 | 20 | 4.44 | 0.9951 | 675,035 | 165,500 | 269,755 | 246,437 | 95,968 | 292,796 | 292,844 | 0.779 / 0.995 |
| qwen_coder | 4 | 50 | 1.56 | 0.2328 | 591,516 | 436,769 | 353,274 | 348,748 | 123,829 | 357,587 | 360,961 | 0.269 / 0.298 |
| qwen_coder | 4 | 100 | 0.67 | 0 | 514,428 | 514,428 | 430,362 | 430,362 | 156,735 | 430,362 | 417,268 | 0 / 0 |

Changes against native, from this table:

- P1, `revisit-gate`: `qwen_traceA` local +0.26% to +28.70% (the +0.26% arm,
  ×4 50 GiB, had the gate on for 0.27% of requests), inserts −0.50% to
  −95.16%. `qwen_thinking` local −0.61% to −10.52%, inserts −15.00% to
  −91.09%. `qwen_coder` local +37.60% at ×1 5 GiB and −1.28% to −20.14% at
  the other 8 arms, inserts −26.16% to −95.55%.
- P2, `revisit-nogate` at low turnover: −22.66% (`qwen_traceA`), −70.54% to
  −71.06% (`qwen_thinking`), −63.58% (`qwen_coder`).
- P3-nogate, `revisit-nogate` against `revisit-fvw-nogate`: −1.18% to −20.44%
  (`qwen_traceA`), −71.06% to −90.96% (`qwen_thinking`), −56.43% to −71.60%
  (`qwen_coder`).
- P3-gate, `revisit-gate` against `revisit-fvw-gate`: `qwen_traceA` −1.41% and
  −0.01% at the 2 held arms, +2.19% to +10.70% at the 7 failed; `qwen_thinking`
  −0.85% to −9.39% at the 5 held, +0.03% and +0.83% at the 2 failed;
  `qwen_coder` −2.47% to −30.46%.
- Not predicted: `revisit-fvw-nogate` against native, GPU off: `qwen_traceA`
  +2.33% to +24.28% at 9 of 10 arms (−3.34% at ×4 100 GiB); `qwen_coder`
  +2.18% to +67.88% at 9 of 10 (−3.04% at ×4 100 GiB); `qwen_thinking` +4.52%
  and +0.45% at ×1 5 and 10 GiB, −0.91% to −4.64% at the other 8.

Turn-2 reads (`local_chunks` on requests whose session had exactly one earlier
request on the instance) are in `results/revisit.csv` (`local_turn2`). On
`qwen_traceA` ×1 5 GiB they are 7,154 native, 7,796 revisit-gate, 6,564
revisit-nogate, 7,636 for both fvw arms. They are not 0 under revisit-nogate;
inferred: a turn-2 request also reads chunks that other sessions' admitted
requests wrote.

## `qwen_traceB` (no history; GPU off)

Every request is its own session, so every request is a first visit.

| inst | GiB | native local | native inserts | revisit-gate local | gate-on requests' local | gate-off requests' local | gate-on share | revisit-gate inserts | revisit-nogate inserts / local | fvw arms |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 5 | 127,101 | 402,039 | 110,003 | 104,377 | 5,626 | 0.955 | 17,786 | 0 / 0 | = native |
| 1 | 10 | 155,904 | 373,236 | 141,995 | 130,210 | 11,785 | 0.929 | 25,333 | 0 / 0 | = native |
| 1 | 20 | 190,171 | 338,969 | 177,177 | 151,959 | 25,218 | 0.875 | 41,531 | 0 / 0 | = native |
| 1 | 50 | 228,551 | 300,589 | 219,936 | 143,989 | 75,947 | 0.680 | 90,940 | 0 / 0 | = native |
| 1 | 100 | 247,224 | 281,916 | 242,969 | 64,831 | 178,138 | 0.270 | 202,891 | 0 / 0 | = native |
| 4 | 5 | 123,624 | 405,516 | 110,663 | 96,447 | 14,216 | 0.888 | 43,423 | 0 / 0 | = native |
| 4 | 10 | 152,790 | 376,350 | 141,688 | 108,096 | 33,592 | 0.787 | 77,451 | 0 / 0 | = native |
| 4 | 20 | 187,437 | 341,703 | 182,896 | 93,040 | 89,856 | 0.533 | 151,665 | 0 / 0 | = native |
| 4 | 50 | 224,401 | 304,739 | 224,401 | 0 | 224,401 | 0 | 304,739 | 0 / 0 | = native |
| 4 | 100 | 242,633 | 286,507 | 242,633 | 0 | 242,633 | 0 | 286,507 | 0 / 0 | = native |

"= native": both fvw arms have the native arm's CPU inserts, `local_chunks`
and GET at every arm. `revisit-nogate` has 0 CPU inserts and 0
`local_chunks` at every arm, GPU off and H100, as predicted. With the gate,
`local_chunks` fell 0% to 13.45%; at the arms with the gate on for at least
53% of requests, most of what remained came from requests served with the
gate on, while the tier's contents were fixed.

## The H100 CPU-tier collapse on Bailian

`experiments/cachesim-62-local-tiers` recorded that with the H100 tier on, a
5 GiB CPU tier serves almost nothing (22 against 22,751 local chunks on
conversation). It appears on Bailian:

| trace (1 instance) | CPU GiB | GPU-off native local | H100 native local | H100 native GET | H100 revisit-gate local | its GET | GET change |
|---|---|---|---|---|---|---|---|
| qwen_traceA | 5 | 32,538 | 1,116 | 157,874 | 31,205 | 156,453 | −0.90% |
| qwen_traceA | 10 | 34,920 | 28,261 | 157,874 | 34,197 | 154,360 | −2.23% |
| qwen_traceA | 20 | 37,942 | 31,316 | 157,874 | 39,493 | 150,775 | −4.50% |
| qwen_traceA | 50 | 48,504 | 44,330 | 157,873 | 61,179 | 140,048 | −11.29% |
| qwen_traceA | 100 | 73,733 | 73,733 | 134,041 | 82,183 | 124,265 | −7.29% |
| qwen_thinking | 5 | 38,919 | 1,602 | 14,742 | 2,502 | 14,698 | −0.30% |
| qwen_thinking | 10 | 50,334 | 6,903 | 14,742 | 14,742 | 14,643 | −0.67% |
| qwen_thinking | 20 | 62,003 | 21,402 | 14,742 | 39,431 | 14,305 | −2.96% |
| qwen_thinking | 50 | 73,143 | 71,231 | 14,715 | 62,255 | 13,197 | −10.32% |
| qwen_thinking | 100 | 79,198 | 79,198 | 9,768 | 79,198 | 9,768 | 0 |
| qwen_coder | 5 | 68,042 | 1,323 | 287,813 | 3,648 | 286,297 | −0.53% |
| qwen_coder | 10 | 156,536 | 9,148 | 287,812 | 8,773 | 284,338 | −1.21% |
| qwen_coder | 20 | 260,982 | 33,831 | 287,810 | 16,903 | 281,697 | −2.12% |
| qwen_coder | 50 | 332,450 | 293,907 | 287,808 | 174,742 | 265,742 | −7.67% |
| qwen_coder | 100 | 370,395 | 370,395 | 254,323 | 299,903 | 235,294 | −7.48% |
| qwen_traceB | 5 | 127,101 | 48,806 | 47,323 | 15,807 | 46,530 | −1.68% |
| qwen_traceB | 10 | 155,904 | 89,607 | 47,323 | 14,562 | 45,682 | −3.47% |
| qwen_traceB | 20 | 190,171 | 102,797 | 47,323 | 42,852 | 43,632 | −7.80% |
| qwen_traceB | 50 | 228,551 | 211,222 | 47,321 | 158,171 | 36,750 | −22.34% |
| qwen_traceB | 100 | 247,224 | 247,224 | 30,926 | 231,598 | 29,337 | −5.14% |

With one instance, native H100 GET is the same within 27 chunks from 5 to 50
GiB on all four traces: the CPU tier serves no chunk the GPU lacks until it is
larger than the GPU tier (100 GiB, 2,844 against 1,524 chunks). That is the
collapse in GET terms. In `local_chunks` it recovers earlier (`qwen_traceA`
28,261 of the GPU-off 34,920 at 10 GiB; the other three reach 88% to 97% of
the GPU-off value at 50 GiB), but GET does not move, so those hits are on
chunks the GPU holds. With four instances native H100 GET is the
same within 319 chunks from 5 to 50 GiB on every trace.

`revisit-gate` lowers H100 GET at every one-instance arm from 5 to 50 GiB, by
0.30% to 22.34%, so it partly removes the collapse at 20 and 50 GiB. At 5 GiB
it raises `local_chunks` on `qwen_traceA` from 1,116 to 31,205 but lowers GET
only 0.90%: the new hits are mostly on chunks the GPU holds. With four
instances its GET change is 0 to −6.02% (0 at every `qwen_thinking` arm).
`revisit-nogate` on H100 has at most 2,525 `local_chunks` at 5 to 20 GiB on
every trace (`results/revisit.csv`).

## What was measured and what was inferred

Measured (R1 and R2, identical; each arm run twice per run; every count exact
with a noise floor of 0 by C4): every number in the tables above and in
`results/`.

Inferred, not measured:

- Why P1 fails on `qwen_thinking` and `qwen_coder`. Reading: on these files
  most reuse is across sessions, and the first writer of a reused chunk is
  usually a first visit (CACHESIM-86: 85.82% and 82.58% of chunk hits), so
  suppressing first-visit writes removes the writes other sessions would read.
  The P3-nogate gaps (−56% to −91% on those two traces, −1% to −20% on
  `qwen_traceA`) agree with this, but no run isolates cross-session reads.
- Why P3-gate fails on `qwen_traceA` while P3-nogate holds there. The gated
  revisit arm has the gate on for fewer requests than the gated fvw arm,
  because, I infer, revisit's own lower insert rate turns the gate off more often (at the 7 failed arms, 0.267 to 0.922
  against 0.284 to 0.999); native writes in those intervals restore
  first-visit chunks. The pair differs in both rule and gate state,
  so this run cannot separate the two.
- That the `local_chunks` rise of `revisit-gate` on H100 at 5 GiB is mostly
  on GPU-held chunks rests on GET changing by under 1% while `local_chunks`
  rises 28-fold; `gpu_skip_chunks` falls by 28,668 at the same arm.
- Transfer to the paper: the paper's tier has no remote store and its
  baseline is vLLM's native offloading, not LMCache. Counting and suppressing
  step 5 inserts extends the rule. The paper's 47.17% prefill increase without
  the gate maps here to local chunks, and on GPU-off arms to remote GET
  (local + GET is constant per trace).

## Limits

- A1 only: no overlapping requests, so the allowance clearing in step 3 and
  "latest completion sets Mₛ" are not exercised.
- Sessions are reconstructed from `parent_chat_id`; the files are two-hour
  samples (CACHESIM-80, CACHESIM-86), so a session cut by the window starts
  with no mark.
- The gate's start (first request) and sample-before-request order are this
  task's choices; the paper does not specify them.
- One model and chunk size (Qwen3-8B TP 1, 256 tokens), disk off, an
  unbounded remote.
- The H100 capacity is from `capacities.py` (computed, not read from a GPU).

## Reproducing

```bash
experiments/local-tiers/run.sh DATA_DIR revisit
/usr/bin/python3 -I experiments/local-tiers/revisit_table.py
```

The stage downloads the four Qwen-Bailian files into `DATA_DIR/bailian` at the
pinned commit if absent and checks every SHA-256; it takes about 4 minutes
with 8 workers on an otherwise idle machine and exits non-zero if a control
fails.
