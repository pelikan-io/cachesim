"""Quick-demotion CPU-tier eviction (S3-FIFO, ARC) against LRU (CACHESIM-87).
Predictions: quick-demotion-predictions.md. Write-up: quick-demotion.md.
Usage:

  /usr/bin/python3 -I quick_demotion.py STAGE [DATA_DIR CACHESIM_BINARY [JOBS]]

STAGE is one of:
  tiny     control 4 on random tiny traces (no data needed)
  time     time one 5 GiB s3fifo arm on qwen_coder, GPU off
  sweep    every arm, controls 1, 2, 3 and 5, the judging table
  all      tiny, then sweep
  diag     post-hoc: chunks referenced once, request sizes (results/quick-demotion-diag.csv)

DATA_DIR holds bailian/qwen_{traceB,traceA,thinking,coder}_blksz_16.jsonl
and mooncake/conversation_trace.jsonl. Converted traces go to DATA_DIR/work,
command outputs to DATA_DIR/out-quick. Tables go to results/quick-demotion*.csv.
Fails (non-zero exit) when a control does not hold.
"""
import hashlib
import math
import multiprocessing as mp
import os
import random
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import model_quick as mq  # noqa: E402
import model_session as ms  # noqa: E402
import session_eviction as se  # noqa: E402  (convert, command_diffs, gib_chunks)

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
TRACES = ["qwen_traceB", "qwen_traceA", "qwen_thinking", "qwen_coder", "conversation"]
SESSION_TRACES = ["qwen_traceA", "qwen_thinking", "qwen_coder"]
CPU_GIB = [int(x) for x in os.environ.get("CPU_GIB", "5,10,20,50").split(",")]
GPUS = se.GPUS
POLICIES = ["lru", "s3fifo", "arc"]
ARM_LIMIT_S = 20 * 60
REP_ARM = ("qwen_thinking", "off", 5)

FIELDS = ["trace", "gpu", "cpu_gib", "cpu_chunks", "gpu_chunks", "policy",
          "requests", "chunks_in", "local_chunks", "gpu_skip_chunks", "get",
          "exists_total", "put", "cpu_inserts", "cpu_evictions", "stranded_seen",
          "cpu_overflow_requests", "cpu_seconds"]


# ------------------------------------------------------------ data

_TRACE = {}


def load(data, t):
    if t not in _TRACE:
        a, md = common.read(se.parquet_path(data, t))
        _TRACE.clear()
        _TRACE[t] = (a["chunks"], a["input_tokens"], md)
    return _TRACE[t]


# ------------------------------------------------------------ one arm

def digest(*parts):
    h = hashlib.sha256()
    for p in parts:
        h.update(repr(p).encode())
    return h.hexdigest()[:16]


def run_arm(reqs, toks, policy, gpu_chunks, cpu_chunks):
    t0 = time.process_time()
    m, outs = mq.run(reqs, toks, policy, common.CHUNK_TOKENS, gpu_chunks, cpu_chunks)
    cnt = common.replay([o[0] for o in outs], [o[1] for o in outs], [o[2] for o in outs])
    tot = dict(requests=len(outs), chunks_in=sum(map(len, reqs)),
               local_chunks=sum(o[1] for o in outs),
               gpu_skip_chunks=sum(o[2] for o in outs),
               get=cnt["get"], exists_total=cnt["exists"] + cnt["exists2"],
               put=cnt["put"], cpu_inserts=m.cpu.inserts,
               cpu_evictions=m.cpu.evictions, stranded_seen=m.stranded_seen,
               cpu_overflow_requests=m.overflow)
    tot["out_digest"] = digest(outs)
    tot["digest"] = digest(outs, sorted(tot.items()))
    tot["cpu_seconds"] = round(time.process_time() - t0, 2)
    return tot, outs


def job(args):
    data, t, gname, gib, cpu_chunks, policy, keep = args
    reqs, toks, _ = load(data, t)
    gpu_chunks = GPUS[gname] // common.CHUNK_TOKENS
    tot, outs = run_arm(reqs, toks, policy, gpu_chunks, cpu_chunks)
    row = dict(trace=t, gpu=gname, cpu_gib=gib, cpu_chunks=cpu_chunks,
               gpu_chunks=gpu_chunks, policy=policy, **tot)
    return row, (outs if keep else None)


def bound_job(args):
    data, t, gib, cap = args
    reqs, _, _ = load(data, t)
    t0 = time.process_time()
    b = ms.min_bound(reqs, cap)
    return t, gib, cap, b, round(time.process_time() - t0, 2)


# ------------------------------------------------------------ control 4

def tiny_trace(rng):
    """Prefix-structured: a few documents, each request a prefix of one,
    sometimes with a fresh suffix id."""
    n_ids = rng.randint(4, 30)
    docs = [rng.sample(range(n_ids), rng.randint(1, min(8, n_ids)))
            for _ in range(rng.randint(1, 5))]
    reqs = []
    fresh = n_ids
    for _ in range(rng.randint(5, 40)):
        d = rng.choice(docs)
        c = d[:rng.randint(1, len(d))]
        if rng.random() < 0.4:
            k = rng.randint(1, 3)
            c = c + list(range(fresh, fresh + k))
            fresh += k
        reqs.append(c)
    toks = [len(c) * 256 + rng.choice([0, 1, 100]) for c in reqs]
    return reqs, toks


class Probe:
    """Mixin counting evictions that pass a pin and dropped inserts."""

    def insert(self, c, pinned=()):
        before = (self.evictions, c in self.d)
        if pinned and len(self.d) >= self.cap:
            self.pinned_full = getattr(self, "pinned_full", 0) + 1
        super().insert(c, pinned)
        if not before[1] and c not in self.d and self.cap:
            self.dropped = getattr(self, "dropped", 0) + 1


class ProbeS3(Probe, mq.S3FifoTier):
    pass


class ProbeArc(Probe, mq.ArcTier):
    pass


def control4(n_traces=300, seed=87):
    rng = random.Random(seed)
    st = dict(runs=0, s3_eq=0, arc_eq=0, mut_s3=0, mut_arc=0, s3_promoted=0,
              s3_ghost_hit=0, arc_b1=0, arc_b2=0, pinned_full=0, dropped=0,
              with_evictions=0)
    traces = 0
    mut_s3_traces = mut_arc_traces = 0
    for _ in range(n_traces):
        reqs, toks = tiny_trace(rng)
        traces += 1
        cap = rng.randint(1, 12)
        mx = max(map(len, reqs))
        ms3 = marc = False
        for gpu in (0, rng.randint(mx, mx + 4)):
            st["runs"] += 1
            for fast, naive, key in ((ProbeS3, mq.NaiveS3Fifo, "s3_eq"),
                                     (ProbeArc, mq.NaiveArc, "arc_eq")):
                ma, oa = mq.run(reqs, toks, fast, 256, gpu, cap)
                mb, ob = mq.run(reqs, toks, naive, 256, gpu, cap)
                same = (oa == ob and ma.cpu.state() == mb.cpu.state()
                        and (ma.cpu.inserts, ma.cpu.evictions, ma.stranded_seen)
                        == (mb.cpu.inserts, mb.cpu.evictions, mb.stranded_seen))
                st[key] += same
                st["pinned_full"] += getattr(ma.cpu, "pinned_full", 0) > 0
                st["dropped"] += getattr(ma.cpu, "dropped", 0) > 0
                st["with_evictions"] += ma.cpu.evictions > 0
            # Coverage: did promotions and ghost hits happen?
            m3, _ = mq.run(reqs, toks, CovS3, 256, gpu, cap)
            st["s3_promoted"] += m3.cpu.promoted > 0
            st["s3_ghost_hit"] += m3.cpu.ghost_hit > 0
            ma, _ = mq.run(reqs, toks, CovArc, 256, gpu, cap)
            st["arc_b1"] += ma.cpu.b1 > 0
            st["arc_b2"] += ma.cpu.b2 > 0
            # Mutations against the naive references.
            mm, om = mq.run(reqs, toks, "s3fifo", 256, gpu, cap, promote_at=0)
            mn, on = mq.run(reqs, toks, mq.NaiveS3Fifo, 256, gpu, cap)
            ms3 |= om != on or mm.cpu.state() != mn.cpu.state()
            mm, om = mq.run(reqs, toks, "arc", 256, gpu, cap, unit_delta=True)
            mn, on = mq.run(reqs, toks, mq.NaiveArc, 256, gpu, cap)
            marc |= om != on or mm.cpu.state() != mn.cpu.state()
        mut_s3_traces += ms3
        mut_arc_traces += marc
    r = st["runs"]
    rows = [
        dict(control="C4", case=f"{traces} tiny traces x GPU off and on: s3fifo = naive "
             "(per request, final S/M/freq/ghost, counters)",
             expected=f"{r} of {r}", observed=f"{st['s3_eq']} of {r}", holds=st["s3_eq"] == r),
        dict(control="C4", case=f"{traces} tiny traces x GPU off and on: arc = naive "
             "(per request, final T1/T2/B1/B2/p, counters)",
             expected=f"{r} of {r}", observed=f"{st['arc_eq']} of {r}", holds=st["arc_eq"] == r),
        dict(control="C4", case="mutation: s3fifo promotes from S at freq > 0",
             expected="mismatch on >= 1 trace",
             observed=f"mismatch on {mut_s3_traces} of {traces}", holds=mut_s3_traces >= 1),
        dict(control="C4", case="mutation (added): arc with delta always 1",
             expected="mismatch on >= 1 trace",
             observed=f"mismatch on {mut_arc_traces} of {traces}", holds=mut_arc_traces >= 1),
    ]
    for k, label in (("s3_promoted", "s3fifo runs with an S-to-M promotion"),
                     ("s3_ghost_hit", "s3fifo runs with a ghost hit"),
                     ("arc_b1", "arc runs with a B1 hit"),
                     ("arc_b2", "arc runs with a B2 hit"),
                     ("pinned_full", "runs (both policies) with an insert into a full tier "
                      "while pins are held"),
                     ("dropped", "runs (both policies) with an insert dropped because "
                      "every resident chunk is pinned"),
                     ("with_evictions", "runs (both policies) with an eviction")):
        rows.append(dict(control="C4", case=f"coverage: {label}", expected="> 0",
                         observed=f"{st[k]} of {r if k.startswith(('s3', 'arc')) else 2 * r}",
                         holds=st[k] > 0))
    return rows


class CovS3(mq.S3FifoTier):
    def __init__(self, cap):
        super().__init__(cap)
        self.promoted = self.ghost_hit = 0

    def _evict_s(self, pinned):
        m = len(self.M)
        out = super()._evict_s(pinned)
        self.promoted += len(self.M) - m
        return out

    def insert(self, c, pinned=()):
        g = c in self.ghost
        before = self.inserts
        super().insert(c, pinned)
        self.ghost_hit += g and self.inserts > before


class CovArc(mq.ArcTier):
    def __init__(self, cap):
        super().__init__(cap)
        self.b1 = self.b2 = 0

    def insert(self, c, pinned=()):
        in1, in2 = c in self.B1, c in self.B2
        before = self.inserts
        super().insert(c, pinned)
        if self.inserts > before:
            self.b1 += in1
            self.b2 += in2


def control_hand():
    """Hand-worked cases (C6, an addition)."""
    rows = []

    def chk(case, got, want):
        rows.append(dict(control="C6", case=case, expected=repr(want),
                         observed=repr(got), holds=got == want))

    # S3-FIFO, C = 10: S target 1, ghost 9.
    t = mq.S3FifoTier(10)
    for x in range(10):
        t.insert(x)
    chk("s3fifo C=10: first 10 inserts all in S", (len(t.S), len(t.M)), (10, 0))
    t.touch(0)
    t.touch(0)
    t.touch(1)
    t.insert(10)   # S >= 1: evict from S; 0 has freq 2 -> M; 1 has freq 1 -> evicted
    chk("s3fifo: freq 2 promoted to M, freq 1 evicted to ghost",
        (list(t.M), 1 in t.d, list(t.ghost)), ([0], False, [1]))
    t.insert(1)    # ghost hit -> M
    chk("s3fifo: ghost id reinserted into M with freq 0",
        (list(t.M), t.freq[1], 1 in t.ghost), ([0, 1], 0, False))
    t2 = mq.S3FifoTier(3)
    for x in range(3):
        t2.insert(x)
    t2.touch(0); t2.touch(0); t2.touch(1); t2.touch(1)
    t2.insert(3, pinned={2})  # S: 0 -> M, 1 -> M, 2 pinned: S has no evictable; M: 0 freq0 evicted
    chk("s3fifo: S exhausted by promotions and a pin, evict from M (no ghost)",
        (list(t2.S), list(t2.M), list(t2.ghost)), ([2, 3], [1], []))
    t3 = mq.S3FifoTier(2)
    t3.insert(0); t3.insert(1)
    t3.insert(2, pinned={0, 1})
    chk("s3fifo: every resident pinned, insert dropped, no state change",
        t3.state(), ((0, 1), (), ((0, 0), (1, 0)), ()))
    # ARC, c = 2.
    a = mq.ArcTier(2)
    a.insert(0); a.insert(1)
    a.insert(2)  # Case IV.A: |L1| = 2 = c, |T1| = c: delete LRU of T1 (0), no ghost
    chk("arc: case IV.A with |T1| = c drops LRU of T1, no ghost", a.state(),
        ((1, 2), (), (), (), 0.0))
    a.touch(1)   # T2 = [1]
    a.insert(3)  # IV.B? |L1| = 1 < 2, total 2 >= 2: REPLACE: |T1| = 1 > p = 0 -> T1 LRU (2) to B1
    chk("arc: case IV.B REPLACE moves T1's LRU to B1", a.state(),
        ((3,), (1,), (2,), (), 0.0))
    a.insert(2)  # Case II: p = 1; REPLACE: |T1| = 1 > 1? no -> T2 LRU (1) to B2
    chk("arc: case II raises p by 1 and REPLACE takes T2", a.state(),
        ((3,), (2,), (), (1,), 1.0))
    return rows


# ------------------------------------------------------------ stages

def stage_time(data, bin_):
    t = "qwen_coder"
    se.convert(data, bin_, t)
    reqs, toks, _ = load(data, t)
    tot, _ = run_arm(reqs, toks, "s3fifo", 0, se.gib_chunks(5))
    print(f"time: {t} gpu off 5 GiB s3fifo: {tot['cpu_seconds']} s CPU, "
          f"local {tot['local_chunks']}, evictions {tot['cpu_evictions']}", file=sys.stderr)
    tot, _ = run_arm(reqs, toks, "arc", 0, se.gib_chunks(5))
    print(f"time: {t} gpu off 5 GiB arc: {tot['cpu_seconds']} s CPU", file=sys.stderr)


def gain(x, base):
    if base == 0:
        return math.inf if x > 0 else 0.0
    return (x - base) / base


def stage_sweep(data, bin_, jobs_n):
    out_dir = os.path.join(data, "out-quick")
    os.makedirs(out_dir, exist_ok=True)
    meta, distinct = {}, {}
    for t in TRACES:
        p = se.convert(data, bin_, t)
        a, md = common.read(p)
        s = set()
        for c in a["chunks"]:
            s.update(c)
        distinct[t] = len(s)
        meta[t] = md

    jobs = []
    for t in TRACES:
        for g in GPUS:
            for gib in CPU_GIB:
                for pol in POLICIES:
                    jobs.append((data, t, g, gib, se.gib_chunks(gib), pol, pol == "lru"))
            for pol in POLICIES:      # control 1
                jobs.append((data, t, g, "no-evict", distinct[t], pol, False))
    for pol in POLICIES[1:]:          # control 3
        jobs.append((data, REP_ARM[0], REP_ARM[1], f"{REP_ARM[2]}-repeat",
                     se.gib_chunks(REP_ARM[2]), pol, False))
    jobs.sort(key=lambda j: (j[1], str(j[3]), j[2], j[5]))

    rows = []
    ctx = mp.get_context("spawn")
    with ctx.Pool(jobs_n) as pool:
        bounds = pool.map_async(bound_job, [(data, t, gib, se.gib_chunks(gib))
                                            for t in TRACES for gib in CPU_GIB])
        for row, outs in pool.imap_unordered(job, jobs, chunksize=1):
            if row["cpu_seconds"] > ARM_LIMIT_S:
                pool.terminate()
                sys.exit(f"arm over 20 minutes: {row}")
            if outs is not None:
                name = f"{row['trace']}-{row['gpu']}-{row['cpu_gib']}.parquet"
                row["command_diffs"] = se.command_diffs(
                    bin_, se.parquet_path(data, row["trace"]), os.path.join(out_dir, name),
                    row["gpu"], row["cpu_chunks"], outs, row["cpu_overflow_requests"])
            else:
                row["command_diffs"] = ""
            print(row["trace"], row["gpu"], row["cpu_gib"], row["policy"],
                  "local", row["local_chunks"], "GET", row["get"],
                  f"{row['cpu_seconds']} s", file=sys.stderr, flush=True)
            rows.append(row)
        bounds = bounds.get()
    bmap = {(t, gib): b for t, gib, cap, b, _ in bounds}
    bound_secs = sum(s for *_, s in bounds)

    by = {(r["trace"], r["gpu"], r["cpu_gib"], r["policy"]): r for r in rows}
    main_rows = [r for r in rows if r["cpu_gib"] in CPU_GIB]
    tk = {t: i for i, t in enumerate(TRACES)}
    gk = {g: i for i, g in enumerate(GPUS)}
    main_rows.sort(key=lambda r: (tk[r["trace"]], gk[r["gpu"]], CPU_GIB.index(r["cpu_gib"]),
                                  POLICIES.index(r["policy"])))
    for r in main_rows:
        b = bmap[(r["trace"], r["cpu_gib"])]
        lru = by[(r["trace"], r["gpu"], r["cpu_gib"], "lru")]
        gap = b - lru["local_chunks"]
        r["min_bound"] = b if r["gpu"] == "off" else ""
        r["gap_share"] = (round((r["local_chunks"] - lru["local_chunks"]) / gap, 6)
                          if r["gpu"] == "off" and gap else "")
        r["local_vs_lru"] = r["local_chunks"] - lru["local_chunks"]
        g = gain(r["local_chunks"], lru["local_chunks"])
        r["gain_vs_lru"] = g if math.isinf(g) else round(g, 6)
        r["get_vs_lru"] = r["get"] - lru["get"]
    common.write_csv(os.path.join(RESULTS, "quick-demotion.csv"), main_rows,
                     FIELDS + ["local_vs_lru", "gain_vs_lru", "get_vs_lru", "min_bound",
                               "gap_share", "digest", "command_diffs"])

    ctl = []
    all_ok = True

    def add(control, case, expected, observed, holds):
        nonlocal all_ok
        all_ok &= bool(holds)
        ctl.append(dict(control=control, case=case, expected=expected,
                        observed=observed, holds=bool(holds)))

    for t in TRACES:
        for g in GPUS:
            rs = [by[(t, g, "no-evict", p)] for p in POLICIES]
            add("C1", f"{t} gpu {g} cpu {rs[0]['cpu_chunks']} chunks (distinct count)",
                "0 evictions; 3 policies identical per request",
                "evictions " + "/".join(str(r["cpu_evictions"]) for r in rs)
                + "; output digests " + "/".join(r["out_digest"] for r in rs),
                all(r["cpu_evictions"] == 0 for r in rs)
                and len({r["out_digest"] for r in rs}) == 1)
    lr = [r for r in main_rows if r["policy"] == "lru"]
    bad = [r for r in lr if r["command_diffs"]]
    add("C2", f"{len(lr)} lru arms against cachesim kv tiers",
        "0 differing requests and footer",
        f"{sum(r['command_diffs'] for r in lr)} differences in {len(bad)} arms", not bad)
    for pol in POLICIES[1:]:
        a = by[(REP_ARM[0], REP_ARM[1], REP_ARM[2], pol)]
        b = by[(REP_ARM[0], REP_ARM[1], f"{REP_ARM[2]}-repeat", pol)]
        add("C3", f"{REP_ARM[0]} gpu {REP_ARM[1]} {REP_ARM[2]} GiB {pol} run twice",
            "identical digest", f"{a['digest']} / {b['digest']}", a["digest"] == b["digest"])
    off = [r for r in main_rows if r["gpu"] == "off"]
    over = [r for r in off if r["local_chunks"] > r["min_bound"]]
    add("C5", f"{len(off)} GPU-off arms: local_chunks <= min-bound",
        "0 arms above the bound", f"{len(over)} arms above", not over)
    # Added: the bound recomputed here equals CACHESIM-78's recorded one.
    old = {(r["trace"], int(r["cpu_gib"])): int(r["min_bound"])
           for r in se.common_read_csv(os.path.join(RESULTS, "session-eviction-judge.csv"))}
    for (t, gib), b in sorted(old.items()):
        if (t, gib) in bmap:
            add("C5", f"{t} {gib} GiB min-bound against CACHESIM-78 (added)",
                str(b), str(bmap[(t, gib)]), b == bmap[(t, gib)])
    cpath = os.path.join(RESULTS, "quick-demotion-controls.csv")
    keep = []
    if os.path.exists(cpath):
        keep = [r for r in se.common_read_csv(cpath) if r["control"] in ("C4", "C6")]
    common.write_csv(cpath, keep + ctl, ["control", "case", "expected", "observed", "holds"])

    # Judging.
    jrows = []
    for t in TRACES:
        for gib in CPU_GIB:
            lru = by[(t, "off", gib, "lru")]
            b = bmap[(t, gib)]
            gap = b - lru["local_chunks"]
            cnt = gap >= 0.01 * lru["local_chunks"] and gap >= 0.001 * lru["chunks_in"]
            s3 = by[(t, "off", gib, "s3fifo")]["local_chunks"]
            ar = by[(t, "off", gib, "arc")]["local_chunks"]
            jrows.append(dict(trace=t, cpu_gib=gib, chunks_in=lru["chunks_in"],
                              lru=lru["local_chunks"], s3fifo=s3, arc=ar, min_bound=b,
                              gap=gap, counted=cnt,
                              s3fifo_gain=round(gain(s3, lru["local_chunks"]), 6),
                              arc_gain=round(gain(ar, lru["local_chunks"]), 6)))
    J = {(r["trace"], r["cpu_gib"]): r for r in jrows}
    verdicts = []
    tb = J[("qwen_traceB", 5)]
    if not tb["counted"]:
        v = "untested"
    elif tb["s3fifo_gain"] >= 0.05:
        v = "held"
    elif tb["s3fifo_gain"] <= 0:
        v = "refuted"
    else:
        v = "inconclusive"
    verdicts.append(dict(prediction="P1", trace="qwen_traceB",
                         detail=f"5 GiB gain {tb['s3fifo_gain']}, counted {tb['counted']}",
                         verdict=v))
    for t in TRACES:
        a5, a50 = J[(t, 5)], J[(t, max(CPU_GIB))]
        if not a5["counted"] or a5["s3fifo_gain"] <= 0:
            v = "untested"
        else:
            v = "held" if a50["s3fifo_gain"] < a5["s3fifo_gain"] else "refuted"
        verdicts.append(dict(prediction="P2", trace=t,
                             detail=f"5 GiB gain {a5['s3fifo_gain']} (counted {a5['counted']}),"
                             f" {max(CPU_GIB)} GiB gain {a50['s3fifo_gain']}", verdict=v))
    sess = [J[(t, 5)] for t in SESSION_TRACES if J[(t, 5)]["counted"]]
    if not tb["counted"] or not sess:
        v = "untested"
    else:
        v = "held" if all(tb["s3fifo_gain"] > r["s3fifo_gain"] for r in sess) else "refuted"
    verdicts.append(dict(prediction="P3", trace="qwen_traceB vs session traces",
                         detail=f"traceB {tb['s3fifo_gain']}; " + ", ".join(
                             f"{r['trace']} {r['s3fifo_gain']}" for r in sess),
                         verdict=v))
    common.write_csv(os.path.join(RESULTS, "quick-demotion-judge.csv"), jrows, list(jrows[0]))
    common.write_csv(os.path.join(RESULTS, "quick-demotion-verdicts.csv"), verdicts,
                     list(verdicts[0]))
    srows = [dict(trace=t, requests=meta[t].get("kvtrace.requests", ""),
                  chunks_in=by[(t, "off", CPU_GIB[0], "lru")]["chunks_in"],
                  distinct_chunks=distinct[t],
                  source_sha256=meta[t].get("kvtrace.source.sha256", ""))
             for t in TRACES]
    common.write_csv(os.path.join(RESULTS, "quick-demotion-inputs.csv"), srows, list(srows[0]))
    secs = sum(r["cpu_seconds"] for r in rows) + bound_secs
    print(f"CPU seconds in arms and bounds: {secs:.0f}", file=sys.stderr)
    for v in verdicts:
        print(v, file=sys.stderr)
    for c in ctl:
        if not c["holds"]:
            print("CONTROL FAILS", c, file=sys.stderr)
    if not all_ok:
        sys.exit("a control does not hold")
    print("controls 1, 2, 3, 5 hold", file=sys.stderr)


def stage_diag(data):
    """Post-hoc, added after the sweep: chunk reference counts and request
    sizes per trace."""
    from collections import Counter
    rows = []
    for t in TRACES:
        a, _ = common.read(se.parquet_path(data, t))
        cnt = Counter(x for c in a["chunks"] for x in c)
        once = sum(1 for v in cnt.values() if v == 1)
        refs = sum(cnt.values())
        L = sorted(map(len, a["chunks"]))
        n = len(L)
        rows.append(dict(trace=t, distinct_chunks=len(cnt), chunks_referenced_once=once,
                         once_share_of_distinct=round(once / len(cnt), 4),
                         once_share_of_references=round(once / refs, 4),
                         request_chunks_p50=L[n // 2], request_chunks_p99=L[int(n * 0.99)],
                         request_chunks_max=L[-1],
                         requests_over_142_chunks=sum(x > 142 for x in L)))
    common.write_csv(os.path.join(RESULTS, "quick-demotion-diag.csv"), rows, list(rows[0]))
    for r in rows:
        print(r, file=sys.stderr)


def stage_tiny():
    rows = control4() + control_hand()
    common.write_csv(os.path.join(RESULTS, "quick-demotion-controls.csv"), rows,
                     ["control", "case", "expected", "observed", "holds"])
    for r in rows:
        print(r, file=sys.stderr)
    if any(not r["holds"] for r in rows):
        sys.exit("a control does not hold")


def main():
    stage = sys.argv[1]
    if stage == "tiny":
        stage_tiny()
        return
    data, bin_ = sys.argv[2], sys.argv[3]
    jobs_n = int(sys.argv[4]) if len(sys.argv) > 4 else 4
    if stage == "diag":
        stage_diag(data)
    elif stage == "time":
        stage_time(data, bin_)
    elif stage == "sweep":
        stage_sweep(data, bin_, jobs_n)
    elif stage == "all":
        stage_tiny()
        stage_sweep(data, bin_, jobs_n)
    else:
        sys.exit(f"unknown stage {stage}")


if __name__ == "__main__":
    main()
