"""CPU-tier eviction by session next arrival against LRU, with an offline
bound (CACHESIM-78). Predictions: session-eviction-predictions.md.
Write-up: session-eviction.md. Usage:

  /usr/bin/python3 -I session_eviction.py STAGE DATA_DIR CACHESIM_BINARY [JOBS]

STAGE is one of:
  tiny     control 5 on random tiny traces (no data needed)
  time     time one 5 GiB session-ewma arm and one 5 GiB wa arm on qwen_coder
  sweep    every arm, controls 1 to 4, the judging table
  all      tiny, then sweep

DATA_DIR holds bailian/qwen_{traceA,thinking,coder}_blksz_16.jsonl and
mooncake/conversation_trace.jsonl. Converted traces go to DATA_DIR/work,
command outputs to DATA_DIR/out-session. Tables go to
results/session-eviction*.csv. Fails (non-zero exit) when a control does
not hold.
"""
import hashlib
import json
import multiprocessing as mp
import os
import random
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import capacities  # noqa: E402
import model_session as ms  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
MODEL_CONFIG = os.path.join(HERE, "..", "..", "crates", "kvtrace", "tests",
                            "fixtures", "models", "qwen3-8b.json")
GEOM = ["--model-config", MODEL_CONFIG, "--model-name", "Qwen/Qwen3-8B", "--tp", "1"]
TRACES = ["qwen_traceA", "qwen_thinking", "qwen_coder"]
CPU_GIB = [int(x) for x in os.environ.get("CPU_GIB", "5,10,20,50").split(",")]
GPUS = {"off": 0, "h100": capacities.tokens(dict(capacities.GPUS)["h100"])}
POLICIES = ["lru", "belady", "session-ewma", "session-oracle", "wa"]
ARM_LIMIT_S = 20 * 60

FIELDS = ["trace", "gpu", "cpu_gib", "cpu_chunks", "gpu_chunks", "policy",
          "requests", "chunks_in", "local_chunks", "gpu_skip_chunks", "get",
          "exists_total", "put", "cpu_inserts", "cpu_evictions",
          "cpu_overflow_requests", "cpu_seconds", "digest", "command_diffs"]


def gib_chunks(gib):
    return gib * common.GIB // common.CHUNK_BYTES


# ------------------------------------------------------------ data

def jsonl_path(data, t):
    if t == "conversation":
        return os.path.join(data, "mooncake", "conversation_trace.jsonl")
    return os.path.join(data, "bailian", f"{t}_blksz_16.jsonl")


def parquet_path(data, t):
    return os.path.join(data, "work", f"{t}.parquet")


def convert(data, bin_, t):
    p = parquet_path(data, t)
    if not os.path.exists(p):
        os.makedirs(os.path.dirname(p), exist_ok=True)
        fmt = "mooncake" if t == "conversation" else "bailian"
        subprocess.run([bin_, "convert", "-f", fmt, "--chunk-tokens", "256",
                        "-i", jsonl_path(data, t), "-o", p],
                       check=True, capture_output=True)
    return p


def categories(path):
    """`type` + "_" + `turn` of each non-empty line, indexed by req_id."""
    out = []
    with open(path) as f:
        for line in f:
            if not line.strip():
                continue
            o = json.loads(line)
            out.append(f"{o['type']}_{o['turn']}")
    return out


_TRACE = {}


def load(data, t):
    if t not in _TRACE:
        a, md = common.read(parquet_path(data, t))
        cat = None if t == "conversation" else categories(jsonl_path(data, t))
        if cat is not None:
            assert len(cat) == len(a["req_id"])
            assert a["req_id"] == list(range(len(cat)))
        _TRACE.clear()
        _TRACE[t] = (ms.Trace(a["chunks"], a["input_tokens"], a["session_id"],
                              a["timestamp"], cat), md)
    return _TRACE[t]


# ------------------------------------------------------------ one arm

def run_arm(trace, policy, gpu_chunks, cpu_chunks):
    t0 = time.process_time()
    m, outs = ms.run(trace, policy, common.CHUNK_TOKENS, gpu_chunks, cpu_chunks)
    cnt = common.replay([o[0] for o in outs], [o[1] for o in outs], [o[2] for o in outs])
    tot = dict(requests=len(outs), chunks_in=sum(map(len, trace.reqs)),
               local_chunks=sum(o[1] for o in outs),
               gpu_skip_chunks=sum(o[2] for o in outs),
               get=cnt["get"], exists_total=cnt["exists"] + cnt["exists2"],
               put=cnt["put"], cpu_inserts=m.tier.inserts,
               cpu_evictions=m.tier.evictions, cpu_overflow_requests=m.overflow)
    tot["digest"] = digest(outs, tot)
    tot["cpu_seconds"] = round(time.process_time() - t0, 2)
    return tot, outs


def digest(outs, tot):
    h = hashlib.sha256()
    for o in outs:
        h.update(repr(o).encode())
    h.update(repr(sorted(tot.items())).encode())
    return h.hexdigest()[:16]


def out_digest(outs):
    h = hashlib.sha256()
    for o in outs:
        h.update(repr(o).encode())
    return h.hexdigest()[:16]


def job(args):
    data, t, gname, gib, cpu_chunks, policy, keep = args
    trace, _ = load(data, t)
    gpu_chunks = GPUS[gname] // common.CHUNK_TOKENS
    tot, outs = run_arm(trace, policy, gpu_chunks, cpu_chunks)
    row = dict(trace=t, gpu=gname, cpu_gib=gib, cpu_chunks=cpu_chunks,
               gpu_chunks=gpu_chunks, policy=policy, **tot)
    row["out_digest"] = out_digest(outs)
    return row, (outs if keep else None)


def bound_job(args):
    data, t, gib, cap = args
    trace, _ = load(data, t)
    t0 = time.process_time()
    b = ms.min_bound(trace.reqs, cap)
    return t, gib, cap, b, round(time.process_time() - t0, 2)


def command_diffs(bin_, path, out, gname, cpu_chunks, outs, overflow):
    """Control 3: the command's output against the model, request by request."""
    if os.path.exists(out):
        os.remove(out)
    argv = [bin_, "kv", "tiers", "-i", path, "-o", out,
            "--gpu-capacity-tokens", str(GPUS[gname]),
            "--cpu-bytes", str(cpu_chunks * common.CHUNK_BYTES), "--disk-bytes", "0",
            "--instances", "1", "--router", "round-robin", "--router-seed", "0"] + GEOM
    p = subprocess.run(argv, capture_output=True, text=True)
    if p.returncode:
        sys.exit(f"command failed: {' '.join(argv)}\n{p.stderr}")
    b, md = common.read(out)
    diffs = 0
    if len(b["chunks"]) != len(outs):
        diffs += 1
    for i, o in enumerate(outs[:len(b["chunks"])]):
        got = (b["chunks"][i], b["local_chunks"][i], b["gpu_skip_chunks"][i], b["instance"][i])
        if got != tuple(o):
            diffs += 1
    if md.get("kvtrace.filter.cpu_overflow_requests") != str(overflow):
        diffs += 1
    os.remove(out)
    return diffs


# ------------------------------------------------------------ control 5

def exhaustive_replay(reqs, cap):
    """Most resident references over every evict/bypass choice on the
    serialized replay."""
    seq = [x for c in reqs for x in c]
    memo = {}

    def go(p, cache):
        if p == len(seq):
            return 0
        k = (p, cache)
        if k in memo:
            return memo[k]
        x = seq[p]
        if x in cache:
            v = 1 + go(p + 1, cache)
        else:
            v = go(p + 1, cache)                      # bypass
            if len(cache) < cap:
                v = max(v, go(p + 1, cache | {x}))
            elif cap:
                for y in cache:
                    v = max(v, go(p + 1, (cache - {y}) | {x}))
        memo[k] = v
        return v

    return go(0, frozenset())


class Chooser(ms.Lru):
    """Victim = the evictable chunk at index choices[k] (dict order) at the
    k-th eviction; 0 past the end. Records the option count at each."""

    name = "chooser"

    def __init__(self, ctx, choices=()):
        super().__init__(ctx)
        self.choices = list(choices)
        self.counts = []

    def victim(self, pinned):
        opts = [x for x in self.x.tier.d if x not in pinned]
        if not opts:
            return None
        k = len(self.counts)
        self.counts.append(len(opts))
        return opts[self.choices[k] if k < len(self.choices) else 0]


def best_model_local(trace, gpu, cpu):
    """Best local_chunks over every sequence of eviction choices."""
    best = [-1]

    def explore(prefix):
        m, outs = ms.run(trace, Chooser, common.CHUNK_TOKENS, gpu, cpu, choices=prefix)
        best[0] = max(best[0], sum(o[1] for o in outs))
        dec = [prefix[i] if i < len(prefix) else 0 for i in range(len(m.pol.counts))]
        for d in range(len(prefix), len(dec)):
            for alt in range(1, m.pol.counts[d]):
                explore(dec[:d] + [alt])

    explore([])
    return best[0]


def tiny_trace(rng):
    n = rng.randint(3, 7)
    ids = list(range(rng.randint(3, 6)))
    reqs = []
    prefixy = rng.random() < 0.5
    docs = [rng.sample(ids, rng.randint(1, min(4, len(ids)))) for _ in range(2)]
    for _ in range(n):
        if prefixy:
            d = rng.choice(docs)
            c = d[:rng.randint(1, len(d))]
            if rng.random() < 0.3:
                extra = [x for x in ids if x not in c]
                if extra:
                    c = c + [rng.choice(extra)]
        else:
            c = rng.sample(ids, rng.randint(1, min(3, len(ids))))
        reqs.append(c)
    ts, t = [], 0
    for _ in range(n):
        t += rng.choice([0, 0.5, 1, 3, 10, 20]) * ms.NS
        ts.append(int(t))
    sess = [rng.choice([None, 0, 1, 2]) for _ in range(n)]
    toks = [len(c) * 256 + rng.choice([0, 1, 100]) for c in reqs]
    cat = [rng.choice(["a_1", "b_1", "a_2"]) for _ in range(n)]
    return ms.Trace(reqs, toks, sess, ts, cat)


def control5(n_traces=200, seed=78):
    rng = random.Random(seed)
    stats = dict(traces=0, bound_eq_exhaustive=0, bound_ge_model_off=0,
                 bound_ge_model_on=0, belady_eq_naive=0,
                 mut_belady_mismatch=0, mut_bound_mismatch=0,
                 with_evictions=0, bound_minus_lru_pos=0, session_eq_naive=0)
    for _ in range(n_traces):
        tr = tiny_trace(rng)
        cap = rng.randint(1, 3)
        # The GPU tier must hold the longest request (kv tiers refuses less).
        mx = max(map(len, tr.reqs))
        gpu = rng.randint(mx, mx + 2)
        stats["traces"] += 1
        b = ms.min_bound(tr.reqs, cap)
        ex = exhaustive_replay(tr.reqs, cap)
        stats["bound_eq_exhaustive"] += b == ex
        stats["mut_bound_mismatch"] += ms.min_bound(tr.reqs, cap, shift=1) != ex
        off = best_model_local(tr, 0, cap)
        on = best_model_local(tr, gpu, cap)
        stats["bound_ge_model_off"] += b >= off
        stats["bound_ge_model_on"] += b >= on
        ok = True
        mut_differs = False
        for g in (0, gpu):
            m1, o1 = ms.run(tr, "belady", common.CHUNK_TOKENS, g, cap)
            m2, o2 = ms.run(tr, ms.NaiveBelady, common.CHUNK_TOKENS, g, cap)
            m3, o3 = ms.run(tr, ms.Belady, common.CHUNK_TOKENS, g, cap, shift=1)
            ok &= o1 == o2 and m1.tier.d == m2.tier.d
            mut_differs |= o3 != o2 or list(m3.tier.d) != list(m2.tier.d)
            stats["with_evictions"] += m1.tier.evictions > 0
        for g in (0, gpu):
            for fast, slow in ((ms.SessionEwma, ms.NaiveSessionEwma),
                               (ms.SessionOracle, ms.NaiveSessionOracle)):
                ma, oa = ms.run(tr, fast, common.CHUNK_TOKENS, g, cap)
                mb, ob = ms.run(tr, slow, common.CHUNK_TOKENS, g, cap)
                stats["session_eq_naive"] += oa == ob and list(ma.tier.d) == list(mb.tier.d)
        ml, ol = ms.run(tr, "lru", common.CHUNK_TOKENS, 0, cap)
        stats["bound_minus_lru_pos"] += b > sum(o[1] for o in ol)
        stats["belady_eq_naive"] += ok
        stats["mut_belady_mismatch"] += mut_differs
    n = stats["traces"]
    rows = [
        dict(control="C5", case=f"{n} tiny traces: min-bound = exhaustive replay",
             expected=f"{n} of {n}", observed=f"{stats['bound_eq_exhaustive']} of {n}",
             holds=stats["bound_eq_exhaustive"] == n),
        dict(control="C5", case="min-bound >= best model local_chunks, GPU off",
             expected=f"{n} of {n}", observed=f"{stats['bound_ge_model_off']} of {n}",
             holds=stats["bound_ge_model_off"] == n),
        dict(control="C5", case="min-bound >= best model local_chunks, GPU on",
             expected=f"{n} of {n}", observed=f"{stats['bound_ge_model_on']} of {n}",
             holds=stats["bound_ge_model_on"] == n),
        dict(control="C5", case="belady = naive rescan, request by request, GPU off and on",
             expected=f"{n} of {n}", observed=f"{stats['belady_eq_naive']} of {n}",
             holds=stats["belady_eq_naive"] == n),
        dict(control="C5", case="session-ewma and session-oracle (heap) = key rescan at "
             "every eviction, GPU off and on (an addition)",
             expected=f"{4 * n} of {4 * n}", observed=f"{stats['session_eq_naive']} of {4 * n}",
             holds=stats["session_eq_naive"] == 4 * n),
        dict(control="C5", case="mutation: belady next request searched from i+2",
             expected="mismatch on >= 1 trace",
             observed=f"mismatch on {stats['mut_belady_mismatch']} of {n}",
             holds=stats["mut_belady_mismatch"] >= 1),
        dict(control="C5", case="mutation: min-bound next use searched from p+2",
             expected="mismatch on >= 1 trace",
             observed=f"mismatch on {stats['mut_bound_mismatch']} of {n}",
             holds=stats["mut_bound_mismatch"] >= 1),
        dict(control="C5", case="coverage: belady runs with an eviction (of 2 per trace)",
             expected="> 0", observed=str(stats["with_evictions"]),
             holds=stats["with_evictions"] > 0),
        dict(control="C5", case="coverage: traces with min-bound > lru local_chunks",
             expected="> 0", observed=str(stats["bound_minus_lru_pos"]),
             holds=stats["bound_minus_lru_pos"] > 0),
    ]
    return rows


def control_hand():
    """Hand-worked checks of the session bucket rule and the EWMA (C6, an
    addition to the task's controls)."""
    rows = []

    def chk(case, got, want):
        rows.append(dict(control="C6", case=case, expected=repr(want),
                         observed=repr(got), holds=got == want))

    chk("no active owner", ms.bucket_key(None, 0, 7), (-1, 0, 7))
    chk("two active owners", ms.bucket_key(0.1, 2, 7), (100, 0, 7))
    chk("ETA unknown", ms.bucket_key(None, 1, 7), (1, 0, 7))
    chk("ETA 12.0 s", ms.bucket_key(12.0, 1, 7), (2, -120, 7))
    chk("ETA 11.96 s", ms.bucket_key(11.96, 1, 7), (3, -120, 7))
    chk("ETA 4.0 s", ms.bucket_key(4.0, 1, 7), (3, -40, 7))
    chk("ETA 1.19 s", ms.bucket_key(1.19, 1, 7), (5, -12, 7))
    chk("ETA 1.2 s", ms.bucket_key(1.2, 1, 7), (4, -12, 7))
    # EWMA: session 0 at 0, 10, 14 s; session 1 at 20 s.
    S = ms.NS
    tr = ms.Trace([[1], [1], [1], [2]], [512] * 4, [0, 0, 0, 1],
                  [0, 10 * S, 14 * S, 20 * S], None)
    m = ms.Session(tr, "session-ewma", 256, 0, 4)
    pol = m.pol
    m.serve([1], 512, 0, 0, 0)
    pol.now = 0
    chk("no gap anywhere: active, ETA unknown", pol.status(0), (True, None))
    m.serve([1], 512, 0, 10 * S, 1)
    m.serve([1], 512, 0, 14 * S, 2)
    want_e = 0.3 * 4 + 0.7 * 10
    chk("session EWMA after gaps 10 s, 4 s", pol.ewma[0], want_e)
    chk("global EWMA after gaps 10 s, 4 s", pol.g, want_e)
    m.serve([2], 512, 1, 20 * S, 3)
    chk("session 0 at 20 s: active, ETA = 8.2 - 6", pol.status(0)[0], True)
    chk("session 0 ETA", round(pol.status(0)[1], 9), round(want_e - 6, 9))
    chk("session 1, no own gap: global estimate, ETA 8.2", pol.status(1),
        (True, want_e))
    pol.now = 14 * S + int(2 * want_e * S) + S // 1000
    chk("session 0 past 2 x estimate: inactive", pol.status(0), (False, None))
    return rows


# ------------------------------------------------------------ stages

def stage_time(data, bin_):
    t = "qwen_coder"
    convert(data, bin_, t)
    trace, _ = load(data, t)
    out = []
    for pol in ("session-ewma", "wa"):
        tot, _ = run_arm(trace, pol, 0, gib_chunks(5))
        out.append((pol, tot["cpu_seconds"], tot["local_chunks"], tot["cpu_evictions"]))
        print(f"time: {t} gpu off 5 GiB {pol}: {tot['cpu_seconds']} s CPU, "
              f"local {tot['local_chunks']}, evictions {tot['cpu_evictions']}",
              file=sys.stderr)
    return out


def stage_sweep(data, bin_, jobs_n):
    out_dir = os.path.join(data, "out-session")
    os.makedirs(out_dir, exist_ok=True)
    meta, distinct = {}, {}
    for t in TRACES + ["conversation"]:
        p = convert(data, bin_, t)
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
                    jobs.append((data, t, g, gib, gib_chunks(gib), pol, pol == "lru"))
            for pol in POLICIES:      # control 2
                jobs.append((data, t, g, "no-evict", distinct[t], pol, False))
    # control 1
    for g, gib in (("off", 5), ("off", 50), ("h100", 5)):
        for pol in ("lru", "session-ewma", "session-oracle"):
            jobs.append((data, "conversation", g, gib, gib_chunks(gib), pol, False))
    # control 4: repeats
    rep_arm = ("qwen_thinking", "off", 5)
    for pol in POLICIES[1:]:
        jobs.append((data, rep_arm[0], rep_arm[1], f"{rep_arm[2]}-repeat",
                     gib_chunks(rep_arm[2]), pol, False))
    # Sort so a pool worker keeps one trace loaded.
    jobs.sort(key=lambda j: (j[1], str(j[3]), j[2], j[5]))

    rows = []
    ctx = mp.get_context("spawn")
    with ctx.Pool(jobs_n) as pool:
        bounds = pool.map_async(bound_job, [(data, t, gib, gib_chunks(gib))
                                            for t in TRACES for gib in CPU_GIB]
                                + [(data, rep_arm[0], f"{rep_arm[2]}-repeat",
                                    gib_chunks(rep_arm[2]))])
        for row, outs in pool.imap_unordered(job, jobs, chunksize=1):
            if row["cpu_seconds"] > ARM_LIMIT_S:
                pool.terminate()
                sys.exit(f"arm over 20 minutes: {row}")
            if outs is not None:
                name = f"{row['trace']}-{row['gpu']}-{row['cpu_gib']}.parquet"
                row["command_diffs"] = command_diffs(
                    bin_, parquet_path(data, row["trace"]), os.path.join(out_dir, name),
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

    main_rows = [r for r in rows if r["trace"] in TRACES and r["cpu_gib"] in CPU_GIB]
    tk = {t: i for i, t in enumerate(TRACES)}
    gk = {g: i for i, g in enumerate(GPUS)}
    main_rows.sort(key=lambda r: (tk[r["trace"]], gk[r["gpu"]], CPU_GIB.index(r["cpu_gib"]),
                                  POLICIES.index(r["policy"])))
    by = {(r["trace"], r["gpu"], r["cpu_gib"], r["policy"]): r for r in rows}
    for r in main_rows:
        b = bmap[(r["trace"], r["cpu_gib"])]
        lru = by[(r["trace"], r["gpu"], r["cpu_gib"], "lru")]
        gap = b - lru["local_chunks"]
        r["min_bound"] = b if r["gpu"] == "off" else ""
        r["gap_share"] = (round((r["local_chunks"] - lru["local_chunks"]) / gap, 6)
                          if r["gpu"] == "off" and gap else "")
        r["local_vs_lru"] = r["local_chunks"] - lru["local_chunks"]
        r["get_vs_lru"] = r["get"] - lru["get"]
    common.write_csv(os.path.join(RESULTS, "session-eviction.csv"), main_rows,
                     FIELDS[:-2] + ["local_vs_lru", "get_vs_lru", "min_bound", "gap_share",
                                    "digest", "command_diffs"])

    # Controls.
    ctl = []
    all_ok = True

    def add(control, case, expected, observed, holds):
        nonlocal all_ok
        all_ok &= bool(holds)
        ctl.append(dict(control=control, case=case, expected=expected,
                        observed=observed, holds=bool(holds)))

    for g, gib in (("off", 5), ("off", 50), ("h100", 5)):
        a = by[("conversation", g, gib, "lru")]
        for pol in ("session-ewma", "session-oracle"):
            b = by[("conversation", g, gib, pol)]
            add("C1", f"Mooncake conversation gpu {g} cpu {gib} GiB: {pol} vs lru",
                "identical per-request output",
                f"output digests {a['out_digest']} / {b['out_digest']}; evictions "
                f"{a['cpu_evictions']} / {b['cpu_evictions']}",
                a["out_digest"] == b["out_digest"] and a["cpu_evictions"] == b["cpu_evictions"])
    for t in TRACES:
        for g in GPUS:
            rs = [by[(t, g, "no-evict", p)] for p in POLICIES]
            add("C2", f"{t} gpu {g} cpu {rs[0]['cpu_chunks']} chunks (distinct count)",
                "0 evictions; 5 policies identical per request",
                "evictions " + "/".join(str(r["cpu_evictions"]) for r in rs)
                + "; digests " + "/".join(r["out_digest"] for r in rs),
                all(r["cpu_evictions"] == 0 for r in rs)
                and len({r["out_digest"] for r in rs}) == 1)
    lr = [r for r in main_rows if r["policy"] == "lru"]
    bad = [r for r in lr if r["command_diffs"]]
    add("C3", f"{len(lr)} lru arms against cachesim kv tiers",
        "0 differing requests and footer",
        f"{sum(r['command_diffs'] for r in lr)} differences in {len(bad)} arms", not bad)
    for pol in POLICIES[1:]:
        a = by[(rep_arm[0], rep_arm[1], rep_arm[2], pol)]
        b = by[(rep_arm[0], rep_arm[1], f"{rep_arm[2]}-repeat", pol)]
        add("C4", f"{rep_arm[0]} gpu {rep_arm[1]} {rep_arm[2]} GiB {pol} run twice",
            "identical digest", f"{a['digest']} / {b['digest']}", a["digest"] == b["digest"])
    b1, b2 = bmap[(rep_arm[0], rep_arm[2])], bmap[(rep_arm[0], f"{rep_arm[2]}-repeat")]
    add("C4", f"{rep_arm[0]} {rep_arm[2]} GiB min-bound run twice", "identical",
        f"{b1} / {b2}", b1 == b2)
    # The bound holds on every arm, GPU off and on (an addition).
    over = [r for r in main_rows if r["local_chunks"] > bmap[(r["trace"], r["cpu_gib"])]]
    add("C5", f"{len(main_rows)} sweep arms: local_chunks <= min-bound",
        "0 arms above the bound", f"{len(over)} arms above", not over)
    cpath = os.path.join(RESULTS, "session-eviction-controls.csv")
    old = []
    if os.path.exists(cpath):
        # Keep the tiny-trace rows written by stage `tiny`.
        old = [r for r in common_read_csv(cpath) if r["control"] in ("C5", "C6")
               and "sweep arms" not in r["case"]]
    common.write_csv(cpath, old + ctl, ["control", "case", "expected", "observed", "holds"])

    # Judging.
    jrows, verdicts = [], []
    for t in TRACES:
        counted = []
        for gib in CPU_GIB:
            lru = by[(t, "off", gib, "lru")]
            b = bmap[(t, gib)]
            gap = b - lru["local_chunks"]
            cnt = gap >= 0.01 * lru["local_chunks"] and gap >= 0.001 * lru["chunks_in"]
            o = by[(t, "off", gib, "session-oracle")]["local_chunks"]
            e = by[(t, "off", gib, "session-ewma")]["local_chunks"]
            row = dict(trace=t, cpu_gib=gib, lru=lru["local_chunks"], min_bound=b,
                       gap=gap, chunks_in=lru["chunks_in"], counted=cnt,
                       belady=by[(t, "off", gib, "belady")]["local_chunks"],
                       session_ewma=e, session_oracle=o,
                       wa=by[(t, "off", gib, "wa")]["local_chunks"],
                       a_oracle_gt_lru=o > lru["local_chunks"],
                       b_ewma_gt_lru=e > lru["local_chunks"],
                       c_ewma_le_oracle=e <= o)
            jrows.append(row)
            if cnt:
                counted.append(row)
        for claim in ("a_oracle_gt_lru", "b_ewma_gt_lru", "c_ewma_le_oracle"):
            if not counted:
                v, failed = "null", 0
            else:
                failed = sum(not r[claim] for r in counted)
                v = "refuted" if 2 * failed >= len(counted) else "held"
            verdicts.append(dict(trace=t, claim=claim, counted_arms=len(counted),
                                 failed_arms=failed, verdict=v))
    common.write_csv(os.path.join(RESULTS, "session-eviction-judge.csv"), jrows, list(jrows[0]))
    common.write_csv(os.path.join(RESULTS, "session-eviction-verdicts.csv"), verdicts,
                     list(verdicts[0]))
    srows = [dict(trace=t, requests=meta[t].get("kvtrace.requests", ""),
                  chunks_in=by[(t, "off", CPU_GIB[0], "lru")]["chunks_in"],
                  distinct_chunks=distinct[t],
                  sessions=meta[t].get("kvtrace.converter.sessions", ""),
                  multi_request_sessions=meta[t].get("kvtrace.converter.multi_request_sessions", ""),
                  source_sha256=meta[t].get("kvtrace.source.sha256", ""))
             for t in TRACES + ["conversation"]]
    common.write_csv(os.path.join(RESULTS, "session-eviction-inputs.csv"), srows, list(srows[0]))
    secs = sum(r["cpu_seconds"] for r in rows) + bound_secs
    print(f"CPU seconds in arms and bounds: {secs:.0f}", file=sys.stderr)
    for v in verdicts:
        print(v, file=sys.stderr)
    for c in ctl:
        if not c["holds"]:
            print("CONTROL FAILS", c, file=sys.stderr)
    if not all_ok:
        sys.exit("a control does not hold")
    print("controls 1 to 4 hold", file=sys.stderr)


def common_read_csv(path):
    import csv
    with open(path) as f:
        return list(csv.DictReader(f))


def stage_tiny():
    rows = control5() + control_hand()
    common.write_csv(os.path.join(RESULTS, "session-eviction-controls.csv"), rows,
                     ["control", "case", "expected", "observed", "holds"])
    bad = [r for r in rows if not r["holds"]]
    for r in rows:
        print(r, file=sys.stderr)
    if bad:
        sys.exit("a control does not hold")


def main():
    stage = sys.argv[1]
    if stage == "tiny":
        stage_tiny()
        return
    data, bin_ = sys.argv[2], sys.argv[3]
    jobs_n = int(sys.argv[4]) if len(sys.argv) > 4 else 4
    if stage == "time":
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
