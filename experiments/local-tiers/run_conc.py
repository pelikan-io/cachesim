"""Stage a1c of run.py: A1 with bounded concurrency (model_conc.py).

Reads the converted traces and the command outputs of the `gpu` and
`instances` stages. Writes:

  results/a1-concurrency.csv            pins not held (the main setting)
  results/a1-concurrency-pins-held.csv  pins held (diagnostic)
  results/a1-concurrency-controls.csv   controls 1 to 4 and the repeat run
  results/a1-concurrency-predictions.csv  predictions 1 to 5, held or refuted
  results/a1-concurrency-claims.csv     the write-up's general statements,
                                        each computed over the rows it covers

and exits nonzero if a control fails or a claim with a pass condition does
not hold. Arms run in a process pool.
"""
import csv
import math
import multiprocessing
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import model_conc  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
TRACES = ["conversation", "toolagent", "synthetic"]
H100_CHUNKS = 1524
CPU_CHUNKS = 5 * common.GIB // common.CHUNK_BYTES
CONFIGS = [  # name, instances, GPU chunks, command output (same as run.EXT_CONFIGS)
    ("1x-gpuoff-cpu5G", 1, 0, "{t}-gpuoff-cpu5G"),
    ("1x-gpuh100-cpu5G", 1, H100_CHUNKS, "{t}-gpuh100-cpu5G"),
    ("4x-rr-gpuoff-cpu5G", 4, 0, "{t}-4x-round-robin-gpuoff"),
    ("4x-rr-gpuh100-cpu5G", 4, H100_CHUNKS, "{t}-4x-round-robin-gpuh100"),
]
SETTINGS = [  # name, prefill tokens/s, decode tokens/s (same as run.A1_SETTINGS)
    ("zero", None, None),
    ("prefill", 10_000, None),
    ("prefill+decode", 10_000, 50),
    ("slow", 2_500, 25),
]
SLOTS = [1, 2, 4, 8, 16, 32, None]
REPEAT = ("toolagent", "1x-gpuh100-cpu5G", "prefill+decode", False, 8, True)

FIELDS = ["trace", "config", "instances", "gpu_chunks", "setting", "prefill_tok_s",
          "decode_tok_s", "pins", "slots", "wait_for_space",
          "requests", "chunks_out", "local_chunks", "offered_chunks", "zero_local_chunks",
          "deviation", "deviation_pct", "gpu_skip_chunks",
          "exists", "exists2", "exists_total", "batched_exists", "get", "put",
          "dup_put", "re_put",
          "gpu_overcommit", "gpu_overcommit_requests", "load_over_cpu",
          "cpu_overflow_requests",
          "offered_slots", "slot_load", "overloaded",
          "wait_p50_s", "wait_p99_s", "wait_max_s", "waited_requests", "space_blocked",
          "max_queue", "max_in_flight", "first_in_gpu", "first_in_cpu",
          "requests_per_instance", "matches_command", "counts_match_replay"]

_G = {}


def _init(data):
    for t in TRACES:
        a, _ = common.read(os.path.join(data, "work", f"{t}.parquet"))
        _G[t] = a
        for cfg in CONFIGS:
            b, _ = common.read(os.path.join(data, "out", cfg[3].format(t=t) + ".parquet"))
            cmd = list(zip(b["chunks"], b["local_chunks"], b["gpu_skip_chunks"], b["instance"]))
            replay = common.replay(b["chunks"], b["local_chunks"], b["gpu_skip_chunks"])
            _G[(t, cfg[0])] = (cmd, replay, sum(b["local_chunks"]))


def _pct(sorted_vals, q):
    """Nearest-rank percentile."""
    i = max(0, math.ceil(q * len(sorted_vals)) - 1)
    return sorted_vals[i]


def run_arm(job):
    t, cname, sname, hold, slots, wfs = job
    cfg = next(c for c in CONFIGS if c[0] == cname)
    _, n, gpu, _ = cfg
    _, pre, dec = next(s for s in SETTINGS if s[0] == sname)
    a = _G[t]
    cmd, replay, zero_local = _G[(t, cname)]
    m = model_conc.ConcModel("round-robin", n, 0, gpu, CPU_CHUNKS, 0, slots=slots,
                             wait_for_space=wfs, prefill_rate=pre, decode_rate=dec,
                             hold_pins=hold)
    got = m.run(a)
    ts = a["timestamp"]
    span = (ts[-1] - ts[0]) / 1e9
    if pre:
        per = [(tin / span) / pre + ((tout / span) / dec if dec else 0.0)
               for tin, tout in zip(m.tokens_in, m.tokens_out)]
        offered = max(per)
        slot_load = "" if slots is None else round(offered / slots, 3)
        overloaded = "" if slots is None else offered / slots > 1
        offered = round(offered, 2)
    else:
        offered = slot_load = overloaded = ""
    w = sorted(m.waits)
    offered_chunks = m.chunks_out + m.local_chunks
    dev = (m.local_chunks - zero_local) / offered_chunks
    cnt = common.with_bytes(m.cnt)
    return dict(
        trace=t, config=cname, instances=n, gpu_chunks=gpu, setting=sname,
        prefill_tok_s=pre or "", decode_tok_s=dec or "",
        pins="held" if hold else "not held",
        slots="unbounded" if slots is None else slots, wait_for_space=wfs,
        requests=len(got), chunks_out=m.chunks_out, local_chunks=m.local_chunks,
        offered_chunks=offered_chunks, zero_local_chunks=zero_local,
        deviation=round(dev, 7), deviation_pct=round(100 * dev, 3),
        gpu_skip_chunks=m.gpu_skip_chunks,
        exists=cnt["exists"], exists2=cnt["exists2"], exists_total=cnt["exists_total"],
        batched_exists=cnt["batched_exists"], get=cnt["get"], put=cnt["put"],
        dup_put=m.remote.dup_put, re_put=m.remote.re_put,
        gpu_overcommit=m.gpu_overcommit,
        gpu_overcommit_requests=len(m.overcommit_requests),
        load_over_cpu=m.load_over_cpu, cpu_overflow_requests=m.overflow,
        offered_slots=offered, slot_load=slot_load, overloaded=overloaded,
        wait_p50_s=round(_pct(w, 0.5) / 1e9, 3), wait_p99_s=round(_pct(w, 0.99) / 1e9, 3),
        wait_max_s=round(w[-1] / 1e9, 3), waited_requests=sum(1 for x in w if x > 0),
        space_blocked=m.space_blocked, max_queue=m.max_queue,
        max_in_flight=m.max_in_flight, first_in_gpu=m.first_in_gpu,
        first_in_cpu=m.first_in_cpu,
        requests_per_instance=" ".join(map(str, m.per_instance)),
        matches_command=[tuple(x) for x in got] == cmd,
        counts_match_replay=all(m.cnt[k] == replay[k] for k in replay),
    ), m.cnt


def jobs():
    out = []
    for hold in (False, True):
        for t in TRACES:
            for cfg in CONFIGS:
                for sname, _, _ in SETTINGS:
                    for slots in SLOTS:
                        for wfs in (False, True):
                            out.append((t, cfg[0], sname, hold, slots, wfs))
    return out


def _read_csv(name):
    with open(os.path.join(RESULTS, name)) as f:
        return list(csv.DictReader(f))


def controls(rows, repeat_row):
    """Controls 1 to 4 and the repeat; returns rows for the controls CSV."""
    out = []
    key = {(r["trace"], r["config"], r["setting"], r["pins"], r["slots"], r["wait_for_space"]): r
           for r in rows}

    # 1. switch 2 off, W unbounded: every a1.csv row, every column a1.csv has
    # that this table also has, with a1.csv's name for each.
    a1 = _read_csv("a1.csv")
    same = ["requests", "chunks_out", "local_chunks", "gpu_skip_chunks",
            "cpu_overflow_requests", "exists", "exists2", "exists_total", "batched_exists",
            "get", "put", "dup_put", "re_put", "gpu_overcommit", "max_in_flight",
            "requests_per_instance", "matches_command", "counts_match_replay",
            "first_in_gpu", "first_in_cpu", "load_over_cpu", "gpu_chunks", "prefill_tok_s",
            "decode_tok_s"]
    bad = []
    for r in a1:
        s = r["setting"]
        pins = "not held" if s.endswith("-pins-not-held") else "held"
        s = s.replace("-pins-not-held", "")
        mine = key[(r["trace"], r["config"], s, pins, "unbounded", False)]
        diff = [f for f in same if str(mine[f]) != r[f]]
        if diff:
            bad.append(f"{r['trace']}/{r['config']}/{r['setting']}: {diff}")
    out.append(dict(control="1 switch 2 off, W unbounded reproduces every a1.csv row",
                    rows=len(a1), failed=len(bad), detail="; ".join(bad[:5])))

    # 2. zero duration, switch 2 off, every W: the command exactly.
    sel = [r for r in rows if r["setting"] == "zero" and not r["wait_for_space"]]
    bad = [r for r in sel if not (r["matches_command"] and r["counts_match_replay"])]
    out.append(dict(control="2 zero duration, switch 2 off, every W: the command per request "
                            "and its replayed remote counts", rows=len(sel), failed=len(bad),
                    detail="; ".join(f"{r['trace']}/{r['config']}/W={r['slots']}/{r['pins']}"
                                     for r in bad[:5])))

    # 3. one instance, W=1, every setting, switch 2 off and on.
    sel = [r for r in rows if r["instances"] == 1 and r["slots"] == 1]
    bad = [r for r in sel if not (r["matches_command"] and r["counts_match_replay"])]
    out.append(dict(control="3 one instance, W=1, every setting, switch 2 off and on: the "
                            "command per request and its replayed remote counts",
                    rows=len(sel), failed=len(bad),
                    detail="; ".join(f"{r['trace']}/{r['config']}/{r['setting']}/"
                                     f"{r['wait_for_space']}/{r['pins']}" for r in bad[:5])))

    # 4. switch 2 on: no overcommit.
    sel = [r for r in rows if r["wait_for_space"]]
    bad = [r for r in sel if r["gpu_overcommit"] or r["gpu_overcommit_requests"]]
    out.append(dict(control="4 switch 2 on: gpu_overcommit 0", rows=len(sel), failed=len(bad),
                    detail=""))

    # Repeat: one arm run a second time, in the parent process (the first
    # run is in a pool worker).
    t, c, s, hold, slots, wfs = REPEAT
    first = key[(t, c, s, "held" if hold else "not held",
                 "unbounded" if slots is None else slots, wfs)]
    diff = [f for f in FIELDS if first[f] != repeat_row[f]]
    out.append(dict(control=f"repeat {t}/{c}/{s}/W={slots}/switch2={wfs}/pins not held, "
                            "every column", rows=1, failed=int(bool(diff)),
                    detail=",".join(diff)))
    return out


def predictions(rows):
    """Predictions 1 to 5 from a1-concurrency-predictions.md, checked over every
    row each covers."""
    main = [r for r in rows if r["pins"] == "not held" and r["setting"] != "zero"]
    out = []

    def add(pid, text, sel, value, bound, held):
        out.append(dict(prediction=pid, statement=text, rows=len(sel), value=value,
                        bound=bound, held=held))

    def worst(sel):
        r = max(sel, key=lambda r: abs(r["deviation"]))
        return r, f"{r['deviation_pct']}% ({r['trace']} {r['config']} {r['setting']} " \
                  f"W={r['slots']})"

    sel = [r for r in main if r["gpu_chunks"] == 0 and r["wait_for_space"]]
    r, v = worst(sel)
    add("1", "GPU off, 1 and 4 instances, all traces, switch 2 on: |deviation| <= 0.3% "
        "at every W", sel, v, "0.3%", abs(r["deviation"]) <= 0.003)

    sel = [r for r in main if r["instances"] == 4 and r["slots"] == 1 and r["wait_for_space"]]
    r, v = worst(sel)
    add("2", "4 instances, W=1, GPU off and H100, all traces, switch 2 on: |deviation| <= 0.1%",
        sel, v, "0.1%", abs(r["deviation"]) <= 0.001)

    for s in ["prefill+decode", "slow"]:
        sel = [r for r in main if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
               and r["setting"] == s and r["slots"] == "unbounded"]
        off = next(r for r in sel if not r["wait_for_space"])
        on = next(r for r in sel if r["wait_for_space"])
        add("3", f"toolagent 1x H100 {s}, W unbounded: switch 2 on deviation <= half of off",
            sel, f"off {off['deviation_pct']}%, on {on['deviation_pct']}%",
            f"on <= {round(off['deviation_pct'] / 2, 3)}%",
            on["deviation"] < off["deviation"] and on["deviation"] <= off["deviation"] / 2)

    tc = [r for r in main if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
          and r["setting"] == "prefill+decode" and r["wait_for_space"]]
    r8 = next(r for r in tc if r["slots"] == 8)
    add("4a", "toolagent 1x H100 prefill+decode, switch 2 on: deviation >= 1% at W=8",
        [r8], f"{r8['deviation_pct']}%", "1%", r8["deviation"] >= 0.01)
    order = {s: i for i, s in enumerate(["1", "2", "4", "8", "16", "32", "unbounded"])}
    seq = sorted(tc, key=lambda r: order[str(r["slots"])])
    steps = [(a["slots"], b["slots"], b["deviation"] - a["deviation"]) for a, b in zip(seq, seq[1:])]
    worst_step = min(steps, key=lambda x: x[2])
    add("4b", "toolagent 1x H100 prefill+decode, switch 2 on: deviation non-decreasing in W "
        "within 0.05% per step", seq,
        "; ".join(f"W={r['slots']}: {r['deviation_pct']}%" for r in seq)
        + (f"; largest fall {round(-100 * worst_step[2], 3)}% (W={worst_step[0]} to "
           f"W={worst_step[1]})" if worst_step[2] < 0 else "; no step falls"),
        "0.05%", worst_step[2] >= -0.0005)

    sel = [r for r in main if r["gpu_chunks"] and r["trace"] in ("conversation", "synthetic")]
    r, v = worst(sel)
    add("5", "H100, 1 and 4 instances, conversation and synthetic, switch 2 off and on: "
        "|deviation| <= 0.2% at every W", sel, v + f" switch2={r['wait_for_space']}", "0.2%",
        abs(r["deviation"]) <= 0.002)
    return out


def stage(data, workers=None):
    js = jobs()
    workers = workers or min(8, os.cpu_count() or 1)
    ctx = multiprocessing.get_context("spawn")
    with ctx.Pool(workers, initializer=_init, initargs=(data,)) as pool:
        res = pool.map(run_arm, js, chunksize=4)
    rows = [r for r, _ in res]
    _init(data)
    t, c, s, hold, slots, wfs = REPEAT
    repeat_row, _ = run_arm((t, c, s, hold, slots, wfs))
    for name, pins in [("a1-concurrency.csv", "not held"),
                       ("a1-concurrency-pins-held.csv", "held")]:
        common.write_csv(os.path.join(RESULTS, name), [r for r in rows if r["pins"] == pins],
                         FIELDS)
    ctl = controls(rows, repeat_row)
    common.write_csv(os.path.join(RESULTS, "a1-concurrency-controls.csv"), ctl, list(ctl[0]))
    pred = predictions(rows)
    common.write_csv(os.path.join(RESULTS, "a1-concurrency-predictions.csv"), pred,
                     list(pred[0]))
    for r in ctl:
        print(r["control"], "rows", r["rows"], "failed", r["failed"], r["detail"],
              file=sys.stderr)
    for r in pred:
        print(r["prediction"], r["held"], r["value"], file=sys.stderr)
    if any(r["failed"] for r in ctl):
        sys.exit("a1c: a control failed")
    claims()


def _f(x):
    return float(x) if x not in ("", None) else None


def claims():
    """Every sentence of a1-concurrency.md that generalises over traces,
    instance counts, widths or settings, computed over every row it covers.
    Reads the two result tables; writes results/a1-concurrency-claims.csv."""
    main = _read_csv("a1-concurrency.csv")
    held = _read_csv("a1-concurrency-pins-held.csv")
    dur = [r for r in main if r["setting"] != "zero"]
    dur_h = [r for r in held if r["setting"] != "zero"]
    zero = {(r["trace"], r["config"]): r for r in main
            if r["setting"] == "zero" and r["slots"] == "1" and r["wait_for_space"] == "False"}
    out = []

    def add(cid, text, sel, value, held_=""):
        out.append(dict(claim=cid, statement=text, rows=len(sel), value=value, holds=held_))

    def maxabs(sel, k="deviation_pct"):
        r = max(sel, key=lambda r: abs(float(r[k])))
        return f"{r[k]} ({r['trace']} {r['config']} {r['setting']} W={r['slots']} " \
               f"switch2={r['wait_for_space']})"

    def rel(r, k):
        z = zero[(r["trace"], r["config"])]
        return int(r[k]) / int(z[k]) - 1

    # K1: GPU off, switch 2 changes nothing but the switch column.
    skip = {"wait_for_space"}
    for name, tab in [("pins not held", main), ("pins held", held)]:
        off = {(r["trace"], r["config"], r["setting"], r["slots"]): r
               for r in tab if r["gpu_chunks"] == "0" and r["wait_for_space"] == "False"}
        on = [r for r in tab if r["gpu_chunks"] == "0" and r["wait_for_space"] == "True"]
        bad = [r for r in on if any(r[k] != off[(r["trace"], r["config"], r["setting"],
                                                   r["slots"])][k] for k in r if k not in skip)]
        add("K1", f"GPU off, {name}: switch 2 on and off give the same row in every column",
            on, f"{len(bad)} differ", not bad)

    # K2: outside toolagent with the H100, largest |deviation| over all main arms.
    sel = [r for r in dur if not (r["trace"] == "toolagent" and r["gpu_chunks"] != "0")]
    add("K2", "main setting, every arm except toolagent with the H100: largest |deviation| %",
        sel, maxabs(sel))
    sel = [r for r in dur if r["gpu_chunks"] == "0"]
    add("K2a", "main setting, GPU off, every arm: largest |deviation| %", sel, maxabs(sel))
    sel = [r for r in dur if r["gpu_chunks"] != "0" and r["trace"] != "toolagent"]
    add("K2b", "main setting, H100, conversation and synthetic: largest |deviation| %",
        sel, maxabs(sel))

    sel = [r for r in dur if r["trace"] in ("conversation", "synthetic")]
    add("K2c", "main setting, conversation and synthetic, every configuration: largest "
        "|deviation| %", sel, maxabs(sel))

    # K2d: GPU off, change relative to the zero-duration local chunks.
    sel = [r for r in dur if r["gpu_chunks"] == "0"]
    lo = min(sel, key=lambda r: rel(r, "local_chunks"))
    hi = max(sel, key=lambda r: rel(r, "local_chunks"))
    add("K2d", "main setting, GPU off, every arm: range of relative change of local_chunks "
        "against zero duration", sel,
        f"{100 * rel(lo, 'local_chunks'):.1f}% ({lo['trace']} {lo['config']} {lo['setting']} "
        f"W={lo['slots']}) to {100 * rel(hi, 'local_chunks'):.1f}% ({hi['trace']} "
        f"{hi['config']} {hi['setting']} W={hi['slots']})")

    # K3: toolagent with the H100 at W <= 8.
    sel = [r for r in dur if r["trace"] == "toolagent" and r["gpu_chunks"] != "0"
           and r["slots"] in ("1", "2", "4", "8")]
    add("K3", "main setting, toolagent, H100, 1 and 4 instances, W <= 8, every setting and "
        "switch: largest |deviation| %", sel, maxabs(sel))

    # K4: every main arm with |deviation| > 1% is toolagent with the H100 at W >= 16.
    sel = [r for r in dur if abs(float(r["deviation"])) > 0.01]
    ok = all(r["trace"] == "toolagent" and r["gpu_chunks"] != "0"
             and r["slots"] in ("16", "32", "unbounded") for r in sel)
    add("K4", "main setting: every arm with |deviation| > 1% is toolagent, H100, W >= 16",
        sel, f"{len(sel)} arms", ok)
    sel = [r for r in dur if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
           and r["setting"] in ("prefill+decode", "slow") and r["slots"] in ("16", "32", "unbounded")]
    v = min(float(r["deviation_pct"]) for r in sel)
    add("K4a", "main setting, toolagent, 1x H100, prefill+decode and slow, W >= 16, both "
        "switches: smallest deviation %", sel, v, v >= 1.5)
    sel = [r for r in dur if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
           and r["setting"] == "prefill"]
    add("K4b", "main setting, toolagent, 1x H100, prefill, every W and switch: largest "
        "|deviation| %", sel, maxabs(sel))

    sel = [r for r in dur if r["trace"] == "toolagent" and r["config"] == "4x-rr-gpuh100-cpu5G"
           and r["setting"] == "slow" and r["slots"] in ("16", "32", "unbounded")]
    add("K4c", "main setting, toolagent, 4x H100, slow, W >= 16, both switches: deviation % "
        "range", sel, f"{min(float(r['deviation_pct']) for r in sel)} to "
        f"{max(float(r['deviation_pct']) for r in sel)}")

    sel = [r for r in dur if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
           and r["wait_for_space"] == "True" and r["setting"] in ("prefill+decode", "slow")
           and r["slots"] in ("1", "2", "4", "8")]
    add("K9", "main setting, toolagent, 1x H100, switch 2 on, prefill+decode and slow, "
        "W <= 8: largest |deviation| %", sel, maxabs(sel))
    sel = [r for r in dur if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
           and r["wait_for_space"] == "True" and r["setting"] in ("prefill+decode", "slow")
           and r["slots"] == "unbounded"]
    add("K9a", "main setting, toolagent, 1x H100, switch 2 on, prefill+decode and slow, "
        "W unbounded: deviation % range", sel,
        f"{min(float(r['deviation_pct']) for r in sel)} to "
        f"{max(float(r['deviation_pct']) for r in sel)}")
    sel = [r for r in dur if r["trace"] == "toolagent" and r["gpu_chunks"] != "0"
           and r["slots"] == "unbounded"]
    add("K9b", "main setting, toolagent, H100, 1 and 4 instances, every setting and switch, "
        "W unbounded: deviation % range", sel,
        f"{min(float(r['deviation_pct']) for r in sel)} to "
        f"{max(float(r['deviation_pct']) for r in sel)}")

    # K5: switch 2 raises the deviation in toolagent H100 at W = 32 and unbounded
    # at prefill+decode and slow, both instance counts.
    pairs = []
    for r in dur:
        if (r["trace"] == "toolagent" and r["gpu_chunks"] != "0" and r["wait_for_space"] == "True"
                and r["setting"] in ("prefill+decode", "slow") and r["slots"] in ("32", "unbounded")):
            o = next(x for x in dur if x["wait_for_space"] == "False" and all(
                x[k] == r[k] for k in ("trace", "config", "setting", "slots")))
            pairs.append((r, o))
    up = [(r, o) for r, o in pairs if float(r["deviation"]) > float(o["deviation"])]
    down = [(r, o) for r, o in pairs if float(r["deviation"]) < float(o["deviation"])]
    add("K5", "main setting, toolagent, H100, 1 and 4 instances, prefill+decode and slow, "
        "W = 32 and unbounded: arms where switch 2 on raises the deviation over switch 2 off "
        "(off -> on, %); holds if the only arms it lowers are 4x prefill+decode",
        pairs, f"{len(up)} raised, {len(down)} lowered: " + "; ".join(
            f"{r['config']} {r['setting']} W={r['slots']}: {o['deviation_pct']} -> "
            f"{r['deviation_pct']}" for r, o in pairs),
        all(r["config"].startswith("4x") and r["setting"] == "prefill+decode" for r, _ in down))

    # K6: overload. Spans from results/inputs.csv (the prepare stage).
    span = {r["trace"]: float(r["span_s"]) for r in _read_csv("inputs.csv")}
    ov = [r for r in dur if r["overloaded"] == "True"]
    add("K6", "main setting: overloaded arms (slot load > 1), count and smallest/largest "
        "max wait s", ov, f"{len(ov)} of {sum(1 for r in dur if r['overloaded'])} bounded arms; "
        f"max wait {min(float(r['wait_max_s']) for r in ov)} to "
        f"{max(float(r['wait_max_s']) for r in ov)}")
    sel = [r for r in dur if r["instances"] == "1" and r["setting"] in ("prefill+decode", "slow")
           and r["slots"] in ("1", "2", "4", "8", "16")]
    add("K6a", "main setting, one instance, prefill+decode and slow, W <= 16: every arm "
        "overloaded", sel, f"slot load {min(float(r['slot_load']) for r in sel)} to "
        f"{max(float(r['slot_load']) for r in sel)}", all(r["overloaded"] == "True" for r in sel))
    big = [r for r in ov if float(r["slot_load"]) >= 2]
    add("K6b", "main setting, every arm with slot load >= 2: max wait above the trace span "
        "(conversation and toolagent 3,537 s, synthetic 1,022 s)", big,
        f"smallest max wait / span {min(float(r['wait_max_s']) / span[r['trace']] for r in big):.2f}",
        all(float(r["wait_max_s"]) > span[r["trace"]] for r in big))

    # K7: remote counts.
    for k in ("exists", "exists_total", "get", "put"):
        sel = [r for r in dur if not (r["trace"] == "toolagent" and r["gpu_chunks"] != "0")]
        r = max(sel, key=lambda r: abs(rel(r, k)))
        add("K7", f"main setting, every arm except toolagent with the H100: largest |relative "
            f"change| of {k} against zero duration", sel,
            f"{100 * rel(r, k):.2f}% ({r['trace']} {r['config']} {r['setting']} W={r['slots']} "
            f"switch2={r['wait_for_space']})")
        sel = [r for r in dur if r["trace"] == "toolagent" and r["gpu_chunks"] != "0"]
        lo = min(sel, key=lambda r: rel(r, k))
        hi = max(sel, key=lambda r: rel(r, k))
        add("K7t", f"main setting, toolagent with the H100: range of relative change of {k}",
            sel, f"{100 * rel(lo, k):.2f}% ({lo['config']} {lo['setting']} W={lo['slots']} "
                 f"switch2={lo['wait_for_space']}) to {100 * rel(hi, k):.2f}% ({hi['config']} "
                 f"{hi['setting']} W={hi['slots']} switch2={hi['wait_for_space']})")

    # K8: pins held against pins not held, same arm.
    idx = {(r["trace"], r["config"], r["setting"], r["slots"], r["wait_for_space"]): r for r in dur}
    gap = [(float(idx[(r["trace"], r["config"], r["setting"], r["slots"], r["wait_for_space"])]
                   ["deviation"]) - float(r["deviation"]), r) for r in dur_h]
    g, r = max(gap, key=lambda x: x[0])
    below = [r for g_, r in gap if g_ > 0.0005]
    add("K8", "every duration arm: largest amount (% of offered chunks) by which the pins-held "
        "deviation is below the pins-not-held deviation of the same arm; holds if every arm "
        "below by more than 0.05% is synthetic, 1x H100, switch 2 on", dur_h,
        f"{round(100 * g, 4)} ({r['trace']} {r['config']} {r['setting']} W={r['slots']} "
        f"switch2={r['wait_for_space']}); {len(below)} arms below by more than 0.05%",
        all(r["trace"] == "synthetic" and r["config"] == "1x-gpuh100-cpu5G"
            and r["wait_for_space"] == "True" for r in below))
    sel = [r for r in dur_h if r["trace"] == "conversation" and r["config"] == "1x-gpuh100-cpu5G"
           and r["setting"] in ("prefill+decode", "slow") and r["slots"] not in ("1", "2", "4")]
    add("K8a", "pins held, conversation, 1x H100, prefill+decode and slow, W >= 8, both "
        "switches: deviation % range", sel,
        f"{min(float(r['deviation_pct']) for r in sel)} to "
        f"{max(float(r['deviation_pct']) for r in sel)}")
    sel = [r for r in dur_h if r["trace"] == "toolagent" and r["config"] == "1x-gpuh100-cpu5G"
           and r["wait_for_space"] == "True" and r["setting"] in ("prefill+decode", "slow")]
    add("K8b", "pins held, toolagent, 1x H100, switch 2 on: deviation % by setting and W", sel,
        "; ".join(f"{r['setting']} W={r['slots']}: {r['deviation_pct']}" for r in sel))
    sel = [r for r in dur_h if r["wait_for_space"] == "True"]
    add("K8c", "pins held, switch 2 on: gpu_overcommit 0", sel,
        f"{sum(1 for r in sel if r['gpu_overcommit'] != '0')} nonzero",
        all(r["gpu_overcommit"] == "0" for r in sel))

    less = [r for r in dur_h if abs(float(r["deviation"])) < abs(float(
        idx[(r["trace"], r["config"], r["setting"], r["slots"], r["wait_for_space"])]
        ["deviation"]))]
    add("K8d", "every duration arm: arms where |deviation| is smaller with pins held than with "
        "pins not held; holds if none is toolagent", dur_h, f"{len(less)} arms",
        all(r["trace"] != "toolagent" for r in less))
    sel = [r for r in dur if r["trace"] == "conversation" and r["config"] == "1x-gpuh100-cpu5G"
           and r["setting"] in ("prefill+decode", "slow") and r["wait_for_space"] == "True"]
    add("K8e", "pins not held, conversation, 1x H100, prefill+decode and slow, switch 2 on, "
        "every W: largest |deviation| %", sel, maxabs(sel))

    common.write_csv(os.path.join(RESULTS, "a1-concurrency-claims.csv"), out, list(out[0]))
    bad = [r for r in out if r["holds"] is False]
    for r in out:
        print(r["claim"], r["holds"], r["value"], file=sys.stderr)
    if bad:
        sys.exit(f"a1c: {len(bad)} claims do not hold")
