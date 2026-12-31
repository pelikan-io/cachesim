"""Stranded CPU-tier chunks and a tail-first recency order (CACHESIM-88).
Predictions: stranded-predictions.md. Write-up: stranded.md. Usage:

  /usr/bin/python3 -I stranded.py DATA_DIR CACHESIM_BINARY [JOBS]

DATA_DIR holds mooncake/<trace>_trace.jsonl (run.sh downloads and checks
them). The traces are converted into DATA_DIR/work as run.py does; command
outputs go to DATA_DIR/out-stranded. Tables go to results/stranded*.csv.
Fails (non-zero exit) when any control does not hold.
"""
import hashlib
import multiprocessing as mp
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import capacities  # noqa: E402
import model_stranded as ms  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
MODEL_CONFIG = os.path.join(HERE, "..", "..", "crates", "kvtrace", "tests",
                            "fixtures", "models", "qwen3-8b.json")
GEOM = ["--model-config", MODEL_CONFIG, "--model-name", "Qwen/Qwen3-8B", "--tp", "1"]
TRACES = ["conversation", "toolagent", "synthetic"]
CPU_GIB = [5, 10, 20, 50]
GPUS = {"off": 0, "h100": capacities.tokens(dict(capacities.GPUS)["h100"])}
CEILING = {"conversation": 211_258, "toolagent": 452_224, "synthetic": 155_577}
ORDERS = ["lmcache", "tail-first"]

FIELDS = ["trace", "gpu", "cpu_gib", "cpu_chunks", "gpu_chunks", "order",
          "requests", "chunks_in", "stranded_seen", "stranded_seen_frac",
          "requests_with_stranded", "stranded_get", "stranded_get_frac",
          "stranded_gpu", "stranded_put", "end_stranded_share",
          "stranded_share_mean", "end_resident", "local_chunks",
          "gpu_skip_chunks", "get", "exists_total", "put", "cpu_inserts",
          "cpu_evictions", "cpu_overflow_requests", "local_plus_get",
          "digest", "repeat_identical", "command_diffs"]

_TRACE = {}


def trace(path):
    if path not in _TRACE:
        a, _ = common.read(path)
        _TRACE.clear()
        _TRACE[path] = (a["chunks"], a["input_tokens"], a["session_id"])
    return _TRACE[path]


def run_model(path, order, gpu_chunks, cpu_chunks):
    """One run of one arm. Returns (totals, per-request outputs)."""
    chunks, toks, sess = trace(path)
    m = ms.ORDERS[order](common.CHUNK_TOKENS, gpu_chunks, cpu_chunks)
    outs = []
    for c, t, s in zip(chunks, toks, sess):
        outs.append(m.serve(c, t, s))
    cnt = common.replay([o[0] for o in outs], [o[1] for o in outs],
                        [o[2] for o in outs])
    end = m.stranded_share()
    k = m.k
    chunks_in = sum(map(len, chunks))
    tot = dict(
        requests=len(chunks), chunks_in=chunks_in,
        stranded_seen=k["stranded_seen"],
        stranded_seen_frac=round(k["stranded_seen"] / chunks_in, 6),
        requests_with_stranded=k["requests_with_stranded"],
        stranded_get=k["stranded_get"],
        stranded_get_frac=round(k["stranded_get"] / cnt["get"], 6) if cnt["get"] else 0,
        stranded_gpu=k["stranded_gpu"], stranded_put=k["stranded_put"],
        end_stranded_share=round(end, 6) if end is not None else 0,
        stranded_share_mean=round(sum(m.samples) / len(m.samples), 6) if m.samples else 0,
        end_resident=len(m.cpu.d),
        local_chunks=sum(o[1] for o in outs), gpu_skip_chunks=sum(o[2] for o in outs),
        get=cnt["get"], exists_total=cnt["exists"] + cnt["exists2"], put=cnt["put"],
        cpu_inserts=m.cpu.inserts, cpu_evictions=m.cpu.evictions,
        cpu_overflow_requests=m.overflow)
    tot["local_plus_get"] = tot["local_chunks"] + tot["get"]
    h = hashlib.sha256()
    for o in outs:
        h.update(repr(o).encode())
    h.update(repr(sorted(tot.items())).encode())
    tot["digest"] = h.hexdigest()[:16]
    return tot, outs


def job(args):
    """Both runs of one arm (control 3) and, for lmcache, the outputs kept
    for the command comparison."""
    path, tname, gname, cpu_gib, cpu_chunks, order, extra = args
    gpu_chunks = GPUS[gname] // common.CHUNK_TOKENS
    t1, outs = run_model(path, order, gpu_chunks, cpu_chunks)
    t2, _ = run_model(path, order, gpu_chunks, cpu_chunks)
    row = dict(trace=tname, gpu=gname, cpu_gib=cpu_gib, cpu_chunks=cpu_chunks,
               gpu_chunks=gpu_chunks, order=order, **t1)
    row["repeat_identical"] = t1 == t2
    keep = outs if order == "lmcache" else None
    return row, keep, extra


def command_diffs(bin_, path, out, gname, cpu_chunks, outs, overflow):
    """Control 2: the command's output against the model, request by request."""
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


# ------------------------------------------------------------ control 4

HAND = [[1, 2, 3], [4], [1, 2, 3], [5]]
HAND_EXPECT = {
    "lmcache": dict(stranded_seen=2, stranded_get=2, local=0, get=3,
                    evictions=[1, 2, 3, 4, 1], end_share=2 / 3),
    "tail-first": dict(stranded_seen=0, stranded_get=0, local=2, get=1,
                       evictions=[3, 4, 3], end_share=0.0),
}


def hand_run(order, **kw):
    m = ms.ORDERS[order](common.CHUNK_TOKENS, 0, 3, log=True, sample_every=0, **kw)
    outs = [m.serve(c, 1024, None) for c in HAND]
    cnt = common.replay([o[0] for o in outs], [o[1] for o in outs], [o[2] for o in outs])
    return dict(stranded_seen=m.k["stranded_seen"], stranded_get=m.k["stranded_get"],
                local=sum(o[1] for o in outs), get=cnt["get"],
                evictions=m.cpu.log, end_share=m.stranded_share())


def control4():
    rows = []
    cases = [
        ("lmcache", "unmutated", {}, True),
        ("tail-first", "unmutated", {}, True),
        ("lmcache", "4a: count from c[Lc+2]", dict(start_offset=2), False),
        ("tail-first", "4a: count from c[Lc+2]", dict(start_offset=2), None),
        ("tail-first", "4b: touch in forward order", dict(forward=True), False),
    ]
    ok = True
    for order, case, kw, want_pass in cases:
        got = hand_run(order, **kw)
        exp = HAND_EXPECT[order]
        failed = [k for k in exp if (abs(got[k] - exp[k]) > 1e-12 if k == "end_share"
                                     else got[k] != exp[k])]
        passed = not failed
        if want_pass is not None and passed != want_pass:
            ok = False
        rows.append(dict(control="C4", case=f"{order} {case}",
                         expected="pass" if want_pass else ("fail" if want_pass is False else "either"),
                         observed="pass" if passed else "fail: " + " ".join(
                             f"{k}={got[k]}(want {exp[k]})" for k in failed),
                         holds=want_pass is None or passed == want_pass))
    return rows, ok


# ------------------------------------------------------------ driver

def prepare(data, bin_):
    work = os.path.join(data, "work")
    os.makedirs(work, exist_ok=True)
    paths, distinct = {}, {}
    for t in TRACES:
        p = os.path.join(work, f"{t}.parquet")
        if not os.path.exists(p):
            subprocess.run([bin_, "convert", "-f", "mooncake", "--chunk-tokens", "256",
                            "-i", os.path.join(data, "mooncake", f"{t}_trace.jsonl"),
                            "-o", p], check=True, capture_output=True)
        a, _ = common.read(p)
        s = set()
        for c in a["chunks"]:
            s.update(c)
        paths[t], distinct[t] = p, len(s)
    return paths, distinct


def main():
    data, bin_ = sys.argv[1], sys.argv[2]
    jobs_n = int(sys.argv[3]) if len(sys.argv) > 3 else 4
    out_dir = os.path.join(data, "out-stranded")
    os.makedirs(out_dir, exist_ok=True)
    paths, distinct = prepare(data, bin_)

    jobs = []
    for t in TRACES:
        for g in GPUS:
            for gib in CPU_GIB + ["no-evict"]:
                cap = distinct[t] if gib == "no-evict" else gib * common.GIB // common.CHUNK_BYTES
                for o in ORDERS:
                    jobs.append((paths[t], t, g, gib, cap, o, None))
    rows = []
    ctx = mp.get_context("spawn")
    with ctx.Pool(jobs_n) as pool:
        for row, outs, _ in pool.imap_unordered(job, jobs):
            if outs is not None:
                name = f"{row['trace']}-{row['gpu']}-{row['cpu_gib']}.parquet"
                row["command_diffs"] = command_diffs(
                    bin_, paths[row["trace"]], os.path.join(out_dir, name), row["gpu"],
                    row["cpu_chunks"], outs, row["cpu_overflow_requests"])
            else:
                row["command_diffs"] = ""
            print(row["trace"], row["gpu"], row["cpu_gib"], row["order"],
                  "GET", row["get"], "stranded_get", row["stranded_get"], file=sys.stderr)
            rows.append(row)
    key = {t: i for i, t in enumerate(TRACES)}
    gk = {g: i for i, g in enumerate(GPUS)}
    ck = {c: i for i, c in enumerate(CPU_GIB + ["no-evict"])}
    rows.sort(key=lambda r: (key[r["trace"]], gk[r["gpu"]], ck[r["cpu_gib"]],
                             ORDERS.index(r["order"])))
    common.write_csv(os.path.join(RESULTS, "stranded.csv"), rows, FIELDS)

    # Controls.
    ctl, ok4 = control4()
    by = {(r["trace"], r["gpu"], r["cpu_gib"], r["order"]): r for r in rows}
    all_ok = ok4
    for t in TRACES:
        for g in GPUS:
            a, b = by[(t, g, "no-evict", "lmcache")], by[(t, g, "no-evict", "tail-first")]
            ident = a["digest"] == b["digest"]
            zero = a["cpu_evictions"] == 0 and b["cpu_evictions"] == 0
            strand0 = all(x[f] == 0 for x in (a, b) for f in
                          ("stranded_seen", "stranded_get", "stranded_gpu", "stranded_put"))
            hold = ident and zero and (strand0 if g == "off" else True)
            all_ok &= hold
            ctl.append(dict(control="C1", case=f"{t} gpu {g} cpu {a['cpu_chunks']} chunks",
                            expected="evictions 0, both orders identical"
                            + (", stranded 0" if g == "off" else ""),
                            observed=f"evictions {a['cpu_evictions']}/{b['cpu_evictions']}, "
                            f"digests {a['digest']}/{b['digest']}, stranded_seen "
                            f"{a['stranded_seen']}/{b['stranded_seen']}, stranded_gpu "
                            f"{a['stranded_gpu']}/{b['stranded_gpu']}",
                            holds=hold))
    lm = [r for r in rows if r["order"] == "lmcache"]
    bad = [r for r in lm if r["command_diffs"]]
    all_ok &= not bad
    ctl.append(dict(control="C2", case=f"{len(lm)} lmcache arms against cachesim kv tiers",
                    expected="0 differing requests and footer",
                    observed=f"{sum(r['command_diffs'] for r in lm)} differences in "
                    f"{len(bad)} arms", holds=not bad))
    rep = [r for r in rows if not r["repeat_identical"]]
    all_ok &= not rep
    ctl.append(dict(control="C3", case=f"{len(rows)} arms run twice",
                    expected="identical totals and per-request outputs",
                    observed=f"{len(rep)} arms differ", holds=not rep))
    for r in rows:
        if r["gpu"] != "off":
            continue
        hold = r["local_plus_get"] == CEILING[r["trace"]]
        all_ok &= hold
        ctl.append(dict(control="C5", case=f"{r['trace']} cpu {r['cpu_gib']} {r['order']}",
                        expected=f"local_chunks + GET = {CEILING[r['trace']]}",
                        observed=str(r["local_plus_get"]), holds=hold))
    common.write_csv(os.path.join(RESULTS, "stranded-controls.csv"), ctl,
                     ["control", "case", "expected", "observed", "holds"])

    # Judging (stranded-predictions.md).
    jrows = []
    for t in TRACES:
        for g in GPUS:
            for gib in CPU_GIB:
                a, b = by[(t, g, gib, "lmcache")], by[(t, g, gib, "tail-first")]
                d = (b["get"] - a["get"]) / a["get"] if a["get"] else 0
                judged = g == "off" and a["cpu_overflow_requests"] == 0 \
                    and b["cpu_overflow_requests"] == 0
                jrows.append(dict(
                    trace=t, gpu=g, cpu_gib=gib,
                    overflow_lmcache=a["cpu_overflow_requests"],
                    overflow_tail_first=b["cpu_overflow_requests"],
                    judged=judged, stranded_get_frac_lmcache=a["stranded_get_frac"],
                    get_lmcache=a["get"], get_tail_first=b["get"], get_change=round(d, 6),
                    local_lmcache=a["local_chunks"], local_tail_first=b["local_chunks"],
                    works_arm=judged and a["stranded_get_frac"] >= 0.01 and d <= -0.01,
                    lowers_get_1pct=judged and d <= -0.01))
    js = [r for r in jrows if r["judged"]]
    if any(r["works_arm"] for r in js):
        verdict = "works"
    elif not any(r["lowers_get_1pct"] for r in js):
        verdict = "refuted"
    else:
        verdict = "neither"
    common.write_csv(os.path.join(RESULTS, "stranded-judge.csv"), jrows, list(jrows[0]))
    print(f"judged arms: {len(js)}; verdict: {verdict}", file=sys.stderr)
    for c in ctl:
        if not c["holds"]:
            print("CONTROL FAILS", c, file=sys.stderr)
    if not all_ok:
        sys.exit("a control does not hold")
    print("all controls hold", file=sys.stderr)


if __name__ == "__main__":
    main()
