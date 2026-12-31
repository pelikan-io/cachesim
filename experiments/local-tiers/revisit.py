"""Revisit-distance write admission for the CPU tier on Qwen-Bailian
(CACHESIM-73). Predictions: revisit-predictions.md. Write-up: revisit.md.
Usage:

  /usr/bin/python3 -I revisit.py DATA_DIR CACHESIM_BINARY [JOBS]

DATA_DIR holds bailian/qwen_{traceA,traceB,thinking,coder}_blksz_16.jsonl and
mooncake/conversation_trace.jsonl; their SHA-256 are checked. Converted
traces go to DATA_DIR/work, command outputs to DATA_DIR/out-revisit. Tables
go to results/revisit*.csv. Fails (non-zero exit) when any control does not
hold.
"""
import hashlib
import multiprocessing as mp
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import capacities  # noqa: E402
import model_revisit as mr  # noqa: E402
import tiers_model as tm  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
MODEL_CONFIG = os.path.join(HERE, "..", "..", "crates", "kvtrace", "tests",
                            "fixtures", "models", "qwen3-8b.json")
GEOM = ["--model-config", MODEL_CONFIG, "--model-name", "Qwen/Qwen3-8B", "--tp", "1"]

INPUTS = {
    "qwen_traceA": ("bailian", "bailian/qwen_traceA_blksz_16.jsonl",
                    "07cedc9ed8aff301994ac68ed4aede8123b7603673575eeba9dd677de663db17"),
    "qwen_thinking": ("bailian", "bailian/qwen_thinking_blksz_16.jsonl",
                      "41ac36d9d1b54d084eeb6b05e9d142ba9d02f8bf79cfc9fff418d8ab7cdee906"),
    "qwen_coder": ("bailian", "bailian/qwen_coder_blksz_16.jsonl",
                   "3d74974cebb7bccb69b1ca6ea210a44d9a3033443c0271ed015327284dea1aff"),
    "qwen_traceB": ("bailian", "bailian/qwen_traceB_blksz_16.jsonl",
                    "68e3f98e2d601d60d0abf4b89bc8a3654372abab7b1cde6373a13d0054379d59"),
    "conversation": ("mooncake", "mooncake/conversation_trace.jsonl",
                     "b8cbb061a85206d729d91cdc2981f43c9e0d99209dce588d3af5f7934408b9df"),
}
TRACES = list(INPUTS)
JUDGED = ["qwen_traceA", "qwen_thinking", "qwen_coder"]
CPU_GIB = [5, 10, 20, 50, 100]
GPUS = {"off": 0, "h100": capacities.tokens(dict(capacities.GPUS)["h100"])}
INSTANCES = [(1, "round-robin"), (4, "session")]
POLICIES = list(mr.POLICIES)

FIELDS = ["trace", "gpu", "instances", "router", "cpu_gib", "cpu_chunks", "gpu_chunks",
          "policy", "requests", "chunks_in", "cpu_inserts", "local_chunks",
          "gpu_skip_chunks", "get", "put", "exists_total", "local_plus_get",
          "cpu_overflow_requests", "requests_no_write", "requests_gate_on",
          "gate_on_share", "local_gate_on", "local_gate_off", "local_turn2",
          "samples", "rho_max", "rho_ge1_share", "native_rho_max",
          "native_rho_ge1_share", "out_digest", "digest", "repeat_identical",
          "model_diffs", "command_diffs"]

_TRACE = {}


def trace(path):
    if path not in _TRACE:
        a, _ = common.read(path)
        _TRACE.clear()
        _TRACE[path] = (a["chunks"], a["input_tokens"], a["session_id"], a["timestamp"])
    return _TRACE[path]


def run_model(path, policy, n, router, gpu_chunks, cpu_chunks, mutate=None):
    chunks, toks, sess, ts = trace(path)
    m = mr.Revisit(policy, router, n, 0, common.CHUNK_TOKENS, gpu_chunks, cpu_chunks,
                   ts[0], ts[-1], mutate=mutate)
    outs = [m.serve(c, t, s, x) for c, t, s, x in zip(chunks, toks, sess, ts)]
    m.finish()
    cnt = common.replay([o[0] for o in outs], [o[1] for o in outs], [o[2] for o in outs])
    rho = m.rho_all()
    tot = dict(
        requests=len(chunks), chunks_in=sum(map(len, chunks)),
        cpu_inserts=m.cpu_inserts(),
        local_chunks=sum(o[1] for o in outs), gpu_skip_chunks=sum(o[2] for o in outs),
        get=cnt["get"], put=cnt["put"], exists_total=cnt["exists"] + cnt["exists2"],
        cpu_overflow_requests=m.overflow,
        requests_no_write=sum(1 for d in m.decisions if not d[0]),
        requests_gate_on=m.requests_gate_on,
        gate_on_share=round(m.requests_gate_on / len(chunks), 6),
        local_gate_on=m.local_gate_on, local_gate_off=m.local_gate_off,
        local_turn2=m.local_turn2, samples=len(rho),
        rho_max=round(max(rho), 6), rho_ge1_share=round(sum(x >= 1 for x in rho) / len(rho), 6))
    tot["local_plus_get"] = tot["local_chunks"] + tot["get"]
    h = hashlib.sha256()
    for o in outs:
        h.update(repr(o).encode())
    tot["out_digest"] = h.hexdigest()[:16]
    h.update(repr(sorted(tot.items())).encode())
    h.update(repr(m.decisions).encode())
    h.update(repr(rho).encode())
    tot["digest"] = h.hexdigest()[:16]
    return tot, outs, m


def plain_model_diffs(path, n, router, gpu_chunks, cpu_chunks, outs):
    """Control 6: tiers_model.Model run directly against the native outputs."""
    chunks, toks, sess, _ = trace(path)
    m = tm.Model(router, n, 0, common.CHUNK_TOKENS, gpu_chunks, cpu_chunks, 0)
    return sum(1 for c, t, s, o in zip(chunks, toks, sess, outs) if m.serve(c, t, s) != o)


def command_diffs(bin_, path, out, gname, n, router, cpu_chunks, outs, overflow):
    """Control 3: `cachesim kv tiers` against the model, request by request."""
    if os.path.exists(out):
        os.remove(out)
    argv = [bin_, "kv", "tiers", "-i", path, "-o", out,
            "--gpu-capacity-tokens", str(GPUS[gname]),
            "--cpu-bytes", str(cpu_chunks * common.CHUNK_BYTES), "--disk-bytes", "0",
            "--instances", str(n), "--router", router, "--router-seed", "0"] + GEOM
    p = subprocess.run(argv, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(f"command failed: {' '.join(argv)}\n{p.stderr}")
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


def job(args):
    path, tname, gname, n, router, cpu_gib, cpu_chunks, policy, bin_, out_dir = args
    gpu_chunks = GPUS[gname] // common.CHUNK_TOKENS
    t1, outs, m = run_model(path, policy, n, router, gpu_chunks, cpu_chunks)
    t2, _, _ = run_model(path, policy, n, router, gpu_chunks, cpu_chunks)
    row = dict(trace=tname, gpu=gname, instances=n, router=router, cpu_gib=cpu_gib,
               cpu_chunks=cpu_chunks, gpu_chunks=gpu_chunks, policy=policy, **t1)
    row["repeat_identical"] = t1 == t2
    row["model_diffs"] = row["command_diffs"] = ""
    if policy == "native":
        row["model_diffs"] = plain_model_diffs(path, n, router, gpu_chunks, cpu_chunks, outs)
        name = f"{tname}-{gname}-{n}-{cpu_gib}.parquet"
        row["command_diffs"] = command_diffs(bin_, path, os.path.join(out_dir, name), gname,
                                             n, router, cpu_chunks, outs, m.overflow)
    return row


# ------------------------------------------------------------ control 5

D_HAND = 2
# (session, chunks); every request at timestamp 0. Expected (write, gate_on,
# delta) under revisit-nogate with D = 2, worked by hand in revisit.md.
HAND_RULE = [(1, [1]), (1, [1, 2]), (2, [5, 6, 7]), (1, [1, 2, 3]), (None, [8]),
             (2, [5, 6, 7, 9]), (1, [1, 2, 3, 4]), (1, [1]), (2, [5]), (1, [1, 2]),
             (2, [5, 6])]
HAND_RULE_EXPECT = {
    "revisit-nogate": [(False, True, None), (True, True, 0), (False, True, None),
                       (True, True, 3), (True, True, None), (False, True, 4),
                       (False, True, 5), (True, True, 0), (False, True, 5),
                       (True, True, 1), (False, True, 2)],
    "revisit-fvw-nogate": [(True, True, None), (True, True, 0), (True, True, None),
                           (True, True, 3), (True, True, None), (False, True, 4),
                           (False, True, 5), (True, True, 0), (False, True, 5),
                           (True, True, 1), (False, True, 2)],
}
# (timestamp s, session, chunks) under revisit-gate, D = 2.
HAND_GATE = [(0, 1, [1, 2, 3]), (5, 2, [7]), (100, 3, [8]), (120, 4, [9])]
HAND_GATE_EXPECT = dict(
    decisions=[(True, False, None), (False, True, None), (False, True, None),
               (True, False, None)],
    rho=[0.0] + [1.5] * 12 + [0.0] * 12, inserts=4)


def hand_rule(policy, mutate=None):
    m = mr.Revisit(policy, "round-robin", 1, 0, 256, 0, D_HAND, 0, 0, mutate=mutate)
    for s, c in HAND_RULE:
        m.serve(c, 4096, s, 0)
    m.finish()
    return m.decisions


def hand_gate(mutate=None):
    ns = mr.NS
    m = mr.Revisit("revisit-gate", "round-robin", 1, 0, 256, 0, D_HAND, 0, 120 * ns,
                   mutate=mutate)
    for t, s, c in HAND_GATE:
        m.serve(c, 4096, s, t * ns)
    m.finish()
    return dict(decisions=m.decisions, rho=m.rho_all(), inserts=m.cpu_inserts())


def control5():
    rows, ok = [], True
    cases = [("rule", "revisit-nogate", None, True), ("rule", "revisit-fvw-nogate", None, True),
             ("gate", "revisit-gate", None, True),
             ("rule", "revisit-nogate", "cutoff-le", False),
             ("rule", "revisit-nogate", "no-allowance", False),
             ("rule", "revisit-fvw-nogate", "cutoff-le", False),
             ("gate", "revisit-gate", "sample-after", False)]
    for kind, policy, mutate, want in cases:
        if kind == "rule":
            got, exp = hand_rule(policy, mutate), HAND_RULE_EXPECT[policy]
            bad = [i for i, (g, e) in enumerate(zip(got, exp)) if g != e]
            obs = "pass" if not bad and len(got) == len(exp) else \
                "fail at requests " + ",".join(map(str, bad))
        else:
            got, exp = hand_gate(mutate), HAND_GATE_EXPECT
            bad = [k for k in exp if got[k] != exp[k]]
            obs = "pass" if not bad else "fail: " + "; ".join(f"{k}={got[k]}" for k in bad)
        passed = obs == "pass"
        hold = passed == want
        ok &= hold
        rows.append(dict(control="C5", case=f"hand {kind} {policy} " + (mutate or "unmutated"),
                         expected="pass" if want else "fail", observed=obs, holds=hold))
    return rows, ok


# ------------------------------------------------------------ driver

def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def prepare(data, bin_):
    work = os.path.join(data, "work")
    os.makedirs(work, exist_ok=True)
    paths, inputs = {}, []
    for t, (fmt, rel, want) in INPUTS.items():
        src = os.path.join(data, rel)
        got = sha256(src)
        if got != want:
            sys.exit(f"{src}: SHA-256 {got}, want {want}")
        p = os.path.join(work, f"{t}.parquet")
        if os.path.exists(p):
            os.remove(p)
        subprocess.run([bin_, "convert", "-f", fmt, "--chunk-tokens", "256", "-i", src,
                        "-o", p], check=True, capture_output=True)
        a, md = common.read(p)
        ts = a["timestamp"]
        inputs.append(dict(
            trace=t, file=os.path.basename(src), sha256=got, requests=len(ts),
            chunks=sum(map(len, a["chunks"])),
            null_sessions=sum(1 for s in a["session_id"] if s is None),
            sessions=md.get("kvtrace.converter.sessions", ""),
            multi_request_sessions=md.get("kvtrace.converter.multi_request_sessions", ""),
            span_s=round((ts[-1] - ts[0]) / 1e9, 3)))
        paths[t] = p
    common.write_csv(os.path.join(RESULTS, "revisit-inputs.csv"), inputs, list(inputs[0]))
    return paths


def main():
    data, bin_ = sys.argv[1], sys.argv[2]
    jobs_n = int(sys.argv[3]) if len(sys.argv) > 3 else 8
    out_dir = os.path.join(data, "out-revisit")
    os.makedirs(out_dir, exist_ok=True)
    paths = prepare(data, bin_)

    jobs = []
    for t in TRACES:
        for g in GPUS:
            for n, router in INSTANCES:
                for gib in CPU_GIB:
                    cap = gib * common.GIB // common.CHUNK_BYTES
                    for p in POLICIES:
                        jobs.append((paths[t], t, g, n, router, gib, cap, p, bin_, out_dir))
    rows = []
    with mp.get_context("spawn").Pool(jobs_n) as pool:
        for row in pool.imap_unordered(job, jobs, chunksize=5):
            rows.append(row)
    print(f"{len(rows)} arms", file=sys.stderr)
    key = lambda r: (TRACES.index(r["trace"]), list(GPUS).index(r["gpu"]), r["instances"],
                     r["cpu_gib"], POLICIES.index(r["policy"]))
    rows.sort(key=key)
    arm = lambda r: (r["trace"], r["gpu"], r["instances"], r["cpu_gib"])
    by = {arm(r) + (r["policy"],): r for r in rows}
    for r in rows:
        nat = by[arm(r) + ("native",)]
        r["native_rho_max"] = nat["rho_max"]
        r["native_rho_ge1_share"] = nat["rho_ge1_share"]
    common.write_csv(os.path.join(RESULTS, "revisit.csv"), rows, FIELDS)

    # Controls.
    ctl, ok = control5()
    arms = sorted({arm(r) for r in rows}, key=lambda a: key(by[a + ("native",)]))
    # C1: Mooncake conversation, every revisit arm identical to native.
    bad = []
    for a in arms:
        if a[0] != "conversation":
            continue
        nat = by[a + ("native",)]
        for p in POLICIES[1:]:
            r = by[a + (p,)]
            if (r["out_digest"], r["cpu_inserts"]) != (nat["out_digest"], nat["cpu_inserts"]):
                bad.append(a + (p,))
    n1 = sum(1 for a in arms if a[0] == "conversation") * (len(POLICIES) - 1)
    # The same comparison with the null-session bypass removed must differ.
    gpu_chunks = 0
    for p in ("revisit-gate", "revisit-nogate"):
        mt, _, _ = run_model(paths["conversation"], p, 1, "round-robin", gpu_chunks, 142,
                             mutate="null-rule")
        nat = by[("conversation", "off", 1, 5, "native")]
        differs = (mt["out_digest"], mt["cpu_inserts"]) != (nat["out_digest"], nat["cpu_inserts"])
        ok &= differs
        ctl.append(dict(control="C1m", case=f"conversation gpu off x1 5 GiB {p}, mutation "
                        "null-rule (null session not bypassed)",
                        expected="differs from native",
                        observed=f"local {mt['local_chunks']} against {nat['local_chunks']}, "
                        f"inserts {mt['cpu_inserts']} against {nat['cpu_inserts']}",
                        holds=differs))
    ok &= not bad
    ctl.append(dict(control="C1", case=f"conversation: {n1} revisit arms against native",
                    expected="identical per-request outputs and CPU inserts",
                    observed=f"{len(bad)} differ" + (f": {bad[:5]}" if bad else ""),
                    holds=not bad))
    # C2: gated arms identical to native where native rho < 1 at every sample.
    lowrho = [a for a in arms if a[0] != "conversation" and by[a + ("native",)]["rho_max"] < 1]
    bad = []
    for a in lowrho:
        nat = by[a + ("native",)]
        for p in ("revisit-gate", "revisit-fvw-gate"):
            r = by[a + (p,)]
            if (r["out_digest"], r["cpu_inserts"], r["requests_gate_on"]) != \
                    (nat["out_digest"], nat["cpu_inserts"], 0):
                bad.append(a + (p,))
    ok &= not bad
    ctl.append(dict(control="C2", case=f"{len(lowrho)} Bailian arms with native rho < 1 at every "
                    f"sample, 2 gated policies each: " + "; ".join(
                        f"{a[0]} gpu {a[1]} x{a[2]} {a[3]} GiB" for a in lowrho),
                    expected="identical per-request outputs and CPU inserts; gate never on",
                    observed=(f"{len(bad)} differ" if lowrho else "not exercised: no such arm"),
                    holds=not bad))
    nat = [r for r in rows if r["policy"] == "native"]
    badc = [r for r in nat if r["command_diffs"]]
    ok &= not badc
    ctl.append(dict(control="C3", case=f"{len(nat)} native arms against cachesim kv tiers",
                    expected="0 differing requests and overflow footer",
                    observed=f"{sum(r['command_diffs'] for r in nat)} differences in "
                    f"{len(badc)} arms", holds=not badc))
    rep = [r for r in rows if not r["repeat_identical"]]
    ok &= not rep
    ctl.append(dict(control="C4", case=f"{len(rows)} arms run twice",
                    expected="identical digest (outputs, totals, decisions, rho samples)",
                    observed=f"{len(rep)} arms differ", holds=not rep))
    badm = [r for r in nat if r["model_diffs"]]
    ok &= not badm
    ctl.append(dict(control="C6", case=f"{len(nat)} native arms against tiers_model.Model",
                    expected="0 differing requests",
                    observed=f"{sum(r['model_diffs'] for r in nat)} differences in "
                    f"{len(badm)} arms", holds=not badm))
    common.write_csv(os.path.join(RESULTS, "revisit-controls.csv"), ctl,
                     ["control", "case", "expected", "observed", "holds"])

    # Judging (revisit-predictions.md), GPU off.
    jrows = []
    for a in arms:
        if a[0] not in JUDGED or a[1] != "off":
            continue
        nat = by[a + ("native",)]
        g, ng = by[a + ("revisit-gate",)], by[a + ("revisit-nogate",)]
        fg, fng = by[a + ("revisit-fvw-gate",)], by[a + ("revisit-fvw-nogate",)]
        high = nat["rho_max"] >= 1
        jrows.append(dict(
            trace=a[0], instances=a[2], cpu_gib=a[3], native_rho_max=nat["rho_max"],
            native_rho_ge1_share=nat["rho_ge1_share"], high_turnover=high,
            native_inserts=nat["cpu_inserts"], gate_inserts=g["cpu_inserts"],
            native_local=nat["local_chunks"], gate_local=g["local_chunks"],
            nogate_local=ng["local_chunks"], fvw_gate_local=fg["local_chunks"],
            fvw_nogate_local=fng["local_chunks"],
            gate_on_share=g["gate_on_share"], fvw_gate_on_share=fg["gate_on_share"],
            p1=(g["cpu_inserts"] < nat["cpu_inserts"] and
                g["local_chunks"] > nat["local_chunks"]) if high else "",
            p2=(ng["local_chunks"] < nat["local_chunks"]) if not high else "",
            p3_gate=(g["local_chunks"] < fg["local_chunks"]) if high else "",
            p3_nogate=(ng["local_chunks"] < fng["local_chunks"]) if high else ""))
    common.write_csv(os.path.join(RESULTS, "revisit-judge.csv"), jrows, list(jrows[0]))
    verdicts = []
    for t in JUDGED:
        js = [r for r in jrows if r["trace"] == t]
        for pid in ("p1", "p2", "p3_gate", "p3_nogate"):
            tested = [r for r in js if r[pid] != ""]
            held = sum(1 for r in tested if r[pid])
            failed = len(tested) - held
            if not tested:
                v = "untested"
            elif failed * 2 >= len(tested):
                v = "refuted"
            else:
                v = "held"
            note = ""
            if not tested and pid in ("p1", "p3_gate", "p3_nogate"):
                note = f"largest native rho {max(r['native_rho_max'] for r in js)}"
            if not tested and pid == "p2":
                note = f"smallest per-arm max native rho {min(r['native_rho_max'] for r in js)}"
            verdicts.append(dict(trace=t, prediction=pid, arms=len(tested), held=held,
                                 failed=failed, verdict=v, note=note))
    common.write_csv(os.path.join(RESULTS, "revisit-verdicts.csv"), verdicts, list(verdicts[0]))
    for v in verdicts:
        print(v, file=sys.stderr)
    for c in ctl:
        print(("ok   " if c["holds"] else "FAILS"), c["control"], c["case"][:80], c["observed"][:80],
              file=sys.stderr)
    if not ok:
        sys.exit("a control does not hold")
    print("all controls hold", file=sys.stderr)


if __name__ == "__main__":
    main()
