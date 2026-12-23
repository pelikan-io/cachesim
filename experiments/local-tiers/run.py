"""Driver for the local-tier experiment. Usage:

  /usr/bin/python3 -I run.py STAGE DATA_DIR CACHESIM_BINARY

DATA_DIR holds mooncake/<trace>_trace.jsonl (see run.sh); converted traces and
filter outputs are written under DATA_DIR/work and DATA_DIR/out. Result
tables go to results/ next to this file. Stages, in order:

  prepare    convert the three traces; input statistics
  examples   the design's Examples 1 and 2 through the command, counted
  controls   part 1: zero capacity (kv expand rows) and GPU only
  sweep      part 2: CPU sweep and ceiling
  cpugpu     part 3: CPU sweep with the H100 GPU on, and GPU off beside it
  gpu        part 3: GPU on
  instances  part 4: four instances, round-robin and prefix
  perinst    part 4: per-instance rows of the four-instance runs
  a1         part 5: request duration (extended model)
  a1g        part 5 diagnostic: a GPU that never evicts
  a5         part 6: finite remote (extended model), EXISTS leaves recency alone
  a5x        part 6 again, with each EXISTS hit refreshing the chunk's recency
  a5p        part 6 diagnostic: CPU hits stay pinned during the stores
  diag       part 3 mechanism: first chunk in the CPU tier with the GPU on,
             and loads larger than the CPU tier
  sizes      part 3 diagnostic: only requests up to a number of chunks
  summary    relative changes quoted in the doc, and the A1 load ratios
  a1c        A1 with bounded concurrency (run_conc.py, model_conc.py); reads
             the outputs of gpu and instances

Every command run is also run through tiers_model.py; a run whose output
differs from the model is reported in the `model_diffs` column and fails the
stage.
"""
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import model_ext  # noqa: E402
import tiers_model as tm  # noqa: E402
import capacities  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "results")
MODEL_CONFIG = os.path.join(HERE, "..", "..", "crates", "kvtrace", "tests",
                            "fixtures", "models", "qwen3-8b.json")
TRACES = ["conversation", "toolagent", "synthetic"]
SWEEP_GIB = [0, 1, 5, 20, 50, 100, 200, 500, 1024, 2048, 4096, 8192, 16384]
GPUS = {name: capacities.tokens(total) for name, total in capacities.GPUS}
A1_SETTINGS = [  # name, prefill tokens/s, decode tokens/s
    ("zero", None, None),
    ("prefill", 10_000, None),
    ("prefill+decode", 10_000, 50),
    ("slow", 2_500, 25),
]
A5_FRACTIONS = [0.01, 0.05, 0.1, 0.25, 0.5, 1.0]
GEOM = ["--model-config", MODEL_CONFIG, "--model-name", "Qwen/Qwen3-8B", "--tp", "1"]


class Ctx:
    def __init__(self, data, binary):
        self.data, self.bin = data, binary
        self.work = os.path.join(data, "work")
        self.out = os.path.join(data, "out")
        os.makedirs(self.work, exist_ok=True)
        os.makedirs(self.out, exist_ok=True)
        self.log = open(os.path.join(data, "commands.log"), "a")

    def trace(self, t):
        return os.path.join(self.work, f"{t}.parquet")

    def cmd(self, args):
        argv = [self.bin] + args
        self.log.write(" ".join(argv) + "\n")
        p = subprocess.run(argv, capture_output=True, text=True)
        self.log.write(p.stderr)
        self.log.flush()
        if p.returncode:
            sys.exit(f"command failed: {' '.join(argv)}\n{p.stderr}")
        return p.stderr

    def tiers(self, name, trace, gpu_tokens=0, cpu_bytes=0, disk_bytes=0,
              instances=1, router="round-robin", seed=0, inp=None):
        out = os.path.join(self.out, name + ".parquet")
        if os.path.exists(out):
            os.remove(out)
        self.cmd(["kv", "tiers", "-i", inp or self.trace(trace), "-o", out,
                  "--gpu-capacity-tokens", str(gpu_tokens),
                  "--cpu-bytes", str(cpu_bytes), "--disk-bytes", str(disk_bytes),
                  "--instances", str(instances), "--router", router,
                  "--router-seed", str(seed)] + GEOM)
        return out


def check_run(inp, out, router, n, seed, gpu_tokens, cpu_bytes, disk_bytes):
    """Model comparison and remote counts for one command output."""
    gpu = gpu_tokens // common.CHUNK_TOKENS
    cpu = cpu_bytes // common.CHUNK_BYTES
    disk = disk_bytes // common.CHUNK_BYTES
    q, diffs, m, tot = tm.compare(inp, out, common.CHUNK_TOKENS, router, n, seed,
                                  gpu, cpu, disk)
    b, _ = common.read(out)
    cnt = common.with_bytes(common.replay(b["chunks"], b["local_chunks"],
                                          b["gpu_skip_chunks"]))
    row = dict(requests=q, chunks_in=tot["chunks_in"], chunks_out=tot["out"],
               local_chunks=tot["local_chunks"], gpu_skip_chunks=tot["gpu_skip_chunks"],
               cpu_overflow_requests=m.overflow, gpu_chunks=gpu, cpu_chunks=cpu,
               requests_per_instance=" ".join(map(str, m.per_instance)),
               instances_used=sum(1 for x in m.per_instance if x),
               model_diffs=len(diffs), kv_expand_rows=tot["out"], **cnt)
    if diffs:
        print("MODEL DIFFERS", out, diffs[:3], file=sys.stderr)
    return row, b


COUNT_FIELDS = ["exists", "exists2", "exists_total", "batched_exists", "get", "put", "get_bytes", "put_bytes",
                "get_tib", "put_tib"]


def fail_on_diffs(rows):
    bad = [r for r in rows if r.get("model_diffs")]
    if bad:
        sys.exit(f"{len(bad)} runs differ from the model")


# ---------------------------------------------------------------- stages

def prepare(ctx):
    rows = []
    src = os.path.join(ctx.data, "mooncake")
    for t in TRACES:
        ctx.cmd(["convert", "-f", "mooncake", "--chunk-tokens", "256",
                 "-i", os.path.join(src, f"{t}_trace.jsonl"), "-o", ctx.trace(t)])
        a, md = common.read(ctx.trace(t))
        distinct = set()
        for c in a["chunks"]:
            distinct.update(c)
        ts = a["timestamp"]
        rows.append(dict(trace=t, requests=len(a["req_id"]),
                         chunks_in=sum(map(len, a["chunks"])),
                         distinct_chunks=len(distinct),
                         max_chunks=int(md["kvtrace.max_chunks"]),
                         requests_without_chunks=sum(1 for c in a["chunks"] if not c),
                         distinct_first_chunks=len({c[0] for c in a["chunks"] if c}),
                         span_s=(ts[-1] - ts[0]) / 1e9,
                         input_tokens=sum(a["input_tokens"]),
                         input_tokens_per_s=round(sum(a["input_tokens"]) / ((ts[-1] - ts[0]) / 1e9)),
                         output_tokens=sum(a["output_tokens"]),
                         max_input_tokens=max(a["input_tokens"]),
                         source_sha256=md["kvtrace.source.sha256"]))
    common.write_csv(os.path.join(RESULTS, "inputs.csv"), rows, list(rows[0]))
    geo = [dict(quantity=k, value=v) for k, v in [
        ("kv_bytes_per_token", capacities.KV_BYTES_PER_TOKEN),
        ("chunk_tokens", common.CHUNK_TOKENS),
        ("chunk_bytes", common.CHUNK_BYTES),
        ("cpu_chunks_at_5gib", 5 * common.GIB // common.CHUNK_BYTES),
        ("weights_bytes", capacities.WEIGHTS),
        ("max_position_embeddings", capacities.MAX_POSITION_EMBEDDINGS),
    ] + [(f"{name}_total_gib", total) for name, total in capacities.GPUS]
      + [(f"{name}_gpu_tokens", t) for name, t in sorted(GPUS.items())]
      + [(f"{name}_gpu_chunks", t // common.CHUNK_TOKENS) for name, t in sorted(GPUS.items())]
      + [("gpu_memory_utilization", capacities.UTIL),
         ("assumed_non_kv_gpu_bytes", capacities.OVERHEAD),
         ("gpu_block_tokens", capacities.BLOCK)]]
    assert capacities.KV_BYTES_PER_TOKEN * common.CHUNK_TOKENS == common.CHUNK_BYTES
    common.write_csv(os.path.join(RESULTS, "geometry.csv"), geo, ["quantity", "value"])


EX1 = dict(
    rows=[([1, 2, 3], 778), ([4, 5], 522), ([1, 2, 3, 6], 1034), ([4, 5, 8], 778), ([4, 5], 512)],
    gpu=4, cpu=4, disk=0,
    filt=[(1, 0, 3, 0), (1, 0, 2, 0), (4, 1, 1, 0), (1, 0, 1, 0), (0, 0, 0, 0)],
    ctrl=[(1, 0, 3, 0), (1, 0, 2, 0), (4, 3, 1, 0), (3, 2, 1, 0), (2, 2, 0, 0)],
)
EX2 = dict(
    rows=[([1, 2, 3, 4], 1024), ([1, 2, 3, 4], 1024), ([1, 2, 3], 768), ([1, 2], 522),
          ([5, 6, 7], 778), ([5, 6, 7], 778), ([1], 256), ([1, 2, 3, 4], 1034), ([1, 2, 3], 778)],
    gpu=4, cpu=3, disk=5,
    filt=[(1, 0, 4, 0), (0, 0, 0, 0), (0, 0, 0, 0), (0, 0, 0, 0), (1, 0, 3, 0),
          (0, 0, 0, 0), (0, 0, 0, 0), (2, 2, 0, 2), (1, 0, 0, 0)],
    ctrl=[(1, 0, 4, 0), (4, 4, 0, 0), (3, 3, 0, 0), (2, 2, 0, 0), (1, 0, 3, 0),
          (3, 3, 0, 0), (1, 1, 0, 0), (4, 4, 0, 0), (3, 3, 0, 0)],
)


def examples(ctx):
    rows, ok = [], True
    for name, ex in [("example1", EX1), ("example2", EX2)]:
        inp = os.path.join(ctx.work, name + ".parquet")
        recs = [dict(timestamp=i * 1000, req_id=i, input_tokens=T, output_tokens=10,
                     chunks=c, session_id=None) for i, (c, T) in enumerate(ex["rows"])]
        tm.write_v1(inp, recs, common.CHUNK_TOKENS)
        for arm, caps in [("filter", (ex["gpu"], ex["cpu"], ex["disk"])), ("control", (0, 0, 0))]:
            g, c, d = caps
            out = ctx.tiers(f"{name}-{arm}", None, gpu_tokens=g * 256,
                            cpu_bytes=c * common.CHUNK_BYTES, disk_bytes=d * common.CHUNK_BYTES,
                            inp=inp)
            b, _ = common.read(out)
            got = []
            held = set()  # the remote: everything earlier rows PUT
            for ch, L, gs in zip(b["chunks"], b["local_chunks"], b["gpu_skip_chunks"]):
                r = 0
                while r < len(ch) and ch[r] in held:
                    r += 1
                cnt = common.counts_zero()
                common.add_request(cnt, len(ch), L, gs, r)
                held.update(ch[r:])
                got.append((cnt["exists"], cnt["get"], cnt["put"], cnt["exists2"]))
            want = ex["filt"] if arm == "filter" else ex["ctrl"]
            tot = common.replay(b["chunks"], b["local_chunks"], b["gpu_skip_chunks"])
            match = got == want
            ok &= match
            rows.append(dict(example=name, arm=arm, exists=tot["exists"], exists2=tot["exists2"],
                             get=tot["get"], put=tot["put"],
                             kv_expand_rows=sum(map(len, b["chunks"])),
                             want_exists=sum(w[0] for w in want), want_exists2=sum(w[3] for w in want),
                             want_get=sum(w[1] for w in want), want_put=sum(w[2] for w in want),
                             rows_match=match))
    common.write_csv(os.path.join(RESULTS, "examples.csv"), rows, list(rows[0]))
    if not ok:
        sys.exit("examples: counts differ from the design's tables")


def expand(ctx, inp, name):
    out = os.path.join(ctx.out, name + ".expand.parquet")
    if os.path.exists(out):
        os.remove(out)
    ctx.cmd(["kv", "expand", "-i", inp, "-o", out] + GEOM)
    return pq.read_table(out).replace_schema_metadata(None)


def controls(ctx):
    rows = []
    gpu = GPUS["h100"]
    for t in TRACES:
        base = expand(ctx, ctx.trace(t), f"{t}-input")
        for router in ["round-robin", "session", "prefix"]:
            for n in [1, 4]:
                name = f"{t}-zero-{router}-{n}"
                out = ctx.tiers(name, t, instances=n, router=router)
                row, _ = check_run(ctx.trace(t), out, router, n, 0, 0, 0, 0)
                e = expand(ctx, out, name)
                rows.append(dict(trace=t, control="zero", router=router, instances=n,
                                 expand_rows_input=base.num_rows, expand_rows_output=e.num_rows,
                                 expand_equal=base.equals(e), chunks_equal="",
                                 local_chunks=row["local_chunks"],
                                 gpu_skip_chunks=row["gpu_skip_chunks"],
                                 requests_per_instance=row["requests_per_instance"],
                                 model_diffs=row["model_diffs"]))
        name = f"{t}-gpuonly-h100"
        out = ctx.tiers(name, t, gpu_tokens=gpu)
        row, b = check_run(ctx.trace(t), out, "round-robin", 1, 0, gpu, 0, 0)
        a, _ = common.read(ctx.trace(t))
        rows.append(dict(trace=t, control="gpu-only h100", router="round-robin", instances=1,
                         expand_rows_input=base.num_rows, expand_rows_output="",
                         expand_equal="", chunks_equal=a["chunks"] == b["chunks"],
                         local_chunks=row["local_chunks"], gpu_skip_chunks=row["gpu_skip_chunks"],
                         requests_per_instance=row["requests_per_instance"],
                         model_diffs=row["model_diffs"]))
    common.write_csv(os.path.join(RESULTS, "controls.csv"), rows, list(rows[0]))
    fail_on_diffs(rows)
    bad = [r for r in rows if r["expand_equal"] is False or r["chunks_equal"] is False
           or r["local_chunks"] != 0 or (r["control"] == "zero" and r["gpu_skip_chunks"] != 0)]
    if bad:
        sys.exit(f"controls: {len(bad)} controls failed: "
                 + ", ".join(f"{r['trace']} {r['control']} {r['router']} x{r['instances']}"
                             for r in bad))


RUN_FIELDS = ["requests", "chunks_in", "chunks_out", "local_chunks", "gpu_skip_chunks",
              "cpu_overflow_requests", "gpu_chunks", "cpu_chunks"] + COUNT_FIELDS + [
              "kv_expand_rows", "model_diffs"]


def sweep(ctx):
    rows = []
    for t in TRACES:
        a, _ = common.read(ctx.trace(t))
        ceil = common.ceiling(a["chunks"])
        for gib in SWEEP_GIB:
            cpu = gib * common.GIB
            out = ctx.tiers(f"{t}-cpu{gib}G", t, cpu_bytes=cpu)
            row, _ = check_run(ctx.trace(t), out, "round-robin", 1, 0, 0, cpu, 0)
            row.update(trace=t, cpu_gib=gib, ceiling=ceil,
                       local_frac=round(row["local_chunks"] / row["chunks_in"], 6),
                       ceiling_frac=round(ceil / row["chunks_in"], 6),
                       of_ceiling=round(row["local_chunks"] / ceil, 6))
            rows.append(row)
    common.write_csv(os.path.join(RESULTS, "sweep.csv"), rows,
                     ["trace", "cpu_gib", "local_frac", "ceiling", "ceiling_frac", "of_ceiling"]
                     + RUN_FIELDS)
    fail_on_diffs(rows)


CPUGPU_GIB = [5, 10, 15, 20, 30, 50, 100]


def cpugpu(ctx):
    """CPU sweep with the H100 GPU on, and with the GPU off at the same sizes."""
    rows = []
    for t in TRACES:
        for gname in ["off", "h100"]:
            gtok = GPUS.get(gname, 0)
            for gib in CPUGPU_GIB:
                cpu = gib * common.GIB
                out = ctx.tiers(f"{t}-cpugpu-{gname}-cpu{gib}G", t, gpu_tokens=gtok, cpu_bytes=cpu)
                row, _ = check_run(ctx.trace(t), out, "round-robin", 1, 0, gtok, cpu, 0)
                row.update(trace=t, gpu=gname, gpu_tokens=gtok, cpu_gib=gib)
                rows.append(row)
    common.write_csv(os.path.join(RESULTS, "cpu-gpu.csv"), rows,
                     ["trace", "gpu", "gpu_tokens", "cpu_gib"] + RUN_FIELDS)
    fail_on_diffs(rows)


def gpu_stage(ctx):
    rows = []
    for t in TRACES:
        for gname, gtok in [("off", 0)] + sorted(GPUS.items()):
            for cpu_gib in [0, 5]:
                if gname == "off" and cpu_gib == 0:
                    continue
                cpu = cpu_gib * common.GIB
                out = ctx.tiers(f"{t}-gpu{gname}-cpu{cpu_gib}G", t, gpu_tokens=gtok, cpu_bytes=cpu)
                row, _ = check_run(ctx.trace(t), out, "round-robin", 1, 0, gtok, cpu, 0)
                row.update(trace=t, gpu=gname, gpu_tokens=gtok, cpu_gib=cpu_gib)
                rows.append(row)
    common.write_csv(os.path.join(RESULTS, "gpu.csv"), rows,
                     ["trace", "gpu", "gpu_tokens", "cpu_gib"] + RUN_FIELDS)
    fail_on_diffs(rows)


def instances(ctx):
    rows = []
    cpu = 5 * common.GIB
    for t in TRACES:
        for gname in ["off", "h100"]:
            gtok = GPUS.get(gname, 0)
            for router in ["round-robin", "prefix"]:
                out = ctx.tiers(f"{t}-4x-{router}-gpu{gname}", t, gpu_tokens=gtok, cpu_bytes=cpu,
                                instances=4, router=router)
                row, _ = check_run(ctx.trace(t), out, router, 4, 0, gtok, cpu, 0)
                row.update(trace=t, router=router, instances=4, gpu=gname, cpu_gib_per_instance=5)
                rows.append(row)
    common.write_csv(os.path.join(RESULTS, "instances.csv"), rows,
                     ["trace", "router", "instances", "gpu", "cpu_gib_per_instance",
                      "requests_per_instance", "instances_used"] + RUN_FIELDS)
    fail_on_diffs(rows)


def perinst(ctx):
    """Per-instance rows of the four-instance runs: requests, longest prompt
    in chunks, and chunks served by the CPU tier. Reads the outputs the
    instances stage wrote."""
    rows = []
    for t in TRACES:
        a, _ = common.read(ctx.trace(t))
        for gname in ["off", "h100"]:
            for router in ["round-robin", "prefix"]:
                b, _ = common.read(os.path.join(ctx.out, f"{t}-4x-{router}-gpu{gname}.parquet"))
                for k in range(4):
                    idx = [i for i, x in enumerate(b["instance"]) if x == k]
                    rows.append(dict(trace=t, router=router, gpu=gname, instance=k,
                                     requests=len(idx),
                                     max_prompt_chunks=max((len(a["chunks"][i]) for i in idx),
                                                           default=0),
                                     chunks_in=sum(len(a["chunks"][i]) for i in idx),
                                     local_chunks=sum(b["local_chunks"][i] for i in idx),
                                     gpu_skip_chunks=sum(b["gpu_skip_chunks"][i] for i in idx)))
    common.write_csv(os.path.join(RESULTS, "instances-per-instance.csv"), rows, list(rows[0]))


# name, instances, GPU tokens; the command output each must reproduce
EXT_CONFIGS = [
    ("1x-gpuoff-cpu5G", 1, 0, "{t}-gpuoff-cpu5G"),
    ("1x-gpuh100-cpu5G", 1, GPUS["h100"], "{t}-gpuh100-cpu5G"),
    ("4x-rr-gpuoff-cpu5G", 4, 0, "{t}-4x-round-robin-gpuoff"),
    ("4x-rr-gpuh100-cpu5G", 4, GPUS["h100"], "{t}-4x-round-robin-gpuh100"),
]
EXT_FIELDS = ["requests", "chunks_out", "local_chunks", "gpu_skip_chunks",
              "cpu_overflow_requests"] + COUNT_FIELDS + [
              "dup_put", "re_put", "remote_evictions", "gpu_overcommit", "max_in_flight",
              "requests_per_instance", "matches_command", "counts_match_replay",
              "first_in_gpu", "first_in_cpu", "load_over_cpu"]
# A GPU of 400,000 chunks holds every distinct chunk of every trace, so it
# never evicts; the a1g diagnostic. No command output corresponds to it.
NOEVICT_GPU_TOKENS = 400_000 * 256
A1G_CONFIGS = [
    ("1x-gpu400kchunks-cpu5G", 1, NOEVICT_GPU_TOKENS, None),
    ("4x-rr-gpu400kchunks-cpu5G", 4, NOEVICT_GPU_TOKENS, None),
]


def ext_run(ctx, t, a, cfg, prefill=None, decode=None, remote=None, hold_pins=True,
            exists_touches=False, pin_stores=False):
    _, n, gtok, outname = cfg
    m = model_ext.ExtModel("round-robin", n, 0, gtok // 256, 5 * common.GIB // common.CHUNK_BYTES,
                           0, prefill_rate=prefill, decode_rate=decode, remote_chunks=remote,
                           hold_pins=hold_pins, exists_touches=exists_touches,
                           pin_stores=pin_stores)
    got = m.run(a)
    if outname is None:
        matches, counts_match = "", ""
    else:
        b, _ = common.read(os.path.join(ctx.out, outname.format(t=t) + ".parquet"))
        cmd = list(zip(b["chunks"], b["local_chunks"], b["gpu_skip_chunks"], b["instance"]))
        replay = common.replay(b["chunks"], b["local_chunks"], b["gpu_skip_chunks"])
        matches = [tuple(x) for x in got] == cmd
        counts_match = all(m.cnt[k] == replay[k] for k in replay)
    row = dict(requests=len(got), chunks_out=m.chunks_out, local_chunks=m.local_chunks,
               gpu_skip_chunks=m.gpu_skip_chunks, cpu_overflow_requests=m.overflow,
               dup_put=m.remote.dup_put, re_put=m.remote.re_put,
               remote_evictions=m.remote.evictions, gpu_overcommit=m.gpu_overcommit,
               max_in_flight=m.max_in_flight,
               requests_per_instance=" ".join(map(str, m.per_instance)),
               matches_command=matches, counts_match_replay=counts_match,
               first_in_gpu=m.first_in_gpu, first_in_cpu=m.first_in_cpu,
               load_over_cpu=m.load_over_cpu,
               **common.with_bytes(m.cnt))
    return row


# Diagnostic settings: CPU pins released at arrival, as at zero duration.
A1_PINS_NOT_HELD = [
    ("prefill+decode-pins-not-held", 10_000, 50),
    ("slow-pins-not-held", 2_500, 25),
]


def a1(ctx, configs=EXT_CONFIGS, csv_name="a1.csv", with_zero=True):
    rows = []
    for t in TRACES:
        a, _ = common.read(ctx.trace(t))
        for cfg in configs:
            settings = [(s, p, d, True) for s, p, d in A1_SETTINGS if with_zero or p]
            settings += [x + (False,) for x in A1_PINS_NOT_HELD]
            for sname, pre, dec, hold in settings:
                row = ext_run(ctx, t, a, cfg, prefill=pre, decode=dec, hold_pins=hold)
                row.update(trace=t, config=cfg[0], setting=sname,
                           prefill_tok_s=pre or "", decode_tok_s=dec or "",
                           gpu_chunks=cfg[2] // common.CHUNK_TOKENS)
                rows.append(row)
                print(t, cfg[0], sname, row["local_chunks"], row["matches_command"], file=sys.stderr)
    common.write_csv(os.path.join(RESULTS, csv_name), rows,
                     ["trace", "config", "setting", "prefill_tok_s", "decode_tok_s"] + EXT_FIELDS
                     + ["gpu_chunks"])
    if not all(r["matches_command"] and r["counts_match_replay"]
               for r in rows if r["setting"] == "zero"):
        sys.exit("a1: the zero setting does not reproduce the command")


def a1g(ctx):
    """A1 with a GPU that never evicts: the CPU hits that return with the GPU
    on do not come from an overcommitted GPU."""
    a1(ctx, configs=A1G_CONFIGS, csv_name="a1-gpu-noevict.csv", with_zero=False)
    rows = _csv("a1-gpu-noevict.csv")
    if any(r["gpu_overcommit"] != "0" for r in rows):
        sys.exit("a1g: the 400,000-chunk GPU overcommitted")


def a5(ctx, exists_touches=False, csv_name="a5.csv", configs=EXT_CONFIGS, pin_stores=False):
    rows = []
    for t in TRACES:
        a, _ = common.read(ctx.trace(t))
        distinct = len({x for c in a["chunks"] for x in c})
        for cfg in configs:
            for frac in A5_FRACTIONS:
                rc = int(distinct * frac)
                row = ext_run(ctx, t, a, cfg, remote=rc, exists_touches=exists_touches,
                              pin_stores=pin_stores)
                row.update(trace=t, config=cfg[0], remote_fraction=frac, remote_chunks=rc,
                           exists_touches=exists_touches, pin_stores=pin_stores,
                           remote_gib=round(rc * common.CHUNK_BYTES / common.GIB, 1))
                rows.append(row)
                print(t, cfg[0], frac, row["local_chunks"], row["matches_command"], file=sys.stderr)
    common.write_csv(os.path.join(RESULTS, csv_name), rows,
                     ["trace", "config", "exists_touches"] + (["pin_stores"] if pin_stores else [])
                     + ["remote_fraction", "remote_chunks", "remote_gib"] + EXT_FIELDS)
    if not pin_stores and not all(r["matches_command"] and r["counts_match_replay"]
                                  for r in rows if r["remote_fraction"] == 1.0):
        sys.exit("a5: the distinct-chunk remote does not reproduce the command")


def diag(ctx):
    """Part 3 mechanism: with the GPU on, how often each request's first chunk
    is in the CPU tier at lookup, and how often a request loads anything.
    Also the requests whose load (the design's c[max(Lc, G)..L + r)) is
    larger than the CPU tier, and larger than what the CPU tier can free
    while the request's own Lc hits are pinned (capacity - Lc), which LMCache
    cannot complete (see README)."""
    rows = []
    for t in TRACES:
        a, _ = common.read(ctx.trace(t))
        for gname in ["off", "h100", "h200"]:
            gtok = GPUS.get(gname, 0)
            cap = 5 * common.GIB // common.CHUNK_BYTES
            m = tm.Model("round-robin", 1, 0, common.CHUNK_TOKENS, gtok // 256, cap, 0)
            gpu, cpu, _ = m.inst[0]
            first_in_cpu = first_in_gpu = lc_pos = load_over = store_over = max_load = 0
            load_over_free = 0
            for c, T, sess in zip(a["chunks"], a["input_tokens"], a["session_id"]):
                if c and c[0] in cpu.d:
                    first_in_cpu += 1
                if c and c[0] in gpu.d:
                    first_in_gpu += 1
                # the load and store this request will do, from the state
                # before it (no disk tier here, so L = Lc)
                n = len(c)
                G = min(gpu.prefix(c), n, max(T - 1, 0) // common.CHUNK_TOKENS)
                Lc = cpu.prefix(c)
                r = 0
                while Lc + r < n and c[Lc + r] in m.remote:
                    r += 1
                loads = Lc + r - max(Lc, G) if Lc + r > G else 0
                load_over += loads > cap
                load_over_free += loads > cap - Lc
                store_over += n - Lc - r > cap
                max_load = max(max_load, loads)
                _, L, _, _ = m.serve(c, T, sess)
                assert L == Lc
                lc_pos += L > 0
            rows.append(dict(trace=t, gpu=gname, cpu_gib=5, requests=len(a["chunks"]),
                             first_chunk_in_cpu=first_in_cpu, requests_with_local_hit=lc_pos,
                             first_chunk_in_gpu=first_in_gpu, cpu_chunks=cap,
                             requests_load_over_cpu=load_over,
                             requests_load_over_free_cpu=load_over_free,
                             requests_store_over_cpu=store_over, max_load_chunks=max_load,
                             overflow_requests=m.overflow))
    common.write_csv(os.path.join(RESULTS, "diag-gpu-cpu.csv"), rows, list(rows[0]))


SIZES_MAX_CHUNKS = [100, 142, 143, 144, 200, None]


def sizes(ctx):
    """One instance, CPU 5 GiB (142 chunks), GPU off and H100, on the trace
    restricted to requests of at most N chunks. Run through tiers_model
    (which equals the command on every run above), not the command.

    max_cpu_write is the most chunks one request writes into the CPU tier
    (its loads, c[max(Lc, G)..L + r), plus its stores, c[L + r..n)).
    first_chunk_evictions is the number of requests during which a chunk that
    is c[0] of some request in the restricted trace leaves the CPU tier;
    second_chunk_evictions the same for c[1], not counting chunks that are
    also some request's c[0]."""
    rows = []
    for t in TRACES:
        a, _ = common.read(ctx.trace(t))
        for N in SIZES_MAX_CHUNKS:
            keep = [i for i, c in enumerate(a["chunks"]) if N is None or len(c) <= N]
            firsts = {a["chunks"][i][0] for i in keep if a["chunks"][i]}
            seconds = {a["chunks"][i][1] for i in keep if len(a["chunks"][i]) > 1} - firsts
            for gname in ["off", "h100"]:
                gtok = GPUS.get(gname, 0)
                m = tm.Model("round-robin", 1, 0, common.CHUNK_TOKENS, gtok // 256,
                             5 * common.GIB // common.CHUNK_BYTES, 0)
                gpu, cpu, _ = m.inst[0]
                local = max_write = ev0 = ev1 = 0
                for i in keep:
                    c, T = a["chunks"][i], a["input_tokens"][i]
                    n = len(c)
                    G = min(gpu.prefix(c), n, max(T - 1, 0) // common.CHUNK_TOKENS)
                    Lc = cpu.prefix(c)
                    r = 0
                    while Lc + r < n and c[Lc + r] in m.remote:
                        r += 1
                    loads = Lc + r - max(Lc, G) if Lc + r > G else 0
                    max_write = max(max_write, loads + n - Lc - r)
                    in0 = firsts & cpu.d.keys()
                    in1 = seconds & cpu.d.keys()
                    _, L, _, _ = m.serve(c, T, a["session_id"][i])
                    assert L == Lc
                    local += L
                    ev0 += bool(in0 - cpu.d.keys())
                    ev1 += bool(in1 - cpu.d.keys())
                rows.append(dict(trace=t, max_request_chunks=N if N is not None else "all",
                                 gpu=gname, cpu_gib=5, requests=len(keep),
                                 chunks_in=sum(len(a["chunks"][i]) for i in keep),
                                 local_chunks=local, overflow_requests=m.overflow,
                                 max_cpu_write=max_write, first_chunk_evictions=ev0,
                                 second_chunk_evictions=ev1))
    common.write_csv(os.path.join(RESULTS, "request-size.csv"), rows, list(rows[0]))


def _csv(name):
    import csv
    with open(os.path.join(RESULTS, name)) as f:
        return list(csv.DictReader(f))


def summary(ctx):
    """Relative changes quoted in the doc, from the other tables."""
    rows = []

    def add(table, trace, config, setting, metric, value, base):
        value, base = float(value), float(base)
        rows.append(dict(table=table, trace=trace, config=config, setting=setting,
                         metric=metric, value=value, baseline=base,
                         rel_change=round(value / base - 1, 4) if base else ""))

    gpu = _csv("gpu.csv")
    for r in gpu:
        if r["gpu"] == "off":
            continue
        base = next(b for b in gpu if b["trace"] == r["trace"] and b["gpu"] == "off"
                    and b["cpu_gib"] == "5") if r["cpu_gib"] == "5" else next(
                    b for b in _csv("sweep.csv") if b["trace"] == r["trace"] and b["cpu_gib"] == "0")
        for k in ["local_chunks", "exists", "exists_total", "get", "put"]:
            add("gpu", r["trace"], f"gpu-{r['gpu']}-cpu{r['cpu_gib']}G", "vs gpu off", k, r[k], base[k])
    for name in ["a1.csv", "a5.csv", "a5-exists-touch.csv"]:
        tab = _csv(name)
        for r in tab:
            if name == "a1.csv":
                base = next(b for b in tab if b["trace"] == r["trace"] and b["config"] == r["config"]
                            and b["setting"] == "zero")
                setting = r["setting"]
            else:
                base = next(b for b in tab if b["trace"] == r["trace"] and b["config"] == r["config"]
                            and b["remote_fraction"] == "1.0")
                setting = f"remote {r['remote_fraction']}"
            for k in ["local_chunks", "exists", "exists_total", "get", "put"]:
                add(name[:-4], r["trace"], r["config"], setting, k, r[k], base[k])
    common.write_csv(os.path.join(RESULTS, "summary.csv"), rows, list(rows[0]))

    # A1 offered load: input tokens per second per instance against the
    # assumed prefill rate.
    load = []
    for r in _csv("inputs.csv"):
        for n in [1, 4]:
            for sname, pre, _ in A1_SETTINGS:
                if not pre or sname == "prefill+decode":
                    continue
                per = float(r["input_tokens_per_s"]) / n
                load.append(dict(trace=r["trace"], instances=n, setting=sname,
                                 prefill_tok_s=pre, input_tok_s_per_instance=round(per),
                                 load_ratio=round(per / pre, 2)))
    common.write_csv(os.path.join(RESULTS, "a1-load.csv"), load, list(load[0]))


def a1c(ctx):
    import run_conc
    run_conc.stage(ctx.data)


def a5_exists_touch(ctx):
    a5(ctx, exists_touches=True, csv_name="a5-exists-touch.csv")


def a5_pin_stores(ctx):
    """GPU off: a request's CPU hits stay pinned during its stores too."""
    a5(ctx, csv_name="a5-pin-stores.csv", configs=[c for c in EXT_CONFIGS if c[2] == 0],
       pin_stores=True)


STAGES = dict(prepare=prepare, examples=examples, controls=controls, sweep=sweep,
              cpugpu=cpugpu, gpu=gpu_stage, instances=instances, perinst=perinst, a1=a1,
              a1g=a1g, a5=a5, a5x=a5_exists_touch, a5p=a5_pin_stores, diag=diag, sizes=sizes,
              summary=summary, a1c=a1c)

if __name__ == "__main__":
    stage, data, binary = sys.argv[1:4]
    STAGES[stage](Ctx(os.path.abspath(data), os.path.abspath(binary)))
