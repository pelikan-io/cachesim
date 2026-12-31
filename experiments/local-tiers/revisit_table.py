"""Write results/revisit-table.md, the per-arm table of results/revisit.csv
(CACHESIM-73). Usage: /usr/bin/python3 -I revisit_table.py"""
import csv
import os

HERE = os.path.dirname(os.path.abspath(__file__))
COLS = [("policy", "policy"), ("cpu_inserts", "CPU inserts"), ("local_chunks", "local"),
        ("gpu_skip_chunks", "gpu_skip"), ("get", "GET"), ("local_turn2", "local, turn 2"),
        ("gate_on_share", "gate-on share"), ("native_rho_ge1_share", "native ρ ≥ 1 share"),
        ("native_rho_max", "native ρ max")]


def num(v):
    try:
        f = float(v)
    except ValueError:
        return v
    return f"{int(f):,}" if f == int(f) and "." not in v else f"{f:.4f}"


def main():
    rows = list(csv.DictReader(open(os.path.join(HERE, "results", "revisit.csv"))))
    out = ["# Revisit admission, every arm (generated from revisit.csv by revisit_table.py)",
           "", "GET is remote GET replayed from the arm's output. `local, turn 2` is "
           "`local_chunks` on requests whose session had exactly one earlier request on "
           "the instance. Shares are fractions. Native ρ columns are the native arm's "
           "samples (5 s apart, 60 s windows, every instance).", ""]
    arm = None
    for r in rows:
        a = (r["trace"], r["gpu"], r["instances"], r["cpu_gib"])
        if a != arm:
            arm = a
            out += ["", f"## {a[0]}, GPU {a[1]}, {a[2]} instance(s), CPU {a[3]} GiB "
                    f"({r['cpu_chunks']} chunks)", "",
                    "| " + " | ".join(h for _, h in COLS) + " |",
                    "|" + "---|" * len(COLS)]
        out.append("| " + " | ".join(num(r[k]) if k != "policy" else r[k] for k, _ in COLS)
                   + " |")
    with open(os.path.join(HERE, "results", "revisit-table.md"), "w") as f:
        f.write("\n".join(out) + "\n")


if __name__ == "__main__":
    main()
