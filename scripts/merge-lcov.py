#!/usr/bin/env python3
"""Merge per-shard LCOV files into one combined lcov.info and enforce a line floor.

Used by ci.yml's `coverage-all-report` job after sharded `coverage-all` nextest
partitions finish. Sums DA (line), FNDA (function), and BRDA (branch) execution
counts across shards without requiring the compiled instrumented test binaries.
"""
import argparse
from collections import OrderedDict
from pathlib import Path
import sys


def parse_lcov(path: Path, files: OrderedDict) -> int:
    """Merge one LCOV file into `files`; return number of SF records parsed."""
    records = 0
    current = None
    text = path.read_text(encoding="utf-8")
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("SF:"):
            sf = line[3:]
            current = files.setdefault(sf, {
                "fn": OrderedDict(),     # name -> line_no
                "fnda": OrderedDict(),   # name -> count
                "da": OrderedDict(),     # line_no (int) -> count
                "brda": OrderedDict(),   # (line, block, branch) -> count or None ('-')
            })
            records += 1
        elif line == "end_of_record":
            current = None
        elif current is None:
            continue
        elif line.startswith("FN:"):
            rest = line[3:]
            line_no, _, name = rest.partition(",")
            if name and name not in current["fn"]:
                current["fn"][name] = line_no
        elif line.startswith("FNDA:"):
            rest = line[5:]
            count_s, _, name = rest.partition(",")
            if name:
                count = int(count_s)
                current["fnda"][name] = current["fnda"].get(name, 0) + count
        elif line.startswith("DA:"):
            parts = line[3:].split(",")
            if len(parts) >= 2:
                line_no = int(parts[0])
                count = int(parts[1])
                current["da"][line_no] = current["da"].get(line_no, 0) + count
        elif line.startswith("BRDA:"):
            parts = line[5:].split(",")
            if len(parts) == 4:
                key = (int(parts[0]), parts[1], parts[2])
                taken = None if parts[3] == "-" else int(parts[3])
                prev = current["brda"].get(key)
                if prev is None:
                    current["brda"][key] = taken
                elif taken is not None:
                    current["brda"][key] = prev + taken
    return records


def write_lcov(files: OrderedDict, output_path: Path) -> dict:
    """Write merged LCOV to output_path and return aggregate totals."""
    totals = {"lf": 0, "lh": 0, "fnf": 0, "fnh": 0, "brf": 0, "brh": 0}
    out_lines = []
    for sf, data in files.items():
        out_lines.append("TN:")
        out_lines.append(f"SF:{sf}")
        for name, line_no in data["fn"].items():
            out_lines.append(f"FN:{line_no},{name}")
        for name, count in data["fnda"].items():
            out_lines.append(f"FNDA:{count},{name}")
        fnf = len(data["fn"]) or len(data["fnda"])
        fnh = sum(1 for c in data["fnda"].values() if c > 0)
        if fnf:
            out_lines.append(f"FNF:{fnf}")
            out_lines.append(f"FNH:{fnh}")
        totals["fnf"] += fnf
        totals["fnh"] += fnh

        for line_no in sorted(data["da"]):
            out_lines.append(f"DA:{line_no},{data['da'][line_no]}")
        lf = len(data["da"])
        lh = sum(1 for c in data["da"].values() if c > 0)
        out_lines.append(f"LF:{lf}")
        out_lines.append(f"LH:{lh}")
        totals["lf"] += lf
        totals["lh"] += lh

        for (line_no, block, branch), taken in sorted(data["brda"].items()):
            taken_s = "-" if taken is None else str(taken)
            out_lines.append(f"BRDA:{line_no},{block},{branch},{taken_s}")
        brf = len(data["brda"])
        brh = sum(1 for t in data["brda"].values() if t is not None and t > 0)
        if brf:
            out_lines.append(f"BRF:{brf}")
            out_lines.append(f"BRH:{brh}")
        totals["brf"] += brf
        totals["brh"] += brh

        out_lines.append("end_of_record")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(out_lines) + ("\n" if out_lines else ""), encoding="utf-8")
    return totals


def format_summary(totals: dict, shard_count: int, file_count: int) -> str:
    def pct(hit: int, found: int) -> str:
        return f"{(100.0 * hit / found):.2f}%" if found else "0.00%"

    line_pct = pct(totals["lh"], totals["lf"])
    fn_pct = pct(totals["fnh"], totals["fnf"])
    br_pct = pct(totals["brh"], totals["brf"])
    lines = [
        f"Merged {shard_count} coverage shards across {file_count} source files",
        f"{'Metric':<12} {'Covered':>10} {'Total':>10} {'Coverage':>10}",
        "-" * 45,
        f"{'Lines':<12} {totals['lh']:>10} {totals['lf']:>10} {line_pct:>10}",
        f"{'Functions':<12} {totals['fnh']:>10} {totals['fnf']:>10} {fn_pct:>10}",
        f"{'Branches':<12} {totals['brh']:>10} {totals['brf']:>10} {br_pct:>10}",
        "-" * 45,
        f"TOTAL        {totals['lh']:>10} {totals['lf']:>10} {line_pct:>10}",
    ]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+", type=Path, help="Per-shard LCOV files")
    parser.add_argument("--output", required=True, type=Path, help="Merged LCOV output path")
    parser.add_argument("--summary", type=Path, help="Optional summary text output path")
    parser.add_argument("--floor", type=float, default=None, help="Minimum line coverage percent")
    parser.add_argument("--expected-shards", type=int, default=None, help="Require exact number of shard inputs")
    args = parser.parse_args(argv)

    if args.expected_shards is not None and len(args.inputs) != args.expected_shards:
        print(
            f"ERROR: expected {args.expected_shards} coverage shard files, found {len(args.inputs)}",
            file=sys.stderr,
        )
        return 3

    files = OrderedDict()
    for path in sorted(args.inputs):
        if not path.is_file():
            print(f"ERROR: coverage shard file not found: {path}", file=sys.stderr)
            return 3
        records = parse_lcov(path, files)
        if records == 0:
            print(f"ERROR: coverage shard file contained no records: {path}", file=sys.stderr)
            return 3

    totals = write_lcov(files, args.output)
    if totals["lf"] == 0:
        print("ERROR: merged LCOV report contains zero coverable lines", file=sys.stderr)
        return 3

    summary = format_summary(totals, len(args.inputs), len(files))
    sys.stdout.write(summary)
    if args.summary is not None:
        args.summary.parent.mkdir(parents=True, exist_ok=True)
        args.summary.write_text(summary, encoding="utf-8")

    line_pct = 100.0 * totals["lh"] / totals["lf"]
    if args.floor is not None and line_pct < args.floor:
        print(
            f"ERROR: line coverage {line_pct:.2f}% is below the {args.floor:g}% floor (see TOTAL above)",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
