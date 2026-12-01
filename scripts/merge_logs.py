"""Merge the 3 node logs into one timeline, sorted by time (owner: Salma).

Each node writes JSON lines to logs/node<ID>.log with a "ts" field (Unix time).
This script reads all of them, sorts every line by "ts" and prints one
timeline, so you can follow a split, failover or election across nodes.

Usage (on the Mac, after `bash scripts/vm.sh logs`):
    python3 scripts/merge_logs.py                       # logs/vms/node*.log
    python3 scripts/merge_logs.py --minutes 5           # only the last 5 minutes
    python3 scripts/merge_logs.py --events ELECTION_START,COORDINATOR_ELECTED,NODE_DEAD
    python3 scripts/merge_logs.py --out merged.log      # also save to a file
    python3 scripts/merge_logs.py logs/node*.log        # local run logs instead

Note: the 3 VMs have separate clocks, so the order of events that happen
within a few milliseconds on different nodes is only as good as clock sync.
"""
import argparse
import glob
import json
import sys
import time

COLORS = {1: "\033[36m", 2: "\033[33m", 3: "\033[35m"}   # cyan, yellow, magenta
RESET = "\033[0m"
COLUMN = {1: 0, 2: 4, 3: 8}   # indent per node so the 3 nodes are easy to tell apart


def read_lines(paths):
    entries, skipped = [], 0
    for path in paths:
        with open(path) as f:
            for raw in f:
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    e = json.loads(raw)
                except ValueError:
                    skipped += 1
                    continue
                if "ts" not in e:          # lines from before "ts" was added to logger.py
                    skipped += 1
                    continue
                entries.append(e)
    entries.sort(key=lambda e: (e["ts"], e.get("node") or 0))
    return entries, skipped


def format_entry(e, color):
    node = e.get("node")
    fields = " ".join(f"{k}={json.dumps(v)}" for k, v in e.items()
                      if k not in ("t", "ts", "node", "event"))
    text = f"{e.get('t', '?')}  {' ' * COLUMN.get(node, 0)}node{node}  {e.get('event', '?'):<20} {fields}"
    if color and node in COLORS:
        text = COLORS[node] + text + RESET
    return text


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("files", nargs="*", help="log files (default: logs/vms/node*.log)")
    p.add_argument("--minutes", type=float, help="only show the last N minutes (relative to the newest line)")
    p.add_argument("--events", help="comma-separated event names to keep, e.g. SPLIT,MAP_COMMIT")
    p.add_argument("--out", help="also write the plain timeline to this file")
    p.add_argument("--no-color", action="store_true")
    args = p.parse_args()

    paths = args.files or sorted(glob.glob("logs/vms/node*.log"))
    if not paths:
        sys.exit("No log files found. Run `bash scripts/vm.sh logs` first, or pass files.")

    entries, skipped = read_lines(paths)
    if args.minutes and entries:
        cutoff = entries[-1]["ts"] - args.minutes * 60
        entries = [e for e in entries if e["ts"] >= cutoff]
    if args.events:
        keep = {x.strip().upper() for x in args.events.split(",")}
        entries = [e for e in entries if e.get("event") in keep]

    color = sys.stdout.isatty() and not args.no_color
    for e in entries:
        print(format_entry(e, color))

    if args.out:
        with open(args.out, "w") as f:
            for e in entries:
                f.write(format_entry(e, False) + "\n")

    first = time.strftime("%H:%M:%S", time.localtime(entries[0]["ts"])) if entries else "-"
    last = time.strftime("%H:%M:%S", time.localtime(entries[-1]["ts"])) if entries else "-"
    print(f"\n{len(entries)} events from {len(paths)} files, {first} - {last}"
          + (f" ({skipped} old/invalid lines skipped)" if skipped else "")
          + (f"; saved to {args.out}" if args.out else ""), file=sys.stderr)


if __name__ == "__main__":
    main()
