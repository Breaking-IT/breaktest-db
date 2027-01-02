"""Alternate two schema_bench builds on identical batches, sampling Linux RSS separately.

Supply directories containing "embedded", as for run_profile_bench.py. For comparisons
with older releases, build the same examples/schema_bench.rs in both source trees.
--seconds covers synthetic time, not wall time. Without it, use the short CI fixture.
"""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time


def snapshot(pid, binary):
    # Break down resident pages of this benchmark child only. A mapping's
    # anonymous COW pages are already counted in RssAnon, so exclude them.
    proc = Path("/proc") / str(pid)
    with (proc / "status").open() as f:
        status = {line.split(":")[0]: int(line.split()[1])
                  for line in f if line.startswith(("VmRSS:", "RssAnon:", "RssFile:"))}
    if "VmRSS" not in status:  # already exiting
        return None
    own = False
    mapped = 0
    with (proc / "smaps").open() as f:
        for line in f:
            if "-" in line.split(None, 1)[0]:
                own = line.rstrip().endswith(" " + binary)
            elif own and line.startswith("Rss:"):
                mapped += int(line.split()[1])
            elif own and line.startswith("Anonymous:"):
                mapped -= int(line.split()[1])
    return dict(rss=status["VmRSS"], anonymous=status["RssAnon"],
                file=status["RssFile"], executable=mapped)


def probe(folder, env, interval):
    binary = str((folder / "embedded").resolve())
    peak = None
    with subprocess.Popen([binary], env=env, stdout=subprocess.PIPE) as child:
        start = time.monotonic()
        while child.poll() is None:
            try:
                sample = snapshot(child.pid, binary)
            except (ProcessLookupError, FileNotFoundError):
                break
            if sample and sample["executable"] and (peak is None or sample["rss"] > peak["rss"]):
                peak = dict(ms=round(1000 * (time.monotonic() - start), 2), **sample)
            time.sleep(interval)
        result = json.load(child.stdout)
        if child.wait():
            raise subprocess.CalledProcessError(child.returncode, binary)
    if peak is None:
        raise RuntimeError("no Linux RSS samples collected")
    return result, peak


def measure(args, env):
    builds = [("baseline", args.baseline), ("candidate", args.candidate)]
    samples = {name: [] for name, _ in builds}
    probes = {name: [] for name, _ in builds}
    runner = Path(__file__).with_name("run_profile_bench.py")
    hashes = {}
    for pair in range(args.rounds + args.probes):
        diagnostic = pair >= args.rounds
        for name, folder in builds[::1 if pair % 2 == 0 else -1]:
            if diagnostic:
                row, peak = probe(folder, env, args.interval_ms / 1000)
                probes[name].append(peak)
            else:
                cmd = [sys.executable, runner, folder, "--worker", "embedded",
                       "--profile", args.profile]
                row = json.loads(subprocess.check_output(cmd, env=env))
                samples[name].append(row)
            if row.get("streamed_seconds") != args.seconds:
                raise RuntimeError(f"{name}: build both drivers with the same streaming example")
            for key in ("live_sha256", "results_sha256"):
                if hashes.setdefault(key, row[key]) != row[key]:
                    raise RuntimeError(f"{name} pair {pair + 1}: {key} mismatch")
            print("probe" if diagnostic else "timed", pair + 1, name,
                  round(row["rows_per_s"]), "rows/s", file=sys.stderr, flush=True)
    medians = {
        name: {k: statistics.median(r[k] for r in rows) for k in rows[0]
               if not k.endswith("sha256")} for name, rows in samples.items()
    }
    print(json.dumps(dict(seconds=args.seconds or 50, streamed=bool(args.seconds),
                          medians=medians, samples=samples, peak_samples_kib=probes), indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("profile", type=Path)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--seconds", type=int)
    parser.add_argument("--probes", type=int, default=0, help="additional Linux pairs outside timings")
    parser.add_argument("--interval-ms", type=int, default=5)
    args = parser.parse_args()
    if args.rounds < 1 or args.interval_ms < 1 or args.probes < 0:
        parser.error("require positive rounds and interval, and nonnegative probes")
    if args.probes and not sys.platform.startswith("linux"):
        parser.error("RSS probes require Linux procfs")
    if args.seconds is not None and not 50 <= args.seconds <= (2**31 - 1) // 1500:
        parser.error("unsupported fixture duration")
    with tempfile.TemporaryDirectory() as root:
        env = dict(os.environ, TMPDIR=root, BT_STORAGE_PROFILE="1",
                   BT_RUN_PROFILE=str(args.profile), BT_BENCH_BLOCK_SECONDS="10")
        for key in ("BT_EXPORT_FIXTURE", "BT_FIXTURE_MS", "BT_FIXTURE_BATCH_MS",
                    "BT_BENCH_STREAM_DIR", "BT_BENCH_LEGACY_COLUMNS", "BT_STORAGE_PROFILE_LEGACY_BUDGETS"):
            env.pop(key, None)
        if args.seconds:
            env["BT_FIXTURE_SECONDS"] = str(args.seconds)
            with tempfile.TemporaryDirectory(dir=root) as fixture:
                subprocess.run([(args.baseline / "embedded").resolve()], check=True,
                               env=dict(env, BT_EXPORT_FIXTURE=fixture))
                env["BT_BENCH_STREAM_DIR"] = fixture
                measure(args, env)
        else:
            measure(args, env)


if __name__ == "__main__":
    main()
