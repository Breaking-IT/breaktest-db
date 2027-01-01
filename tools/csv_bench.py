"""Measure standalone CLI time and peak RSS on macOS/Linux. Verify every output byte."""
import argparse
import filecmp
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time


def measure(binary, count):
    with tempfile.TemporaryDirectory() as tmp:
        source, target = Path(tmp, "input.csv"), Path(tmp, "output.csv")
        with source.open("w", newline="") as out:
            out.write("time,host,v,enabled\n")
            for i in range(count):
                out.write(f"{i // 2},host{i % 8},{i % 100},true\n")
        subprocess.run([binary, "create", "database", "lab", "--local", tmp],
                       stdout=subprocess.DEVNULL, check=True)
        for command, path, options in [
            ("import", source, ["--create", "--time-unit", "ms"]),
            ("export", target, []),
        ]:
            args = [binary, command, "cpu", "--local", tmp, "-d", "lab", "--file", path, *options]
            start = time.perf_counter()
            with subprocess.Popen(args, stdout=subprocess.DEVNULL) as proc:
                _, status, usage = os.wait4(proc.pid, 0)
                proc.returncode = os.waitstatus_to_exitcode(status)
                if proc.returncode:
                    raise subprocess.CalledProcessError(proc.returncode, args)
            seconds = time.perf_counter() - start
            rss = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
            print(json.dumps(dict(command=command, rows=count, seconds=round(seconds, 3),
                                  rows_per_second=round(count/seconds), peak_rss_bytes=rss)))
        if not filecmp.cmp(source, target, shallow=False):
            raise RuntimeError("CSV round trip differed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--rows", nargs="+", type=int, default=[100_000, 1_000_000])
    opts = parser.parse_args()
    for n in opts.rows:
        measure(opts.binary, n)
