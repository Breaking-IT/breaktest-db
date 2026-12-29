"""Compare two compiled request fixtures without timing the database.

Build tools/request_fixture.cpp from both trees with the same compiler, standard
library, -O3 -std=c++17 -DBT_COLUMNS_ZSTD -fPIC -shared and -lzstd. Pass the
two library paths in baseline, candidate order. Timings include encoding only.
"""
import argparse
import ctypes as ct
from pathlib import Path
from statistics import median
from time import process_time_ns


def load(path):
    lib = ct.CDLL(str(path.resolve()))
    lib.init_fixture.restype = ct.c_void_p
    lib.encode_batch.restype = ct.c_void_p
    lib.init_fixture(100000)
    return lib


def encode(lib, fmt, summary, start, end):
    size = ct.c_int()
    ptr = lib.encode_batch(fmt, summary, start, end, ct.byref(size))
    if not ptr or size.value <= 0:
        raise ValueError("Check fixture build flags and Zstd support")
    return ptr, size.value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    libs = [load(p) for p in (args.baseline, args.candidate)]
    for fmt in (5, 6):
        for summary, stop in [(0, 100000), (1, 2000)]:
            for a, b in [(0, 0), (0, 1), (17, 256), (1, 1024), (stop // 2, stop)]:
                frames = [ct.string_at(*encode(lib, fmt, summary, a, b)) for lib in libs]
                if frames[0] != frames[1]:
                    raise ValueError((fmt, summary, a, b))
        changes = []
        for pair in range(24):
            times = [0, 0]
            for i in (0, 1) if pair % 2 == 0 else (1, 0):
                start = process_time_ns()
                for _ in range(8):
                    encode(libs[i], fmt, 0, 0, 50000)
                times[i] = process_time_ns() - start
            changes.append(times[1] / times[0] - 1)
        print(f"BTC{fmt - 4} paired CPU {median(changes):+.2%}, "
              f"{sum(x > 0 for x in changes)}/{len(changes)} slower")


if __name__ == "__main__":
    main()
