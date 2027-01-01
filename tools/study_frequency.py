"""State sizing experiment. No production sketch or serialization format."""
import json
import math
from collections import Counter
from time import process_time


def bucket(value):
    if not value:
        return (0, 0)
    return (1 if value > 0 else -1, math.ceil(math.log(abs(value)) / STEP))


def center(key):
    sign, index = key
    return sign * math.exp(index * STEP) * (1 - EPSILON)


EPSILON = 0.01
STEP = math.log((1 + EPSILON) / (1 - EPSILON))
for name, data in [
    ("discrete", [i % 12 - 5 for i in range(100000)]),
    ("power", [(-1) ** i * 10 ** ((i % 10000) / 1000 - 5) for i in range(100000)]),
    ("wide", [(-1) ** i * 10 ** ((i % 10000) / 100 - 50) for i in range(100000)]),
]:
    start = process_time()
    exact = Counter(data)
    middle = process_time()
    merged = Counter()
    for i in range(0, len(data), 1000):
        merged.update(Counter(map(bucket, data[i:i + 1000])))
    end = process_time()
    assert merged == Counter(map(bucket, data))
    errors = [abs(center(bucket(x)) / x - 1) for x in data if x]
    print(json.dumps(dict(case=name, distinct=len(exact), bins=len(merged),
                          max_relative_error=max(errors), over_256=len(merged) > 256,
                          exact_cpu_ms=1000 * (middle - start),
                          log_cpu_ms=1000 * (end - middle))))
