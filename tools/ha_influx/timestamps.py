"""Nanosecond conversions for migration and test fixtures."""

import re
import calendar
import datetime as dt
import time

SECOND = 10**9


def stamp(t):
    s, ns = divmod(t, SECOND)
    return (
        time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(s))
        + (f".{ns:09d}".rstrip("0") if ns else "")
        + "Z"
    )


def nanos(value):
    m = re.fullmatch(
        r"(\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)?", value
    )
    if not m:
        raise ValueError("expected RFC3339 timestamp")
    base = dt.datetime.fromisoformat(
        m[1] + (m[3] if m[3] and m[3] != "Z" else "+00:00")
    )
    return calendar.timegm(base.utctimetuple()) * SECOND + int(
        (m[2] or "").ljust(9, "0")
    )
