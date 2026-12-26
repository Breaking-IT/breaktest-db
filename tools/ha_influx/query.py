"""Grammar shared by the read-only InfluxQL and Flux subsets."""

import re
import calendar
import datetime as dt
import time
import math
import operator
from .store import MAX_TIME, MAX_ROWS, TAGS

SECOND = 10**9
UNITS = {
    "ns": 1,
    "u": 1000,
    "us": 1000,
    "µs": 1000,
    "ms": 10**6,
    "s": SECOND,
    "m": 60 * SECOND,
    "h": 3600 * SECOND,
    "d": 86400 * SECOND,
    "w": 604800 * SECOND,
}
TOKEN = re.compile(
    r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\d{4}-\d\d-\d\dT[\d:.]+Z|\d+(?:\.\d+)?[a-zµ]*|[A-Za-z_]\w*|\|>|=>|/[a-zA-Z0-9_^-]+[$]?/|==|!=|<>|>=|<=|[][{}.,:;()=<>+*-])"""
)
OPS = {
    "=": operator.eq,
    "==": operator.eq,
    "!=": operator.ne,
    "<>": operator.ne,
    ">": operator.gt,
    ">=": operator.ge,
    "<": operator.lt,
    "<=": operator.le,
}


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


def duration(x):
    m = re.fullmatch(r"(\d+)([a-zµ]+)", x)
    if not m or m[2] not in UNITS or not 0 < int(m[1]) * UNITS[m[2]] <= MAX_TIME:
        raise ValueError("expected fixed positive duration")
    return int(m[1]) * UNITS[m[2]]


def compare(a, op, b):
    if op == "contains":
        return isinstance(a, str) and b in a
    if op == "literal":
        return isinstance(a, str) and re.search(b, a) is not None
    if a is None:
        return False
    return OPS[op](a, b)


class Parser:
    def __init__(self, q):
        if not isinstance(q, str) or len(q) > 16384:
            raise ValueError("query budget")
        self.tokens = []
        i = 0
        while i < len(q):
            if q[i].isspace():
                i += 1
                continue
            m = TOKEN.match(q, i)
            if not m or len(self.tokens) >= 1024:
                raise ValueError("unsupported query syntax")
            self.tokens.append(m[0])
            i = m.end()
        self.tokens.reverse()
        self.now = time.time_ns()
        self.start, self.end = 0, MAX_TIME
        self.conditions = []
        self.imports = set()

    def peek(self):
        return self.tokens[-1] if self.tokens else ""

    def pop(self):
        if not self.tokens:
            raise ValueError("unexpected end of query")
        return self.tokens.pop()

    def take(self, key):
        if self.peek().lower() == key:
            self.pop()
            return True
        return False

    def need(self, key):
        if not self.take(key):
            raise ValueError("expected " + key)

    def done(self):
        self.take(";")
        if self.tokens:
            raise ValueError("unsupported trailing clause")

    def name(self):
        s = self.pop()
        if s.startswith(('"', "'")):
            return re.sub(r"\\(.)", r"\1", s[1:-1])
        if not re.fullmatch(r"[a-zA-Z_]\w*", s):
            raise ValueError("expected identifier")
        return s

    def number(self):
        s = self.pop()
        if not s.isdigit() or int(s) > MAX_ROWS:
            raise ValueError("limit out of bounds")
        return int(s)

    def instant(self, flux=False):
        if self.take("now"):
            self.need("(")
            self.need(")")
            t = self.now
        elif flux and self.take("-"):
            return self.now - duration(self.pop())
        elif self.peek().isdigit():
            t = int(self.pop()) * (SECOND if flux else 1)
        elif self.peek().startswith(("'", '"')):
            t = nanos(self.name())
        else:
            t = nanos(self.pop())
        if self.take("-"):
            t -= duration(self.pop())
        elif self.take("+"):
            t += duration(self.pop())
        return t

    def call(self, *words):
        for word in words:
            self.need(word)

    def string_filter(self):
        # Restrict regexp to anchored literal identifiers. Never compile arbitrary user regex.
        if self.pop() == "strings":
            self.call(".", "containsstr", "(", "v", ":", "r", ".")
            key = self.name()
            self.call(",", "substr", ":")
            self.conditions.append((key, "contains", self.name()))
        else:
            self.call(".", "matchregexpstring", "(", "r", ":")
            pattern = self.pop()
            if not re.fullmatch(r"/\^?[a-zA-Z0-9_-]+\$?/", pattern):
                raise ValueError("only literal regexp supported")
            self.call(",", "v", ":", "r", ".")
            self.conditions.append((self.name(), "literal", pattern[1:-1]))
        self.need(")")

    def where(self, flux=False, depth=0):
        if depth > 16:
            raise ValueError("nesting limit")
        while True:
            if self.take("("):
                self.where(flux, depth + 1)
                self.need(")")
            elif flux and self.peek() in self.imports:
                self.string_filter()
            else:
                if flux:
                    self.need("r")
                    if self.take("["):
                        key = self.name()
                        self.need("]")
                    else:
                        self.need(".")
                        key = self.name()
                else:
                    key = self.name()
                op = self.pop()
                if op not in OPS:
                    raise ValueError("expected comparison")
                if not flux and key.lower() == "time":
                    t = self.instant()
                    if op in (">", ">=", "=", "=="):
                        self.start = max(self.start, t + (op == ">"))
                    if op in ("<", "<=", "=", "=="):
                        self.end = min(self.end, t + (op != "<"))
                    if op in ("!=", "<>"):
                        raise ValueError("unsupported time operator")
                else:
                    if self.take("true"):
                        v = True
                    elif self.take("false"):
                        v = False
                    elif self.peek().startswith(('"', "'")):
                        v = self.name()
                    else:
                        v = (-1 if self.take("-") else 1) * float(self.pop())
                    self.conditions.append((key, op, v))
            if not self.take("and"):
                break

    def fetch(self, store, measurement=None, flux=False, selector=None, field=None):
        filters = []
        if measurement is not None:
            filters.append(["unit", "eq", measurement])
        for k, op, v in self.conditions:
            if op in ("=", "==") and isinstance(v, str):
                if flux and k == "_measurement":
                    filters.append(["unit", "eq", v])
                if k in TAGS:
                    filters.append([k, "eq", v])
        if len(self.conditions) > 32:
            raise ValueError("too many predicates")
        if self.start >= self.end:
            return
        start, end = self.start, self.end
        if (
            selector in ("first", "last")
            and field in ("state", "value")
            and all(
                k in TAGS and op in ("=", "==") and isinstance(v, str)
                for k, op, v in self.conditions
            )
        ):
            # A bounded native time search avoids pulling years of history into the gateway.
            filters.append([field, "is_not_null"])
            options = dict(limit=1, order="desc" if selector == "last" else "asc")
            # Search only for the timestamp, then merge every update at that tick
            # in the normal ascending scan order, including field-only updates.
            edge = store.read(
                "query",
                start=self.start,
                end=self.end,
                columns=["time"],
                filters=filters,
                **options,
            )["rows"]
            if not edge:
                return
            start = edge[0][0]
            end = start + 1
        for (t, m, tags), fields in store.points(start, end, filters).items():
            yield t, m, dict(tags), fields


REDUCERS = {
    "first",
    "last",
    "min",
    "max",
    "mean",
    "sum",
    "count",
    "spread",
    "integral",
    "difference",
    "derivative",
}


def reduce_points(fn, rows, unit=SECOND):
    if not rows:
        return []
    if fn == "first":
        return rows[:1]
    if fn == "last":
        return rows[-1:]
    if fn in ("min", "max"):
        return [(min if fn == "min" else max)(rows, key=lambda x: x[1])]
    if fn == "count":
        return [(0, len(rows))]
    values = [v for _, v in rows]
    if any(type(x) not in (int, float) for x in values):
        raise ValueError("numeric field required")
    if fn == "mean":
        return [(0, math.fsum(values) / len(values))]
    if fn == "sum":
        return [(0, sum(values))]
    if fn == "spread":
        return [(0, max(values) - min(values))]
    if fn == "integral":
        return [
            (
                0,
                math.fsum(
                    (b - a) * (x + y) / (2 * unit)
                    for (a, x), (b, y) in zip(rows, rows[1:])
                ),
            )
        ]
    if fn in ("derivative", "difference"):
        return [
            (b, (y - x) * unit / (b - a) if fn == "derivative" else y - x)
            for (a, x), (b, y) in zip(rows, rows[1:])
            if b > a
        ]
    raise ValueError("unsupported function")
