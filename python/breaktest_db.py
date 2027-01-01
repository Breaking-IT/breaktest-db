"""Small synchronous BreakTest DB client. Use one Client per thread."""

import csv
import http.client
import json
import os
import re
import shutil
import time
from urllib.parse import urlsplit


class DatabaseError(Exception):
    """A rejected request or invalid server response."""

    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class BatchError(DatabaseError):
    """Only acknowledged rows are counted. The last request may be uncertain."""

    def __init__(self, accepted, cause):
        super().__init__(f"{accepted} rows acknowledged: {cause}", getattr(cause, "status", None))
        self.accepted = accepted


def _name(value):
    if not isinstance(value, str) or not re.fullmatch("[a-z0-9_]{1,64}", value):
        raise ValueError("expected a database or table name using lowercase letters, digits or _")
    return value


def _encode(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


class Client:
    """Reusable HTTP connection. Set read_token for scoped, read-only SQL."""

    def __init__(self, url=None, *, database=None, token=None, read_token=None, timeout=60):
        uri = urlsplit(url or os.getenv("BT_DB_URL", "http://127.0.0.1:8099"))
        if (uri.scheme not in ("http", "https") or not uri.hostname or uri.username is not None
                or uri.path not in ("", "/") or uri.query or uri.fragment):
            raise ValueError("expected http[s]://host[:port]")
        if token is not None and read_token is not None:
            raise ValueError("pass one token")
        if token is None and read_token is None:
            token = os.getenv("BREAKTEST_DB_ADMIN_TOKEN")
            if not token:
                read_token = os.getenv("BREAKTEST_DB_DATASET_READ_TOKEN")
        if not (token or read_token):
            raise ValueError("set BREAKTEST_DB_ADMIN_TOKEN or supply a token")
        self.database = _name(database) if database is not None else None
        self._scoped = bool(read_token)
        self._headers = {"Authorization": f"Bearer {token or read_token}", "Content-Type": "application/json"}
        connection = http.client.HTTPSConnection if uri.scheme == "https" else http.client.HTTPConnection
        self._conn = connection(uri.hostname, uri.port, timeout=timeout)

    def close(self):
        self._conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _post(self, path, body, output=None):
        try:
            self._conn.request("POST", path, body, self._headers)
            with self._conn.getresponse() as response:
                if response.status == 200 and output is not None:
                    if response.headers.get_content_type() != "text/csv" or not response.chunked:
                        raise DatabaseError("expected chunked CSV response")
                    shutil.copyfileobj(response, output, length=65536)
                    return
                limit = 64 << 20
                if response.length is not None and response.length > limit:
                    raise DatabaseError("response exceeds 64 MiB")
                data = response.read() if response.length is not None else response.read(limit + 1)
                if len(data) > limit:
                    raise DatabaseError("response exceeds 64 MiB")
                try:
                    value = json.loads(data)
                except ValueError as exc:
                    raise DatabaseError("invalid server response", response.status) from exc
                if response.status != 200:
                    raise DatabaseError(value.get("error", response.reason), response.status)
                return value
        except BaseException:
            self.close()
            raise

    def query(self, sql):
        """Return the response dict, including columns and positional rows for SELECT."""
        body = {"sql": sql}
        path = "/sql"
        if self._scoped:
            path = f"/datasets/{_name(self.database)}/sql"
        elif self.database is not None:
            body["database"] = _name(self.database)
        return self._post(path, _encode(body))

    execute = query

    def databases(self):
        return [r[0] for r in self.query("SHOW DATABASES")["rows"]]

    def tables(self):
        return [r[0] for r in self.query("SHOW TABLES")["rows"]]

    def describe(self, table):
        return self.query(f'DESCRIBE "{_name(table)}"')["rows"]

    def create_database(self, name):
        return self.execute(f'CREATE DATABASE "{_name(name)}"')

    def insert_many(self, table, rows, *, batch_size=4096):
        """Consume an iterable of positional rows, in table order, with bounded buffering."""
        if self._scoped:
            raise DatabaseError("write token required", 403)
        if not isinstance(batch_size, int) or not 1 <= batch_size <= 65536:
            raise ValueError("batch_size must be 1..65536")
        path = f"/datasets/{_name(self.database)}/import"
        prefix = b'{"table":' + _encode(_name(table)) + b',"rows":['

        def send(batch, count):
            batch.extend(b"]}")
            for step in range(9):
                try:
                    reply = self._post(path, batch)
                except DatabaseError as exc:
                    if step == 8 or exc.status != 429 or str(exc) != "429 dataset flush backlog":
                        raise
                    time.sleep(0.002 * 2**step)
                else:
                    if reply.get("accepted") != count:
                        raise DatabaseError("unexpected import acknowledgement")
                    return count

        accepted = count = 0
        batch = bytearray(prefix)
        try:
            for row in rows:
                if not isinstance(row, (tuple, list)):
                    raise TypeError("expected tuples or lists in table order")
                encoded = _encode(row)
                if len(encoded) + len(prefix) + 2 > 8 << 20:
                    raise ValueError("single row exceeds 8 MiB")
                if count and len(batch) + len(encoded) + 3 > 2 << 20:
                    accepted += send(batch, count)
                    batch, count = bytearray(prefix), 0
                if count:
                    batch.append(44)
                batch.extend(encoded)
                count += 1
                if count == batch_size:
                    accepted += send(batch, count)
                    batch, count = bytearray(prefix), 0
            if count:
                accepted += send(batch, count)
        except Exception as exc:
            raise BatchError(accepted, exc) from exc
        return accepted

    def export_csv(self, table, path):
        """Stream a full snapshot to a new file, retaining no row collection."""
        endpoint = f"/datasets/{_name(self.database)}/export"
        payload = _encode({"table": _name(table)})
        output = open(path, "xb")
        try:
            with output:
                self._post(endpoint, payload, output)
        except BaseException:
            os.unlink(path)
            raise

    def import_csv(self, table, path, *, batch_size=4096):
        """Read a CSV with integer timestamp ticks into an existing table."""
        schema = self.describe(table)
        with open(path, newline="", encoding="utf-8-sig") as source:
            reader = csv.reader(source, strict=True)
            names = [name.strip().lower() for name in next(reader, [])]
            if sorted(names) != sorted(name for name, _, _ in schema):
                raise ValueError("CSV header does not match the table")
            fields = [(names.index(name), kind) for name, kind, _ in schema]

            def records():
                for row in reader:
                    if len(row) != len(names):
                        raise ValueError(f"wrong field count at line {reader.line_num}")
                    yield [_cell(row[i], kind) for i, kind in fields]

            return self.insert_many(table, records(), batch_size=batch_size)


def _cell(value, kind):
    if value == r"\N" or (not value and kind not in ("text", "binary")):
        return None
    if kind.startswith(("timestamp_", "int", "uint")):
        return int(value)
    if kind.startswith("float"):
        return float(value)
    if kind == "boolean":
        if value not in ("true", "false"):
            raise ValueError("expected true or false")
        return value == "true"
    if kind == "json":
        return json.loads(value)
    return value[1:] if value.startswith("\\\\") else value
