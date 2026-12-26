"""Loopback-only HTTP gateway. One dataset and separate read/write grants."""

import base64
import hmac
import json
import threading
import urllib.parse
from urllib.error import HTTPError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from . import flux, influxql


class Gateway(ThreadingHTTPServer):
    def __init__(self, port, store):
        self.store = store
        self.slots = threading.BoundedSemaphore(6)
        self.readers = threading.BoundedSemaphore(2)
        super().__init__(("127.0.0.1", port), Handler)

    def process_request(self, request, address):
        if not self.slots.acquire(False):
            self.shutdown_request(request)
            return
        request.settimeout(15)
        super().process_request(request, address)

    def process_request_thread(self, *args):
        try:
            super().process_request_thread(*args)
        finally:
            self.slots.release()


def params(raw):
    items = urllib.parse.parse_qsl(
        raw, keep_blank_values=True, max_num_fields=16, strict_parsing=True
    )
    if len(dict(items)) != len(items):
        raise ValueError("duplicate parameter")
    return dict(items)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass  # URLs can contain private sensor data.

    def reply(self, status, data=b"", mime="application/json"):
        if not isinstance(data, bytes):
            out = bytearray()
            for chunk in json.JSONEncoder(allow_nan=False).iterencode(data):
                out.extend(chunk.encode())
                if len(out) > 16 * 1024 * 1024:
                    raise ValueError("response limit")
            data = out
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def fail(self, status, msg):
        self.reply(status, {"error": msg, "message": msg, "code": "invalid"})

    def do_GET(self):
        try:
            self.run_request()
        except HTTPError as exc:
            self.fail(exc.code, "dataset request failed")
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
            self.fail(400, "invalid or unsupported query or request")
        except OSError:
            self.fail(502, "database unavailable")

    do_POST = do_GET

    def run_request(self):
        path, _, raw = self.path.partition("?")
        if path == "/ping":
            return self.reply(204)
        write = path in ("/write", "/api/v2/write")
        if not write and path not in ("/query", "/api/v2/query"):
            return self.fail(404, "unknown route")
        if self.command == "GET" and path != "/query":
            return self.fail(405, "POST required")
        store = self.server.store
        auth = self.headers.get("Authorization", "")
        scheme, _, token = auth.partition(" ")
        if len(self.headers.get_all("Authorization", [])) != 1:
            return self.fail(401, "authorization required")
        if scheme.lower() == "basic" and not path.startswith("/api/"):
            user, _, token = (
                base64.b64decode(token, validate=True).decode().partition(":")
            )
            if not user:
                token = ""
        elif scheme.lower() not in ("token", "bearer"):
            token = ""
        if not hmac.compare_digest(
            token.encode(), (store.writer if write else store.reader).encode()
        ):
            return self.fail(401, "authorization failed")
        if (
            "Transfer-Encoding" in self.headers
            or len(self.headers.get_all("Content-Length", [])) > 1
        ):
            return self.fail(400, "unsupported framing")
        size = int(self.headers.get("Content-Length", 0))
        if not 0 <= size <= (8388608 if write else 65536):
            return self.fail(413, "request budget")
        data = self.rfile.read(size)
        if len(data) != size:
            raise ValueError("short body")
        opts = params(raw)
        encoding = self.headers.get("Content-Encoding", "identity")
        if write:
            selector = "db" if path == "/write" else "bucket"
            if (
                opts.get(selector) != store.dataset
                or opts.get("rp")
                or set(opts) - {selector, "precision", "org", "orgID", "rp"}
            ):
                return self.fail(400, "invalid write options")
            store.write(data, opts.get("precision", "ns"), encoding)
            return self.reply(204)
        if encoding != "identity":
            raise ValueError("compressed query")
        if not self.server.readers.acquire(False):
            return self.fail(503, "busy")
        try:
            if path == "/query":
                body = params(data.decode())
                if opts.keys() & body.keys():
                    raise ValueError("duplicate parameter")
                opts.update(body)
                if set(opts) - {"db", "q", "epoch", "pretty", "rp"} or opts.get("rp"):
                    raise ValueError("unsupported parameters")
                return self.reply(
                    200,
                    influxql.query(store, opts["q"], opts.get("db"), opts.get("epoch")),
                )
            q = (
                data.decode()
                if self.headers.get_content_type() == "application/vnd.flux"
                else json.loads(data)["query"]
            )
            return self.reply(200, flux.query(store, q), "text/csv; charset=utf-8")
        finally:
            self.server.readers.release()
