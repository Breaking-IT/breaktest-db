"""Offline regression tests for the historical Influx exporter."""

import gzip
import json
import os
import stat
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from influx_export import chunks, export, field, source

START = 1_798_205_519_274_620_081
FIELDS = [
    ["channel", "integer"],
    ["radio", "string"],
    ["rx", "unsigned"],
    ["enabled", "boolean"],
    ["noise", "float"],
    ["missing", "float"],
]


def response(**result):
    return json.dumps({"results": [result]}).encode() + b"\n"


def metadata(values=FIELDS):
    return response(
        series=[
            {"name": "wifi", "columns": ["fieldKey", "fieldType"], "values": values}
        ]
    )


def data(t, partial=False):
    return response(
        partial=partial,
        series=[
            {
                "name": "wifi",
                "tags": {
                    "radio": "5 GHz",
                    "channel": "wide",
                    "missing": "",
                    "site": "a,b=c",
                },
                "columns": ["time"] + [k for k, _ in FIELDS],
                "values": [[t, 36, 'w"i\\fi', 2**64 - 1, False, 7, None]],
            }
        ],
    )


class ExportTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "sample.lp.gz"

    def test_exact_chunks_and_ordered_windows(self):
        import io

        responses = iter(
            [metadata(), data(START, True) + data(START + 1), data(START + 2)]
        )
        statements = []

        def request(req, timeout):
            args = parse_qs(urlsplit(req.full_url).query)
            self.assertEqual(args["epoch"], ["ns"])
            self.assertEqual(args["db"], ["site A"])
            self.assertEqual(args["chunked"], ["true"])
            self.assertTrue(req.get_header("Authorization").startswith("Basic "))
            statements.append(args["q"][0])
            reply = io.BytesIO(next(responses))
            reply.status = 200
            return reply

        with patch.dict("os.environ", INFLUX_USERNAME="test", INFLUX_PASSWORD="test"):
            with patch("urllib.request.OpenerDirector.open", side_effect=request):
                query = source("https://example.invalid", "site A")
                self.assertEqual(
                    export(query, self.path, START, START + 3, 2, None), {"wifi": 3}
                )
        self.assertEqual(
            statements,
            [
                "SHOW FIELD KEYS",
                f'SELECT * FROM "wifi" WHERE time >= {START} AND time < {START+2} GROUP BY *',
                f'SELECT * FROM "wifi" WHERE time >= {START+2} AND time < {START+3} GROUP BY *',
            ],
        )
        expected = r'wifi,channel=wide,radio=5\ GHz,site=a\,b\=c channel=36i,radio="w\"i\\fi",rx=18446744073709551615u,enabled=false,noise=7.0'
        with gzip.open(self.path, "rt") as stream:
            self.assertEqual(
                stream.read(), "".join(f"{expected} {START+i}\n" for i in range(3))
            )

    def test_failures_never_publish_or_overwrite(self):
        for response_data in [
            [],
            [data(START, True)],
            [data(START), response(error="oops")],
            [data(START + 1)],
            [response(messages=[{"level": "warning"}])],
        ]:

            def query(q):
                return chunks([metadata()] if q.startswith("SHOW") else response_data)

            with self.assertRaises(ValueError):
                export(query, self.path, START, START + 1, 1, ["wifi"])
            self.assertFalse(self.path.exists())
        self.path.write_bytes(b"existing")
        with self.assertRaises(FileExistsError):
            export(None, self.path, START, START + 1, 1, None)
        self.assertEqual(self.path.read_bytes(), b"existing")

    def test_credential_transport_requires_https_or_loopback_by_default(self):
        with patch.dict("os.environ", INFLUX_USERNAME="test", INFLUX_PASSWORD="test"):
            for base in [
                "http://localhost:8086",
                "http://127.0.0.1",
                "http://[::1]",
                "https://example.invalid",
            ]:
                source(base, "d")
            for base in [
                "http://example.invalid",
                "http://127.0.0.1.example.invalid",
                "http://192.0.2.1",
            ]:
                with self.assertRaisesRegex(ValueError, "HTTPS"):
                    source(base, "d")
                source(base, "d", allow_insecure_http=True)
            with self.assertRaisesRegex(ValueError, "credentials"):
                source(
                    "https://anonymous@example.invalid", "d", allow_insecure_http=True
                )

    def test_sync_full_file_before_publish_and_parent_after(self):
        def query(q):
            return chunks([metadata() if q.startswith("SHOW") else data(START)])

        for suffix in [".lp", ".gz"]:
            path = self.path.with_suffix(suffix)
            events = []

            def sync(fd):
                if stat.S_ISDIR(os.fstat(fd).st_mode):
                    self.assertTrue(path.exists())
                    events.append("directory")
                else:
                    self.assertFalse(path.exists())
                    with os.fdopen(os.dup(fd), "rb") as file:
                        content = file.read()
                    if suffix == ".gz":
                        content = gzip.decompress(content)
                    self.assertTrue(content.endswith(f" {START}\n".encode()))
                    events.append("file")

            with patch("os.fsync", side_effect=sync):
                export(query, path, START, START + 1, 1, None)
            self.assertEqual(
                events, ["file", "directory"] if os.name == "posix" else ["file"]
            )
            self.assertTrue(path.is_file())

    def test_file_sync_failure_aborts_publication(self):
        def query(q):
            return chunks([metadata() if q.startswith("SHOW") else data(START)])

        with patch("os.fsync", side_effect=OSError("disk error")):
            with self.assertRaisesRegex(OSError, "disk error"):
                export(query, self.path, START, START + 1, 1, None)
        self.assertFalse(self.path.exists())

    def test_type_conflicts_and_lossy_values_rejected(self):
        def query(q):
            return chunks([metadata([["x", "integer"], ["x", "float"]])])

        with self.assertRaisesRegex(ValueError, "inconsistent"):
            export(query, self.path, START, START + 1, 1, None)
        for kind, value in [
            ("integer", 1.5),
            ("integer", True),
            ("string", "a\nb"),
            ("float", float("inf")),
            ("unsigned", -1),
        ]:
            with self.assertRaises(ValueError):
                field(kind, value)


if __name__ == "__main__":
    unittest.main()
