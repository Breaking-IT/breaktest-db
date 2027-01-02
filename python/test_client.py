"""Integration tests against a local release binary, using only the standard library."""
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import unittest

from breaktest_db import BatchError, Client, DatabaseError


BINARY = os.environ.get("BT_DB_BINARY", str(Path(__file__).resolve().parents[1] / "target/release/breaktest-db"))


class Integration(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            addr = sock.getsockname()
        self.url = f"http://127.0.0.1:{addr[1]}"
        self.token, self.read = secrets.token_hex(32), secrets.token_hex(32)
        self.env = dict(os.environ, BT_DB_URL=self.url, BREAKTEST_DB_ADMIN_TOKEN=self.token,
                        BREAKTEST_DB_DATASET_READ_TOKEN=self.read, BREAKTEST_DB_INFLUX_BUCKET="lab")
        server = subprocess.Popen([BINARY, "serve", tmp.name, self.url[7:]], env=self.env,
                                  stdout=subprocess.DEVNULL)
        self.addCleanup(server.wait, timeout=15)
        self.addCleanup(server.terminate)
        for _ in range(500):
            try:
                socket.create_connection(addr, timeout=1).close()
                break
            except ConnectionRefusedError:
                time.sleep(0.02)
        self.db = Client(self.url, token=self.token, database="lab")
        self.addCleanup(self.db.close)
        self.db.create_database("lab")

    def test_roundtrip(self):
        db = self.db
        self.assertEqual(db.databases(), ["lab"])
        db.execute("CREATE TABLE a(time timestamp_ns, n bigint, host text, ok bool, tags json)")
        db.execute("CREATE TABLE b(time timestamp_ns, n bigint, host text, ok bool, tags json)")
        self.assertEqual(db.tables(), ["a", "b"])
        self.assertEqual(db.describe("a")[0], ["time", "timestamp_ns", False])
        rows = [[0, 2**60, 'foo\n"é",', True, ["a", 1]], [1, -3, None, False, "word"],
                [1, None, "", None, {"a": 0}], [2, 0, r"\N", True, None]]
        self.assertEqual(db.insert_many("a", iter(rows), batch_size=2), 4)
        path = self.root / "file.csv"
        with Client(self.url, database="lab", read_token=self.read) as reader:
            reader.export_csv("a", path)
            self.assertEqual(reader.query("SELECT COUNT(*) FROM a")["rows"], [[4]])
            with self.assertRaises(DatabaseError):
                reader.execute("INSERT INTO a VALUES(0,0,'h',true,null)")
            reader.database = "other"
            with self.assertRaises(DatabaseError):
                reader.export_csv("a", self.root / "bad.csv")
        self.assertFalse((self.root / "bad.csv").exists())
        with self.assertRaises(FileExistsError):
            db.export_csv("a", path)
        self.assertEqual(db.import_csv("b", path), 4)
        self.assertEqual(db.query("SELECT * FROM b")["rows"], rows)
        with self.assertRaises(BatchError) as error:
            db.insert_many("a", [rows[0], [1]], batch_size=1)
        self.assertEqual(error.exception.accepted, 1)
        with self.assertRaises(ValueError):
            db.insert_many("../bad", [])

    def test_cli_http(self):
        def cli(*args, data=None):
            return subprocess.run([BINARY, *args, "-d", "lab"], env=self.env, input=data,
                                  capture_output=True, check=True).stdout
        data = b"time,label,n\n" + b"".join(f"{i//2},test,{i}\n".encode() for i in range(100001))
        cli("import", "logs", "--create", "--time-unit", "ms", data=data)
        self.assertEqual(cli("export", "logs"), data)
        self.assertEqual(cli("query", "--csv", "SELECT COUNT(*) FROM logs"), b"count_all\n100001\n")
        target = self.root / "download.csv"
        self.db.export_csv("logs", target)
        self.assertEqual(target.read_bytes(), data)


if __name__ == "__main__":
    unittest.main()
