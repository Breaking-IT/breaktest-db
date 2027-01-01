"""Exercise the actual HA integration, migration and cutover with disposable Docker instances."""

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

from .store import Store, route
from .migrate import v1, v2
from .timestamps import SECOND

IMAGE = "ghcr.io/home-assistant/home-assistant:2026.12.3"
HOST = "host.docker.internal"
FLOW = "/api/config/config_entries/flow"
# Name, unit, three historical readings and one live reading after cutover.
SOURCES = [
    ("temperature", "°C", [18.5, 20.0, 21.5, 24.0]),
    ("humidity", "%", [40, 50, 45, 60]),
    ("energy", "kWh", [11.5, 12, 13, 16]),
    ("mode", None, ["idle", "heating", "idle", "cooling"]),
]
QUERIES = [
    ("temperature", fn)
    for fn in ["first", "last", "mean", "min", "max", "sum", "count"]
] + [("humidity", "mean"), ("energy", "last"), ("mode", "last")]


def expected(n):
    result = {}
    for name, fn in QUERIES:
        values = next(data for key, _, data in SOURCES if key == name)[:n]
        result["sensor.check_" + name + "_" + fn] = {
            "first": lambda: values[0],
            "last": lambda: values[-1],
            "min": lambda: min(values),
            "max": lambda: max(values),
            "mean": lambda: sum(values) / len(values),
            "sum": lambda: sum(values),
            "count": lambda: len(values),
        }[fn]()
    return result


def config(version):
    entities = ["sensor.fixture_" + name for name, _, _ in SOURCES]
    templates = []
    for name, unit, _ in SOURCES:
        spec = {
            "name": "Fixture " + name,
            "unique_id": "fixture_" + name,
            "state": "{{ trigger.event.data." + name + " }}",
        }
        if unit:
            spec["unit_of_measurement"] = unit
        templates.append(spec)
    queries = []
    for name, fn in QUERIES:
        unit = next(u for k, u, _ in SOURCES if k == name)
        measurement = unit or "state"
        field = "value" if unit else "state"
        sensor = {
            "name": "Check " + name + " " + fn,
            "unique_id": "check_" + name + "_" + fn,
            "group_function": fn,
        }
        if unit and fn != "count":
            sensor["unit_of_measurement"] = unit
        if version == 1:
            sensor.update(
                measurement=f'"{measurement}"',
                field=field,
                where=f""""entity_id" = 'fixture_{name}' and time > now() - 1h""",
            )
        else:
            sensor.update(
                range_start="-1h",
                query=f'filter(fn: (r) => r._measurement == "{measurement}" and r._field == "{field}" and r.entity_id == "fixture_{name}")',
            )
        queries.append(sensor)
    platform = {"platform": "influxdb", "api_version": version, "ssl": False}
    if version == 1:
        platform.update(database="ha", username="test", queries=queries)
    else:
        platform.update(bucket="ha", organization="home", queries_flux=queries)
    # Emit JSON collections as YAML flow style. Only secrets.yaml changes on cutover.
    return (
        "homeassistant:\n  name: Test Home\n  time_zone: UTC\n  country: NL\n  unit_system: metric\n"
        "http:\napi:\nconfig:\nfrontend:\n"
        "influxdb:\n  default_measurement: state\n  tags_attributes: [friendly_name]\n  include:\n    entities: "
        + json.dumps(entities)
        + "\n"
        "template:\n  - triggers:\n      - trigger: event\n        event_type: btdb_test_sample\n    sensor: "
        + json.dumps(templates, ensure_ascii=False)
        + "\n"
        "sensor:\n  - host: !secret db_host\n    port: !secret db_port\n    "
        + ("password" if version == 1 else "token")
        + ": !secret db_reader\n"
        + "".join(
            "    " + key + ": " + json.dumps(value, ensure_ascii=False) + "\n"
            for key, value in platform.items()
        )
    )


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def port(container, internal):
    return int(docker("port", container, f"{internal}/tcp").split(":")[-1])


@contextlib.contextmanager
def container(internal, *args):
    ident = docker("create", "-p", f"127.0.0.1::{internal}", *args)
    try:
        yield ident
    finally:
        docker("rm", "-fv", ident)


def wait(label, fn, timeout=70):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            last = fn()
            if last:
                return last
        except (urllib.error.URLError, ConnectionError, TimeoutError) as exc:
            last = exc
        time.sleep(0.5)
    raise RuntimeError(f"timeout waiting for {label}: {last}")


def request(url, data=None, token=None, form=False):
    headers = {}
    if token:
        headers["Authorization"] = "Bearer " + token
    if data is not None:
        if form:
            data = urllib.parse.urlencode(data).encode()
        else:
            headers["Content-Type"] = "application/json"
            data = json.dumps(data).encode()
    with urllib.request.urlopen(
        urllib.request.Request(url, data, headers), timeout=15
    ) as response:
        body = response.read()
        return json.loads(body) if body else True


class Home:
    def __init__(self, ident, root, version):
        self.ident = ident
        self.root = root
        self.version = version
        self.auth = None
        self.entry = None
        self.yaml = config(version)
        self.copy("configuration.yaml", self.yaml)

    def copy(self, filename, content):
        path = self.root / filename
        path.write_text(content)
        docker("cp", str(path), self.ident + ":/config/" + filename)

    def api(self, path, data=None):
        return request(self.url + path, data, self.auth)

    def boot(self, dbport, reader):
        self.copy(
            "secrets.yaml",
            json.dumps(dict(db_host=HOST, db_port=dbport, db_reader=reader)),
        )
        docker("restart" if self.auth else "start", self.ident)
        self.url = f"http://127.0.0.1:{port(self.ident,8123)}"
        if not self.auth:
            wait("onboarding", lambda: self.api("/api/onboarding"))
            client = self.url + "/"
            code = self.api(
                "/api/onboarding/users",
                dict(
                    name="Local Test",
                    username="tester",
                    password=secrets.token_hex(24),
                    client_id=client,
                    language="en",
                ),
            )["auth_code"]
            self.auth = request(
                self.url + "/auth/token",
                dict(grant_type="authorization_code", code=code, client_id=client),
                form=True,
            )["access_token"]
        info = wait("HA running", lambda: self.api("/api/config"))
        if "state" in info:
            wait(
                "startup complete",
                lambda: self.api("/api/config")["state"].lower() == "running",
            )
        if info["version"] != "2026.12.3":
            raise RuntimeError("unexpected HA version")
        digest = docker(
            "exec", self.ident, "sha256sum", "/config/configuration.yaml"
        ).split()[0]
        if digest != hashlib.sha256(self.yaml.encode()).hexdigest():
            raise RuntimeError("sensor definitions changed")
        print("HA", info["version"], "configuration SHA256", digest, flush=True)

    def writer(self, dbport, token):
        payload = {"handler": "influxdb"}
        if self.entry:
            payload["entry_id"] = self.entry
        flow = self.api(FLOW, payload)
        path = FLOW + "/" + flow["flow_id"]
        if not self.entry:
            flow = self.api(path, {"next_step_id": "configure_v" + str(self.version)})
        opts = dict(url=f"http://{HOST}:{dbport}", verify_ssl=True)
        if self.version == 1:
            opts.update(database="ha", username="test", password=token)
        else:
            opts.update(organization="home", bucket="ha", token=token)
        reply = self.api(path, opts)
        if not self.entry and reply["type"] == "create_entry":
            self.entry = reply["result"]["entry_id"]
        elif not (self.entry and reply.get("reason") == "reconfigure_successful"):
            raise RuntimeError(
                (
                    "config flow",
                    reply.get("type"),
                    reply.get("reason"),
                    reply.get("errors"),
                )
            )
        wait(
            "writer loaded",
            lambda: any(
                e["entry_id"] == self.entry and e["state"] == "loaded"
                for e in self.api("/api/config/config_entries/entry")
            ),
        )
        print("Writer connected", flush=True)

    def sample(self, i):
        values = {name: data[i] for name, _, data in SOURCES}
        self.api("/api/events/btdb_test_sample", values)

        states = {}

        def received():
            states.clear()
            for s in self.api("/api/states"):
                if s["entity_id"].startswith("sensor."):
                    raw = s["state"]
                    try:
                        raw = float(raw)
                    except ValueError:
                        pass
                    states[s["entity_id"]] = raw
            return all(
                value == states.get("sensor.fixture_" + key)
                for key, value in values.items()
            )

        try:
            wait("template sensor readings", received, 8)
        except Exception:
            print("Source states", states, flush=True)
            raise
        print("HA emitted", values, flush=True)

    def snapshot(self, n, *, auto=False):
        want = expected(n)
        last = {}

        def match():
            last.clear()
            for s in self.api("/api/states"):
                k = s["entity_id"]
                if k not in want:
                    continue
                raw = s["state"]
                try:
                    value = float(raw)
                except ValueError:
                    value = raw
                last[k] = (value, s["attributes"].get("unit_of_measurement"))
            if all(last.get(k, (None,))[0] == v for k, v in want.items()):
                return dict(last)
            if not auto:
                self.api(
                    "/api/services/homeassistant/update_entity",
                    {"entity_id": list(want)},
                )
            time.sleep(1)

        try:
            result = wait("query sensors", match, 90 if auto else 45)
            print(
                "HA query sensors", json.dumps(result, ensure_ascii=False), flush=True
            )
            return result
        except Exception:
            print("Last states", last, "expected", want, flush=True)
            raise


@contextlib.contextmanager
def destination(root):
    routes = root / "routes.json"
    routes.write_text(json.dumps(route("ha")))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        dst = sock.getsockname()[1]
    admin = secrets.token_hex(24)
    env = dict(
        os.environ,
        BREAKTEST_DB_ADMIN_TOKEN=admin,
        BREAKTEST_DB_INFLUX_BUCKET="ha",
        BREAKTEST_DB_INFLUX_QUERY_DATASET="ha",
        BREAKTEST_DB_INFLUX_ROUTES=str(routes),
        BREAKTEST_DB_DATASET_READ_TOKEN=os.environ["HA_READ_TOKEN"],
    )
    addr = f"127.0.0.1:{dst}"
    with subprocess.Popen(
        [
            os.environ.get("BTDB", "target/release/btdb"),
            "serve",
            str(root / "data"),
            addr,
        ],
        env=env,
    ) as proc:
        try:
            url = "http://" + addr
            store = Store(url, "ha")
            wait("btdb", lambda: request(url + "/ready", {}, admin))
            cli = [sys.executable, "-m", "tools.ha_influx", "--url", url]
            subprocess.run(cli + ["create"], env=env, check=True)
            subprocess.run(cli + ["check"], check=True)
            yield store, dst, cli
        finally:
            proc.terminate()


def attempt(version):
    print("Starting v", version, flush=True)
    for k in ("INFLUX_USERNAME", "INFLUX_PASSWORD"):
        os.environ.pop(k, None)
    token = secrets.token_hex(24)
    os.environ.update(
        INFLUX_TOKEN=token,
        HA_READ_TOKEN=secrets.token_hex(24),
        HA_WRITE_TOKEN=secrets.token_hex(24),
    )
    args = (
        ["-e", "INFLUXDB_DB=ha", "influxdb:1.8.10"]
        if version == 1
        else [
            "-e",
            "DOCKER_INFLUXDB_INIT_MODE=setup",
            "-e",
            "DOCKER_INFLUXDB_INIT_USERNAME=hauser",
            "-e",
            "DOCKER_INFLUXDB_INIT_PASSWORD=" + token,
            "-e",
            "DOCKER_INFLUXDB_INIT_ORG=home",
            "-e",
            "DOCKER_INFLUXDB_INIT_BUCKET=ha",
            "-e",
            "DOCKER_INFLUXDB_INIT_ADMIN_TOKEN=" + token,
            "influxdb:2.7.12",
        ]
    )
    with (
        tempfile.TemporaryDirectory() as tmp,
        container(8086, *args) as src,
        container(8123, IMAGE) as ha,
    ):
        root = Path(tmp)
        docker("start", src)
        source_port = port(src, 8086)
        url = f"http://127.0.0.1:{source_port}"
        if version == 1:
            wait(
                "database",
                lambda: ["ha"]
                in request(url + "/query?q=SHOW%20DATABASES")["results"][0]["series"][
                    0
                ]["values"],
            )
        else:
            wait(
                "bucket",
                lambda: request(url + "/api/v2/buckets?name=ha", token=token)[
                    "buckets"
                ],
            )
        home = Home(ha, root, version)
        try:
            home.boot(source_port, token)
            home.writer(source_port, token)
            start = time.time_ns() - 60 * SECOND
            for i in range(3):
                home.sample(i)
            before = home.snapshot(3)
            end = time.time_ns() + SECOND
            source = v1(url, "ha") if version == 1 else v2(url, "ha", "home", token)
            history = source(start, end)
            if len(history) != 12:
                raise RuntimeError(f"source count {len(history)}")
            with destination(root) as (store, dst, cli):
                copy = cli + [
                    "migrate",
                    "--source",
                    url,
                    "--database",
                    "ha",
                    "--start-ns",
                    str(start),
                    "--end-ns",
                    str(end),
                ]
                if version == 2:
                    copy.extend(["--org", "home"])
                subprocess.run(copy, check=True)
                subprocess.run(copy + ["--verify-only"], check=True)
                if history != store.points(start, end):
                    raise RuntimeError("history mismatch")
                docker("stop", src)
                print("InfluxDB stopped, switching existing entry", flush=True)
                # Restart with the new reader first. HA restores template states
                # during startup. Connecting the new writer before that restart
                # can record restored states as new samples.
                home.boot(dst, store.reader)
                if home.snapshot(3) != before:
                    raise RuntimeError("migrated HA sensors changed")
                home.writer(dst, store.writer)
                time.sleep(2)
                if history != store.points(start, time.time_ns() + SECOND):
                    raise RuntimeError(
                        "destination changed before the first live event"
                    )
                home.sample(3)
                # Wait for the integration's 60-second polling cycle without a service call.
                print("Waiting for automatic HA polling", flush=True)
                after = home.snapshot(4, auto=True)
                if any(after[k][1] != before[k][1] for k in before):
                    raise RuntimeError("sensor units changed")
                total = store.points(start, time.time_ns() + SECOND)
                if store.points(start, end) != history:
                    raise RuntimeError("live writes changed the migrated interval")
                live = {
                    dict(tags)["entity_id"]: fields.get("value", fields.get("state"))
                    for (t, _, tags), fields in total.items()
                    if t >= end
                }
                if live != {
                    "fixture_" + name: values[3] for name, _, values in SOURCES
                }:
                    raise RuntimeError("unexpected live field values")
                if len(total) != 16:
                    raise RuntimeError(f"post-cutover count {len(total)}")
                print(
                    "PASS",
                    version,
                    len(before),
                    "sensors",
                    len(history),
                    "migrated",
                    len(total),
                    "final",
                    flush=True,
                )
        except Exception:
            log = subprocess.run(
                ["docker", "logs", "--tail", "45", ha],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            ).stdout
            for key in ("INFLUX_TOKEN", "HA_WRITE_TOKEN", "HA_READ_TOKEN"):
                log = log.replace(os.environ[key], "***")
            print(log, flush=True)
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", type=int, choices=[1, 2])
    opts = parser.parse_args()
    for v in [opts.version] if opts.version else [1, 2]:
        attempt(v)
