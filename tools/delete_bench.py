"""Run only on synthetic fixtures produced by examples/delete_fixture.rs."""
import http.client
import json
import os
import pathlib
from concurrent.futures import ThreadPoolExecutor
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time


def trial(source, first, size, full):
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp) / 'data'
        shutil.copytree(source, root)
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        token = os.urandom(32).hex()
        proc = subprocess.Popen(['target/release/breaktest-db', 'serve', str(root),
                                 f'127.0.0.1:{port}'],
                                env=dict(os.environ, BREAKTEST_DB_ADMIN_TOKEN=token))

        def call(op, **body):
            start = time.monotonic()
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=300)
            conn.request('POST', '/datasets/demo/' + op, json.dumps(body),
                         {'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
            response = conn.getresponse()
            data = response.read()
            conn.close()
            if response.status == 429 and op == 'append':
                time.sleep(.01)
                return None, 0
            assert response.status == 200, (op, response.status, data[:500])
            return json.loads(data), round(1000 * (time.monotonic() - start), 2)

        def query():
            return call('aggregate', table='cpu', start=0, end=30000000000000,
                        interval=30000000000000, aggregates=[['count', '*'], ['sum', 'usage']])

        result = dict(dataset=source.name, first=first, size=size)
        result['payload'] = sum(f.stat().st_size - 40 for f in
                                (root / '.datasets/dataset-demo').glob('period-*'))

        def load(until):
            count = 0
            start = time.monotonic()
            rows = [[25000000000000+i, 'new', 'live', 1.25] for i in range(512)]
            while not until.is_set():
                ack, _ = call('append', table='cpu', rows=rows)
                if ack:
                    count += len(rows)
            return round(count / (time.monotonic() - start))

        def stress():
            with ThreadPoolExecutor(2) as pool:
                stop = threading.Event()
                writer = pool.submit(load, stop)
                time.sleep(2)
                stop.set()
                result['baseline_rps'] = writer.result()
                stop.clear()
                writer = pool.submit(load, stop)
                reader = pool.submit(query)
                result['increments'] = []
                try:
                    for i in range(3):
                        preview, ms = call('delete', tables=['cpu'], dry_run=True,
                                           filters=[['container_name', 'eq', f'container-{1000+i}']])
                        _, commit = call('delete', dry_run=False, confirmation=preview['confirmation'])
                        result['increments'].append([preview['total'], ms, commit])
                    result['concurrent_query'] = reader.result()[1]
                finally:
                    stop.set()
                result['concurrent_rps'] = writer.result()

        try:
            for _ in range(100):
                try:
                    call('status')
                    break
                except ConnectionRefusedError:
                    time.sleep(.05)
            if full:
                stats, result['distinct'] = call('distinct', table='cpu', column='container_name')
                result['groups'] = stats['total']
                initial, result['before'] = query()
            names = [f'container-{i}' for i in range(first, first+size)]
            preview, result['preview'] = call('delete', tables=['cpu'], dry_run=True,
                                              filters=[['container_name', 'in', names]])
            result['rows'] = preview['total']
            result['estimate'] = preview['estimated_bytes']
            result['blocks'] = preview['affected_segments']
            _, result['commit'] = call('delete', dry_run=False, confirmation=preview['confirmation'])
            result['catalog'] = (root / '.datasets/dataset-demo/catalog.bt').stat().st_size
            if full:
                after, result['after'] = query()
                assert initial['rows'][0][1] - after['rows'][0][1] == result['rows']
                report, result['compact'] = call('compact', confirm=True)
                result.update(report)
                report, result['purge'] = call('compact', purge_retired=True, readers_stopped=True)
                final, result['final'] = query()
                assert final['rows'] == after['rows']
            if size == 1 and source.name == '101':
                stress()
        finally:
            proc.terminate()
            _, status, usage = os.wait4(proc.pid, 0)
            proc.returncode = os.waitstatus_to_exitcode(status)
        result['cpu'] = round(usage.ru_utime + usage.ru_stime, 3)
        result['maxrss'] = usage.ru_maxrss
        print(json.dumps(result), flush=True)


if __name__ == '__main__':
    for arg in sys.argv[1:]:
        for first, size in [(1000, 1), (1000, 10), (1000, 90), (0, 10), (0, 100), (0, 500), (0, 1000)]:
            trial(pathlib.Path(arg), first, size, size == 90)
