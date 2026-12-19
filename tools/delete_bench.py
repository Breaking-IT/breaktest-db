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


def run_server(source, exercise):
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

        try:
            for _ in range(100):
                try:
                    call('status')
                    break
                except ConnectionRefusedError:
                    time.sleep(.05)
            result = exercise(root, call)
        finally:
            proc.terminate()
            _, status, usage = os.wait4(proc.pid, 0)
            proc.returncode = os.waitstatus_to_exitcode(status)
        result['cpu'] = round(usage.ru_utime + usage.ru_stime, 3)
        result['maxrss'] = usage.ru_maxrss
        print(json.dumps(result), flush=True)


def trial(source, first, size, full):
    def exercise(root, call):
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
        return result

    run_server(source, exercise)


def maintenance(source):
    # The fixture covers 50M samples from January through April 1970.
    january = 31 * 86400 * 1000000
    end = 33334 * 300000000
    cases = {
        'sparse': dict(filters=[['container_name', 'in',
                                 [f'container-{i}' for i in range(1000, 1090)]]]),
        'partial': dict(start=9_000_000_000_000, end=9_100_000_000_000,
                        filters=[['usage', 'gte', 90]]),
        'expire': dict(end=january),
        'retain': dict(end=january, mode='raw_only'),
        'half': dict(end=5_000_000_000_000),
    }
    cases['sparse_forced'] = cases['sparse']
    for case, body in cases.items():
        def exercise(root, call):
            directory = root / '.datasets/dataset-demo'

            def footprint():
                files = [f.stat() for f in directory.iterdir() if f.is_file()]
                return [sum(f.st_size for f in files), sum(f.st_blocks * 512 for f in files)]

            def count(raw=False):
                reply, latency = call('aggregate', table='cpu', start=0, end=end,
                                      interval=end, aggregates=[['count', '*']],
                                      use_rollups=not raw, explain=True)
                return reply['rows'][0][1], latency, reply['plan']

            def grouped(raw=False):
                start = body.get('start', 0)
                reply, latency = call('aggregate', table='cpu', start=start,
                                      end=start + 30_000_000_000, interval=300000000,
                                      aggregates=[['count', '*'], ['min', 'usage'], ['max', 'usage']],
                                      group_by=['host'], use_rollups=not raw, explain=True)
                if not raw:
                    assert reply['plan']['raw_blocks'] == 0
                return reply['rows'], latency

            result = dict(dataset=source.name, case=case, initial=footprint())
            original, result['grouped_before'] = grouped()
            n, result['before'], result['plan_before'] = count()
            assert n == 50000000
            preview, result['preview'] = call('delete', tables=['cpu'], dry_run=True, **body)
            for name in ('total', 'summary_rows_removed', 'summary_rows_written',
                         'summary_bytes', 'repair_us', 'affected_segments'):
                result[name] = preview[name]
            _, result['commit'] = call('delete', dry_run=False, confirmation=preview['confirmation'])
            result['masked'] = footprint()
            after, result['after'], result['plan_after'] = count()
            raw, result['raw_ms'], _ = count(True)
            assert raw == n - preview['total']
            assert after == (n if case == 'retain' else raw)
            groups, result['grouped_after'] = grouped()
            assert groups == (original if case == 'retain' else grouped(True)[0])
            assert result['plan_after']['raw_blocks'] == 0
            options = {} if case == 'sparse_forced' else {'adaptive': True}
            report, result['compact'] = call('compact', confirm=True, **options)
            result.update(report)
            result['staged'] = footprint()
            _, result['purge'] = call('compact', purge_retired=True, readers_stopped=True)
            result['final'] = footprint()
            final, result['post_ms'], _ = count()
            assert final == after and count(True)[0] == raw
            rebuilt, result['grouped_post'] = grouped()
            assert rebuilt == groups
            return result
        run_server(source, exercise)


def matchers(source):
    def exercise(root, call):
        results = {}
        for op, value in [('in', [f'container-{i}' for i in range(1000, 1090)]),
                          ('regex', '^container-10[0-8][0-9]$')]:
            results[op] = []
            for _ in range(3):
                preview, ms = call('delete', tables=['cpu'], dry_run=True,
                                   filters=[['container_name', op, value]])
                assert preview['total'] == 5040
                results[op].append(dict(preview_ms=ms, repair_us=preview['repair_us']))
        return results
    run_server(source, exercise)


def reclaim(source):
    """Compare warmed queries on identical logical rows before and after purge."""
    import statistics

    def exercise(root, call):
        directory = root / '.datasets/dataset-demo'

        def footprint():
            files = [p.stat() for p in directory.iterdir() if p.is_file()]
            return [sum(s.st_size for s in files), sum(s.st_blocks * 512 for s in files)]

        result = dict(initial=footprint())
        names = [f'container-{i}' for i in range(1000, 1090)]
        p, _ = call('delete', tables=['cpu'], dry_run=True,
                    filters=[['container_name', 'in', names]])
        assert p['total'] == 5040
        call('delete', dry_run=False, confirmation=p['confirmation'])
        result['masked'] = footprint()
        end = 33334 * 300000000
        expected = {}

        def measure():
            timings = {}
            for name, options in [
                ('count', {}),
                ('chart', dict(group_by=['host'], end=30000000000, interval=300000000,
                               aggregates=[['min', 'usage'], ['max', 'usage']])),
                ('raw_count', dict(use_rollups=False)),
                ('raw_min', dict(use_rollups=False, aggregates=[['min', 'usage']]))
            ]:
                query = dict(table='cpu', start=0, end=end, interval=end,
                             aggregates=[['count', '*']], explain=True)
                query.update(options)
                sample, _ = call('aggregate', **query)
                if name in ('count', 'raw_count'):
                    assert sample['rows'] == [[0, 50000000 - p['total']]]
                if not name.startswith('raw'):
                    assert sample['plan']['raw_blocks'] == 0
                assert sample['rows'] == expected.setdefault(name, sample['rows'])
                times = []
                for _ in range(5 if name.startswith('raw') else 21):
                    response, elapsed = call('aggregate', **query)
                    assert response['rows'] == expected[name]
                    times.append(elapsed)
                timings[name] = statistics.median(times)
            return timings

        result['before_ms'] = measure()
        report, result['compact_ms'] = call('compact', confirm=True)
        result.update(report)
        _, result['purge_ms'] = call('compact', purge_retired=True, readers_stopped=True)
        result['final'] = footprint()
        result['after_ms'] = measure()
        return result

    run_server(source, exercise)


if __name__ == '__main__':
    if sys.argv[1:2] == ['--reclaim']:
        reclaim(pathlib.Path(sys.argv[2]))
        sys.exit()
    if sys.argv[1:2] == ['--matchers']:
        matchers(pathlib.Path(sys.argv[2]))
        sys.exit()
    if sys.argv[1:2] == ['--maintenance']:
        maintenance(pathlib.Path(sys.argv[2]))
        sys.exit()
    for arg in sys.argv[1:]:
        for first, size in [(1000, 1), (1000, 10), (1000, 90), (0, 10), (0, 100), (0, 500), (0, 1000)]:
            trial(pathlib.Path(arg), first, size, size == 90)
