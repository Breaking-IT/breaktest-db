import assert from 'node:assert/strict'
import { test } from 'node:test'
import { randomBytes } from 'node:crypto'
import { spawn, execFileSync } from 'node:child_process'
import { once } from 'node:events'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as pause } from 'node:timers/promises'
import { BatchError, Client, DatabaseError } from './index.js'

test('validate before sending credentials', async () => {
  const token = 'token'
  for (const url of ['http://name@localhost', 'file:///path', 'http://localhost/path'])
    assert.throws(() => new Client({ token, url }))
  assert.throws(() => new Client({ token, readToken: token }))
  assert.throws(() => new Client({ token, database: '../lab' }))
  const client = new Client({ readToken: token, database: 'lab' })
  await assert.rejects(client.describe('cpu;'), TypeError)
  await assert.rejects(client.insertMany('cpu', []), { status: 403 })
})

test('bounded imports report acknowledged batches without retrying uncertain writes', async t => {
  let calls = 0
  t.mock.method(globalThis, 'fetch', async (url, opts) => {
    assert.equal(url, 'http://localhost/datasets/lab/import')
    assert.equal(opts.redirect, 'error')
    assert.equal(JSON.parse(opts.body).rows.length, 1)
    if (++calls === 2) throw new Error('connection lost')
    return Response.json({ accepted: 1 })
  })
  const client = new Client({ url: 'http://localhost', token: 'token', database: 'lab' })
  const row = [1, '€'.repeat(360000)]
  await assert.rejects(client.insertMany('cpu', [row, row]), { name: 'BatchError', accepted: 1 })
  await assert.rejects(client.insertMany('cpu', [[NaN]]), BatchError)
  await assert.rejects(client.insertMany('cpu', [[2 ** 55]]), BatchError)
  assert.equal(calls, 2)
})

test('HTTP SQL, scoped reads, lossless ticks and CSV', { skip: !process.env.BT_TEST_BIN }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'bt-js-'))
  t.after(() => rm(root, { recursive: true, force: true }))
  const probe = createServer().listen(0, '127.0.0.1')
  await once(probe, 'listening')
  const address = '127.0.0.1:' + probe.address().port
  await new Promise(resolve => probe.close(resolve))
  const url = 'http://' + address, database = 'lab'
  const token = randomBytes(32).toString('hex')
  const readToken = randomBytes(32).toString('hex')
  const env = { ...process.env, BREAKTEST_DB_ADMIN_TOKEN: token,
    BREAKTEST_DB_DATASET_READ_TOKEN: readToken, BREAKTEST_DB_INFLUX_BUCKET: database }
  const server = spawn(process.env.BT_TEST_BIN, ['serve', root, address], { env, stdio: 'ignore' })
  t.after(async () => {
    if (server.exitCode === null && server.signalCode === null) {
      const stopped = once(server, 'exit')
      server.kill()
      await stopped
    }
  })
  const admin = new Client({ url, token })
  for (let i = 0; i < 100; ++i) {
    try { await admin.databases(); break }
    catch (e) {
      if (server.exitCode !== null || i === 99 || e instanceof DatabaseError) throw e
      await pause(25)
    }
  }
  await admin.createDatabase(database)
  assert.deepEqual(await admin.databases(), ['lab'])
  const client = new Client({ url, database, token })
  await client.execute('CREATE TABLE cpu(time TIMESTAMP_NS, host TEXT, v UINT64)')
  async function* rows() {
    yield [1700000000000000001n, "a,b", 18446744073709551615n]
    yield [1700000000000000002n, null, null]
    yield [1700000000000000003n, '\\N', 3]
  }
  assert.equal(await client.insertMany('cpu', rows(), { batchSize: 2 }), 3)
  const read = new Client({ url, database, readToken })
  const native = await fetch(url + '/datasets/lab/tables/cpu/query', {
    method: 'POST', headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: '{"table":"cpu","start":1700000000000000001,"end":1700000000000000002}'
  })
  assert.equal(native.status, 200)
  assert.match(await native.text(), /1700000000000000001,"a,b",18446744073709551615/)
  assert.deepEqual(await read.tables(), ['cpu'])
  assert.deepEqual((await read.describe('cpu'))[0], ['time', 'timestamp_ns', false])
  assert.deepEqual((await read.query('SELECT * FROM cpu ORDER BY time')).rows, await Array.fromAsync(rows()))
  await assert.rejects(read.execute('INSERT INTO cpu VALUES (1,null,1)'), { status: 403 })
  assert.equal(await new Response(await read.exportCsv('cpu')).text(),
    'time,host,v\n1700000000000000001,"a,b",18446744073709551615\n1700000000000000002,\\N,\\N\n1700000000000000003,\\\\N,3\n')
  if (process.env.BT_EXPORT_BIN) {
    const file = join(root, 'cpu.parquet')
    execFileSync(process.env.BT_EXPORT_BIN, ['export', 'cpu', '-d', database, '--url', url,
      '--format', 'parquet', '--file', file], { env: { ...env, BREAKTEST_DB_ADMIN_TOKEN: undefined } })
    execFileSync('python3', ['-c', [
      'import sys,duckdb',
      'rows=duckdb.read_parquet(sys.argv[1]).project("host,v").fetchall()',
      'assert rows==[("a,b",18446744073709551615),(None,None),("\\\\N",3)],rows'
    ].join('\n'), file])
  }
})
