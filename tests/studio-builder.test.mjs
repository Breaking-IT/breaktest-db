import test from 'node:test'
import assert from 'node:assert/strict'
import { applyTimeRange, buildQuery, cellFilter, rangeFilters, sampleValues, valueLookup, zoomRange } from '../src/sql_cli/studio/builder.mjs'

const schema = [
  ['time', 'timestamp_ns'],
  ['measurement', 'text'],
  ['value', 'float64'],
  ['ready', 'boolean'],
  ['sensor', 'uint64'],
]
const make = (filters, settings = {}) =>
  buildQuery('readings', schema, {
    measure: 'Rows',
    order: 'DESC',
    limit: '1000',
    filters,
    ...settings,
  })

test('filter on the original cell value before sorting and limiting', () => {
  const query = 'SELECT * FROM "readings" ORDER BY time DESC LIMIT 100;'
  assert.deepEqual(cellFilter(query, 'measurement', 'text', 'Temperature'), {
    label: "measurement = 'Temperature'",
    sql: `SELECT * FROM "readings"\nWHERE "measurement" = 'Temperature' ORDER BY time DESC LIMIT 100;`,
  })
  const grouped = "SELECT name, count(*) FROM readings WHERE a = 1 OR b = 2 -- comment\nGROUP BY name LIMIT 2;"
  assert.equal(cellFilter(grouped, 'name', 'text', "pump's; --").sql,
    `SELECT name, count(*) FROM readings WHERE (a = 1 OR b = 2)\n  AND "name" = 'pump''s; --' -- comment\nGROUP BY name LIMIT 2;`)
  assert.throws(() => cellFilter('SELECT * FROM a JOIN b ON a.id = b.id', 'id', 'int32', 1))
})

test('cell filters preserve types and exact timestamps and reject imprecise integers', () => {
  const filter = (name, type, value) => cellFilter('SELECT * FROM readings', name, type, value)
  assert.equal(filter('time', 'timestamp_ns', '1786960187000000001').label, 'time = 1786960187000000001')
  assert.equal(filter('sensor', 'uint64', '18446744073709551615').label, 'sensor = 18446744073709551615')
  assert.equal(filter('sensor', 'uint64', 1e17), undefined)
  assert.equal(filter('ready', 'boolean', false).label, 'ready = FALSE')
  assert.equal(filter('value', 'float64', 20.4).label, 'value = 20.4')
  assert.equal(filter('name', 'text', null).label, 'name IS NULL')
  assert.equal(filter('name', 'text', '').label, "name = ''")
  assert.equal(filter(null, 'text', 'computed'), undefined)
})

test('generate a text exclusion and escape values', () => {
  const filter = { column: 'measurement', op: '!=', value: 'Instant' }
  assert.equal(
    make([filter]),
    `SELECT *
FROM "readings"
WHERE "measurement" != 'Instant'
ORDER BY time DESC
LIMIT 1000;`,
  )
  assert.ok(make([{ ...filter, value: "pump's" }]).includes("'pump''s'"))
})

test('preserve ticks and integer precision, nulls and booleans', () => {
  const sql = make([
    { column: 'time', op: '>=', value: '1786960187000000001' },
    { column: 'sensor', op: '=', value: '18446744073709551615' },
    { column: 'ready', op: '=', value: 'true' },
    { column: 'measurement', op: 'IS NOT NULL' },
  ])
  assert.ok(
    sql.includes(
      'WHERE "time" >= 1786960187000000001\n  AND "sensor" = 18446744073709551615\n  AND "ready" = TRUE\n  AND "measurement" IS NOT NULL\n',
    ),
  )
})

test('bucket a numeric column, reject malformed numbers, unknown fields and operators', () => {
  const avg = { measure: 'Average', bucket: '1h', field: 'value', order: 'ASC' }
  assert.equal(
    make([], avg),
    `SELECT time_bucket('1h', time) AS bucket,
       AVG("value") AS average_value
FROM "readings"
GROUP BY bucket
ORDER BY bucket ASC
LIMIT 1000;`,
  )
  assert.ok(make([], { ...avg, measure: 'P95' }).includes('PERCENTILE("value", 0.95) AS p95_value'))
  assert.throws(() => make([], { ...avg, field: 'measurement' }))
  assert.throws(() => make([], { limit: '10001' }))
  assert.throws(() => make([{ column: 'unknown', op: '=', value: '1' }]))
  assert.throws(() => make([{ column: 'value', op: '>=', value: '2 OR 1=1' }]))
  assert.throws(() => make([{ column: 'measurement', op: 'LIKE', value: '%' }]))
})

test('samples stay small and never suggest a rounded tick', () => {
  assert.deepEqual(
    sampleValues([[null], ['a'], ['a'], [0], [Number.MAX_SAFE_INTEGER + 1], ['1786960187000000001']], 0),
    ['a', '0', '1786960187000000001'],
  )
  assert.equal(
    sampleValues(
      Array.from({ length: 500 }, (_, i) => [i]),
      0,
    ).length,
    32,
  )
})

const range = { from: '2026-07-26T00:00', until: '2026-07-27T00:00', zone: 'utc' }

test('zoom includes both edge ticks in the editor and builder, even across a second boundary', () => {
  for (const [unit, scale] of [['timestamp_s', 1n], ['timestamp_ms', 1000n], ['timestamp_us', 1000000n], ['timestamp_ns', 1000000000n]]) {
    const zoom = zoomRange([0n, 2n * scale - 1n], unit, 'raw')
    assert.deepEqual(zoom, { zone: 'utc', from: '1970-01-01T00:00:00', until: '1970-01-01T00:00:02' })
  }
  const first = 1786960187000000000n
  const zoom = zoomRange([first, first + 1n], 'timestamp_ns', 'utc')
  assert.equal(applyTimeRange('SELECT * FROM readings', zoom), `SELECT * FROM readings
WHERE time >= '2026-08-17T09:49:47Z'
  AND time < '2026-08-17T09:49:47.000000002Z'`)
  const inner = zoomRange([first + 1n, first + 9n], 'timestamp_ns', 'utc')
  const query = make([], { range: inner })
  assert.ok(query.includes(".000000001Z'"))
  assert.ok(query.includes(".00000001Z'"))
  assert.throws(() => rangeFilters({ ...inner, until: inner.from }), /later/)
  assert.throws(() => rangeFilters({ ...inner, until: zoom.from }), /later/)
})

test('calendar bounds combine with ordinary filters and keep half-open semantics', () => {
  const filter = { column: 'measurement', op: '=', value: 'Wind' }
  const query = make([filter], { range })
  assert.ok(query.includes(`WHERE "time" >= '2026-07-26T00:00:00Z'
  AND "time" < '2026-07-27T00:00:00Z'
  AND "measurement" = 'Wind'`))
  assert.equal(rangeFilters({ ...range, from: '' })[0].op, '<')
  assert.equal(rangeFilters({ ...range, until: '' })[0].op, '>=')
  assert.throws(() => make([], { range: { ...range, from: range.until } }), /later/)
  assert.throws(() => make([], { range: { ...range, from: '2026-02-29T00:00' } }))
  assert.throws(() => make(Array(31).fill(filter), { range }), /32 filters/)
})

test('calendar uses browser offsets on each date, including days with a clock change', () => {
  const previous = process.env.TZ
  try {
    process.env.TZ = 'Europe/Amsterdam'
    const local = { zone: 'local', from: '2026-03-29T00:00', until: '2026-03-30T00:00' }
    assert.deepEqual(rangeFilters(local).map((f) => f.value), ['2026-03-28T23:00:00Z', '2026-03-29T22:00:00Z'])
    assert.throws(() => rangeFilters({ ...local, from: '2026-03-29T02:30' }), /does not exist/)
    assert.throws(() => rangeFilters({ zone: 'local', from: '2026-10-25T02:30' }), /occurs twice/)
    const summer = BigInt(Date.parse('2026-07-25T22:00:00Z'))
    const zoom = zoomRange([summer, summer + 1n], 'timestamp_ms', 'local')
    assert.equal(zoom.zone, 'local')
    assert.equal(zoom.from, '2026-07-26T00:00:00')
    assert.equal(rangeFilters(zoom)[1].value, '2026-07-25T22:00:00.002Z')
    const repeated = BigInt(Date.parse('2026-10-25T01:30:00Z'))
    const fallback = zoomRange([repeated, repeated + 1n], 'timestamp_ms', 'local')
    assert.equal(fallback.zone, 'utc')
    assert.equal(fallback.from, '2026-10-25T01:30:00')
  } finally {
    if (previous === undefined) delete process.env.TZ
    else process.env.TZ = previous
  }
})

test('picker safely inserts bounds into the editor and preserves existing conditions', () => {
  const query = `SELECT * FROM "readings"
WHERE name = 'order by' OR name = 'it''s windy' -- keep this
ORDER BY time LIMIT 20;`
  assert.equal(applyTimeRange(query, range), `SELECT * FROM "readings"
WHERE (name = 'order by' OR name = 'it''s windy')
  AND time >= '2026-07-26T00:00:00Z'
  AND time < '2026-07-27T00:00:00Z' -- keep this
ORDER BY time LIMIT 20;`)
  assert.equal(applyTimeRange(query, {}), query)
  const window = 'SELECT lag(value) OVER (ORDER BY time) FROM readings;'
  assert.equal(applyTimeRange(window, { ...range, until: '' }),
    window.slice(0, -1) + "\nWHERE time >= '2026-07-26T00:00:00Z';")
  assert.match(applyTimeRange('SELECT name,COUNT(*) FROM readings GROUP BY name;', range), /Z' GROUP BY/)
  for (const invalid of ['SHOW TABLES', 'SELECT * FROM a; SELECT * FROM b', 'SELECT a.time FROM a JOIN b USING(time)'])
    assert.throws(() => applyTimeRange(invalid, range))
})

test('ISO filters support dates, offsets and exact fractional seconds', () => {
  const filter = (value) => make([{ column: 'time', op: '>=', value }])
  assert.ok(filter('2026-07-01').includes("'2026-07-01T00:00:00Z'"))
  assert.ok(filter('2026-07-01T00:00:00.000000001+02:00').includes('.000000001+02:00'))
  for (const invalid of ['2026-02-29', '2026-07-01T00:00:00', '2262-04-11T23:47:16.854775808Z'])
    assert.throws(() => filter(invalid))
})

test('distinct values use quoted text, share complete pages, and isolate databases', async () => {
  const calls = []
  const lookup = valueLookup(async (database, sql) => {
    calls.push([database, sql])
    return { rows: [[''], ["O'Brien"], ['Été'], ['Wind']], more: false }
  })
  const names = (search) => lookup.get('archive', 'readings', 'name', search)
  const [all, wind] = await Promise.all([names(''), names('wi')])
  assert.deepEqual(all.items, ['', "O'Brien", 'Été', 'Wind'])
  assert.deepEqual(wind.items, ['Wind'])
  assert.deepEqual((await names('ÉT')).items, ['Été'])
  assert.deepEqual(calls, [['archive', 'SHOW VALUES "name" FROM "readings"']])
  await lookup.get('other', 'readings', 'name')
  lookup.clear()
  await names('')
  assert.equal(calls.length, 3)
  assert.ok(make([{column:'measurement', op:'=', value:''}]).includes(`"measurement" = ''`))
})

test('incomplete distinct pages search the full column and page past the last value', async () => {
  const calls = []
  const lookup = valueLookup(async (_, sql) => {
    calls.push(sql)
    if (sql.includes('CONTAINING')) return { rows: [["Zed's"]], more: false }
    return { rows: [["A's"]], more: true }
  })
  const result = await lookup.get('archive', 'reads', 'name', "zed's")
  assert.deepEqual(result.items, ["Zed's"])
  await lookup.get('archive', 'reads', 'name', '', "A's")
  assert.deepEqual(calls, [
    'SHOW VALUES "name" FROM "reads"',
    `SHOW VALUES "name" FROM "reads" CONTAINING 'zed''s'`,
    `SHOW VALUES "name" FROM "reads" AFTER 'A''s'`,
  ])
})

test('rolling time windows compose with cell filters and preserve SQL precedence', () => {
  const base = "SELECT * FROM readings WHERE value > 1 OR ready = TRUE ORDER BY time LIMIT 20;"
  const sql = applyTimeRange(base, { relative: '24 hours' })
  assert.equal(sql, `SELECT * FROM readings WHERE (value > 1 OR ready = TRUE)
  AND time >= NOW() - INTERVAL '24 hours'
  AND time <= NOW() ORDER BY time LIMIT 20;`)
  const filtered = cellFilter(sql, 'measurement', 'text', 'Temperature').sql
  assert.ok(filtered.includes("INTERVAL '24 hours'"))
  assert.ok(filtered.includes(`AND "measurement" = 'Temperature' ORDER BY time LIMIT 20;`))
})

test('combine grouped aggregates with rounding and ranking independently of time', () => {
  const shape = { measure:'Average', field:'value', extra:['Count','P95'], groupBy:'measurement', bucket:'', sortBy:'P95', decimals:'2' }
  assert.equal(make([],shape), `SELECT "measurement",
       ROUND(AVG("value"), 2) AS average_value,
       COUNT(*) AS count_value,
       ROUND(PERCENTILE("value", 0.95), 2) AS p95_value
FROM "readings"
GROUP BY "measurement"
ORDER BY p95_value DESC
LIMIT 1000;`)
  assert.ok(make([], {...shape,bucket:'5s',sortBy:'bucket'}).includes('GROUP BY bucket, "measurement"\nORDER BY bucket DESC'))
  assert.ok(!make([], {...shape, groupBy:''}).match(/GROUP BY|ORDER BY/))
  for (const bad of [{groupBy:'x'}, {decimals:'2)'},{extra:['Average']},{extra:['Bad']}])
    assert.throws(() => make([], {...shape,...bad}))
})
