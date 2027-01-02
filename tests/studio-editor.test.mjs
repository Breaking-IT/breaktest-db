import test from 'node:test'
import assert from 'node:assert/strict'
import { comparisonAt, queryTable, readQuery } from '../src/sql_cli/studio/editor.mjs'
import { buildQuery, pickerTime, valueSQL } from '../src/sql_cli/studio/builder.mjs'

const schema = [
  ['time', 'timestamp_ns'],
  ['name', 'text'],
  ['value', 'float64'],
  ['ready', 'boolean'],
]
const at = (text) => comparisonAt(text.replace('|', ''), text.indexOf('|'))
const parsed = (sql) => readQuery(sql, schema, 'utc')
const rebuild = (settings) => buildQuery(settings.table, schema, settings)

test('suggestions replace only the comparison literal at the cursor', () => {
  const sql = `SELECT * FROM "readings" WHERE "name" != 'O''Ha|ra' AND value > 1;`
  const match = at(sql)
  assert.equal(match.value, "O'Hara")
  assert.equal(match.table, 'readings')
  assert.equal(match.column, 'name')
  assert.equal(
    sql.slice(0, match.start) + valueSQL('text', "B's") + sql.replace('|', '').slice(match.end),
    `SELECT * FROM "readings" WHERE "name" != 'B''s' AND value > 1;`,
  )
  assert.equal(at("SELECT * FROM readings WHERE name = 'Wi|\nORDER BY time").value, 'Wi')
  const pending = "SELECT * FROM readings WHERE name = 'Wi| AND time >= '2026-07-26'"
  assert.equal(pending.replace('|', '').slice(at(pending).end), " AND time >= '2026-07-26'")
  assert.equal(at('SELECT * FROM readings WHERE name = | ORDER BY time').value, '')
  assert.equal(at("SELECT * FROM readings WHERE (name='wind' OR time>=|)").op, '>=')
  assert.equal(at("SELECT * FROM readings WHERE TIME >= '2026-07-26T1|2:12:34Z'").column, 'time')
})

test('ignore misleading strings, comments, other clauses and ambiguous tables', () => {
  for (const sql of [
    "SELECT * FROM readings WHERE name = 'a' -- time >= |",
    'SELECT * FROM readings /* WHERE name = | */',
    "SELECT 'WHERE name = |' FROM readings",
    'SELECT * FROM readings WHERE time > now(|)',
    'SELECT * FROM a JOIN b USING(time) WHERE name = |',
    'SELECT * FROM a; SELECT * FROM b WHERE time > |',
    "SELECT * FROM readings WHERE name = 'wind' ORDER BY |time",
  ])
    assert.equal(at(sql), undefined)
})

test('picker resolves offsets, dates and raw nanoseconds without rounding', () => {
  const utc = (value) => pickerTime(value, 'timestamp_ns', 'utc')?.value
  assert.equal(utc('2026-08-17T11:49:47.000000001+02:00'), '2026-08-17T09:49:47.000000001')
  assert.equal(utc('1786960187000000001'), '2026-08-17T09:49:47.000000001')
  assert.equal(utc('2026-08-17'), '2026-08-17T00:00:00')
  assert.equal(utc('2026-02-31'), undefined)
})

test('import typed SELECT filters including quoted identifiers, sort and limit', () => {
  const query = parsed(`SELECT time, value FROM Readings WHERE "name" <> 'O''Hara'
    AND value >= -3.2 AND ready IS NOT NULL AND time >= '2026-07-26' ORDER BY time DESC LIMIT 17;`)
  assert.equal(query.field, 'value')
  assert.equal(query.limit, '17')
  assert.equal(query.order, 'DESC')
  assert.equal(query.range.from, '2026-07-26T00:00:00')
  assert.deepEqual(
    query.filters.map((f) => f.value),
    ["O'Hara", '-3.2', ''],
  )
  query.filters[0].value = 'Wind'
  assert.match(rebuild(query), /"name" != 'Wind'/)
  assert.equal(rebuild(parsed('SELECT * FROM readings')), 'SELECT *\nFROM "readings";')
})

test('keep custom SQL intact while changing simple filters and the range', () => {
  const query = parsed(`SELECT time, value, name FROM readings
WHERE (name = 'B' AND ready IN (TRUE, FALSE))
  AND time >= '2026-07-26T10:09:53.608695652Z'
  AND time < '2026-07-26T17:53:39.67193676Z'
ORDER BY time DESC LIMIT 2000;`)
  query.limit = '500'
  const output = rebuild(query)
  assert.match(output, /^SELECT time, value, name/)
  assert.equal(query.filters[0].value, 'B')
  assert.match(output, /"name" = 'B'/)
  assert.match(output, /AND \(ready IN \(TRUE, FALSE\)\)/)
  assert.equal(rebuild(parsed(output)), output)
  assert.match(output, /608695652Z'/)
  assert.match(output, /ORDER BY time DESC\nLIMIT 500;/)
  const grouped = parsed("SELECT name, AVG(value) FROM readings WHERE name = 'Wind' GROUP BY name;")
  grouped.filters[0].value = 'Rain'
  assert.match(rebuild(grouped), /"name" = 'Rain'\nGROUP BY name;/)
  const or = parsed("SELECT * FROM readings WHERE name = 'a' OR name = 'b'")
  or.filters.push({ column: 'value', op: '>', value: '1' })
  assert.match(rebuild(or), /AND \(name = 'a' OR name = 'b'\)/)
})

test('do not offer to overwrite unsupported SQL', () => {
  assert.equal(queryTable('SELECT * FROM "readings"'), 'readings')
  for (const sql of [
    'SHOW TABLES',
    'SELECT * FROM a JOIN b USING(time)',
    'SELECT * FROM a; SELECT * FROM b',
    'SELECT * FROM readings -- keep',
    'SELECT * FROM readings WHERE',
    'SELECT * FROM readings LIMIT 10001',
  ])
    assert.equal(parsed(sql), undefined)
})

test('rolling presets round-trip through the builder without stacking time bounds', () => {
  const settings = parsed("SELECT * FROM readings WHERE name = 'Outside' ORDER BY time DESC LIMIT 25")
  settings.range = { relative: '5 minutes' }
  const first = rebuild(settings)
  assert.match(first, /"time" >= NOW\(\) - INTERVAL '5 minutes'\s+AND "time" <= NOW\(\)/)
  const updated = parsed(first)
  assert.deepEqual(updated.range, settings.range)
  updated.range = { relative: '7 days' }
  const second = rebuild(updated)
  assert.ok(second.includes("INTERVAL '7 days'"))
  assert.ok(!second.includes('minutes'))
  assert.ok(second.includes('"name" = \'Outside\''))
  updated.range = {}
  assert.ok(!rebuild(updated).includes('NOW()'))
  updated.range = { relative: "1 hour' OR 1=1" }
  assert.throws(() => rebuild(updated))
})

test('a single user-defined NOW bound remains intact in the builder', () => {
  const query = parsed('SELECT * FROM readings WHERE time > NOW() - 5 days')
  assert.deepEqual(query.range, {})
  assert.ok(rebuild(query).includes('time > NOW() - 5 days'))
})
