import test from 'node:test'
import assert from 'node:assert/strict'
import { formatTimestamp, selectedRange, timeAxis } from '../src/sql_cli/studio/timestamps.mjs'

test('UTC formatting follows the declared unit and omits trailing zeros', () => {
  assert.equal(formatTimestamp(0, 'timestamp_ns'), '1970-01-01 00:00:00')
  assert.equal(formatTimestamp(1, 'timestamp_s'), '1970-01-01 00:00:01')
  assert.equal(formatTimestamp('1234', 'timestamp_ms'), '1970-01-01 00:00:01.234')
  assert.equal(formatTimestamp(12340, 'timestamp_us'), '1970-01-01 00:00:00.01234')
  assert.equal(formatTimestamp(-1, 'timestamp_ns'), '1969-12-31 23:59:59.999999999')
})

test('adjacent nanosecond samples retain their exact fractional seconds', () => {
  assert.equal(formatTimestamp('1786960186999999999', 'timestamp_ns'), '2026-08-17 09:49:46.999999999')
  assert.equal(formatTimestamp('1786960187000000000', 'timestamp_ns'), '2026-08-17 09:49:47')
  assert.equal(formatTimestamp('1786960187000000001', 'timestamp_ns'), '2026-08-17 09:49:47.000000001')
})

test('null, invalid, unsafe and out-of-range values are left alone', () => {
  for (const value of [null, '', 'abc', '1.5', Number.MAX_SAFE_INTEGER + 1, '9223372036854775807'])
    assert.equal(formatTimestamp(value, 'timestamp_s'), value)
  assert.equal(formatTimestamp(42, 'int64'), 42)
})

test('local labels follow the sample offset and distinguish repeated times', () => {
  const previous = process.env.TZ
  try {
    process.env.TZ = 'Europe/Amsterdam'
    const summer = Date.parse('2026-10-25T00:30:00Z')
    const winter = Date.parse('2026-10-25T01:30:00Z')
    const local = (ms) => formatTimestamp(ms, 'timestamp_ms', 'local', true)
    assert.equal(local(summer), '2026-10-25 02:30:00 UTC+02:00')
    assert.equal(local(winter), '2026-10-25 02:30:00 UTC+01:00')
    assert.equal(formatTimestamp(summer, 'timestamp_ms', 'utc', true), '2026-10-25 00:30:00 UTC')
    const ticks = '1786960187000000001'
    assert.equal(formatTimestamp(ticks, 'timestamp_ns', 'local'), '2026-08-17 11:49:47.000000001')
    assert.equal(formatTimestamp(ticks, 'timestamp_ns', 'raw', true), ticks)
    assert.equal(timeAxis(summer, winter, 'timestamp_ms', 'local')(0, 1), '02:30')
    assert.equal(timeAxis(summer, winter, 'timestamp_ms', 'utc')(0, 1), '00:30')
  } finally {
    if (previous === undefined) delete process.env.TZ
    else process.env.TZ = previous
  }
})

test('chart tick labels preserve raw nanoseconds and handle one-point series', () => {
  const first = '1786960186999999999', last = '1786960187000000001'
  const raw = timeAxis(first, last, 'timestamp_ns', 'raw')
  assert.equal(raw(0, 2), first)
  assert.equal(raw(1, 2), '1786960187000000000')
  assert.equal(raw(2, 2), last)
  assert.equal(timeAxis(last, last, 'timestamp_ns', 'utc')(0, 0), '09:49:47.000000001')
})

test('zoomed multi-day axes include the time for sub-day ticks', () => {
  const axis = timeAxis(0, 2 * 86400, 'timestamp_s', 'utc')
  assert.equal(axis(0, 4), '01-01 00:00')
  assert.equal(axis(1, 4), '01-01 12:00')
  assert.equal(axis(1, 2), '01-02')
})

test('zoom accepts either drag direction, clamps to the plot and preserves exact ticks', () => {
  const first = 1786960187000000001n
  const area = { left: 32.5, right: 132.5, first, last: first + 100n }
  const zoom = [first + 10n, first + 60n]
  assert.deepEqual(selectedRange(area, 42.5, 92.5), zoom)
  assert.deepEqual(selectedRange(area, 92.5, 42.5), zoom)
  assert.deepEqual(selectedRange(area, 42.5, 205), [zoom[0], area.last])
  assert.deepEqual(selectedRange(area, 42.5, -4), [first, zoom[0]])
  const nested = { ...area, first: zoom[0], last: zoom[1] }
  assert.deepEqual(selectedRange(nested, 82.5, 132.5), [first + 35n, zoom[1]])
})

test('ordinary clicks, tiny drags, full extent and zero-duration selections do not zoom', () => {
  const area = { left: 10, right: 110, first: 500n, last: 600n }
  assert.equal(selectedRange(area, 40, 40), null)
  assert.equal(selectedRange(area, 40, 36.1), null)
  assert.equal(selectedRange(area, 10, 112), null)
  assert.equal(selectedRange({ ...area, last: 501n }, 10, 36), null)
  assert.equal(selectedRange({ ...area, last: 500n }, 10, 75), null)
})
