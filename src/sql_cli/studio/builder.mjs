import { formatTimestamp } from './timestamps.mjs'

// SQL generation stays local to the editor. Only catalog identifiers and
// fixed choices may become SQL syntax. Preserve integer ticks as strings.
export const identifier = (s) => '"' + s.replaceAll('"', '""') + '"'
const literal = (s) => "'" + s.replaceAll("'", "''") + "'"

export function valuesSQL(table, column, search = '', after = null) {
  let sql = 'SHOW VALUES ' + identifier(column) + ' FROM ' + identifier(table)
  if (search) sql += ' CONTAINING ' + literal(search)
  if (after !== null) sql += ' AFTER ' + literal(after)
  return sql
}

// Coalesce overlapping lookups. A complete result can also answer narrower
// searches. An incomplete page must never be treated as the whole table.
export function valueLookup(run) {
  const cache = new Map()
  function fetchPage(database, table, column, search, after) {
    const sql = valuesSQL(table, column, search, after)
    const key = JSON.stringify([database, sql])
    const cached = cache.get(key)
    if (cached && Date.now() - cached.at < 60000) return cached.page
    if (cache.size >= 16) cache.delete(cache.keys().next().value)
    const page = run(database, sql).then(({ rows, more }) => ({
      items: rows.map(([v]) => v), more,
    })).catch((error) => {
      if (cache.get(key)?.page === page) cache.delete(key)
      throw error
    })
    cache.set(key, { at: Date.now(), page })
    return page
  }
  return {
    clear: () => cache.clear(),
    async get(database, table, column, search = '', after = null) {
      if (after !== null) return fetchPage(database, table, column, search, after)
      const first = await fetchPage(database, table, column, '', null)
      if (!search) return first
      if (first.more) return fetchPage(database, table, column, search, null)
      const needle = search.toLowerCase()
      return { items: first.items.filter((v) => v.toLowerCase().includes(needle)), more: false }
    },
  }
}
export const numeric = (type) => /^(?:u?int(?:16|32|64)|float(?:32|64))$/.test(type)
export const buckets = ['1s', '5s', '10s', '30s', '1m', '5m', '15m', '1h', '1d']
export const measures = ['Rows', 'Count', 'Average', 'Minimum', 'Maximum', 'Sum', 'P50', 'P90', 'P95', 'P99']
export function sampleValues(rows, column, limit = 32) {
  const items = new Set()
  for (let i = 0; i < Math.min(rows.length, 1000); i++) {
    const v = rows[i][column]
    if (v == null || v === '' || String(v).length > 128 || /[\r\n]/.test(String(v))) continue
    if (typeof v === 'number' && Number.isInteger(v) && !Number.isSafeInteger(v)) continue
    items.add(String(v))
    if (items.size === limit) break
  }
  return [...items]
}
export function operators(type) {
  const ops = ['IS NULL', 'IS NOT NULL']
  if (numeric(type) || type.startsWith('timestamp')) ops.unshift('>', '>=', '<', '<=')
  if (ops.length > 2 || type === 'text' || type === 'boolean') ops.unshift('=', '!=')
  return ops
}

// Convert a wall-clock picker value to an explicit SQL instant. Check the
// round trip because Date silently advances invalid dates and DST gaps.
export function pickerInstant(value, zone) {
  if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d(?:\.\d{1,9})?)?$/.test(value)) throw Error('Choose a valid date and time.')
  // Keep subsecond ticks out of Date, which would truncate them to milliseconds.
  const wall = value.length === 16 ? value + ':00' : value.slice(0, 19)
  const date = new Date(wall + (zone === 'utc' ? 'Z' : ''))
  const local = new Date(date.getTime() - (zone === 'utc' ? 0 : date.getTimezoneOffset() * 60000))
  if (!Number.isFinite(date.getTime()) || local.toISOString().slice(0, 19) !== wall)
    throw Error('This date or time does not exist in the selected time zone.')
  if (date.getTime() < 0) throw Error('Choose a time on or after 1970-01-01 UTC.')
  if (zone === 'local') {
    // At a fall-back transition the same clock reading can occur twice.
    const tomorrow = new Date(date.getTime() + 86400000)
    const shift = tomorrow.getTimezoneOffset() - date.getTimezoneOffset()
    if (shift > 0 && new Date(date.getTime() + shift * 60000).getTimezoneOffset() === tomorrow.getTimezoneOffset())
      throw Error('This local time occurs twice. Choose UTC to specify which instant you mean.')
  }
  return date.toISOString().slice(0, 19) + value.slice(19) + 'Z'
}

export function rangeFilters({ from, until, zone } = {}) {
  const start = from && pickerInstant(from, zone)
  const end = until && pickerInstant(until, zone)
  const key = (iso) => iso.slice(0, 19) + iso.slice(20, -1).padEnd(9, '0')
  if (end && key(end) <= key(start || '1970-01-01T00:00:00Z')) throw Error('Until must be later than From.')
  const filters = []
  if (start) filters.push({ column: 'time', op: '>=', value: start })
  if (end) filters.push({ column: 'time', op: '<', value: end })
  return filters
}

function pickerBounds(low, end, unit, mode) {
  function bounds(zone) {
    const wall = (tick) => String(formatTimestamp(tick, unit, zone)).replace(' ', 'T')
    return { from: wall(low), until: end == null ? '' : wall(end), zone }
  }
  if (mode === 'local') {
    const local = bounds('local')
    try {
      rangeFilters(local)
      return local
    } catch {
      // Repeated wall times at a daylight saving transition need explicit UTC.
    }
  }
  const utc = bounds('utc')
  rangeFilters(utc)
  return utc
}

export function zoomRange([low, high], unit, mode) {
  // Chart bounds are inclusive. Until is the first tick outside the zoom.
  return pickerBounds(low, high + 1n, unit, mode)
}

export const lookbacks = [
  '5 minutes', '15 minutes', '30 minutes', '1 hour', '3 hours', '6 hours',
  '12 hours', '24 hours', '5 days', '7 days', '30 days', '90 days', '365 days',
]

function timePredicates(range, column) {
  if (range?.relative) {
    if (!lookbacks.includes(range.relative)) throw Error('Choose a relative time range.')
    return [column + ' >= NOW() - INTERVAL ' + literal(range.relative), column + ' <= NOW()']
  }
  return rangeFilters(range).map(({ op, value }) => column + ' ' + op + ' ' + literal(value))
}

export function applyTimeRange(sql, range) {
  return addPredicates(sql, timePredicates(range, 'time'))
}

// Always use the original typed result, including full-precision time ticks.
// Only direct source columns supplied by Studio can be filtered.
export function cellFilter(sql, column, type, value) {
  if (!column || !type || (typeof value === 'number' && Number.isInteger(value) &&
      !Number.isSafeInteger(value) && !type.startsWith('float'))) return
  const test = value === null ? ' IS NULL' : ' = ' + valueSQL(type, String(value))
  return { label: column + test, sql: addPredicates(sql, [identifier(column) + test]) }
}

// Only splice a single-table SELECT. Skip quoted text, comments and nested
// expressions (notably ORDER BY inside a window) when locating clauses.
function addPredicates(sql, predicates) {
  if (!predicates.length) return sql
  const invalid = () => Error('Use filters with a single-table SELECT query.')
  const tokens = /--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|\w+|[^\s]/g
  let depth = 0, from = false, where = -1, tail = -1, end = 0, done = false
  for (const match of sql.matchAll(tokens)) {
    const token = match[0]
    if (token.startsWith('--') || token.startsWith('/*')) continue
    const word = token.toLowerCase()
    if (done || word === "'" || word === '"') throw invalid()
    if (!end && word !== 'select') throw invalid()
    if (word === ';') {
      done = true
      continue
    }
    // Split at the end of the last real token so an inline comment cannot
    // swallow the new predicates or the closing parenthesis.
    if (from && !depth && tail < 0 && ['group', 'having', 'order', 'limit', 'fill'].includes(word)) tail = end
    end = match.index + token.length
    if (word === '(') depth++
    if (word === ')') depth--
    if (depth < 0) throw invalid()
    if (depth) continue
    if (word === 'from') from = true
    if (!from) continue
    if (word === 'join') throw invalid()
    if (word === 'where') where = end
  }
  if (!from || depth) throw invalid()
  const stop = tail < 0 ? end : tail
  if (where >= 0) {
    if (where >= stop) throw invalid()
    predicates.unshift('(' + sql.slice(where, stop).trim() + ')')
  }
  const prefix = sql.slice(0, where < 0 ? stop : where).trimEnd()
  return prefix + (where < 0 ? '\nWHERE ' : ' ') + predicates.join('\n  AND ') + sql.slice(stop)
}

export function pickerTime(value, unit, mode) {
  try {
    const encoded = valueSQL(unit, value)
    let tick
    if (encoded.startsWith("'")) {
      const iso = encoded.slice(1, -1)
      const fraction = iso.match(/\.(\d+)/)?.[1] || ''
      tick = BigInt(Date.parse(iso)) * 1000000n + BigInt(fraction.padEnd(9, '0').slice(3))
      unit = 'timestamp_ns'
    } else tick = BigInt(encoded)
    const { from, zone } = pickerBounds(tick, null, unit, mode)
    return { value: from, zone }
  } catch {
    // The literal can still be incomplete while typing.
  }
}

export function valueSQL(type, text) {
  if (type === 'text') return literal(text)
  if (text === '') throw Error('Enter a filter value or remove the filter.')
  const s = text.trim()
  if (type === 'boolean' && /^(true|false)$/i.test(s)) return s.toUpperCase()
  if (type.startsWith('timestamp')) {
    if (/^(0|[1-9]\d*)$/.test(s) && BigInt(s) < 9223372036854775807n) return s
    const iso = /^\d{4}-\d\d-\d\d$/.test(s) ? s + 'T00:00:00Z' : s
    const match = /^(\d{4}-\d\d-\d\d)[T ]\d\d:\d\d:\d\d(?:\.(\d{1,9}))?(?:Z|[+-]\d\d:\d\d)$/.exec(iso)
    const ms = Date.parse(iso)
    if (!match || !Number.isFinite(ms) || new Date(match[1]).toISOString().slice(0, 10) !== match[1])
      throw Error('Use ticks, YYYY-MM-DD or an ISO timestamp with Z or a UTC offset.')
    const places = { timestamp_s: 0, timestamp_ms: 3, timestamp_us: 6, timestamp_ns: 9 }[type]
    if ((match[2] || '').replace(/0+$/, '').length > places) throw Error('Time is too precise for ' + type + '.')
    const ns = BigInt(ms) * 1000000n + BigInt((match[2] || '').padEnd(9, '0').slice(3))
    if (ms < 0 || (type === 'timestamp_ns' && ns > 9223372036854775807n))
      throw Error('Time is outside the range of ' + type + '.')
    return literal(iso)
  }
  if (numeric(type)) {
    if (type.startsWith('float')) {
      if (/^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$/.test(s) && Number.isFinite(Number(s))) return s
    } else if (
      /^-?(0|[1-9]\d*)$/.test(s) &&
      BigInt(s) >= -9223372036854775808n &&
      BigInt(s) <= 18446744073709551615n
    )
      return s
  }
  throw Error('Enter a valid ' + type + ' value.')
}

export function buildQuery(table, schema, { measure, field, bucket, filters, order, limit, range, original, fixed = [], groupBy = '', extra = [], sortBy = '', decimals = '' }) {
  const types = new Map(schema.map(([name, type]) => [name, type]))
  if (limit !== '' && (!/^[1-9]\d*$/.test(limit) || Number(limit) > 10000)) throw Error('Choose a limit from 1 to 10,000.')
  if (!['', 'ASC', 'DESC'].includes(order) || !measures.includes(measure))
    throw Error('Choose a query type and time order.')
  const grouped = measure !== 'Rows'
  let select = '*'
  const groups = []
  let sort = 'time'
  if (grouped) {
    const columns = []
    const aliases = new Map()
    if (bucket !== '') {
      if (!buckets.includes(bucket)) throw Error('Choose a time interval.')
      columns.push("time_bucket(" + literal(bucket) + ", time) AS bucket")
      groups.push('bucket')
    }
    if (groupBy) {
      if (!types.has(groupBy) || groupBy === 'time' || groupBy === 'bucket' && bucket)
        throw Error('Choose a valid grouping column.')
      columns.push(identifier(groupBy))
      groups.push(identifier(groupBy))
    }
    if (decimals !== '' && !/^[0-9]$/.test(decimals)) throw Error('Choose a valid precision.')
    for (const metric of [measure, ...extra]) {
      if (!measures.includes(metric) || metric === 'Rows' || aliases.has(metric)) throw Error('Choose distinct measures.')
      const percentile = metric.startsWith('P')
      const fn = percentile ? 'PERCENTILE' : { Count: 'COUNT', Average: 'AVG', Minimum: 'MIN', Maximum: 'MAX', Sum: 'SUM' }[metric]
      if (fn !== 'COUNT' && !numeric(types.get(field))) throw Error('Choose a numeric column.')
      const col = fn === 'COUNT' ? '*' : identifier(field)
      let expr = fn + '(' + col + (percentile ? ', 0.' + metric.slice(1) : '') + ')'
      if (decimals !== '' && metric !== 'Count') expr = 'ROUND(' + expr + ', ' + decimals + ')'
      const alias = metric.toLowerCase() + '_value'
      if (groupBy === alias) throw Error('Choose another grouping column to avoid a duplicate alias.')
      aliases.set(metric, alias)
      columns.push(expr + ' AS ' + alias)
    }
    select = columns.join(',\n       ')
    sort = !groups.length ? '' : sortBy === 'group' && groupBy ? identifier(groupBy)
      : aliases.get(sortBy) || (bucket ? 'bucket' : groupBy ? aliases.get(measure) : '')
  } else if (field) {
    if (!types.has(field)) throw Error('Choose a column.')
    select = field === 'time' ? 'time' : 'time, ' + identifier(field)
  }
  const tests = timePredicates(range, identifier('time'))
  if (tests.length + filters.length > 32) throw Error('Use at most 32 filters including time bounds.')
  for (const { column, op, value } of filters) {
    const type = types.get(column)
    if (!type || !operators(type).includes(op)) throw Error('Choose a valid filter.')
    tests.push(identifier(column) + ' ' + op + (op.startsWith('IS ') ? '' : ' ' + valueSQL(type, value)))
  }
  for (const condition of fixed) tests.push('(' + condition + ')')
  const lines = ['SELECT ' + (original?.select ?? select), 'FROM ' + identifier(table)]
  if (tests.length) lines.push('WHERE ' + tests.join('\n  AND '))
  if (original?.tail) lines.push(original.tail)
  if (groups.length) lines.push('GROUP BY ' + groups.join(', '))
  if (order && sort) lines.push('ORDER BY ' + sort + ' ' + order)
  if (limit) lines.push('LIMIT ' + limit)
  const query = lines.join('\n') + ';'
  if (new TextEncoder().encode(query).length > 16384)
    throw Error('Shorten the filters to keep the query within 16 KiB.')
  return query
}
