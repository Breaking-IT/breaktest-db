import { lookbacks, operators, pickerTime, valueSQL } from './builder.mjs'

// A small, conservative reader for the editor. Keep offsets in textarea units
// and distinguish SQL keywords from quoted identifiers, strings and comments.
function tokens(sql) {
  const pattern =
    /--[^\n]*|\/\*[\s\S]*?(?:\*\/|$)|'(?:''|[^'])*(?:'|$)|"(?:""|[^"])*(?:"|$)|!=|<>|>=|<=|[A-Za-z_]\w*|\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|\S/g
  return Array.from(sql.matchAll(pattern), ({ 0: raw, index }) => ({
    raw,
    word: raw.toLowerCase(),
    start: index,
    end: index + raw.length,
    comment: raw.startsWith('--') || raw.startsWith('/*'),
  }))
}
function name(token) {
  if (!token) return
  if (/^\w+$/.test(token.raw)) return token.word
  if (/^"\w+"$/.test(token.raw)) return token.raw.slice(1, -1)
}
const unquote = (text) => text.replaceAll("''", "'")

function source(list) {
  if (list[0]?.word !== 'select') return
  const from = list.findIndex((t) => t.word === 'from')
  if (
    from < 2 ||
    list.some(
      (t, i) => t.word === 'join' || (i && t.word === 'select') || (t.raw === ';' && i !== list.length - 1),
    )
  )
    return
  const table = name(list[from + 1])
  if (table) return { table, from }
}

export function queryTable(sql) {
  return source(tokens(sql).filter((t) => !t.comment))?.table
}

// Only offer a replacement for the literal at the cursor. Never send the
// statement being edited to the database for completions.
export function comparisonAt(sql, caret) {
  const list = tokens(sql)
  if (list.some((t) => t.comment && t.start < caret && caret <= t.end)) return
  const code = list.filter((t) => !t.comment)
  const query = source(code)
  if (!query || code[query.from + 2]?.word !== 'where') return
  const i = code.findLastIndex(
    (t) => t.start < caret && ['=', '!=', '<>', '<', '<=', '>', '>='].includes(t.raw),
  )
  if (i < query.from + 4 || caret < code[i].end || !['where', 'and', 'or', '('].includes(code[i - 2].word))
    return
  const column = name(code[i - 1])
  if (!column) return
  const next = code[i + 1]
  const result = { table: query.table, column, op: code[i].raw, start: caret, end: caret, value: '' }
  if (
    !next ||
    (caret <= next.start && [';', ')', 'and', 'or', 'group', 'order', 'limit'].includes(next.word))
  )
    return result
  if (caret > next.end || next.raw === ';') return
  let { raw, start, end } = next
  if (raw.startsWith("'")) {
    // An opening quote typed in front of existing SQL can consume the
    // remainder of the line, even up to the next predicate's opening quote.
    const closed = /^'(?:''|[^'])*'$/.test(raw)
    const unfinished = !closed || (code[i + 2]?.start === end && /^\w/.test(code[i + 2].raw))
    if (unfinished && /^(?:\s+(?:and|or|group|order|limit|fill)\b|\s*[;)]|\s*\n)/i.test(sql.slice(caret)))
      end = caret
    if (!closed && raw.includes('\n')) end = Math.min(end, start + raw.indexOf('\n'))
    if (caret > end) return
    raw = raw.slice(1, end - start - (closed && end === next.end ? 1 : 0))
    raw = unquote(raw)
  } else if (!/^\w+$/.test(raw) || code[i + 2]?.raw === '(') return
  return { ...result, start, end, value: raw }
}

function conditions(list, level = 0) {
  if (!list.length || level > 32) return
  const terms = []
  let depth = 0,
    start = 0,
    keep = false,
    wrapped = list[0].raw === '('
  for (const [i, t] of list.entries()) {
    if (t.raw === '(') depth++
    if (t.raw === ')') depth--
    if (depth < 0) return
    if (!depth && i !== list.length - 1) wrapped = false
    // Never split the AND in BETWEEN or change the precedence of OR.
    if (!depth && ['or', 'between'].includes(t.word)) keep = true
    if (!depth && t.word === 'and') {
      terms.push(list.slice(start, i))
      start = i + 1
    }
  }
  if (depth) return
  if (keep) return [list]
  if (wrapped) return conditions(list.slice(1, -1), level + 1)
  if (!terms.length) return [list]
  terms.push(list.slice(start))
  return terms.flatMap((part) => conditions(part, level + 1) || [part])
}

function simpleFilter(term, types) {
  const column = name(term[0])
  const type = types.get(column)
  if (!type) return
  let op = term[1]?.word
  if (op === 'is')
    op = term
      .slice(1)
      .map((t) => t.word.toUpperCase())
      .join(' ')
  if (op === '<>') op = '!='
  if (!operators(type).includes(op)) return
  if (op.startsWith('IS ')) return { column, op, value: '' }
  if (term.length !== 3 && !(term.length === 4 && term[2].raw === '-')) return
  const raw = term
    .slice(2)
    .map((t) => t.raw)
    .join('')
  const quoted = /^'(?:''|[^'])*'$/.test(raw)
  if ((type === 'text' && !quoted) || (quoted && type !== 'text' && !type.startsWith('timestamp'))) return
  const value = quoted ? unquote(raw.slice(1, -1)) : raw
  if (value.length > 4096 || /[\r\n]/.test(value)) return
  try {
    valueSQL(type, value)
    return { column, op, value }
  } catch {
    return
  }
}

// Import a single SELECT. Preserve custom projections, grouping and complex
// conditions as SQL fragments instead of silently rebuilding them as SELECT *.
export function readQuery(sql, schema, mode) {
  const list = tokens(sql)
  const query = source(list)
  if (
    !query ||
    list.length > 4096 ||
    list.some((t) => t.comment || (t.raw.startsWith("'") && !/^'(?:''|[^'])*'$/.test(t.raw)))
  )
    return
  const { table, from } = query
  const types = new Map(schema)
  const text = (part) => sql.slice(part[0].start, part.at(-1).end)
  if (list.at(-1).raw === ';') list.pop()
  let limit = ''
  if (list.at(-2)?.word === 'limit') {
    limit = list.pop().raw
    list.pop()
    if (!/^[1-9]\d*$/.test(limit) || +limit > 10000) return
  }
  const projection = list.slice(1, from)
  const rest = list.slice(from + 2)
  if (rest.length && !['where', 'group', 'order', 'fill'].includes(rest[0].word)) return
  const tailAt = rest.findIndex(
    (t, i) => t.word === 'fill' || (['group', 'order'].includes(t.word) && rest[i + 1]?.word === 'by'),
  )
  const tail = tailAt < 0 ? [] : rest.splice(tailAt)
  const orderByTime =
    tail[0]?.word === 'order' &&
    name(tail[2]) === 'time' &&
    (tail.length === 3 || (tail.length === 4 && ['asc', 'desc'].includes(tail[3].word)))
  const single = projection.length === 1 && (projection[0].raw === '*' || name(projection[0]) === 'time')
  const pair =
    projection.length === 3 &&
    name(projection[0]) === 'time' &&
    projection[1].raw === ',' &&
    types.has(name(projection[2])) &&
    name(projection[2]) !== 'time'
  const custom = (!single && !pair) || (tail.length && !orderByTime)
  const settings = {
    table,
    measure: 'Rows',
    field: custom ? '' : pair ? name(projection[2]) : name(projection[0]) || '',
    order: orderByTime && !custom ? tail[3]?.word.toUpperCase() || 'ASC' : '',
    limit,
    filters: [],
    fixed: [],
    range: {},
  }
  if (custom) settings.original = { select: text(projection), tail: tail.length ? text(tail) : '' }
  if (!rest.length) return settings
  if (rest.shift().word !== 'where' || !rest.length) return
  const terms = conditions(rest)
  if (!terms) return
  // Recognize only the paired bounds generated by the picker. Leave other
  // NOW() expressions untouched, including those inside OR conditions.
  const bound = (term) => name(term[0]) === 'time' ? term.slice(1).map(t => t.word).join(' ') : ''
  const bounds = terms.map(bound)
  const upper = bounds.indexOf('<= now ( )')
  if (upper >= 0) {
    for (const relative of lookbacks) {
      const lower = bounds.indexOf(">= now ( ) - interval '" + relative + "'")
      if (lower < 0) continue
      settings.range = { relative }
      terms.splice(Math.max(lower, upper), 1)
      terms.splice(Math.min(lower, upper), 1)
      break
    }
  }
  for (const term of terms) {
    if (!term.length) return
    const filter = simpleFilter(term, types)
    if (!filter) {
      settings.fixed.push(text(term))
      continue
    }
    if (!settings.range.relative && filter.column === 'time' && ['>=', '<'].includes(filter.op) && filter.value.includes('-')) {
      const bound = filter.op === '>=' ? 'from' : 'until'
      const instant = pickerTime(filter.value, types.get('time'), mode)
      if (
        instant &&
        !settings.range[bound] &&
        (!settings.range.zone || instant.zone === settings.range.zone)
      ) {
        settings.range.zone = instant.zone
        settings.range[bound] = instant.value
        continue
      }
    }
    settings.filters.push(filter)
  }
  return settings
}
