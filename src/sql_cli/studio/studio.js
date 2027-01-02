import {
  applyTimeRange, buildQuery, buckets, cellFilter, identifier, lookbacks, measures, numeric, operators,
  pickerInstant, pickerTime, sampleValues, valueLookup, valueSQL, zoomRange,
} from './builder.mjs'
import { comparisonAt, queryTable, readQuery } from './editor.mjs'
import { formatTimestamp, selectedRange, timeAxis } from './timestamps.mjs'
import { manage } from './manage.mjs'
const $ = (s) => document.querySelector(s),
  all = (s) => Array.from(document.querySelectorAll(s))
function el(tag, text, cls) {
  const n = document.createElement(tag)
  if (text != null) n.textContent = text
  if (cls) n.className = cls
  return n
}
const paths = {
  folder: 'M3 5H10L12 8H21V19H3Z M3 11H21',
  funnel: 'M3 4H21L14 12V19L10 21V12Z',
  calendar: 'M6 4H18Q21 4 21 7V18Q21 21 18 21H6Q3 21 3 18V7Q3 4 6 4 M7 2V6 M17 2V6 M3 10H21 M8 15H11',
  sliders:
    'M3 6H8 M12 6H21 M3 12H14 M18 12H21 M3 18H6 M10 18H21 M12 6A2 2 0 1 1 8 6A2 2 0 1 1 12 6 M18 12A2 2 0 1 1 14 12A2 2 0 1 1 18 12 M10 18A2 2 0 1 1 6 18A2 2 0 1 1 10 18',
  panel: 'M3 4H21V20H3Z M9 4V20',
  database: 'M3 6C3 1 21 1 21 6S3 11 3 6V18C3 23 21 23 21 18V6 M3 12C3 17 21 17 21 12',
  table: 'M3 4H21V20H3Z M3 10H21 M3 15H21 M10 10V20',
  search: 'M18 10.5A7.5 7.5 0 1 1 3 10.5A7.5 7.5 0 1 1 18 10.5 M16 16L21 21',
  refresh: 'M20 5V10H15 M4 19V14H9 M20 10A8.3 8.3 0 0 0 5 7 M4 14A8.3 8.3 0 0 0 19 17',
  pulse: 'M2 12H7L10 3L14 21L17 12H22',
  chart: 'M3 3V21H22 M6 15L11 9L15 13L21 5',
  play: 'M6 4L20 12L6 20Z',
  plus: 'M5 12H19 M12 5V19',
  close: 'M6 6L18 18 M6 18L18 6',
  code: 'M7 6L1 12L7 18 M17 6L23 12L17 18 M14 3L10 21',
  right: 'M9 5L16 12L9 19',
  left: 'M15 5L8 12L15 19',
  clock: 'M22 12A10 10 0 1 1 2 12A10 10 0 1 1 22 12 M12 6V12L16 14',
  history: 'M3 4V10H9 M3 10A9 9 0 1 1 5 18 M12 7V12L15 14',
  hash: 'M6 3L4 21 M16 3L14 21 M1 9H21 M1 15H21',
  text: 'M4 8V5H20V8 M12 5V19 M8 19H16',
  check: 'M4 12L10 18L20 6',
  download: 'M4 15V20H20V15 M12 3V15 M7 10L12 15L17 10',
  upload: 'M4 15V20H20V15 M12 15V3 M7 8L12 3L17 8',
  zoomOut: 'M18 10.5A7.5 7.5 0 1 1 3 10.5A7.5 7.5 0 1 1 18 10.5 M16 16L21 21 M7 10.5H14',
  expand: 'M4 9V4H9 M15 4H20V9 M20 15V20H15 M9 20H4V15',
  lock: 'M5 10H19V21H5Z M8 10V7A4 4 0 0 1 16 7V10',
  help: 'M22 12A10 10 0 1 1 2 12A10 10 0 1 1 22 12 M9 9A3 3 0 1 1 13 12Q12 12 12 14 M12 17H12.1',
  sun: 'M17 12A5 5 0 1 1 7 12A5 5 0 1 1 17 12 M12 1V3 M12 21V23 M1 12H3 M21 12H23 M4 4L6 6 M18 18L20 20 M20 4L18 6 M6 18L4 20',
  moon: 'M20 15A9 9 0 0 1 9 3A9 9 0 1 0 20 15',
  disk: 'M3 13L6 5H18L21 13V19H3Z M3 13H21 M6 16H7 M10 16H11',
}
function icon(name) {
  const ns = 'http://www.w3.org/2000/svg',
    svg = document.createElementNS(ns, 'svg'),
    path = document.createElementNS(ns, 'path')
  svg.setAttribute('viewBox', '0 0 24 24')
  svg.setAttribute('aria-hidden', 'true')
  Object.entries({
    d: paths[name],
    fill: name === 'play' ? 'currentColor' : 'none',
    stroke: 'currentColor',
    'stroke-width': 1.7,
    'stroke-linecap': 'round',
    'stroke-linejoin': 'round',
  }).forEach(([k, v]) => path.setAttribute(k, v))
  svg.append(path)
  return svg
}
all('[data-icon]').forEach((n) => n.prepend(icon(n.dataset.icon)))
function button(label, fn, ico, tip) {
  const b = el('button', label)
  if (ico) b.prepend(icon(ico))
  if (tip) {
    b.title = tip
    b.setAttribute('aria-label', tip)
  }
  b.onclick = fn
  return b
}
const session = location.hash.slice(1) || sessionStorage.studio
if (location.hash) {
  sessionStorage.studio = session
  history.replaceState(null, '', '/')
}
async function api(action, fields = {}) {
  const response = await fetch('/api', {
    method: 'POST',
    headers: { 'X-Studio-Session': session || '', 'Content-Type': 'application/json' },
    body: JSON.stringify({ action, ...fields }),
  })
  const data = JSON.parse(await response.text(), (key, val, ctx) =>
    typeof val === 'number' && Number.isInteger(val) && !Number.isSafeInteger(val) && ctx?.source
      ? ctx.source
      : val,
  )
  if (!response.ok) throw Error(data.error || 'Studio request failed')
  return data
}
const sql = $('#sql'),
  db = $('#database'),
  mobile = matchMedia('(max-width:780px)')
const demoSQL =
  "SELECT time_bucket('1m', time) AS bucket,\n       service,\n       AVG(latency_ms) AS latency_ms\nFROM requests\nGROUP BY bucket, service\nORDER BY bucket;"
let source = '',
  writable = false,
  scoped = false,
  tables = [],
  views = new Set(),
  selected = '',
  schemas = new Map(),
  catalogId = 0,
  selectionId = 0
let tabs = [],
  tab,
  num = 0,
  queries = [],
  busy = false
const fmt = (n) => n.toLocaleString('en-US', { maximumFractionDigits: 2 })
const ms = (n) => (n < 1000 ? fmt(n) + ' µs' : fmt(n / 1000) + ' ms')
function message(s = '') {
  $('#warning').textContent = s
  $('#warning').hidden = !s
}
function metric(label, v) {
  const div = el('div', null, 'metric')
  div.append(el('span', label), el('b', v))
  return div
}
function options(sel, pairs, chosen) {
  sel.replaceChildren(...pairs.map(([value, label]) => new Option(label, value)))
  if (chosen != null) sel.value = String(chosen)
}
function openDatabase() {
  const panel = el('div', null, 'open-database')
  const kind = el('select')
  options(kind, [['project', 'BreakTest project'], ['local', 'Local database'], ['server', 'Remote server']])
  const field = (label, control) => {
    const row = el('label', label)
    row.append(control)
    return row
  }
  const path = el('input'), url = el('input'), token = el('input'), database = el('input')
  token.type = 'password'
  token.autocomplete = 'off'
  url.placeholder = 'http://127.0.0.1:8099'
  database.placeholder = 'Leave blank for an admin token'
  const hint = el('div'), error = el('div')
  error.setAttribute('role', 'alert')
  const browse = button('Browse…', async () => {
    browse.disabled = true
    error.textContent = ''
    try {
      path.value = (await api('chooseFolder')).path
    } catch (e) {
      error.textContent = e.message
    } finally {
      browse.disabled = false
    }
  })
  browse.className = 'outline'
  const folder = el('div', null, 'folder-row')
  folder.append(field('Directory', path), browse)
  const server = el('div')
  server.append(field('Server URL', url), field('Access token', token), field('Database for a scoped read token', database))
  kind.onchange = () => {
    folder.hidden = kind.value === 'server'
    server.hidden = !folder.hidden
    token.value = error.textContent = ''
    path.placeholder = kind.value === 'project' ? '~/jmeter/breaktest-rs/my-project' : '/path/to/store'
    hint.textContent = {
      project: 'Choose a project, its results folder or an individual published run.',
      local: 'Choose the store root containing .datasets, or a results folder with published runs.',
      server: 'Use plain HTTP only on a trusted network or through a private tunnel. Studio keeps the token in memory.',
    }[kind.value]
  }
  kind.onchange()
  const submit = button('Open read-only', async () => {
    const connection = { kind: kind.value }
    if (server.hidden) connection.path = path.value.trim()
    else {
      connection.url = url.value.trim()
      connection.token = token.value
      if (database.value.trim()) connection.database = database.value.trim()
    }
    if (tabs.some(t => t.edited) && !confirm('Opening a database closes your query tabs and clears history. Continue?')) return
    submit.disabled = true
    error.textContent = ''
    $('#close').disabled = true
    $('#dialog').oncancel = e => e.preventDefault()
    try {
      const result = await api('open', { connection })
      sessionStorage.studio = result.session
      location.reload()
    } catch (e) {
      error.textContent = e.message
      submit.disabled = false
    } finally {
      $('#close').disabled = false
      $('#dialog').oncancel = null
    }
  })
  submit.className = 'primary'
  const actions = el('div', null, 'builder-actions')
  actions.append(submit)
  panel.append(field('Source', kind), hint, folder, server, error, actions)
  dialog('Open database', panel)
  $('#dialog').addEventListener('close', () => { token.value = '' }, { once: true })
}
$('#openDatabase').onclick = openDatabase

const runLabels = new Map()
const displayDatabase = value => runLabels.get(value)?.text || value
function describeRun(id, info, index) {
  const title = info.name || 'Performance run ' + (index + 1)
  const date = new Date(info.startedMs ?? NaN)
  const parts = []
  if (Number.isFinite(date.getTime())) parts.push(date.toLocaleString())
  if (Number.isFinite(info.seconds)) {
    const s = Math.floor(info.seconds)
    const duration = s >= 3600 ? Math.floor(s / 3600) + 'h ' + Math.floor(s / 60) % 60 + 'm ' : s >= 60 ? Math.floor(s / 60) + 'm ' : ''
    parts.push(duration + (info.seconds < 60 ? Number(info.seconds.toFixed(2)) : s % 60) + 's' + (info.span ? ' sample span' : ''))
  }
  if (info.requests != null) parts.push(info.requests.toLocaleString() + ' requests')
  const text = [(liveRuns.has(id) ? 'Live · ' : '') + title, ...parts].join(' · ')
  runLabels.set('run:' + id, { text, parts })
  return text
}
function showRun() {
  const summary = $('#runInfo')
  summary.hidden = !isRun()
  $('#actions').hidden = isRun()
  summary.replaceChildren()
  const parts = runLabels.get(db.value)?.parts || []
  if (isRun()) {
    if (parts.length) summary.append(...parts.map(part => el('span', part)))
    else summary.textContent = liveRuns.has(db.value.slice(4)) ? 'Live run' : 'Run details unavailable'
  }
  summary.title = isRun() ? db.value.slice(4) : ''
}
const liveRuns = new Set()
const isRun = () => db.value.startsWith('run:')
function catalogError(e) {
  message(e.message)
  if (!tab.data) empty('Could not load the catalog. Check the connection and refresh.')
}
let includeRuns = false
async function loadCatalog(preferred) {
  message()
  try {
    const c = await api(includeRuns ? 'catalogWithRuns' : 'catalog')
    source = c.source
    $('#openDatabase').hidden = !c.desktop
    if (source === 'Welcome') {
      $('#source').textContent = 'No database'
      empty('Open a project, local database or remote server to start querying.')
      openDatabase()
      return
    }
    scoped = c.scoped
    writable = c.writable
    if (writable) $('.readonly').replaceChildren(icon('check'), 'Create & import')
    $('#actions').hidden = false
    updateActions()
    $('#source').textContent =
      source === 'Demo' ? 'Demo data' : source === 'Project' ? c.project || 'BreakTest project' : source === 'Local' ? 'Local store' : 'Connected'
    const names = c.databases.map((r) => r[0])
    liveRuns.clear()
    for (const r of c.runs || []) if (!r.sealed) liveRuns.add(r.run_id)
    runLabels.clear()
    const details = c.runDetails || {}
    const runs = [...new Set((c.runs || []).map(r => r.run_id))].sort((a, b) =>
      (details[b]?.startedMs || 0) - (details[a]?.startedMs || 0) || a.localeCompare(b))
    $('#browseRuns').hidden = scoped || source === 'Demo' || !names.length || runs.length > 0
    if (includeRuns && !runs.length) message('No performance runs found.')
    const current = preferred || db.value || c.preferred
    options(
      db,
      names.map((n) => [n, n]),
      names.includes(current) ? current : names[0],
    )
    if (runs.length) {
      includeRuns = true
      const group = document.createElement('optgroup')
      group.label = 'Performance runs'
      runs.forEach((id, i) => {
        const option = new Option(describeRun(id, details[id] || {}, i), 'run:' + id)
        option.title = id
        option.info = details[id] || {}
        option.dataset.summary = String(details[id]?.startedMs == null || details[id]?.requests == null || details[id]?.seconds == null)
        group.append(option)
      })
      db.append(group)
      if (runs.some(id => 'run:' + id === current)) db.value = current
      else if (!names.length || source === 'Project' && !current) db.value = 'run:' + runs[0]
    }
    if (!names.length && !runs.length) {
      showRun()
      empty(writable ? 'Choose + Database in Explorer to get started.' : 'No databases found. Use --write to enable creation.')
      return
    }
    if (current && current !== db.value) message('Database unavailable. Showing ' + displayDatabase(db.value) + '.')
    await loadTables()
  } catch (e) {
    catalogError(e)
  }
}
async function loadTables(preferred) {
  showRun()
  hideHelper()
  distinct.clear()
  if (writable) $('.readonly').replaceChildren(icon(isRun() ? 'lock' : 'check'), isRun() ? 'Read only' : 'Create & import')
  const id = ++catalogId
  selectionId++
  $('#filter').value = ''
  $('#tree').replaceChildren()
  $('#storage').replaceChildren()
  selected = ''
  $('#build').disabled = true
  schemas.clear()
  tables = []
  updateActions()
  try {
    const option = db.selectedOptions[0]
    if (isRun() && option?.dataset.summary === 'true' && !liveRuns.has(db.value.slice(4))) {
      api('runInfo', { database: db.value }).then(info => {
        if (id !== catalogId || info.startedMs == null) return
        option.text = describeRun(option.title, {
          ...info, name: option.info.name, startedMs: option.info.startedMs ?? info.startedMs,
          seconds: option.info.seconds ?? info.seconds, span: option.info.seconds == null,
          requests: option.info.requests ?? info.requests,
        }, option.index - db.querySelector('optgroup option').index)
        option.dataset.summary = 'false'
        showRun()
      }).catch(() => {}) // Older servers can lack summaries.
    }
    const result = await api('tables', { database: db.value })
    if (id !== catalogId) return
    for (const t of tabs) t.database = db.value
    tables = result.rows.map((r) => r[0])
    views = new Set(result.views || [])
    if (source === 'Demo') tables.sort((a, b) => Number(b === 'requests') - Number(a === 'requests'))
    drawTree()
    if (!tables.length) {
      empty(writable ? 'Choose + Table or Import CSV in Explorer.' : 'No tables in this database. Use --write to create or import.')
      return
    }
    await selectTable(tables.includes(preferred) ? preferred : tables[0], false)
    if (id !== catalogId || sql.value.trim()) return
    if (source === 'Demo') {
      edit(demoSQL)
      await run(true)
    } else {
      edit(previewSQL(selected))
      empty('Run the query to preview rows.')
    }
  } catch (e) {
    if (id === catalogId) catalogError(e)
  }
}
function previewSQL(t) {
  if (isRun() && t === 'requests_error')
    return 'SELECT time, sampler_name, response_code, response_message, id\nFROM requests_error\nORDER BY time DESC\nLIMIT 100;'
  if (isRun() && t === 'browser_screenshots')
    return 'SELECT time, screenshot_hash, mime_type\nFROM browser_screenshots\nORDER BY time DESC\nLIMIT 100;'
  return 'SELECT *\nFROM "' + t + '"\nORDER BY time DESC\nLIMIT 100;'
}
function drawTree() {
  const tree = $('#tree'),
    filter = $('#filter').value.trim().toLowerCase()
  tree.replaceChildren()
  const names = tables.filter((t) => t.includes(filter))
  const viewCount = names.filter(name => views.has(name)).length
  $('#number').textContent = names.length - viewCount
  let inViews = false
  for (const name of names) {
    if (!inViews && views.has(name)) {
      inViews = true
      tree.append(el('div', 'Views · ' + viewCount, 'subtitle'))
    }
    const row = button('', () => selectTable(name, true), 'right', 'Inspect ' + name)
    row.className = 'node'
    row.append(icon(views.has(name) ? 'pulse' : 'table'), el('span', name))
    if (views.has(name)) row.title = 'View · ' + name
    row.setAttribute('aria-expanded', name === selected)
    tree.append(row)
    if (name !== selected) continue
    row.classList.add('selected')
    const fields = el('div', null, 'fields')
    for (const [field, type, nullable] of schemas.get(name) || []) {
      const info = el('div', null, 'field')
      info.title = field + ' · ' + type + (nullable ? ' · nullable' : ' · required')
      const symbol = type.startsWith('timestamp') ? 'clock' : /int|float|decimal/.test(type) ? 'hash' : 'text'
      info.append(icon(symbol), el('span', field), el('small', type))
      fields.append(info)
    }
    tree.append(fields)
  }
  if (!names.length) tree.append(el('p', filter ? 'No matching tables' : 'No tables'))
}
function showStorage(s) {
  const title = el('h3', s.scope + ' storage')
  title.prepend(icon('disk'))
  $('#storage').replaceChildren(
    title,
    metric(
      'Container size',
      s.bytes < 1024
        ? s.bytes + ' B'
        : s.bytes < 1048576
          ? fmt(s.bytes / 1024) + ' KiB'
          : fmt(s.bytes / 1048576) + ' MiB',
    ),
    metric('Files', fmt(s.files)),
    metric('Pending rows', fmt(s.pending)),
  )
}
async function selectTable(table, user) {
  const id = ++selectionId,
    database = db.value
  selected = table
  updateActions()
  $('#build').disabled = true
  drawTree()
  $('#storage').replaceChildren()
  if (isRun()) $('#storage').textContent = (liveRuns.has(database.slice(4)) ? 'Live snapshot · Rerun to refresh' : 'Sealed performance run') + ' · Read only · Durations in ms'
  else if (scoped) $('#storage').textContent = 'Scoped SQL access'
  else
    api('storage', { database, table })
      .then((s) => {
        if (id === selectionId) showStorage(s)
      })
      .catch(() => {
        if (id === selectionId) $('#storage').textContent = 'Storage details unavailable'
      })
  try {
    if (!schemas.has(table)) {
      const data = await api('schema', { database, table })
      if (id !== selectionId) return
      schemas.set(table, data.rows)
    }
    drawTree()
    $('#build').disabled = false
    if (user) {
      if (mobile.matches) toggleAside(false)
      const preview = previewSQL(table)
      const existing = tabs.find((t) => t.sql === preview && t.database === database)
      if (existing) switchTab(existing)
      else if (sql.value.trim()) {
        if (!newTab(preview, table)) return
      } else edit(preview)
      if (!tab.data && !busy) run(false)
    }
  } catch (e) {
    if (id === selectionId) message(e.message)
  }
}
function sync() {
  tab.sql = sql.value
  syncZoomAction()
  const colors = $('#colors'),
    code = sql.value
  colors.replaceChildren()
  const token =
    /--[^\n]*|'(?:''|[^'])*'?|"(?:""|[^"])*"?|\b(?:SELECT|FROM|WHERE|GROUP|BY|ORDER|ASC|DESC|AS|LIMIT|AND|OR|IS|NULL|NOT|IN|LIKE|BETWEEN|JOIN|INNER|LEFT|ON|USING|OVER|PARTITION|ROWS|PRECEDING|CURRENT|ROW|WITHIN|PREVIOUS|INTERVAL|SHOW|TABLES|DESCRIBE|EXPLAIN)\b|\b[A-Za-z_]\w*(?=\s*\()|\b\d+(?:\.\d+)?\b/gi
  let last = 0
  for (const m of code.matchAll(token)) {
    const v = m[0]
    colors.append(
      code.slice(last, m.index),
      el(
        'span',
        v,
        v.startsWith('--')
          ? 'comment'
          : /^['"]/.test(v)
            ? 'str'
            : /^\d/.test(v)
              ? 'num'
              : /^\s*\(/.test(code.slice(m.index + v.length))
                ? 'fn'
                : 'kw',
      ),
    )
    last = m.index + v.length
  }
  colors.append(code.slice(last) + '\n')
  $('#lines').textContent =
    code
      .split('\n')
      .map((_, i) => i + 1)
      .join('\n') + '\n'
  scrollCode()
}
function edit(s) {
  hideHelper()
  sql.value = s
  sync()
}
function highlightLine() {
  const editor = $('#editor')
  if (sql.selectionStart !== sql.selectionEnd) {
    editor.style.removeProperty('--cursor-height')
    return
  }
  const style = getComputedStyle(sql)
  const height = parseFloat(style.lineHeight)
  const line = sql.value.slice(0, sql.selectionStart).split('\n').length - 1
  editor.style.setProperty('--cursor-height', height + 'px')
  editor.style.setProperty('--cursor-top', parseFloat(style.paddingTop) + height * line - sql.scrollTop + 'px')
}
sql.addEventListener('selectionchange', highlightLine)
window.addEventListener('resize', highlightLine)
function scrollCode() {
  highlightLine()
  $('#lines').scrollTop = $('#colors').scrollTop = sql.scrollTop
  $('#colors').scrollLeft = sql.scrollLeft
}
sql.oninput = () => {
  tab.edited = true
  sync()
}
sql.onscroll = scrollCode
function newTab(code = '', label) {
  if (tabs.length === 8) {
    message('Close a query tab to open another.')
    return false
  }
  const t = { sql: code, title: label || 'Query ' + ++num, database: db.value, view: 'table' }
  tabs.push(t)
  switchTab(t)
  return true
}
function switchTab(t) {
  tab = t
  edit(t.sql)
  message(t.error)
  const strip = $('#tabs')
  strip.replaceChildren()
  for (const item of tabs) {
    const wrap = el('div', null, 'tab' + (item === tab ? ' active' : ''))
    wrap.append(button(item.title, () => switchTab(item), 'code'))
    if (tabs.length > 1)
      wrap.append(
        button(
          '',
          () => {
            tabs = tabs.filter((x) => x !== item)
            switchTab(item === tab ? tabs[tabs.length - 1] : tab)
          },
          'close',
          'Close ' + item.title,
        ),
      )
    strip.append(wrap)
  }
  $('.tab.active').scrollIntoView({ block: 'nearest', inline: 'nearest' })
  render()
}
function empty(text) {
  all('#result>section').forEach((n) => (n.hidden = n.id !== 'empty'))
  $('#empty').replaceChildren(icon('code'), el('span', text))
}
function setBusy(next) {
  busy = next
  updateActions()
  for (const id of ['run', 'profile', 'refresh', 'browseRuns', 'database', 'openDatabase']) $('#' + id).disabled = next
  syncZoomAction()
}
async function run(chart = false, profile = false, chartSettings = null) {
  if (busy) return
  const query = sql.value.trim(),
    database = db.value,
    current = tab
  if (!query || !database) {
    message('Choose a database and enter a query.')
    return
  }
  if (profile && !/^select\b/i.test(query)) {
    message('Profile a SELECT statement.')
    return
  }
  message()
  current.error = ''
  setBusy(true)
  $('#stats').textContent = profile ? 'Profiling…' : 'Running…'
  try {
    const response = await api(profile ? 'profile' : 'run', { database, sql: query })
    if (profile) {
      if (current.last !== query) {
        current.data = null
        current.chart = null
      }
      current.profile = response
      current.profileSQL = query
      current.view = 'profile'
    } else {
      const { table, timestamps = [] } = response
      // Handwritten SQL may reference a table that hasn't been opened yet.
      if (timestamps.length && !schemas.has(table)) {
        try {
          const schema = await api('schema', { database, table })
          schemas.set(table, schema.rows)
        } catch {
          // Keep the result usable in raw ticks if metadata is unavailable.
        }
      }
      current.data = response
      current.last = query
      current.database = database
      current.view = chart && response.result.rows?.length > 1 ? 'chart' : 'table'
      current.page = 0
      current.sort = null
      current.chart = chartSettings
      current.profile = null
      current.resultTable = table
      current.unit = timestamps.length ? schemas.get(table)?.[0]?.[1] : null
      current.timestamps = new Set(timestamps)
      queries = [
        { query, database, elapsed: response.elapsed_us },
        ...queries.filter((x) => x.query !== query || x.database !== database),
      ].slice(0, 30)
    }
    if (current === tab) render()
  } catch (e) {
    current.error = e.message
    if (current === tab) {
      render()
      message(e.message + (current.data ? ' · Previous result retained.' : ''))
    }
  } finally {
    setBusy(false)
  }
}
function render() {
  closeCellMenu()
  cancelDrag()
  cancelAnimationFrame(frame)
  const result = tab.data?.result,
    rows = result?.rows
  $('#save').disabled = !rows
  all('[data-view]').forEach((b) => b.classList.toggle('active', b.dataset.view === tab.view))
  const stats = $('#stats')
  stats.replaceChildren()
  if (tab.view === 'profile' && tab.profile) {
    stats.append(icon('clock'), ms(tab.profile.elapsed_us))
  } else if (tab.data) {
    const n = tab.data.count
    stats.append(
      icon('check'),
      (rows?.length < n ? fmt(rows.length) + ' of ' : '') + fmt(n) + (n === 1 ? ' row' : ' rows'),
      icon('clock'),
      ms(tab.data.elapsed_us),
    )
  }
  all('#result>section').forEach((n) => (n.hidden = true))
  if (tab.view === 'profile') {
    report()
    return
  }
  if (!result) {
    empty('Run a query to see results.')
    return
  }
  if (!rows) {
    $('#report').hidden = false
    $('#report').replaceChildren(el('pre', JSON.stringify(result, null, 2)))
    return
  }
  if (!rows.length) {
    empty('No rows matched this query.')
    return
  }
  if (tab.view === 'chart') chart(result)
  else grid(result)
}
let timeMode = sessionStorage.timestampDisplay || 'local'
const timeFormat = $('#timeFormat')
$('[data-time="local"]').title = 'Browser time zone · ' + Intl.DateTimeFormat().resolvedOptions().timeZone
function showTimeFormat(footer, unit) {
  if (timeFormat.parentElement !== footer) footer.prepend(timeFormat)
  timeFormat.hidden = !unit
  if (!unit) return
  $('[data-time="raw"]').textContent = 'Raw ' + unit.slice('timestamp_'.length)
  for (const b of all('[data-time]')) b.setAttribute('aria-pressed', String(b.dataset.time === timeMode))
}
function displayTableTime() {
  // Only update the current page. Leave scroll position, sorting, source
  // rows, CSV downloads and query-builder suggestions untouched.
  for (const cell of all('#grid td[data-ticks]')) {
    const ticks = cell.dataset.ticks
    cell.textContent = formatTimestamp(ticks, tab.unit, timeMode)
    cell.title = timeMode === 'raw' ? formatTimestamp(ticks, tab.unit, 'utc', true) : ticks
  }
}
for (const b of all('[data-time]')) {
  b.onclick = () => {
    timeMode = b.dataset.time
    sessionStorage.timestampDisplay = timeMode
    showTimeFormat(timeFormat.parentElement, tab.unit)
    if (tab.view === 'chart') draw()
    else displayTableTime()
  }
}

const cellMenu = $('#cellMenu')
cellMenu.oncontextmenu = event => event.preventDefault()
let menuRequest = 0
function closeCellMenu() {
  menuRequest++
  cellMenu.hidden = true
  cellMenu.replaceChildren()
}
$('#grid').addEventListener('scroll', closeCellMenu)
window.addEventListener('resize', closeCellMenu)
document.addEventListener('pointerdown', e => {
  if (!cellMenu.contains(e.target)) closeCellMenu()
})
// Some embedded browsers intercept contextmenu. Handle the secondary
// mouse button directly too, and offer Alt-click with a single button.
$('#grid').addEventListener('mousedown', event => {
  if (event.button === 2 || (event.button === 0 && (event.ctrlKey || event.altKey))) openCellMenu(event)
})
$('#grid').addEventListener('contextmenu', openCellMenu)
async function openCellMenu(event) {
  const cell = event.target.closest('tbody td')
  const current = tab, query = sql.value
  const table = current.resultTable
  if (!cell || !cell.cellIndex || busy || !table || current.database !== db.value) return
  const edited = current.last !== query.trim()
  if (queryTable(query) !== table) return
  const col = cell.cellIndex - 1
  const column = current.data.sources?.[col]
  if (!column) return
  const value = current.data.result.rows[Number(cell.parentElement.dataset.row)][col]
  event.preventDefault()
  closeCellMenu()
  const request = menuRequest
  const active = () => request === menuRequest && tab === current && !busy &&
    sql.value === query && current.database === db.value && cell.isConnected
  try {
    const schema = await editorSchema(table)
    if (!active()) return
    const type = schema?.find(([name]) => name === column)?.[1]
    const filter = cellFilter(query, column, type, value)
    if (!filter) return
    const label = edited ? 'Add to edited SQL' : 'Filter by'
    const action = button(label, () => {
      if (!active()) return closeCellMenu()
      closeCellMenu()
      if (current.timeEdit?.applied === query) {
        const base = cellFilter(current.timeEdit.base, column, type, value).sql
        current.timeEdit = { ...current.timeEdit, base, applied: filter.sql }
      }
      current.edited = true
      edit(filter.sql)
      if (edited) sql.focus()
      else run()
    }, 'funnel')
    action.append(el('code', filter.label))
    action.title = label + ' ' + filter.label
    action.setAttribute('role', 'menuitem')
    cellMenu.replaceChildren(action)
    cellMenu.hidden = false
    const { width, height } = cellMenu.getBoundingClientRect()
    cellMenu.style.left = Math.max(6, Math.min(event.clientX, innerWidth - width - 6)) + 'px'
    cellMenu.style.top = Math.max(6, Math.min(event.clientY, innerHeight - height - 6)) + 'px'
    action.focus({ preventScroll: true })
  } catch (e) {
    if (active()) message(e.message)
  }
}

function grid({ columns, rows }) {
  $('#table').hidden = false
  const order = rows.map((r, i) => i),
    sort = tab.sort
  if (sort)
    order.sort((a, b) => {
      const x = rows[a][sort.col],
        y = rows[b][sort.col]
      return (
        sort.dir *
        (typeof x === 'number' && typeof y === 'number'
          ? x - y
          : String(x).localeCompare(String(y), undefined, { numeric: true }))
      )
    })
  const table = el('table'),
    head = table.createTHead().insertRow()
  head.append(el('th', '#'))
  columns.forEach((c, i) => {
    const th = el('th')
    th.append(
      button(c + (sort?.col === i ? (sort.dir > 0 ? ' ↑' : ' ↓') : ''), () => {
        tab.sort = { col: i, dir: sort?.col === i ? -sort.dir : 1 }
        tab.page = 0
        render()
      }),
    )
    head.append(th)
  })
  const body = table.createTBody(),
    start = tab.page * 100
  for (const [j, i] of order.slice(start, start + 100).entries()) {
    const tr = body.insertRow()
    tr.dataset.row = i
    const index = el('td', start + j + 1)
    tr.append(index)
    if (isRun() && ['requests_error', 'browser_screenshots'].includes(tab.data.table)) {
      const t = tab.data.table
      const key = t === 'requests_error' ? 'id' : 'screenshot_hash'
      const tick = rows[i][columns.indexOf('time')], id = rows[i][columns.indexOf(key)]
      if (Number.isSafeInteger(tick) && typeof id === 'string') {
        const statement = "SELECT * FROM " + t + " WHERE time = " + tick + " AND " + key + " = '" + id.replaceAll("'", "''") + "' LIMIT 1"
        const inspect = button('Details', async () => {
          const panel = el('div', 'Loading…', 'run-detail')
          dialog(t === 'requests_error' ? 'Request error' : 'Screenshot data', panel)
          try {
            const { result } = await api('run', { database: db.value, sql: statement })
            if (!result.rows.length) throw Error('This sample is no longer available.')
            panel.replaceChildren()
            result.columns.forEach((name, j) => {
              const value = result.rows[0][j]
              panel.append(el('strong', name), el('pre', value ?? 'Not recorded'))
            })
          } catch (e) { panel.textContent = e.message }
        })
        index.replaceChildren(inspect)
      }
    }
    for (const [col, v] of rows[i].entries()) {
      const s = typeof v === 'string' ? v : JSON.stringify(v)
      const td = el('td', s, v === null ? 'null' : '')
      td.title = s
      if (v !== null && tab.unit && tab.timestamps.has(col)) td.dataset.ticks = s
      tr.append(td)
    }
  }
  $('#grid').replaceChildren(table)
  $('#grid').scrollTop = 0
  showTimeFormat($('#tableFooter'), tab.unit)
  if (tab.unit) displayTableTime()
  const prev = button(
      '',
      () => {
        tab.page--
        render()
      },
      'left',
      'Previous page',
    ),
    next = button(
      '',
      () => {
        tab.page++
        render()
      },
      'right',
      'Next page',
    )
  prev.disabled = !start
  next.disabled = start + 100 >= rows.length
  $('#pager').replaceChildren(
    el('span', tab.data.count > rows.length ? 'First 10,000 rows shown' : 'Query result'),
    el('span', null, 'spacer'),
    fmt(start + 1) + '–' + fmt(Math.min(start + 100, rows.length)) + ' of ' + fmt(rows.length),
    prev,
    next,
  )
}

function report() {
  const box = $('#report'),
    p = tab.profile
  box.hidden = false
  box.replaceChildren(el('h3', 'Query profile'))
  if (!p) {
    box.append(
      el('p', 'Run a separate measurement of the current SELECT to inspect its native plan and timing.'),
      button('Profile query', () => run(false, true), 'pulse'),
    )
    return
  }
  const grid = el('div', null, 'summary'),
    scan = p.scan
  const item = (label, val) => {
    const n = el('div', label)
    n.append(el('b', val))
    grid.append(n)
  }
  item('Request time', ms(p.elapsed_us))
  item('Operation', { query: 'Raw read', aggregate: 'Aggregate', sql_scan: 'SQL scan', run_scan: 'Performance run' }[p.native.operation])
  if (scan && p.native.operation === 'run_scan') {
    item('Rows after pushdown', fmt(scan.scanned_rows))
    item('Matching rows', fmt(scan.matched_rows))
  } else if (scan) {
    item('Raw blocks', fmt(scan.raw_blocks))
    if (scan.text_skipped_blocks) item('Skipped by text filter', fmt(scan.text_skipped_blocks))
    if (scan.numeric_skipped_blocks) item('Skipped by numeric filter', fmt(scan.numeric_skipped_blocks))
    item('Summary blocks', fmt(scan.summary_blocks))
    item('Replayed buckets', fmt(scan.replayed_buckets))
  }
  box.append(
    el(
      'p',
      'Separate measurement of ' +
        p.native.request.table +
        '. Request time includes the Studio connection and excludes EXPLAIN.',
    ),
    grid,
  )
  if (p.timings) {
    box.append(el('h3', 'Engine timing'))
    const times = Object.entries(p.timings).filter(([k]) => k.endsWith('_us'))
    const max = Math.max(1, ...times.map(([, v]) => v))
    for (const [k, v] of times) {
      const label = k.slice(0, -3).replaceAll('_', ' ')
      const bar = el('div', null, 'bar'),
        fill = el('div')
      fill.style.width = (100 * v) / max + '%'
      bar.append(fill)
      box.append(metric(label[0].toUpperCase() + label.slice(1), ms(v)), bar)
    }
    box.append(
      el(
        'p',
        'Summary timings are part of the read phase. SQL projection and browser rendering are excluded.',
      ),
    )
  } else
    box.append(
      el(
        'p',
        'Only request timing is available for this read. Phase timings are available for native aggregates with local or administrator access.',
      ),
    )
  for (const [key, value] of [
    ['Profiled SQL', tab.profileSQL],
    ['Query plan', p.native],
    ['Scan details', p.scan],
  ]) {
    if (!value) continue
    const d = el('details')
    d.append(
      el('summary', key),
      el('pre', typeof value === 'string' ? value : JSON.stringify(value, null, 2)),
    )
    if (key === 'Query plan' && !scan) d.open = true
    box.append(d)
  }
  box.scrollTop = 0
}

const canvas = $('canvas'),
  plot = $('#plot'),
  selection = $('#selection'),
  ctx = canvas.getContext('2d')
const seriesColors = ['chart-1', 'chart-2', 'chart-3', 'chart-4', 'chart-5', 'chart-6']
let frame, drag, zoomArea

function focusGroup(name) {
  const c = tab.chart
  c.solo = name
  $('#showAll').hidden = c.series.length < 2
  $('#showAll').disabled = name === null
  const buttons = all('#legend .series')
  buttons.forEach((b, i) => {
    if (name === null) b.removeAttribute('aria-pressed')
    else b.setAttribute('aria-pressed', String(c.series[i].name === name))
  })
  draw()
}
$('#showAll').onclick = () => focusGroup(null)
function setZoom(range) {
  const c = tab.chart
  if (!range) c.zoomHistory = []
  else if (c.zoom) (c.zoomHistory ??= []).push(c.zoom)
  tab.chart.zoom = range
  chart(tab.data.result)
}
function syncZoomAction() {
  const action = $('#queryZoom')
  action.hidden = !tab.chart?.zoom
  if (action.hidden) return
  const stale = tab.last !== sql.value.trim() || tab.database !== db.value
  action.disabled = busy || stale
  action.title = stale ? 'Run the edited query before using the chart range.' : 'Open the zoomed period in the date picker'
}
$('#queryZoom').onclick = () => {
  try {
    openCalendar(zoomRange(tab.chart.zoom, tab.unit, timeMode))
  } catch (e) {
    message(e.message)
  }
}
$('#resetZoom').onclick = () => setZoom(null)
$('#zoomOut').onclick = () => {
  const c = tab.chart
  c.zoom = c.zoomHistory?.pop() ?? null
  chart(tab.data.result)
}
plot.ondblclick = () => {
  tab.chart.solo = null
  setZoom(null)
}

function chart({ columns, rows }) {
  const axes = columns.map((n, i) => [i, n])
  const numeric = axes.filter(([i]) => rows.some((r) => typeof r[i] === 'number'))
  if (!numeric.length) {
    empty('Charts need a numeric column. Try COUNT(*) or AVG(field).')
    return
  }
  if (!tab.chart || !numeric.some(([i]) => i === tab.chart.y)) {
    const time = columns.findIndex((_, i) => tab.timestamps.has(i))
    const x = time >= 0 ? time : columns.length === 1 ? -1 : 0
    const y = numeric.find(([i]) => i !== x)?.[0] ?? numeric[0][0]
    const group =
      axes.find(
        ([i]) =>
          i !== x && i !== y && !tab.timestamps.has(i) &&
          typeof rows.find((r) => r[i] != null)?.[i] === 'string',
      )?.[0] ?? -1
    tab.chart = {
      type: time >= 0 && rows.length > 1 ? 'line' : 'bars',
      x: x === y ? -1 : x,
      y,
      group,
      solo: null,
      zoom: null,
    }
  }
  const c = tab.chart
  $('#chart').hidden = false
  options($('#x'), [[-1, 'Row'], ...axes], c.x)
  options($('#y'), numeric, c.y)
  options($('#group'), [[-1, 'None'], ...axes.filter(([i]) => i !== c.x && i !== c.y)], c.group)
  $('#type').value = c.type
  const groups = new Map()
  let extra = false
  rows.forEach((r, i) => {
    const y = r[c.y],
      x = c.x === -1 ? i + 1 : r[c.x]
    if (x == null || !Number.isFinite(y)) return
    const name = String(c.group < 0 ? columns[c.y] : r[c.group])
    if (!groups.has(name)) {
      if (groups.size === seriesColors.length) {
        extra = true
        return
      }
      groups.set(name, [])
    }
    groups.get(name).push({ x, y })
  })
  const theme = getComputedStyle(document.documentElement)
  const colors = seriesColors.map((name) => theme.getPropertyValue('--' + name).trim())
  const legend = $('#legend')
  legend.replaceChildren()
  c.series = Array.from(groups, ([name, points], i) => {
    const color = colors[i]
    const b = button(name, () => focusGroup(name))
    b.title = 'Show only ' + name + ' · Double-click the plot to reset zoom and groups'
    const dot = el('i')
    dot.style.background = color
    b.prepend(dot)
    b.className = 'series'
    legend.append(b)
    return { name, color, points }
  })
  c.time = tab.timestamps.has(c.x) && tab.unit
  if (!groups.has(c.solo)) c.solo = null
  syncZoomAction()
  $('#resetZoom').hidden = !c.zoom
  $('#zoomOut').hidden = !c.zoom
  showTimeFormat($('#chartFooter'), c.time)
  if (extra) legend.append(el('small', 'First ' + seriesColors.length + ' series'))
  if (!c.series.length) {
    legend.append(el('small', 'No points with both axes set. Choose a different axis.'))
    focusGroup(null)
    return
  }
  c.categorical = c.series.some((s) =>
    s.points.some((p) => typeof p.x !== 'number' && !Number.isFinite(Number(p.x))),
  )
  const categories = new Map()
  // Keep the relative positions of adjacent nanoseconds when plotting.
  const origin = c.zoom ? c.zoom[0] : c.time ? BigInt(c.series[0].points[0].x) : 0n
  for (const s of c.series) {
    // Keep the legend and colors stable, even for groups outside the range.
    if (c.zoom) {
      s.points = s.points.filter((p) => {
        const tick = BigInt(p.x)
        return tick >= c.zoom[0] && tick <= c.zoom[1]
      })
    }
    for (const p of s.points) {
      if (c.categorical && !categories.has(p.x)) categories.set(p.x, categories.size)
      p.pos = c.time ? Number(BigInt(p.x) - origin) : c.categorical ? categories.get(p.x) : Number(p.x)
    }
    s.points.sort((a, b) => a.pos - b.pos)
  }
  c.labels = Array.from(categories.keys())
  focusGroup(c.solo)
}
for (const key of ['type', 'x', 'y', 'group'])
  $('#' + key).onchange = (e) => {
    const c = tab.chart
    c[key] = key === 'type' ? e.target.value : Number(e.target.value)
    if (c.group === c.x || c.group === c.y) c.group = -1
    if (key !== 'type') {
      c.solo = null
      c.zoom = null
      c.zoomHistory = []
    }
    chart(tab.data.result)
  }
function draw(cursor) {
  $('#tooltip').hidden = true
  const c = tab?.chart
  if ($('#chart').hidden || !c?.series) return
  const w = plot.clientWidth,
    h = plot.clientHeight,
    dpr = Math.min(devicePixelRatio, 2)
  if (!w || !h) return
  if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
    canvas.width = Math.round(w * dpr)
    canvas.height = Math.round(h * dpr)
  }
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  ctx.clearRect(0, 0, w, h)
  const css = getComputedStyle(document.documentElement)
  const ink = css.getPropertyValue('--dim'),
    grid = css.getPropertyValue('--line')
  ctx.font = '11px -apple-system, BlinkMacSystemFont, sans-serif'
  ctx.fillStyle = ink
  const visible = c.series.filter((s) => s.points.length && (c.solo === null || s.name === c.solo))
  if (!visible.length) {
    setZoomArea(null)
    if (c.zoom) {
      ctx.textAlign = 'center'
      ctx.fillText('No samples in this range. Double-click to reset.', w / 2, h / 2, w - 12)
    }
    return
  }
  const points = visible.flatMap((s) => s.points),
    xs = points.map((p) => p.pos),
    ys = points.map((p) => p.y)
  const min = c.zoom ? 0 : Math.min(...xs),
    max = c.zoom ? Number(c.zoom[1] - c.zoom[0]) : Math.max(...xs),
    bars = c.type === 'bars'
  let lo = Math.min(...ys),
    hi = Math.max(...ys)
  if (bars) {
    lo = Math.min(lo, 0)
    hi = Math.max(hi, 0)
  }
  if (lo === hi) {
    lo -= 1
    hi += 1
  }
  const ticks = Math.min(6, Math.max(2, Math.floor(h / 48)))
  const raw = (hi - lo) / ticks
  const mag = 10 ** Math.floor(Math.log10(raw))
  const step = [1, 2, 2.5, 5, 10].find((v) => v * mag >= raw) * mag
  lo = Math.floor(lo / step) * step
  hi = Math.ceil(hi / step) * step
  const yLabel = (n) =>
    Number(n.toPrecision(6)).toLocaleString('en-US', {
      notation: Math.abs(n) >= 10000 ? 'compact' : 'standard',
      maximumSignificantDigits: 6,
    })
  const left = Math.max(40, ctx.measureText(yLabel(lo)).width + 16, ctx.measureText(yLabel(hi)).width + 16)
  const top = 13,
    bottom = h - 28,
    right = w - 26,
    width = right - left
  const pad = bars ? width / Math.max(c.zoom ? 4 : 2, new Set(xs).size * 2) : 0
  const X = (n) =>
    min === max ? left + width / 2 : left + pad + ((width - 2 * pad) * (n - min)) / (max - min)
  const Y = (n) => bottom - ((bottom - top) * (n - lo)) / (hi - lo)
  function stroke(x1, y1, x2, y2, color) {
    ctx.strokeStyle = color
    ctx.lineWidth = 1
    ctx.beginPath()
    ctx.moveTo(x1, y1)
    ctx.lineTo(x2, y2)
    ctx.stroke()
  }
  ctx.textAlign = 'right'
  ctx.textBaseline = 'middle'
  for (let i = 0; i < 16 && i <= Math.round((hi - lo) / step); i++) {
    const n = lo + i * step,
      y = Y(n)
    stroke(left, y + 0.5, right, y + 0.5, grid)
    ctx.fillStyle = ink
    ctx.fillText(yLabel(n), left - 12, y)
  }
  function xLabel(n) {
    if (c.categorical) return String(c.labels[Math.round(n)] ?? '')
    return fmt(n)
  }
  const domain = c.time && (c.zoom || [BigInt(points[xs.indexOf(min)].x), BigInt(points[xs.indexOf(max)].x)])
  const tickLabel = domain && timeAxis(domain[0], domain[1], c.time, timeMode)
  setZoomArea(domain && max > min && width > 4
    ? { left: X(min), right: X(max), top, bottom, first: domain[0], last: domain[1] }
    : null)
  const labelWidth = c.time && timeMode === 'raw' ? 140 : c.time ? 112 : 80
  const capacity = c.time
    ? Math.min(max - min, Math.max(1, Math.floor(w / labelWidth) - 1))
    : Math.max(1, Math.floor(width / labelWidth))
  const intervals =
    min === max
      ? 0
      : c.categorical
        ? Math.min(max, capacity)
        : [12, 8, 6, 4, 3, 2, 1].find((n) => n <= capacity)
  for (let i = 0; i <= intervals; i++) {
    const xval = intervals ? min + ((max - min) * i) / intervals : min
    ctx.textAlign = 'center'
    ctx.fillStyle = ink
    const text = tickLabel ? tickLabel(i, intervals) : xLabel(xval),
      half = Math.min(labelWidth / 2, ctx.measureText(text).width / 2)
    ctx.fillText(
      text,
      Math.max(half, Math.min(w - half, X(c.categorical ? Math.round(xval) : xval))),
      h - 9,
      labelWidth,
    )
  }
  let nearest = null
  ctx.save()
  ctx.beginPath()
  ctx.rect(left - 2, top - 2, width + 4, bottom - top + 4)
  ctx.clip()
  visible.forEach((s, j) => {
    ctx.lineJoin = 'round'
    ctx.lineCap = 'round'
    ctx.beginPath()
    ctx.strokeStyle = s.color
    ctx.lineWidth = 2
    const bw = Math.min(40, 1.5 * pad) / visible.length
    for (const p of s.points) {
      const x = X(p.pos),
        y = Y(p.y)
      if (cursor != null && (!nearest || Math.abs(x - cursor) < Math.abs(X(nearest.pos) - cursor)))
        nearest = p
      if (bars) {
        ctx.fillStyle = s.color
        ctx.fillRect(x + bw * (j - visible.length / 2), y, Math.max(1, bw - 1), Y(0) - y)
      } else ctx.lineTo(x, y)
    }
    if (!bars) {
      ctx.stroke()
      if (s.points.length === 1) {
        ctx.beginPath()
        ctx.arc(X(s.points[0].pos), Y(s.points[0].y), 4, 0, Math.PI * 2)
        ctx.fillStyle = s.color
        ctx.fill()
      } else {
        const fill = ctx.createLinearGradient(0, top, 0, bottom)
        fill.addColorStop(0, s.color + '32')
        fill.addColorStop(1, s.color + '02')
        ctx.lineTo(X(s.points.at(-1).pos), bottom)
        ctx.lineTo(X(s.points[0].pos), bottom)
        ctx.fillStyle = fill
        ctx.fill()
      }
    }
  })
  ctx.restore()
  if (nearest) {
    const x = X(nearest.pos),
      tooltip = $('#tooltip')
    ctx.setLineDash([4, 4])
    stroke(x, top, x, bottom, ink)
    ctx.setLineDash([])
    const label = c.time ? formatTimestamp(nearest.x, c.time, timeMode, true) : xLabel(nearest.pos)
    tooltip.replaceChildren(el('strong', label))
    for (const s of visible) {
      const p = s.points.find((p) => p.pos === nearest.pos)
      if (!p) continue
      ctx.fillStyle = s.color
      ctx.beginPath()
      ctx.arc(x, Y(p.y), 4, 0, 2 * Math.PI)
      ctx.fill()
      const dot = el('i')
      dot.style.background = s.color
      const row = el('div', null, 'series')
      row.append(dot, s.name, el('span', null, 'spacer'), el('b', fmt(p.y)))
      tooltip.append(row)
    }
    tooltip.hidden = false
    tooltip.style.top = '12px'
    tooltip.style.left =
      Math.max(0, x + tooltip.offsetWidth + 20 > w ? x - tooltip.offsetWidth - 12 : x + 12) + 'px'
  }
}
function setZoomArea(area) {
  zoomArea = area
  canvas.classList.toggle('zoomable', !!area)
  $('#zoomHint').hidden = !area || !!tab.chart.zoom
}
function cancelDrag() {
  if (!drag) return
  const { id } = drag
  drag = null
  selection.hidden = true
  if (canvas.hasPointerCapture(id)) canvas.releasePointerCapture(id)
}
new ResizeObserver(() => {
  cancelDrag()
  draw()
}).observe(plot)
canvas.onpointerdown = (e) => {
  if (!zoomArea || drag || e.button !== 0 || !e.isPrimary || e.ctrlKey || e.metaKey) return
  const { left, right, top, bottom } = zoomArea
  if (e.offsetX < left || e.offsetX > right || e.offsetY < top || e.offsetY > bottom) return
  cancelAnimationFrame(frame)
  draw()
  canvas.setPointerCapture(e.pointerId)
  drag = { area: zoomArea, id: e.pointerId, start: e.offsetX }
  selection.style.top = top + 'px'
  selection.style.height = bottom - top + 'px'
}
canvas.onpointermove = (e) => {
  if (drag) {
    if (drag.id !== e.pointerId) return
    const { start, area } = drag
    const x = Math.max(area.left, Math.min(e.offsetX, area.right))
    selection.style.left = Math.min(start, x) + 'px'
    selection.style.width = Math.abs(start - x) + 'px'
    selection.hidden = Math.abs(start - x) < 4
    return
  }
  cancelAnimationFrame(frame)
  frame = requestAnimationFrame(() => draw(e.offsetX))
}
canvas.onpointerup = (e) => {
  if (drag?.id !== e.pointerId) return
  const range = selectedRange(drag.area, drag.start, e.offsetX)
  cancelDrag()
  if (range) setZoom(range)
}
canvas.onpointercancel = canvas.onlostpointercapture = (e) => {
  if (drag?.id === e.pointerId) cancelDrag()
}
window.addEventListener('blur', cancelDrag)
canvas.onpointerleave = () => {
  if (drag) return
  cancelAnimationFrame(frame)
  draw()
}

function toggleAside(open) {
  $('#workspace').classList.toggle('collapsed', !open)
}
toggleAside(!mobile.matches)
mobile.onchange = (e) => toggleAside(!e.matches)
$('#menu').onclick = () => toggleAside($('#workspace').classList.contains('collapsed'))
$('#theme').onclick = () => {
  const light = document.documentElement.classList.toggle('light')
  $('#theme').replaceChildren(icon(light ? 'moon' : 'sun'))
  render()
}
$('#browseRuns').onclick = async () => {
  includeRuns = true
  await loadCatalog()
  if (db.querySelector('optgroup')) {
    db.focus()
    message('Choose a performance run in the database list.')
  }
}
$('#refresh').onclick = () => loadCatalog()
$('#filter').oninput = drawTree
db.onchange = () => {
  if (
    tabs.some((t) => t.edited) &&
    !confirm('Changing databases closes all query tabs and clears history. Continue?')
  ) {
    db.value = tab.database
    return
  }
  $('#notice').hidden = true
  resetTabs()
  loadTables()
}
function resetTabs() {
  tabs = []
  queries = []
  num = 0
  newTab()
}
$('#new').onclick = () => {
  if (newTab()) sql.focus()
}
$('#run').onclick = () => run(tab.view === 'chart')
$('#profile').onclick = () => run(false, true)
all('[data-view]').forEach(
  (b) =>
    (b.onclick = () => {
      tab.view = b.dataset.view
      render()
    }),
)
$('#expand').onclick = () => $('main').classList.toggle('expanded')
const split = $('#split')
function resize(y) {
  const height = Math.min(innerHeight * 0.48, Math.max(90, y - $('#editor').getBoundingClientRect().top))
  $('main').style.setProperty('--editor-height', height + 'px')
}
split.onpointerdown = (e) => split.setPointerCapture(e.pointerId)
split.onpointermove = (e) => {
  if (split.hasPointerCapture(e.pointerId)) resize(e.clientY)
}
split.onkeydown = (e) => {
  if (['ArrowUp', 'ArrowDown'].includes(e.key))
    resize(split.getBoundingClientRect().top + (e.key === 'ArrowUp' ? -20 : 20))
}
function dialog(title, ...children) {
  $('#title').textContent = title
  $('#content').replaceChildren(...children)
  $('#dialog').showModal()
}
function datePicker(initial, update, single = false) {
  const box = el('div', null, 'date-picker')
  const heading = el('div', null, 'builder-heading')
  const zone = el('select')
  zone.setAttribute('aria-label', 'Time zone')
  options(zone, [
    ['local', 'Local · ' + Intl.DateTimeFormat().resolvedOptions().timeZone],
    ['utc', 'UTC'],
  ], initial?.zone || (timeMode === 'local' ? 'local' : 'utc'))
  const precise = initial?.from?.includes('.') || initial?.until?.includes('.')
  // Calendar arithmetic uses civil dates in UTC. The existing range conversion
  // handles the selected zone and daylight-saving transitions when applying.
  const dock = el('div', null, 'calendar-dock')
  let trigger
  function collapse() {
    trigger?.setAttribute('aria-expanded', 'false')
    trigger = null
    dock.remove()
  }
  zone.addEventListener('change', collapse)
  function controls(row, title, date, time) {
    const wrap = (input, symbol, label) => {
      const field = el('div', null, 'date-control')
      const toggle = button('', () => {
        const close = toggle === trigger
        collapse()
        if (close) return
        trigger = toggle
        trigger.setAttribute('aria-expanded', 'true')
        row.after(dock)
        if (symbol === 'calendar') calendar()
        else clock()
        if (single) positionHelper(sql.selectionStart)
        dock.scrollIntoView({ block: 'nearest' })
      }, symbol, 'Choose ' + title.toLowerCase() + ' ' + label)
      toggle.setAttribute('aria-expanded', 'false')
      field.append(input, toggle)
      input.addEventListener('focus', collapse)
      return field
    }
    const day = wrap(date, 'calendar', 'date')
    const hours = wrap(time, 'clock', 'time')
    const enabled = () => { hours.lastChild.disabled = !date.value }
    date.addEventListener('input', enabled)
    enabled()
    function done() {
      const toggle = trigger
      collapse()
      toggle?.focus({ preventScroll: true })
    }
    function calendar() {
      const now = new Date()
      if (zone.value === 'local') now.setTime(now.getTime() - now.getTimezoneOffset() * 60000)
      const today = now.toISOString().slice(0, 10)
      const other = box.querySelector('input[type=date]')
      const base = date.value || other?.value || today
      const cursor = new Date(base.slice(0, 7) + '-01T00:00:00Z')
      const bar = el('div', null, 'calendar-bar')
      const month = el('select')
      month.setAttribute('aria-label', 'Month')
      options(month, Array.from({ length: 12 }, (_, i) =>
        [i, new Date(2000, i, 1).toLocaleString(undefined, { month: 'long' })]))
      const year = el('input')
      year.type = 'number'
      year.min = '1970'
      year.max = '9999'
      year.setAttribute('aria-label', 'Year')
      const grid = el('div', null, 'calendar-days')
      const choose = (iso) => {
        date.value = iso
        date.dispatchEvent(new Event('input', { bubbles: true }))
        done()
      }
      const move = (offset) => {
        cursor.setUTCMonth(cursor.getUTCMonth() + offset)
        renderMonth()
      }
      const prev = button('', () => move(-1), 'left', 'Previous month')
      const next = button('', () => move(1), 'right', 'Next month')
      month.onchange = () => { cursor.setUTCMonth(+month.value); renderMonth() }
      year.onchange = () => {
        if (year.value && year.validity.valid) cursor.setUTCFullYear(+year.value)
        renderMonth()
      }
      function renderMonth() {
        month.value = cursor.getUTCMonth()
        year.value = cursor.getUTCFullYear()
        prev.disabled = year.value === year.min && month.value === '0'
        next.disabled = year.value === year.max && month.value === '11'
        grid.replaceChildren(...['Mo','Tu','We','Th','Fr','Sa','Su'].map((s) => el('span', s)))
        const d = new Date(cursor)
        d.setUTCDate(1 - (d.getUTCDay() + 6) % 7)
        for (let i = 0; i < 42; i++, d.setUTCDate(d.getUTCDate() + 1)) {
          const iso = d.toISOString().slice(0, 10)
          const b = button(d.getUTCDate(), () => choose(iso), null, iso)
          b.disabled = d.getUTCFullYear() < 1970 || d.getUTCFullYear() > 9999
          if (d.getUTCMonth() !== cursor.getUTCMonth()) b.className = 'adjacent'
          if (iso === today) b.setAttribute('aria-current', 'date')
          b.setAttribute('aria-pressed', String(iso === date.value))
          grid.append(b)
        }
      }
      bar.append(prev, month, year, next)
      const foot = el('div', null, 'calendar-bar')
      foot.append(button('Today', () => choose(today)), el('span', null, 'spacer'),
        button('Clear date', () => choose('')), button('Done', done))
      dock.replaceChildren(bar, grid, foot)
      renderMonth()
    }
    function clock() {
      const bar = el('div', null, 'calendar-bar clock-bar')
      const fields = ['Hour', 'Minute', 'Second'].map((label, index) => {
        const sel = el('select')
        const part = time.value.split(':')[index] || '00'
        options(sel, Array.from({ length: index ? 60 : 24 }, (_, i) => {
          const n = String(i).padStart(2, '0')
          return [n, n]
        }), part)
        const wrap = el('label', label)
        wrap.append(sel)
        sel.onchange = () => {
          time.value = fields.map((f) => f.value).join(':')
          update()
        }
        bar.append(wrap)
        return sel
      })
      bar.append(button('Done', done))
      dock.replaceChildren(bar)
    }
    return [day, hours]
  }
  function bound(title, value) {
    const row = el('div', null, 'date-bound')
    const date = el('input')
    date.type = 'date'
    date.setAttribute('aria-label', title + ' date')
    const time = el('input')
    time.type = 'time'
    time.step = '1'
    time.setAttribute('aria-label', title + ' time')
    // Native time controls cannot round-trip microseconds or nanoseconds.
    const fraction = el('input')
    fraction.setAttribute('aria-label', title + ' fractional seconds')
    fraction.inputMode = 'numeric'
    fraction.maxLength = 9
    fraction.placeholder = '0'
    const set = (day, clock = '00:00') => {
      const [whole, digits = ''] = clock.split('.')
      date.value = day
      time.value = whole
      fraction.value = digits
      time.disabled = fraction.disabled = !day
    }
    set(...(value || '').split('T'))
    date.oninput = () => { time.disabled = fraction.disabled = !date.value }
    const read = () => {
      if (!date.validity.valid || (date.value && (!time.value || !time.validity.valid)))
        throw Error('Complete the ' + title + ' date and time or clear the range.')
      if (!date.value) return ''
      if (!/^\d{0,9}$/.test(fraction.value)) throw Error('Enter up to nine digits for fractional seconds.')
      const clock = time.value.length === 5 ? time.value + ':00' : time.value
      return date.value + 'T' + clock + (fraction.value ? '.' + fraction.value : '')
    }
    row.append(el('span', title), ...controls(row, title, date, time))
    if (precise) {
      const suffix = el('label', '.', 'date-fraction')
      suffix.append(fraction)
      row.append(suffix)
    }
    return { row, set, read }
  }
  const from = bound(single ? 'Time' : 'From', initial?.from)
  if (single) {
    heading.append(icon('calendar'), el('strong', 'Timestamp'), el('span', null, 'spacer'), zone)
    box.append(heading, from.row)
    return { box, read: () => pickerInstant(from.read(), zone.value) }
  }
  const until = bound('Until', initial?.until)
  const preset = el('select')
  preset.setAttribute('aria-label', 'Time range')
  options(preset, [['', 'Custom dates'], ...lookbacks.map(value => [value, 'Last ' + value])], initial?.relative || '')
  const hint = el('span')
  function showRange() {
    collapse()
    zone.hidden = from.row.hidden = until.row.hidden = !!preset.value
    hint.textContent = preset.value
      ? 'This range moves with the database clock each time you run the query.'
      : 'Either date can be left blank. The range includes From and excludes Until.'
  }
  preset.onchange = showRange
  const clear = button('Clear', () => {
    preset.value = ''
    showRange()
    from.set('')
    until.set('')
    for (const b of box.querySelectorAll('.date-control:has(input[type=time]) button')) b.disabled = true
    update()
  })
  heading.append(preset, el('span', null, 'spacer'), zone, clear)
  box.append(heading, from.row, until.row, hint)
  showRange()
  return {
    box,
    read: () => preset.value
      ? { relative: preset.value }
      : { from: from.read(), until: until.read(), zone: zone.value },
  }
}

$('#calendar').onclick = () => openCalendar()
function openCalendar(zoom) {
  const current = sql.value
  const saved = tab.timeEdit?.applied === current ? tab.timeEdit : null
  let recipe = tab.recipe?.sql === current && schemas.has(tab.recipe.table) ? tab.recipe : null
  if (!recipe && !saved) {
    const schema = schemas.get(queryTable(current))
    const imported = schema && readQuery(current, schema, timeMode)
    if (imported?.range.zone || imported?.range.relative) recipe = imported
  }
  const base = saved?.base ?? current
  const panel = el('div', null, 'builder')
  const picker = datePicker(zoom || recipe?.range || saved?.range, update)
  const preview = el('pre', null, 'builder-preview')
  const status = el('div', null, 'builder-status')
  status.setAttribute('role', 'status')
  const footer = el('div', null, 'builder-actions')
  function save(andRun) {
    const range = picker.read()
    const applied = preview.textContent
    if (recipe) tab.recipe = { ...recipe, range, sql: applied }
    else tab.timeEdit = range.relative || range.from || range.until ? { base, range, applied } : null
    tab.edited = true
    edit(applied)
    $('#dialog').close()
    if (andRun) {
      const chart = tab.view === 'chart'
      run(chart, false, chart && tab.chart ? { ...tab.chart, zoom: null, zoomHistory: [] } : null)
    } else sql.focus()
  }
  const apply = button('Apply range', () => save(false), 'calendar')
  const rerun = button('Apply & run', () => save(true), 'play')
  if (zoom) rerun.className = 'primary'
  else apply.className = 'primary'
  function update() {
    try {
      const range = picker.read()
      preview.textContent = recipe
        ? buildQuery(recipe.table, schemas.get(recipe.table), { ...recipe, range })
        : applyTimeRange(base, range)
      apply.disabled = preview.textContent === current
      rerun.disabled = apply.disabled && !range.relative
      status.textContent = zoom
        ? 'Apply range only edits the SQL. Apply & run refreshes the results for this period.'
        : 'Existing filters stay in the query. Applying the range only edits the SQL.'
      status.classList.remove('invalid')
    } catch (e) {
      preview.textContent = ''
      status.textContent = e.message
      status.classList.add('invalid')
      apply.disabled = rerun.disabled = true
    }
  }
  footer.append(button('Cancel', () => $('#dialog').close()), apply)
  footer.append(rerun)
  panel.append(picker.box, el('strong', 'SQL preview'), preview, status, footer)
  panel.oninput = panel.onchange = update
  update()
  dialog('Set time range', panel)
}

// The lookup uses the same scoped, read-only SQL route as the editor.
const distinct = valueLookup(async (database, sql) => (await api('run', { database, sql })).result)
async function editorSchema(table) {
  const id = catalogId
  if (!schemas.has(table)) {
    const data = await api('schema', { database: db.value, table })
    if (id !== catalogId) return
    schemas.set(table, data.rows)
  }
  return schemas.get(table)
}
// Keep at most one page of suggestions in the DOM. Typing searches the
// whole table, even when a value falls outside the displayed page.
async function textChoices(list, table, column, search, choose, current, after = null, count = null) {
  const page = await distinct.get(db.value, table, column, search, after)
  if (!current()) return
  list.replaceChildren()
  list.scrollTop = 0
  if (list.classList.contains('helper-list')) activeItem = -1
  if (count) {
    count.textContent = after === null && !page.more
      ? page.items.length + (search ? (page.items.length === 1 ? ' match' : ' matches') : ' distinct values')
      : 'Distinct values'
  }
  for (const v of page.items) {
    const label = v === '' ? '(empty string)' : v
    const option = button(label, () => choose(v))
    option.title = label
    list.append(option)
  }
  if (!page.items.length) list.append(el('span', 'No matching values'))
  const navigate = (label, cursor) => {
    const more = button(label, async () => {
      more.disabled = true
      try {
        await textChoices(list, table, column, search, choose, current, cursor, count)
      } catch (e) {
        if (current()) list.replaceChildren(el('span', e.message))
      }
    })
    more.className = 'sample'
    list.append(more)
  }
  if (page.more) navigate('Next values', page.items.at(-1))
  if (after !== null) navigate('First values', null)
}

const helper = el('div', null, 'sql-helper')
helper.hidden = true
document.body.append(helper)
let request = 0, timer, activeItem = -1
function hideHelper() {
  request++
  clearTimeout(timer)
  helper.hidden = true
  helper.replaceChildren()
  activeItem = -1
}
function dismissHelper() {
  hideHelper()
  sql.focus({ preventScroll: true })
}
function positionHelper(offset) {
  // The colored overlay uses exactly the textarea's font, tabs and scroll.
  const nodes = document.createTreeWalker($('#colors'), NodeFilter.SHOW_TEXT)
  let node
  while ((node = nodes.nextNode())) {
    if (offset > node.length) {
      offset -= node.length
      continue
    }
    const point = document.createRange()
    point.setStart(node, offset)
    point.collapse(true)
    const r = point.getBoundingClientRect()
    const area = sql.getBoundingClientRect()
    if (r.bottom < area.top || r.top > area.bottom || r.left < area.left || r.left > area.right) return
    helper.hidden = false
    const { width, height } = helper.getBoundingClientRect()
    helper.style.left = Math.max(8, Math.min(r.left, innerWidth - width - 8)) + 'px'
    const top = r.bottom + height + 12 > innerHeight ? r.top - height - 4 : r.bottom + 4
    helper.style.top = Math.max(8, top) + 'px'
    return
  }
}
function offerHelper(event) {
  hideHelper()
  if (document.activeElement !== sql || sql.selectionStart !== sql.selectionEnd || sql.value.length > 16384) return
  const id = request, code = sql.value, caret = sql.selectionStart
  timer = setTimeout(async () => {
    const match = comparisonAt(code, caret)
    if (!match || !tables.includes(match.table)) return
    const { table, column, start, end, value } = match
    function insert(literal) {
      if (id !== request || sql.value !== code) return
      const space = start === end && /\w/.test(code[end] || '') ? ' ' : ''
      sql.setRangeText(literal + space, start, end, 'end')
      tab.edited = true
      sync()
      dismissHelper()
    }
    try {
      const schema = await editorSchema(table)
      if (request !== id || !schema) return
      const type = new Map(schema).get(column)
      if (type?.startsWith('timestamp')) {
        const partial = code[start] === "'" && /^\d{4}(?:-\d\d)?$/.test(value)
        const instant = pickerTime(partial ? value + (value.length === 4 ? '-01-01' : '-01') : value, type, timeMode)
        const picker = datePicker({ from: instant?.value, zone: instant?.zone }, update, true)
        const status = el('span')
        const use = button('Insert time', () => insert(valueSQL(type, picker.read())))
        use.className = 'primary'
        function update() {
          try {
            status.textContent = valueSQL(type, picker.read())
            use.disabled = false
          } catch (e) {
            use.disabled = true
            status.textContent = e.message
          }
        }
        const actions = el('div', null, 'helper-actions')
        actions.append(status, button('Cancel', dismissHelper), use)
        helper.append(picker.box, actions)
        picker.box.oninput = picker.box.onchange = update
        update()
      } else if (type === 'text' && ['=', '!=', '<>'].includes(match.op)) {
        const header = el('div', null, 'helper-actions')
        const count = el('span')
        header.append(el('strong', column), count,
          button('', dismissHelper, 'close', 'Dismiss suggestions'))
        const list = el('div', null, 'helper-list')
        const search = event?.type === 'click' && code[end - 1] === "'" && end > start + 1 ? '' : value
        await textChoices(list, table, column, search, (v) => insert(valueSQL(type, v)), () => request === id, null, count)
        if (request !== id) return
        helper.append(header, list)
      } else return
      positionHelper(caret)
    } catch (e) {
      if (id === request) {
        helper.replaceChildren(el('span', 'Suggestions unavailable · ' + e.message))
        positionHelper(caret)
      }
    }
  }, 180)
}
sql.addEventListener('input', offerHelper)
sql.addEventListener('click', offerHelper)
sql.addEventListener('keyup', (e) => {
  if (['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(e.key)) offerHelper()
})
sql.addEventListener('scroll', hideHelper)
window.addEventListener('resize', hideHelper)
document.addEventListener('pointerdown', (e) => {
  if (!helper.contains(e.target) && e.target !== sql) hideHelper()
})
document.addEventListener('focusin', (e) => {
  if (e.target !== sql && !helper.contains(e.target)) hideHelper()
})
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && (!helper.hidden || e.target === sql)) {
    dismissHelper()
    return
  }
  if (e.target !== sql || e.isComposing) return
  if (e.ctrlKey || e.metaKey || e.key === 'Tab') {
    if (e.key === 'Tab' && !helper.hidden && !e.shiftKey) {
      e.preventDefault()
      const first = helper.querySelector('input, .helper-list button') || helper.querySelector('button')
      if (first) first.focus()
      else dismissHelper()
    } else hideHelper()
    return
  }
  if (helper.hidden) {
    hideHelper()
    return
  }
  const items = helper.querySelectorAll('.helper-list button')
  if (e.key === 'Enter' && activeItem >= 0) {
    e.preventDefault()
    items[activeItem].click()
  } else if (items.length && ['ArrowDown', 'ArrowUp'].includes(e.key)) {
    e.preventDefault()
    items[activeItem]?.classList.remove('active')
    activeItem = e.key === 'ArrowDown' ? (activeItem + 1) % items.length : activeItem <= 0 ? items.length - 1 : activeItem - 1
    items[activeItem].classList.add('active')
    items[activeItem].scrollIntoView({ block: 'nearest' })
  } else hideHelper()
})

async function openBuilder() {
  const current = sql.value, owner = tab, id = catalogId
  const target = queryTable(current)
  const table = tables.includes(target) ? target : selected
  if (!table) return
  let schema
  try {
    schema = await editorSchema(table)
  } catch (e) {
    if (owner === tab && id === catalogId) message(e.message)
    return
  }
  if (!schema || owner !== tab || current !== sql.value || $('#dialog').open) return
  const saved = target === table && (tab.recipe?.sql === current ? tab.recipe : readQuery(current, schema, timeMode))
  const canEdit = !current.trim() || !!saved
  const panel = el('div', null, 'builder')
  const fieldTypes = new Map(schema.map(([name, type]) => [name, type]))
  const names = [...fieldTypes.keys()]
  const numbers = names.filter((name) => numeric(fieldTypes.get(name)))
  const choices = (values) => values.map((v) => [v, v])
  const select = (name, pairs, selected) => {
    const n = el('select')
    n.setAttribute('aria-label', name)
    options(n, pairs, selected)
    return n
  }
  const labeled = (title, control) => {
    const label = el('label', title)
    label.append(control)
    return label
  }
  const source = el('div', null, 'builder-source')
  source.append(icon('table'), el('strong', table), el('span', null, 'spacer'), el('span', displayDatabase(db.value)))
  const measure = select('Show', choices(numbers.length ? measures : measures.slice(0, 2)), saved?.measure)
  const field = select('Column', [])
  const interval = select('Time buckets', [['', 'No time buckets'], ...choices(buckets)], saved?.bucket ?? '')
  const dimension = select('Group by', [['', 'All rows'], ...choices(names.filter(n => n !== 'time' && !['json','binary'].includes(fieldTypes.get(n))))], saved?.groupBy || '')
  const decimals = select('Decimals', [['', 'Full precision'], ...choices(['0','1','2','3','4','5','6'])], saved?.decimals ?? '')
  const sortBy = select('Sort by', [])
  const metrics = el('div', null, 'builder-measures')
  const additional = new Map()
  for (const name of measures.slice(1)) {
    const chip = button(name, () => {
      if (additional.has(name)) additional.delete(name)
      else additional.set(name, true)
      refreshMetrics()
      update()
    })
    chip.dataset.metric = name
    metrics.append(chip)
  }
  for (const name of saved?.extra || []) additional.set(name, true)
  let original = saved?.original
  const order = select(
    'Direction',
    [
      ...(saved?.order === '' ? [['', 'Default order']] : []),
      ['DESC', 'Descending'],
      ['ASC', 'Ascending'],
    ],
    saved?.order,
  )
  const limit = el('input')
  limit.type = 'number'
  limit.min = 1
  limit.max = 10000
  limit.value = saved?.limit ?? '100'
  limit.required = saved?.limit !== ''
  limit.placeholder = limit.required ? '1–10,000' : 'No limit'
  const setup = el('div', null, 'builder-line')
  const columnLabel = labeled('Column', field)
  setup.append(labeled('Show', measure), columnLabel)
  const breakdown = el('div', null, 'builder-line')
  breakdown.append(labeled('Group by', dimension), labeled('Time buckets', interval), labeled('Decimals', decimals))
  const sort = el('div', null, 'builder-line')
  const sortLabel = labeled('Sort by', sortBy)
  const direction = labeled('Direction', order)
  sort.append(sortLabel, direction, labeled('Limit', limit))
  const more = el('div', 'Include measures', 'builder-heading')
  const controls = el('div', null, 'builder-aggregates')
  controls.append(more, metrics, breakdown)
  function refreshMetrics(preferredSort = sortBy.value) {
    const raw = measure.value === 'Rows'
    controls.hidden = raw
    additional.delete(measure.value)
    for (const chip of metrics.children) {
      const name = chip.dataset.metric
      chip.disabled = name === measure.value || (name !== 'Count' && !numbers.length)
      chip.setAttribute('aria-pressed', String(name === measure.value || additional.has(name)))
    }
    columnLabel.hidden = !raw && measure.value === 'Count' && !additional.size
    const keys = [...(interval.value ? [['bucket', 'Time bucket']] : []),
      ...choices([measure.value, ...additional.keys()]), ...(dimension.value ? [['group', dimension.value]] : [])]
    options(sortBy, keys, keys.some(([k]) => k === preferredSort) ? preferredSort : keys[0][0])
    sortLabel.hidden = raw || (!dimension.value && !interval.value)
    direction.hidden = !!original || (!raw && sortLabel.hidden)
  }
  function showFields(preferred) {
    const raw = measure.value === 'Rows'
    const list = raw ? [['', 'All columns'], ...choices(names)] : choices(numbers)
    const fallback = !raw && numbers.includes('response_time') ? 'response_time' : list[0]?.[0]
    options(field, list, list.some(([v]) => v === preferred) ? preferred : fallback)
    refreshMetrics()
  }
  showFields(saved?.field)
  refreshMetrics(saved?.sortBy)
  measure.onchange = () => {
    showFields(field.value)
    refreshMetrics(interval.value ? 'bucket' : measure.value)
    update()
  }
  interval.onchange = () => { refreshMetrics(interval.value ? 'bucket' : measure.value); update() }
  dimension.onchange = () => { refreshMetrics(); update() }
  const presets = el('div', null, 'builder-heading')
  const preset = (label, key) => button(label, () => {
    original = undefined
    presets.hidden = false
    setup.hidden = false
    keep.hidden = true
    measure.value = numbers.length ? 'Average' : 'Count'
    additional.clear()
    if (numbers.length) { additional.set('Count', true); additional.set('P95', true) }
    dimension.value = key
    interval.value = ''
    decimals.value = '2'
    order.value = 'DESC'
    showFields(numbers.includes('response_time') ? 'response_time' : field.value)
    refreshMetrics(numbers.length ? 'P95' : 'Count')
    update()
  })
  const suggested = ['sampler_name', 'transaction_name', 'measurement', 'host', 'name'].filter(n => names.includes(n))
  for (const key of suggested.slice(0, 3)) presets.append(preset('By ' + key.replace('_name',''), key))
  const keep = el('div', null, 'builder-heading')
  keep.append(el('span', 'Keeping your SELECT, grouping and order.'), preset('Replace with aggregation', suggested[0] || ''))
  setup.hidden = presets.hidden = !!original
  keep.hidden = !original
  const picker = datePicker(saved?.range, update)
  const group = el('div', null, 'builder-filters')
  const heading = el('div', null, 'builder-heading')
  const add = button('Add filter', () => addFilter(), 'plus')
  heading.append(el('strong', 'Filters'), el('span', null, 'spacer'), add)
  const preview = el('pre', null, 'builder-preview')
  const status = el('div', null, 'builder-status')
  status.setAttribute('role', 'status')
  const footer = el('div', null, 'builder-actions')
  function applyQuery(newQuery) {
    const query = preview.textContent
    const settings = recipe()
    if (newQuery) {
      if (!newTab(query)) return
    } else edit(query)
    tab.recipe = { ...settings, sql: query }
    tab.timeEdit = null
    tab.edited = true
    $('#dialog').close()
    sql.focus()
  }
  const apply = button('Apply to editor', () => applyQuery(false), 'code')
  const create = button('Open in new tab', () => applyQuery(true), 'plus')
  apply.hidden = !canEdit
  if (canEdit) apply.className = 'primary'
  else create.className = 'primary'
  footer.append(button('Cancel', () => $('#dialog').close()), create, apply)
  const predicates = []
  const recipe = () => ({
    table,
    original,
    groupBy: dimension.value,
    decimals: decimals.value,
    extra: [...additional.keys()],
    sortBy: sortBy.value,
    fixed: saved?.fixed,
    measure: measure.value,
    field: field.value,
    bucket: interval.value,
    range: picker.read(),
    filters: predicates.map((f) => f.read()),
    order: order.value,
    limit: limit.value,
  })
  function update() {
    add.disabled = predicates.length >= 32
    try {
      const settings = recipe()
      if (!limit.validity.valid) throw Error('Choose a limit from 1 to 10,000.')
      preview.textContent = buildQuery(table, schema, settings)
      if (!canEdit && tabs.length === 8) throw Error('Close a query tab to open another.')
      status.textContent =
        measure.value === 'Rows' || settings.range.relative || settings.range.from || settings.range.until
          ? 'Text values are quoted automatically.'
          : 'For large tables, add a time filter to bound the aggregation.'
      status.classList.remove('invalid')
      apply.disabled = false
      create.disabled = tabs.length === 8
    } catch (e) {
      preview.textContent = ''
      status.textContent = e.message
      status.classList.add('invalid')
      apply.disabled = create.disabled = true
    }
  }
  // Non-text fields retain the existing on-demand recent sample.
  const data = tabs.find(
    (t) =>
      t.data &&
      t.database === db.value &&
      t.resultTable === table &&
      t.data.result.columns?.join() === names.join(),
  )?.data.result
  const samples = new Map()
  function addFilter(initial) {
    const wrap = el('div', null, 'builder-condition')
    const row = el('div', null, 'builder-line')
    const column = select(
      'Filter column',
      choices(names),
      initial?.column || schema.find(([, type]) => type === 'text')?.[0] || names[0],
    )
    const op = select('Operator', [])
    const input = el('input')
    input.setAttribute('aria-label', 'Filter value')
    input.autocomplete = 'off'
    input.maxLength = 4096
    const values = el('div', null, 'suggestions')
    let chosen = null, lookup = 0, debounce
    const item = {
      read() {
        if (!input.disabled && chosen === null && !input.value) throw Error('Enter a filter value or remove the filter.')
        return { column: column.value, op: op.value, value: chosen ?? input.value }
      },
    }
    const remove = button(
      '',
      () => {
        cancelLookup()
        predicates.splice(predicates.indexOf(item), 1)
        wrap.remove()
        update()
      },
      'close',
      'Remove filter',
    )
    async function loadSample() {
      const name = column.value
      sample.disabled = true
      try {
        const { result } = await api('run', {
          database: db.value,
          sql: 'SELECT ' + identifier(name) + ' FROM ' + identifier(table) + ' ORDER BY time DESC LIMIT 1000;',
        })
        samples.set(name, sampleValues(result.rows, 0))
        if (column.value === name) suggest()
      } catch (e) {
        if (column.value === name) values.replaceChildren(el('span', e.message))
      } finally {
        sample.disabled = false
      }
    }
    const sample = button('Sample values', loadSample)
    sample.className = 'sample'
    function cancelLookup() {
      clearTimeout(debounce)
      lookup++
    }
    async function showText() {
      cancelLookup()
      const version = lookup
      const current = () => version === lookup && wrap.isConnected && $('#dialog').open
      if (!current()) return
      values.replaceChildren(el('span', 'Finding values…'))
      try {
        await textChoices(values, table, column.value, chosen === null ? input.value : '', (v) => {
          chosen = v
          input.value = v
          input.placeholder = v === '' ? '(empty string)' : 'Enter text without quotes'
          input.focus()
          input.select()
          update()
        }, current)
      } catch (e) {
        if (current()) values.replaceChildren(el('span', e.message))
      }
    }
    input.onfocus = () => {
      if (fieldTypes.get(column.value) === 'text') showText()
    }
    input.oninput = () => {
      chosen = null
      if (fieldTypes.get(column.value) === 'text') {
        cancelLookup()
        input.placeholder = 'Enter text without quotes'
        values.replaceChildren()
        debounce = setTimeout(showText, 180)
      }
    }
    function suggest() {
      cancelLookup()
      const name = column.value,
        type = fieldTypes.get(name)
      input.disabled = op.value.startsWith('IS ')
      input.placeholder = input.disabled
        ? 'No value needed'
        : type.startsWith('timestamp')
          ? 'ISO date, timestamp or ticks'
          : type === 'text'
            ? 'Enter text without quotes'
            : type
      values.replaceChildren()
      if (input.disabled) return
      if (type === 'text') {
        if (chosen === '') input.placeholder = '(empty string)'
        values.append(button('Distinct values', showText))
        return
      }
      const i = names.indexOf(name)
      const items =
        type === 'boolean' ? ['true', 'false'] : samples.get(name) || sampleValues(data?.rows || [], i)
      for (const v of items) {
        const chip = button(v, () => {
          input.value = v
          input.focus()
          suggest()
          update()
        })
        chip.title = v
        values.append(chip)
      }
      if (type !== 'boolean' && !samples.has(name)) values.prepend(sample)
      if (!values.childElementCount) values.append(el('span', 'No sample values found.'))
    }
    function choose(saved) {
      const type = fieldTypes.get(column.value)
      options(op, choices(operators(type)), saved?.op)
      chosen = type === 'text' && !saved?.op.startsWith('IS ') ? saved?.value ?? null : null
      input.value = saved?.value ?? ''
      suggest()
      update()
    }
    column.onchange = () => choose()
    op.onchange = () => {
      suggest()
      update()
    }
    row.append(column, op, input, remove)
    wrap.append(row, values)
    group.append(wrap)
    predicates.push(item)
    choose(initial)
    if (!initial) column.focus()
  }
  panel.append(source)
  if (!canEdit)
    panel.append(el('span', 'This SQL cannot be edited in the builder. A new tab keeps your current query intact.'))
  panel.append(keep, presets, setup, controls)
  panel.append(picker.box, heading)
  if (saved?.fixed?.length)
    panel.append(el('span', 'Conditions kept from SQL'), el('pre', saved.fixed.join('\nAND '), 'builder-preview'))
  panel.append(group, sort, el('strong', 'SQL preview'), preview, status, footer)
  for (const f of saved?.filters || []) if (fieldTypes.has(f.column)) addFilter(f)
  panel.oninput = update
  panel.onchange = update
  update()
  dialog('Query builder', panel)
}
$('#build').onclick = openBuilder
$('#close').onclick = () => $('#dialog').close()
$('#history').onclick = () =>
  dialog(
    'Query history',
    ...(queries.length
      ? queries.map((q) =>
          button(displayDatabase(q.database) + '   ·   ' + ms(q.elapsed) + '\n' + q.query, () => {
            if (newTab(q.query)) $('#dialog').close()
          }),
        )
      : [el('p', 'Run a query to add it to this session.')]),
  )
$('#help').onclick = () =>
  dialog(
    'Studio shortcuts',
    metric('Run query', 'Ctrl / ⌘ + Enter'),
    metric('Profile SELECT', 'Ctrl / ⌘ + Shift + Enter'),
    metric('Filter tables', '/'),
    metric('Filter by value', 'Right-click a result cell'),
    el(
      'p',
      'Choose Build query to filter the selected table and preview SQL in a new tab. Select a table to preview its latest 100 samples. Drag the divider to resize the editor.',
    ),
    el(
      'p',
      'The SQL editor is read only. Start Studio with --write to create databases and tables or import CSV from Explorer. Use SELECT, SHOW TABLES, DESCRIBE or EXPLAIN. Profile performs an additional read. Switch between Local, UTC and Raw below the table or chart. Click a legend entry to focus on one group. Drag across a time chart to zoom. Choose Zoom out to undo one zoom. Choose Query range to review and run the query for that period. Double-click the plot to reset zoom and show all groups. Results show at most 10,000 rows.',
    ),
    el('p', 'Query tabs and history live only in this page. Changing databases clears the workspace.'),
  )
$('#save').onclick = () => {
  const { columns, rows } = tab.data.result
  const cell = (v) => {
    if (v == null) return '\\N'
    const s = typeof v === 'string' ? (v.startsWith('\\') ? '\\' + v : v) : JSON.stringify(v)
    return /[",\r\n]/.test(s) ? '"' + s.replaceAll('"', '""') + '"' : s
  }
  const blob = new Blob([[columns, ...rows].map((row) => row.map(cell).join(',')).join('\r\n') + '\r\n'], {
    type: 'text/csv',
  })
  const a = el('a')
  a.href = URL.createObjectURL(blob)
  a.download = db.value + '-result.csv'
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href), 1000)
}
if (!/Mac/.test(navigator.platform)) $('#shortcut').textContent = 'Ctrl ↵'
document.addEventListener('keydown', (e) => {
  if ($('#dialog').open) return
  if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
    e.preventDefault()
    run(tab.view === 'chart', e.shiftKey)
  }
  if (e.key === '/' && !['TEXTAREA', 'INPUT'].includes(e.target.tagName)) {
    e.preventDefault()
    toggleAside(true)
    $('#filter').focus()
  }
  if (e.key === 'Escape') {
    closeCellMenu()
    cancelDrag()
    if (mobile.matches) toggleAside(false)
  }
})
const updateActions = manage({
  $, el, button, options, dialog, api, session, db, setBusy,
  state: () => ({ busy, writable: writable && !isRun(), tables, selected: isRun() ? '' : selected }),
  async refresh(result) {
    if (result.database) {
      const keep = tabs.length > 1 || tab.edited || tab.data || queries.length
      if (keep) result.message += ' Select it in the database list.'
      else resetTabs()
      await loadCatalog(keep ? db.value : result.database)
    } else {
      await loadTables(result.table)
      if (selected === result.table && !tab.edited && !tab.data) edit(previewSQL(selected))
    }
  },
})
newTab()
loadCatalog()
