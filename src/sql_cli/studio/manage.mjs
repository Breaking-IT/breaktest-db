// Only the explicit Explorer actions can create or append. The editor stays read-only.
export function manage({ $, el, button, options, dialog, api, session, db, state, setBusy, refresh }) {
  const modal = $('#dialog')
  const notice = $('#notice')
  const hints = 'Use lowercase letters, digits and underscores (up to 64 characters).'
  function notify(text, error = false) {
    notice.hidden = !text
    notice.classList.toggle('invalid', error)
    notice.textContent = text
  }
  function field(label, control) {
    const line = el('div', null, 'builder-line')
    const wrap = el('label', label)
    wrap.append(control)
    line.append(wrap)
    return line
  }
  function nameInput(placeholder) {
    const input = el('input')
    input.placeholder = placeholder
    input.maxLength = 64
    input.autocomplete = 'off'
    input.spellcheck = false
    return input
  }
  function name(input) {
    const value = input.value.trim()
    if (!/^[a-z0-9_]{1,64}$/.test(value)) {
      input.focus()
      throw Error(hints)
    }
    return value
  }
  function timeUnit() {
    const unit = el('select')
    options(unit, [
      ['s', 'Seconds (s)'], ['ms', 'Milliseconds (ms)'],
      ['us', 'Microseconds (µs)'], ['ns', 'Nanoseconds (ns)'],
    ], 'ns')
    return unit
  }
  function open(title, children, hint, action, submit) {
    const panel = el('div', null, 'builder management')
    const status = el('div', hint, 'builder-status')
    status.setAttribute('role', 'status')
    const footer = el('div', null, 'builder-actions')
    const save = button(action, async () => {
      if (state().busy) return
      setBusy(true)
      $('#close').disabled = footer.inert = true
      modal.oncancel = (e) => e.preventDefault()
      status.classList.remove('invalid')
      status.textContent = 'Working…'
      try {
        const result = await submit()
        await refresh(result)
        modal.close()
        notify(result.message)
      } catch (e) {
        status.textContent = e.message
        status.classList.add('invalid')
        status.scrollIntoView({ block: 'nearest' })
      } finally {
        modal.oncancel = null
        $('#close').disabled = footer.inert = false
        setBusy(false)
      }
    })
    save.className = 'primary'
    footer.append(button('Cancel', () => modal.close()), save)
    panel.append(...children, status, footer)
    panel.onkeydown = (e) => {
      if (e.key === 'Enter' && e.target.type === 'text') {
        e.preventDefault()
        save.click()
      }
    }
    panel.querySelector('input').autofocus = true
    dialog(title, panel)
  }
  $('#createDb').onclick = () => {
    const input = nameInput('monitoring')
    open('New database', [field('Database name', input)], hints, 'Create database', async () => {
      const database = name(input)
      await api('createDatabase', { database })
      return { database, message: 'Created database ' + database + '.' }
    })
  }
  $('#createTable').onclick = () => {
    const input = nameInput('readings')
    const unit = timeUnit()
    const rows = el('div', null, 'column-list')
    const add = button('Add column', () => addRow('').focus(), 'plus')
    const heading = el('div', null, 'builder-heading')
    heading.append(el('strong', 'Data columns'), el('span', null, 'spacer'), add)
    function addRow(value) {
      const row = el('div', null, 'column-row')
      const column = nameInput('Column name')
      column.value = value
      column.setAttribute('aria-label', 'Column name')
      const kind = el('select')
      kind.setAttribute('aria-label', 'Column type')
      const types = ['float64', 'text', 'boolean', 'int64', 'int32', 'int16', 'uint32', 'uint64',
        'float32', 'decimal', 'uuid', 'uuid_v7', 'binary', 'json']
      options(kind, types.map((type) => [type, type]))
      const nullable = el('input')
      nullable.type = 'checkbox'
      nullable.checked = true
      const label = el('label', 'Nullable')
      label.prepend(nullable)
      const remove = button('', () => { row.remove(); add.disabled = false }, 'close', 'Remove column')
      row.append(column, kind, label, remove)
      rows.append(row)
      add.disabled = rows.childElementCount >= 63
      return column
    }
    addRow('value')
    open('New table in ' + db.value, [
      field('Table name', input), field('Time column · required', unit), heading, rows,
    ], hints, 'Create table', async () => {
      const table = name(input)
      const columns = [['time', 'timestamp_' + unit.value, false]]
      for (const row of rows.children) {
        const [column, kind, label] = row.children
        const id = name(column)
        if (columns.some(([n]) => n === id)) throw Error('Duplicate column “' + id + '”.')
        columns.push([id, kind.value, label.firstChild.checked])
      }
      if (columns.length < 2) throw Error('Add at least one data column.')
      await api('createTable', { database: db.value, table, columns })
      return { table, message: 'Created table ' + table + '.' }
    })
  }
  async function transfer(path, table, body, unit) {
    const headers = { 'X-Studio-Session': session, 'X-Database': db.value, 'X-Table': table }
    if (unit) headers['X-Create-Unit'] = unit
    const response = await fetch(path, { method: 'POST', headers, body })
    if (!response.ok) throw Error((await response.json()).error || 'CSV transfer failed.')
    return response
  }
  $('#importCsv').onclick = () => {
    const file = el('input')
    file.type = 'file'
    file.accept = '.csv,text/csv'
    const target = el('select')
    const { tables, selected } = state()
    options(target, [['', 'New table · infer columns'], ...tables.map((t) => [t, 'Append to ' + t])], selected)
    const input = nameInput('readings')
    const unit = timeUnit()
    const tableField = field('New table name', input)
    const unitField = field('Time column unit', unit)
    target.onchange = () => { tableField.hidden = unitField.hidden = !!target.value }
    target.onchange()
    file.onchange = () => {
      if (!input.value && file.files.length)
        input.value = file.files[0].name.toLowerCase().replace(/\.csv$/, '').replace(/[^a-z0-9_]+/g, '_').slice(0, 64)
    }
    open('Import CSV into ' + db.value, [
      field('CSV file', file), field('Destination', target), tableField, unitField,
      el('span', 'Include a header with a time column. Use integer ticks or ISO timestamps with a time zone.'),
    ], 'Rows are appended in batches. Earlier batches stay saved if a later row fails.', 'Import rows', async () => {
      const csv = file.files[0]
      if (!csv?.size) throw Error('Choose a non-empty CSV file.')
      const table = target.value || name(input)
      const create = !target.value
      try {
        const response = await transfer('/import', table, csv, create && unit.value)
        const { imported } = await response.json()
        return { table, message: 'Imported ' + imported.toLocaleString() + ' rows into ' + table + '.' }
      } catch (e) {
        await refresh({ table })
        throw e
      }
    })
  }
  $('#exportCsv').onclick = async () => {
    const table = state().selected
    const filename = db.value + '-' + table + '.csv'
    setBusy(true)
    notify('Exporting ' + table + '…')
    try {
      const handle = window.showSaveFilePicker && await window.showSaveFilePicker({ suggestedName: filename })
      const response = await transfer('/export', table)
      if (handle) await response.body.pipeTo(await handle.createWritable())
      else {
        const link = el('a')
        link.href = URL.createObjectURL(await response.blob())
        link.download = filename
        link.click()
        setTimeout(() => URL.revokeObjectURL(link.href), 1000)
      }
      notify('Exported ' + table + ' as CSV.')
    } catch (e) {
      notify(e.name === 'AbortError' ? '' : e.message, true)
    } finally {
      setBusy(false)
    }
  }
  return () => {
    const { busy, writable, selected } = state()
    for (const id of ['createDb', 'createTable', 'importCsv']) {
      const control = $('#' + id)
      control.disabled = busy || !writable || (id !== 'createDb' && !db.value)
      control.title = writable ? '' : 'Start Studio with --write to create or import.'
    }
    $('#exportCsv').disabled = busy || !selected
  }
}
