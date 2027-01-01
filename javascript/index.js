// No driver, native bindings or connection manager. fetch owns the connection pool.
export class DatabaseError extends Error {
  constructor(message, status, options) {
    super(message, options)
    this.name = 'DatabaseError'
    this.status = status
  }
}

export class BatchError extends DatabaseError {
  constructor(accepted, cause) {
    super(accepted + ' rows acknowledged. ' + cause.message, cause.status, { cause })
    this.name = 'BatchError'
    this.accepted = accepted
  }
}

function name(value) {
  if (typeof value !== 'string' || !/^[a-z0-9_]{1,64}$/.test(value))
    throw new TypeError('Expected a database or table name using lowercase letters, digits or _')
  return value
}

function encode(_, v) {
  if (typeof v === 'bigint') return JSON.rawJSON(v.toString())
  if (typeof v === 'number' && (!Number.isFinite(v) || (Number.isInteger(v) && !Number.isSafeInteger(v))))
    throw new RangeError('Expected a finite number. Use BigInt for large integers')
  if (v === undefined || typeof v === 'function' || typeof v === 'symbol')
    throw new TypeError('Use null for missing values')
  return v
}

function decode(_, v, context) {
  if (typeof v === 'number' && Number.isInteger(v) && !Number.isSafeInteger(v)) {
    if (!context?.source) throw new RangeError('Runtime lacks lossless JSON integer support')
    if (/^-?\d+$/.test(context.source)) return BigInt(context.source)
  }
  return v
}

async function read(response) {
  const max = 64 << 20
  if (Number(response.headers.get('content-length')) > max) {
    await response.body?.cancel()
    throw new DatabaseError('Response exceeds 64 MiB')
  }
  const decoder = new TextDecoder('utf-8', { fatal: true })
  let text = '', size = 0
  if (response.body) {
    const reader = response.body.getReader()
    for (;;) {
      const { done, value } = await reader.read()
      if (done) break
      size += value.byteLength
      if (size > max) {
        await reader.cancel()
        throw new DatabaseError('Response exceeds 64 MiB')
      }
      text += decoder.decode(value, { stream: true })
    }
  }
  try {
    return JSON.parse(text + decoder.decode(), decode)
  } catch (cause) {
    throw new DatabaseError('Invalid JSON response', response.status, { cause })
  }
}

export class Client {
  #url
  #headers
  #scoped
  #timeout
  #database

  constructor({ url, database, token, readToken, timeoutMs = 60_000 } = {}) {
    const env = globalThis.process?.env ?? {}
    const base = new URL(url ?? env.BT_DB_URL ?? 'http://127.0.0.1:8099')
    if (!['http:', 'https:'].includes(base.protocol) || base.username || base.password ||
        base.pathname !== '/' || base.search || base.hash) throw new TypeError('Expected http[s]://host[:port]')
    if (token == null && readToken == null) {
      token = env.BREAKTEST_DB_ADMIN_TOKEN || undefined
      if (!token) readToken = env.BREAKTEST_DB_DATASET_READ_TOKEN
    }
    if (Boolean(token) === Boolean(readToken)) throw new TypeError('Supply one token')
    if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > 2147483647)
      throw new RangeError('Invalid timeoutMs')
    this.#url = base.origin
    this.#headers = { 'Content-Type': 'application/json', Authorization: 'Bearer ' + (token || readToken) }
    this.#scoped = Boolean(readToken)
    this.#database = database == null && !this.#scoped ? undefined : name(database)
    this.#timeout = timeoutMs
  }

  async #post(path, body, csv = false) {
    const response = await fetch(this.#url + path, {
      method: 'POST', headers: this.#headers, body, redirect: 'error',
      credentials: 'omit', signal: AbortSignal.timeout(this.#timeout),
    })
    if (response.ok && csv) {
      if (response.body && response.headers.get('content-type')?.split(';')[0] === 'text/csv')
        return response.body
      await response.body?.cancel()
      throw new DatabaseError('Expected a CSV stream')
    }
    const value = await read(response)
    if (!response.ok) throw new DatabaseError(value?.error ?? response.statusText, response.status)
    return value
  }

  #path(action) { return '/datasets/' + name(this.#database) + '/' + action }

  async query(sql) {
    if (typeof sql !== 'string') throw new TypeError('Expected SQL text')
    if (this.#scoped) return this.#post(this.#path('sql'), JSON.stringify({ sql }))
    return this.#post('/sql', JSON.stringify({ database: this.#database, sql }))
  }
  execute(sql) { return this.query(sql) }
  async databases() { return (await this.query('SHOW DATABASES')).rows.map(row => row[0]) }
  async tables() { return (await this.query('SHOW TABLES')).rows.map(row => row[0]) }
  async describe(table) { return (await this.query('DESCRIBE "' + name(table) + '"')).rows }
  async createDatabase(database) { return this.query('CREATE DATABASE "' + name(database) + '"') }
  async exportCsv(table) { return this.#post(this.#path('export'), JSON.stringify({ table: name(table) }), true) }

  async insertMany(table, rows, { batchSize = 4096 } = {}) {
    if (this.#scoped) throw new DatabaseError('Write token required', 403)
    if (!Number.isInteger(batchSize) || batchSize < 1 || batchSize > 65536)
      throw new RangeError('batchSize must be 1..65536')
    const path = this.#path('import')
    const prefix = '{"table":"' + name(table) + '","rows":['
    const encoder = new TextEncoder()
    const batch = []
    let size = prefix.length + 2, accepted = 0
    const flush = async () => {
      const body = prefix + batch.join(',') + ']}'
      let result
      for (let attempt = 0; ; ++attempt) {
        try {
          result = await this.#post(path, body)
          break
        } catch (error) {
          // The server rejects a flush backlog before admission.
          if (attempt === 8 || error.status !== 429 || error.message !== '429 dataset flush backlog')
            throw error
          await new Promise(resolve => setTimeout(resolve, 2 << attempt))
        }
      }
      if (result.accepted !== batch.length) throw new DatabaseError('Unexpected import acknowledgement')
      accepted += batch.length
      batch.length = 0
      size = prefix.length + 2
    }
    try {
      for await (const row of rows) {
        if (!Array.isArray(row)) throw new TypeError('Expected positional rows in table order')
        const encoded = JSON.stringify(row, encode)
        const bytes = encoder.encode(encoded).byteLength
        if (bytes + prefix.length + 2 > 8 << 20) throw new RangeError('Single row exceeds 8 MiB')
        if (batch.length && size + bytes + 1 > 2 << 20) await flush()
        size += bytes + Number(batch.length > 0)
        batch.push(encoded)
        if (batch.length === batchSize) await flush()
      }
      if (batch.length) await flush()
      return accepted
    } catch (cause) {
      throw new BatchError(accepted, cause)
    }
  }
}
