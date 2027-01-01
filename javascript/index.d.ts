export type Cell = string | number | bigint | boolean | null | Cell[] | { [key: string]: Cell }
export type Row = Cell[]
export type Field = [column: string, type: string, nullable: boolean]
export interface Result {
  columns: string[]
  rows: Row[]
}
export interface ClientOptions {
  url?: string
  database?: string
  token?: string
  readToken?: string
  timeoutMs?: number
}
export class DatabaseError extends Error {
  readonly status?: number
}
export class BatchError extends DatabaseError {
  readonly accepted: number
}
export class Client {
  constructor(options?: ClientOptions)
  query<T = Result>(sql: string): Promise<T>
  execute<T = Record<string, unknown>>(sql: string): Promise<T>
  databases(): Promise<string[]>
  tables(): Promise<string[]>
  describe(table: string): Promise<Field[]>
  createDatabase(database: string): Promise<{ created: string }>
  exportCsv(table: string): Promise<ReadableStream<Uint8Array>>
  insertMany(table: string, rows: Iterable<readonly Cell[]> | AsyncIterable<readonly Cell[]>,
             options?: { batchSize?: number }): Promise<number>
}
