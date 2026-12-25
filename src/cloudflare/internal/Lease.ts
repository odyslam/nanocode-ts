import type * as Contracts from '../../Contracts.ts'
import * as Sql from '../Sql.ts'
import type * as Blobs from './Blobs.ts'
import type * as Metadata from './Metadata.ts'

export type AttachedHand = {
  connection: string
  hand: string
}

export type BeginRequest = {
  active?: boolean | undefined
  child?: { info: string; turn: string } | undefined
  if_idle?: boolean | undefined
  request_id?: string | undefined
  reuse_epoch?: number | undefined
  scope: string
}

export type Begun =
  | {
      attached_hands?: AttachedHand[] | undefined
      child?: string | undefined
      child_notices?: ChildNotice[] | undefined
      crash_loop?: true | undefined
      epoch: number
      fresh_gates?: boolean | undefined
      has_gates?: boolean | undefined
      has_subagent_events?: boolean | undefined
      kind: 'leased'
      metadata: Record<string, string>
      pending_turns?: PendingTurn[] | undefined
      read_ahead?: ReadAhead[] | undefined
      recorded?: boolean | undefined
      session_date?: string | undefined
      session_id: string
      sideband?: Sideband | undefined
      value_limit: number
      workspace_empty?: boolean | undefined
      workspace_instructions?: string | null | undefined
    }
  | { kind: 'busy' }
  | { kind: 'deleted' }

export type CancelRequest = {
  request_id: string
  scope: string
}

export type CancelResult = {
  cancelled: boolean
  deleted?: true | undefined
  running: boolean
}

export type ChildNotice = {
  request_id: string
  session_id: string
  turn: Contracts.ChildTurn
}

export type Deleted = { kind: 'deleted' }

export type DeliverEventsRequest = {
  epoch: number
  live?: Contracts.LoggedEvent[] | undefined
  published?: Contracts.LoggedEvent[] | undefined
  published_bytes?: number[] | undefined
  scope: string
}

export type HandExecuteRequest = {
  connection: string
  epoch: number
  id: number
  request: Contracts.RemoteRequest
  scope: string
}

export type HandExecuteResult =
  | Deleted
  | Stale
  | { error: string; kind: 'refused' }
  | { kind: 'result'; value: unknown }

export type PendingTurn = {
  input: string
  request_id: string
  scope: string
}

export type PendingSteer = {
  created_at: number
  id: number
  prompt: string
  request_id: string
  scope: string
}

export type Sideband = {
  cancelled: string[]
  hand_version: number
  pending_steers: PendingSteer[]
  watched: boolean
}

export type Stale = { deleted?: true | undefined; epoch: number; kind: 'stale' }

export type SteerRequest = {
  prompt: string
  request_id: string
  scope: string
}

export const epochKey = 'runner_epoch'

export const pendingTurnsTable =
  'CREATE TABLE IF NOT EXISTS pending_turns (scope TEXT NOT NULL, request_id TEXT NOT NULL, input TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (scope, request_id)) WITHOUT ROWID'

const boundKeys = [
  'claude_orchestration',
  'codex_calls',
  'codex_orchestration',
  'executor',
  'hand',
  'max_output_tokens',
  'model',
  'model_provider',
  'payer',
  'run_config',
  'subagents',
  'thinking',
  'turn_shape',
] as const

export function alive<T>(result: Deleted | T): T {
  if (deleted(result)) throw new DeletedError()
  return result
}

export function bound(metadata: Metadata.Metadata, options: bound.Options): Record<string, string> {
  const values: Record<string, string> = {}
  const authority = metadata.get('authority')
  if (authority !== undefined) values.authority = authority
  for (const key of boundKeys) {
    const value = metadata.get(`${key}:${options.scope}`)
    if (value !== undefined) values[key] = value
  }
  return values
}

export declare namespace bound {
  type Options = { scope: string }
}

export function current(metadata: Metadata.Metadata): number {
  return Number(metadata.get(epochKey) ?? '0')
}

function deleted(value: unknown): value is Deleted {
  return typeof value === 'object' && value !== null && 'kind' in value && value.kind === 'deleted'
}

export class DeletedError extends Error {
  override name = 'Lease.DeletedError'

  constructor() {
    super('session deleted')
  }
}

export function get(blobs: Blobs.Blobs, options: get.Options): get.ReturnType {
  return options.storage.transactionSync(() => {
    const epoch = current(options.metadata)
    if (epoch !== options.epoch) return { epoch, kind: 'stale' }
    return { bytes: blobs.get(options.key), kind: 'blob' }
  })
}

export declare namespace get {
  type Options = Request & { metadata: Metadata.Metadata; storage: Sql.Storage }
  type Request = { epoch: number; key: string }
  type ReturnType = Stale | { bytes: Uint8Array | null; kind: 'blob' }
}

export function put(blobs: Blobs.Blobs, options: put.Options): put.ReturnType {
  return options.storage.transactionSync(() => {
    const epoch = current(options.metadata)
    if (epoch !== options.epoch) return { epoch, kind: 'stale' }
    blobs.put(options.key, options.bytes)
    return { kind: 'stored' }
  })
}

export declare namespace put {
  type Options = Request & { metadata: Metadata.Metadata; storage: Sql.Storage }
  type Request = { bytes: Uint8Array; epoch: number; key: string }
  type ReturnType = Stale | { kind: 'stored' }
}

export function progressed(events: readonly Contracts.LoggedEvent[]): boolean {
  for (const entry of events) {
    const raw = entry.event
    let outer: Record<string, unknown> | undefined
    if (typeof raw === 'string') {
      try {
        const parsed = JSON.parse(raw) as unknown
        if (parsed && typeof parsed === 'object') outer = parsed as Record<string, unknown>
      } catch {
        continue
      }
    } else if (raw && typeof raw === 'object') {
      outer = raw as Record<string, unknown>
    }
    if (!outer) continue
    const inner =
      outer.source === 'agent' && outer.event && typeof outer.event === 'object'
        ? (outer.event as Record<string, unknown>)
        : outer
    if (inner.type === 'turn.completed') return true
    if (inner.type === 'tool.result') {
      const text = typeof raw === 'string' ? raw : JSON.stringify(raw)
      if (!text.includes('interrupted by a host crash')) return true
    }
  }
  return false
}

export type SqlError = {
  bytes?: number | undefined
  kind: 'error'
  max?: number | undefined
  message: string
  name: string
  query?: string | undefined
}

function toSqlError(error: unknown): SqlError {
  if (error instanceof Sql.TooLargeError) {
    return {
      bytes: error.bytes,
      kind: 'error',
      max: error.max,
      message: error.message,
      name: error.name,
      query: error.message,
    }
  }
  return {
    kind: 'error',
    message: error instanceof Error ? error.message : String(error),
    name: error instanceof Error ? error.name : 'Error',
  }
}

export function read(store: transaction.Store, options: read.Request): read.ReturnType {
  try {
    return {
      kind: 'rows',
      rows: store.transaction(options.kind, options.operation, options.statements, 'read'),
    }
  } catch (error) {
    return toSqlError(error)
  }
}

export declare namespace read {
  type Request = {
    kind: Contracts.SqlKind
    operation: string
    statements: Contracts.Statement[]
    turn_report?: { report: string; request_id: string; scope: string } | undefined
  }
  type ReturnType = SqlError | { kind: 'rows'; rows: Contracts.SqlValue[][][] }
}

/**
 * One transaction a read-only runtime is expected to issue, with the rows it answered. A shared
 * answer (a content-addressed template) serves every later identical read; the rest serve once.
 */
export type ReadAhead = {
  kind: Contracts.SqlKind
  rows: Contracts.SqlValue[][][]
  shared: boolean
  statements: Contracts.Statement[]
}

/**
 * The gate log reads nanocode's sole-writer open makes, one dependent round trip each, when a
 * read-only runtime opens a session: the gatelog format, the gate root column probe, the session
 * records, the snapshot head with the live gates past it, the first snapshot page, then the
 * templates those gates name. Copied from nanocode's binary-row statements at the pinned revision
 * (crates/core/gatelog/src/sqlite.rs RAW and ROOT_PRESENT, crates/core/durability/src/sql.rs); the
 * read-only open in test/cloudflare-objects.test.ts fails when the runtime stops issuing one, and
 * a read it misses goes over sqlRead as before. On a store written before nanocode 0bab9e884 it
 * first adds mws_gate.root as nanocode's carry_roots does, so that open reads ahead too. Past a
 * snapshot it also reads the gates after snapshot_seq, the head transaction recorded when that
 * snapshot was put (noteSnapshot), as the runtime's mws_live read does.
 */
const gateSql = {
  format: 'SELECT CAST(version AS TEXT) FROM nanocode_formats WHERE component = ?1',
  head: 'SELECT CAST(coalesce(g.root, m.root) AS TEXT), CAST(coalesce(g.id - m.slot * CAST(?2 AS INTEGER), 0) AS TEXT), substr(g.body, CAST(?3 AS INTEGER)), m.id, CAST(m.slot AS TEXT) FROM mws_root m LEFT JOIN mws_gate g ON g.id = (SELECT g2.id FROM mws_gate g2 WHERE g2.id >= m.slot * CAST(?2 AS INTEGER) AND g2.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY g2.id DESC LIMIT 1) WHERE m.session = CAST(?1 AS INTEGER)',
  key: 'SELECT CAST(session AS TEXT) FROM mws_root WHERE id = ?1',
  live: 'SELECT CAST(g.id - m.slot * CAST(?2 AS INTEGER) AS TEXT), g.body, g.chunks FROM mws_root m CROSS JOIN mws_gate g WHERE m.session = CAST(?1 AS INTEGER) AND NOT EXISTS (SELECT 1 FROM mws_template WHERE digest = ?3) AND g.id >= m.slot * CAST(?2 AS INTEGER) + max(coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * CAST(?2 AS INTEGER) AND t.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY t.id DESC LIMIT 1), m.root), 1) AND g.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY g.id',
  liveBytes:
    'SELECT COALESCE(SUM(length(g.body) + coalesce(length(g.chunks), 0)), 0) FROM mws_root m CROSS JOIN mws_gate g WHERE m.session = CAST(?1 AS INTEGER) AND NOT EXISTS (SELECT 1 FROM mws_template WHERE digest = ?3) AND g.id >= m.slot * CAST(?2 AS INTEGER) + max(coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * CAST(?2 AS INTEGER) AND t.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY t.id DESC LIMIT 1), m.root), 1) AND g.id < (m.slot + 1) * CAST(?2 AS INTEGER)',
  spillPresent:
    "SELECT CAST(count(*) AS TEXT) FROM sqlite_master WHERE type = 'table' AND name = 'mws_spill'",
  page: 'SELECT digest, body FROM mws_template WHERE digest >= ?1 AND digest < ?2 ORDER BY digest LIMIT CAST(?3 AS INTEGER)',
  pageBytes:
    'SELECT COALESCE(SUM(length(body)), 0) FROM (SELECT body FROM mws_template WHERE digest >= ?1 AND digest < ?2 ORDER BY digest LIMIT CAST(?3 AS INTEGER))',
  records:
    'SELECT digest, body FROM mws_template WHERE digest >= ?1 AND digest < ?2 ORDER BY digest',
  root: "SELECT CAST(count(*) AS TEXT) FROM sqlite_master WHERE type = 'table' AND name = 'mws_gate' AND instr(sql, ' root INTEGER') > 0",
  carry: 'ALTER TABLE mws_gate ADD COLUMN root INTEGER',
  after:
    'SELECT CAST(g.id - m.slot * CAST(?2 AS INTEGER) AS TEXT), g.body FROM mws_root m CROSS JOIN mws_gate g WHERE m.session = CAST(?1 AS INTEGER) AND g.id >= m.slot * CAST(?2 AS INTEGER) + max(coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * CAST(?2 AS INTEGER) AND t.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY t.id DESC LIMIT 1), m.root), CAST(?3 AS INTEGER) + 1) AND g.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY g.id',
  afterBytes:
    'SELECT COALESCE(SUM(length(g.body)), 0) FROM mws_root m CROSS JOIN mws_gate g WHERE m.session = CAST(?1 AS INTEGER) AND g.id >= m.slot * CAST(?2 AS INTEGER) + max(coalesce((SELECT t.root FROM mws_gate t WHERE t.id >= m.slot * CAST(?2 AS INTEGER) AND t.id < (m.slot + 1) * CAST(?2 AS INTEGER) ORDER BY t.id DESC LIMIT 1), m.root), CAST(?3 AS INTEGER) + 1) AND g.id < (m.slot + 1) * CAST(?2 AS INTEGER)',
  template: 'SELECT body FROM mws_template WHERE digest = ?1',
  templates:
    'SELECT digest, body FROM mws_template WHERE length(digest) = 32 ORDER BY digest LIMIT ?1',
  templatesBytes:
    'SELECT COALESCE(SUM(length(body)), 0) FROM (SELECT body FROM mws_template WHERE length(digest) = 32 ORDER BY digest LIMIT ?1)',
} as const

const textDecoder = new TextDecoder()

export function workspaceInstructions(
  store: transaction.Store,
  options: { cwd: string; scope: string; tables: ReadonlySet<string> },
): { empty: boolean; instructions?: string | null | undefined } {
  if (!options.tables.has('nanocode_files')) return { empty: true, instructions: null }
  try {
    const [anyRows, linkRows] = store.transaction(
      'store',
      'files.begin',
      [
        ['SELECT 1 FROM nanocode_files WHERE scope = ? LIMIT 1', options.scope],
        ["SELECT 1 FROM nanocode_files WHERE scope = ? AND kind = 'link' LIMIT 1", options.scope],
      ],
      'read',
    )
    if (!anyRows?.length) return { empty: true, instructions: null }
    if (linkRows?.length) return { empty: false }
    const base = options.cwd.replace(/\/+$/, '')
    const overridePath = base + '/AGENTS.override.md'
    const agentsPath = base + '/AGENTS.md'
    const [rows] = store.transaction(
      'store',
      'files.begin',
      [
        [
          'SELECT path, kind, data FROM nanocode_files WHERE scope = ? AND path IN (?, ?)',
          options.scope,
          overridePath,
          agentsPath,
        ],
      ],
      'read',
    )
    if (!rows?.length) return { empty: false, instructions: null }
    const byPath = new Map<string, { data: Contracts.SqlValue; kind: string }>()
    for (const row of rows)
      byPath.set(String(row[0]), { data: row[2] ?? null, kind: String(row[1] ?? '') })
    for (const candidate of [overridePath, agentsPath]) {
      const entry = byPath.get(candidate)
      if (!entry || entry.kind !== 'file') continue
      if (entry.data === null) return { empty: false }
      const raw =
        entry.data instanceof ArrayBuffer
          ? textDecoder.decode(new Uint8Array(entry.data))
          : ArrayBuffer.isView(entry.data)
            ? textDecoder.decode(
                new Uint8Array(entry.data.buffer, entry.data.byteOffset, entry.data.byteLength),
              )
            : typeof entry.data === 'string'
              ? entry.data
              : ''
      if (raw.trim()) return { empty: false, instructions: raw }
    }
    return { empty: false, instructions: null }
  } catch {
    return { empty: false }
  }
}

const gateSpan = '4294967296'

const gateTail = '-8'

const readAheadTemplates = 16

const snapshotPageRows = 16

export const readAheadMaxBytes = 4 * 1024 * 1024

function cellByteSize(cell: Contracts.SqlValue): number {
  if (cell instanceof ArrayBuffer) return cell.byteLength
  if (ArrayBuffer.isView(cell)) return cell.byteLength
  if (typeof cell === 'string') return cell.length * 2
  return 8
}

function rowByteSize(row: readonly Contracts.SqlValue[]): number {
  let total = 0
  for (const cell of row) total += cellByteSize(cell)
  return total
}

function rowsByteSize(rows: readonly (readonly (readonly Contracts.SqlValue[])[])[]): number {
  let total = 0
  for (const result of rows) for (const row of result) total += rowByteSize(row)
  return total
}

function execStatement(storage: Sql.Storage, statement: Contracts.Statement): Sql.Cursor {
  const n = statement.length
  if (n === 1) return storage.sql.exec(statement[0])
  if (n === 2) return storage.sql.exec(statement[0], statement[1]!)
  if (n === 3) return storage.sql.exec(statement[0], statement[1]!, statement[2]!)
  if (n === 4) return storage.sql.exec(statement[0], statement[1]!, statement[2]!, statement[3]!)
  if (n === 5)
    return storage.sql.exec(
      statement[0],
      statement[1]!,
      statement[2]!,
      statement[3]!,
      statement[4]!,
    )
  if (n === 6)
    return storage.sql.exec(
      statement[0],
      statement[1]!,
      statement[2]!,
      statement[3]!,
      statement[4]!,
      statement[5]!,
    )
  return storage.sql.exec(statement[0], ...(statement.slice(1) as Contracts.SqlValue[]))
}

function streamStatements(
  storage: Sql.Storage,
  statements: readonly Contracts.Statement[],
  maxBytes: number,
): { bytes: number; rows: Contracts.SqlValue[][][] } | undefined {
  const out: Contracts.SqlValue[][][] = []
  let total = 0
  for (const statement of statements) {
    const cursor = execStatement(storage, statement)
    const rows: Contracts.SqlValue[][] = []
    for (const row of cursor.raw()) {
      total += rowByteSize(row)
      if (total > maxBytes) return undefined
      rows.push(row)
    }
    out.push(rows)
  }
  return { bytes: total, rows: out }
}

function latin1(text: string): ArrayBuffer {
  return Uint8Array.from(text, (char) => char.charCodeAt(0)).buffer
}

export function readAhead(store: transaction.Store, options: readAhead.Options): ReadAhead[] {
  const tables = options.tables
  if (!['mws_gate', 'mws_root', 'mws_template', 'nanocode_formats'].every((t) => tables.has(t)))
    return []
  let remaining = options.maxBytes ?? readAheadMaxBytes
  const found: ReadAhead[] = []
  const storage = store.storage?.sql ? store.storage : undefined
  const run = (statements: Contracts.Statement[]) => {
    try {
      return store.transaction('log', 'read_ahead', statements, 'read')
    } catch {
      return undefined
    }
  }
  const withinBudget = (bytesStatement: Contracts.Statement): boolean => {
    const measured = run([bytesStatement])?.[0]?.[0]?.[0]
    if (measured === undefined || measured === null) return true
    const bytes = Number(measured)
    return !Number.isFinite(bytes) || bytes <= remaining
  }
  const push = (entry: ReadAhead): boolean => {
    const size = rowsByteSize(entry.rows)
    if (size > remaining) return false
    remaining -= size
    found.push(entry)
    return true
  }
  const pushBounded = (
    statements: Contracts.Statement[],
    bytesStatement?: Contracts.Statement,
  ): Contracts.SqlValue[][][] | undefined => {
    if (storage) {
      let streamed: { bytes: number; rows: Contracts.SqlValue[][][] } | undefined
      try {
        streamed = streamStatements(storage, statements, remaining)
      } catch {
        return undefined
      }
      if (!streamed) return undefined
      remaining -= streamed.bytes
      found.push({ kind: 'log', rows: streamed.rows, shared: false, statements })
      return streamed.rows
    }
    if (bytesStatement && !withinBudget(bytesStatement)) return undefined
    const rows = run(statements)
    if (!rows || !push({ kind: 'log', rows, shared: false, statements })) return undefined
    return rows
  }
  pushBounded([[gateSql.format, 'gatelog']])
  pushBounded([[gateSql.records, latin1('\0nanocode-session\0'), latin1('\0nanocode-session\x01')]])
  const probe: Contracts.Statement[] = [[gateSql.root]]
  let rooted = run(probe)
  if (rooted?.[0]?.[0]?.[0] === '0') {
    try {
      store.transaction('log', 'mws_root_column', [[gateSql.carry]], 'schema')
    } catch {}
    rooted = run(probe)
  }
  if (rooted) push({ kind: 'log', rows: rooted, shared: false, statements: probe })
  const key = run([[gateSql.key, options.session_id]])?.[0]?.[0]?.[0]
  if (typeof key === 'string') {
    const snapshot = '\0nanocode-snapshot\0' + options.session_id
    const open: Contracts.Statement[] = [
      [gateSql.template, latin1(snapshot)],
      [gateSql.head, key, gateSpan, gateTail],
      [gateSql.live, key, gateSpan, latin1(snapshot)],
      [gateSql.spillPresent],
    ]
    const opened = pushBounded(open, [gateSql.liveBytes, key, gateSpan, latin1(snapshot)])
    if (opened?.[0]?.length) {
      const pageArgs = [
        latin1(snapshot + '\0'),
        latin1(snapshot + '\x01'),
        String(snapshotPageRows),
      ] as const
      pushBounded([[gateSql.page, ...pageArgs]], [gateSql.pageBytes, ...pageArgs])
      const last = opened[1]?.[0]?.[1]
      const kept = options.snapshot_seq
      if (typeof last === 'string' && kept !== undefined && BigInt(last) > BigInt(kept))
        pushBounded(
          [
            [gateSql.head, key, gateSpan, gateTail],
            [gateSql.after, key, gateSpan, kept],
          ],
          [gateSql.afterBytes, key, gateSpan, kept],
        )
    }
  }
  if (storage) {
    try {
      for (const row of execStatement(storage, [gateSql.templates, readAheadTemplates]).raw()) {
        const digest = row[0] ?? null
        const body = row[1] ?? null
        const size = cellByteSize(body)
        if (size > remaining) break
        remaining -= size
        found.push({
          kind: 'log',
          rows: [[[body]]],
          shared: true,
          statements: [[gateSql.template, digest]],
        })
      }
    } catch {}
  } else if (withinBudget([gateSql.templatesBytes, readAheadTemplates])) {
    for (const [digest, body] of run([[gateSql.templates, readAheadTemplates]])?.[0] ?? []) {
      if (
        !push({
          kind: 'log',
          rows: [[[body ?? null]]],
          shared: true,
          statements: [[gateSql.template, digest ?? null]],
        })
      )
        break
    }
  }
  return found
}

export declare namespace readAhead {
  type Options = {
    maxBytes?: number | undefined
    session_id: string
    snapshot_seq?: string | undefined
    tables: ReadonlySet<string>
  }
}

export type OpenRead = { kind: Contracts.SqlKind; statements: Contracts.Statement[] }

type PackedValue = string | number | null | { bytes: string }

const openReadsMax = 32

const openReadsBytes = 64 * 1024

export function packValue(value: Contracts.SqlValue | ArrayBufferView): PackedValue {
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    const view =
      value instanceof ArrayBuffer
        ? new Uint8Array(value)
        : new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
    return { bytes: Array.from(view, (byte) => byte.toString(16).padStart(2, '0')).join('') }
  }
  return value
}

function unpackValue(value: PackedValue): Contracts.SqlValue {
  if (value === null || typeof value !== 'object') return value
  if (typeof value.bytes !== 'string') throw new Error('invalid packed open_reads value')
  const bytes = new Uint8Array(value.bytes.length / 2)
  for (let i = 0; i < bytes.length; i++)
    bytes[i] = Number.parseInt(value.bytes.slice(i * 2, i * 2 + 2), 16)
  return bytes.buffer
}

export function packOpenReads(reads: readonly OpenRead[]): string | undefined {
  if (reads.length === 0 || reads.length > openReadsMax) return undefined
  const seen = new Map<Contracts.SqlValue, number>()
  const packed = JSON.stringify(
    reads.map((read) => [
      read.kind,
      read.statements.map((statement) => {
        const [sql, ...params] = statement
        const index = seen.get(sql)
        if (index === undefined) seen.set(sql, seen.size)
        return [index ?? sql, ...params.map(packValue)]
      }),
    ]),
  )
  return packed.length <= openReadsBytes ? packed : undefined
}

export function openReadAhead(
  store: transaction.Store,
  packed: string,
  options?: { maxBytes?: number | undefined },
): ReadAhead[] {
  let remaining = options?.maxBytes ?? readAheadMaxBytes
  const storage = store.storage?.sql ? store.storage : undefined
  let gateTableBytes: number | undefined
  const found: ReadAhead[] = []
  const seen: PackedValue[] = []
  let entries: [Contracts.SqlKind, PackedValue[][]][]
  try {
    entries = JSON.parse(packed) as [Contracts.SqlKind, PackedValue[][]][]
  } catch {
    return []
  }
  for (const [kind, packedStatements] of entries) {
    let statements: Contracts.Statement[]
    try {
      statements = packedStatements.map((statement) => {
        const [first = null, ...params] = statement
        let sql: PackedValue = first
        if (typeof sql === 'number') sql = seen[sql] ?? null
        else seen.push(sql)
        return [sql, ...params].map(unpackValue)
      }) as Contracts.Statement[]
    } catch {
      continue
    }
    if (storage) {
      try {
        const streamed = streamStatements(storage, statements, remaining)
        if (!streamed) continue
        remaining -= streamed.bytes
        found.push({ kind, rows: streamed.rows, shared: true, statements })
      } catch {}
      continue
    }
    const readsGateBodies = statements.some(
      (statement) =>
        typeof statement[0] === 'string' &&
        /\bmws_gate\b/i.test(statement[0]) &&
        /\bbody\b/i.test(statement[0]),
    )
    if (readsGateBodies) {
      if (gateTableBytes === undefined) {
        try {
          const measured = store.transaction(
            kind,
            'read_ahead',
            [['SELECT COALESCE(SUM(length(body)), 0) FROM mws_gate']],
            'read',
          )?.[0]?.[0]?.[0]
          gateTableBytes = Number.isFinite(Number(measured)) ? Number(measured) : 0
        } catch {
          gateTableBytes = 0
        }
      }
      if (gateTableBytes > remaining) continue
    }
    try {
      const rows = store.transaction(kind, 'read_ahead', statements, 'read')
      const size = rowsByteSize(rows)
      if (size > remaining) continue
      remaining -= size
      found.push({ kind, rows, shared: true, statements })
    } catch {}
  }
  return found
}

export function take(metadata: Metadata.Metadata): number {
  const epoch = current(metadata) + 1
  metadata.set(epochKey, String(epoch))
  return epoch
}

const snapshotPrefix = '\0nanocode-snapshot\0'

export function snapshotSeqKey(session_id: string): string {
  return 'snapshot_seq:' + session_id
}

function noteSnapshot(
  store: transaction.Store,
  metadata: Metadata.Metadata,
  statements: Contracts.Statement[],
): void {
  for (const statement of statements)
    for (const value of statement.slice(1)) {
      if (!(value instanceof ArrayBuffer || ArrayBuffer.isView(value))) continue
      const bytes =
        value instanceof ArrayBuffer
          ? new Uint8Array(value)
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength)
      if (bytes.length <= snapshotPrefix.length) continue
      const text = String.fromCharCode(...bytes.subarray(0, 256))
      if (!text.startsWith(snapshotPrefix)) continue
      const session_id = text.slice(snapshotPrefix.length).split('\0')[0]!
      const key = store.transaction(
        'log',
        'read_ahead',
        [[gateSql.key, session_id]],
        'read',
      )[0]?.[0]?.[0]
      if (typeof key !== 'string') return
      const head = store.transaction(
        'log',
        'read_ahead',
        [[gateSql.head, key, gateSpan, gateTail]],
        'read',
      )
      const last = head[0]?.[0]?.[1]
      if (typeof last !== 'string') return
      if (metadata.get(snapshotSeqKey(session_id)) !== last)
        metadata.set(snapshotSeqKey(session_id), last)
      return
    }
}

export function transaction(
  store: transaction.Store,
  options: transaction.Options,
): transaction.ReturnType {
  try {
    return options.metadata.transaction(() => {
      const epoch = current(options.metadata)
      if (epoch !== options.epoch) return { epoch, kind: 'stale' }
      if (options.bind) {
        for (const [key, value] of Object.entries(options.bind)) {
          if (key.startsWith('hand:')) {
            if (value) options.metadata.set(key, value)
            else options.metadata.delete(key)
          } else {
            options.metadata.insert(key, value)
          }
        }
      }
      if (options.set_metadata) {
        for (const [key, value] of Object.entries(options.set_metadata))
          options.metadata.set(key, value)
      }
      const rows = store.transaction(
        options.kind,
        options.operation,
        options.statements,
        options.access,
      )
      if (options.operation === 'mws_put_snapshot')
        try {
          noteSnapshot(store, options.metadata, options.statements)
        } catch {}
      return { kind: 'rows', rows }
    })
  } catch (error) {
    return toSqlError(error)
  }
}

export declare namespace transaction {
  type Options = Request & { metadata: Metadata.Metadata }
  type Request = {
    access?: Contracts.SqlAccess | undefined
    alarm_ms?: number | null | undefined
    bind?: Record<string, string> | undefined
    clear_cancelled?: string | undefined
    clear_pending_turn?: string | undefined
    epoch: number
    kind: Contracts.SqlKind
    open_reads?: OpenRead[] | undefined
    operation: string
    session_id?: string | undefined
    set_metadata?: Record<string, string> | undefined
    statements: Contracts.Statement[]
    turn_report?: { report: string; request_id: string; scope: string } | undefined
  }
  type ReturnType =
    | SqlError
    | Stale
    | { kind: 'rows'; rows: Contracts.SqlValue[][][]; sideband?: Sideband | undefined }
  type Store = Pick<Sql.Host, 'storage'> & {
    transaction(
      kind: Contracts.SqlKind,
      operation: string,
      statements: Contracts.Statement[],
      access?: Contracts.SqlAccess,
    ): Contracts.SqlValue[][][]
  }
}
