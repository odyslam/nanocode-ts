import * as Base64 from '../../internal/Base64.ts'
import type * as Contracts from '../../Contracts.ts'
import type * as Lease from './Lease.ts'

export type PackedSqlValue = null | number | string | { readonly $b: string }

export type PackedStatement = [string, ...PackedSqlValue[]]

export type PackedOpenRead = { kind: Lease.OpenRead['kind']; statements: PackedStatement[] }

export type PackedSqlRequest = Omit<Lease.transaction.Request, 'open_reads' | 'statements'> & {
  open_reads?: PackedOpenRead[] | undefined
  statements: PackedStatement[]
}

export type PackedSqlResult =
  | Lease.Deleted
  | Lease.Stale
  | Lease.SqlError
  | {
      kind: 'rows'
      rows: PackedSqlValue[][][]
      sideband?: Lease.Sideband | undefined
    }

export type ClientFrame =
  | {
      id: number
      req: PackedSqlRequest
      t: 'sql'
    }
  | {
      req: Lease.DeliverEventsRequest
      t: 'ev'
      watched: boolean
    }
  | {
      hand_version: number
      request_id?: string | undefined
      t: 'hb'
    }

export type SidebandFrame = {
  cancelled?: string[] | undefined
  deleted?: boolean | undefined
  hand_version?: number | undefined
  stale?: number | undefined
  t: 'sb'
  watched?: boolean | undefined
}

export type ServerFrame =
  | {
      id: number
      res: PackedSqlResult
      t: 'res'
    }
  | SidebandFrame

export function packSqlValue(value: Contracts.SqlValue | ArrayBufferView): PackedSqlValue {
  if (value instanceof ArrayBuffer) return { $b: Base64.encode(new Uint8Array(value)) }
  if (ArrayBuffer.isView(value))
    return { $b: Base64.encode(new Uint8Array(value.buffer, value.byteOffset, value.byteLength)) }
  return value
}

export function unpackSqlValue(value: PackedSqlValue): Contracts.SqlValue {
  if (value !== null && typeof value === 'object' && '$b' in value) return Base64.decode(value.$b).buffer
  return value
}

function packStatement(statement: Contracts.Statement): PackedStatement {
  return [statement[0], ...statement.slice(1).map((value) => packSqlValue(value as Contracts.SqlValue))]
}

function unpackStatement(statement: PackedStatement): Contracts.Statement {
  return [statement[0], ...statement.slice(1).map((value) => unpackSqlValue(value))]
}

export function packSqlRequest(request: Lease.transaction.Request): PackedSqlRequest {
  const { open_reads, statements, ...rest } = request
  return {
    ...rest,
    ...(open_reads === undefined ? {} : { open_reads: open_reads.map((read) => ({ kind: read.kind, statements: read.statements.map(packStatement) })) }),
    statements: statements.map(packStatement),
  }
}

export function unpackSqlRequest(request: PackedSqlRequest): Lease.transaction.Request {
  const { open_reads, statements, ...rest } = request
  return {
    ...rest,
    ...(open_reads === undefined ? {} : { open_reads: open_reads.map((read) => ({ kind: read.kind, statements: read.statements.map(unpackStatement) })) }),
    statements: statements.map(unpackStatement),
  }
}

export function packSqlResult(
  result: Lease.Deleted | Lease.transaction.ReturnType,
): PackedSqlResult {
  if (result.kind !== 'rows') return result
  return {
    kind: 'rows',
    rows: result.rows.map((set) => set.map((row) => row.map((value) => packSqlValue(value)))),
    ...(result.sideband === undefined ? {} : { sideband: result.sideband }),
  }
}

export function unpackSqlResult(
  result: PackedSqlResult,
): Lease.Deleted | Lease.transaction.ReturnType {
  if (result.kind !== 'rows') return result
  return {
    kind: 'rows',
    rows: result.rows.map((set) => set.map((row) => row.map((value) => unpackSqlValue(value)))),
    ...(result.sideband === undefined ? {} : { sideband: result.sideband }),
  }
}

export type Stub = {
  deliverEvents(
    request: Lease.DeliverEventsRequest,
  ): Promise<Lease.Stale | { kind: 'delivered'; watched: boolean }>
  fetch?(request: Request): Promise<Response>
  sqlTransaction(
    request: Lease.transaction.Request,
  ): Promise<Lease.Deleted | Lease.transaction.ReturnType>
}

export type ConnectResult = 'connected' | 'deleted' | 'stale' | 'unavailable'

export type Channel = {
  close(): void
  connect(): Promise<ConnectResult>
  readonly connected: boolean
  deliverEvents(
    request: Lease.DeliverEventsRequest,
    watched: boolean,
  ): Promise<Lease.Stale | { kind: 'delivered'; watched: boolean }>
  heartbeat(requestId: string | undefined, handVersion: number): boolean
  sqlTransaction(
    request: Lease.transaction.Request,
  ): Promise<Lease.Deleted | Lease.transaction.ReturnType>
}

export function create(stub: Stub | (() => Stub), options: create.Options): Channel {
  const current = typeof stub === 'function' ? stub : () => stub
  let socket: WebSocket | undefined
  let connecting: Promise<WebSocket | undefined> | undefined
  let lastStatus: ConnectResult = 'unavailable'
  let unsupported = false
  let closed = false
  let nextId = 1
  const pending = new Map<
    number,
    {
      reject(error: Error): void
      resolve(result: Lease.Deleted | Lease.transaction.ReturnType): void
    }
  >()

  const drop = (reason: Error) => {
    const active = socket
    socket = undefined
    if (active) {
      try {
        active.close(1000, 'control closed')
      } catch {}
    }
    if (pending.size > 0) {
      const entries = [...pending.values()]
      pending.clear()
      for (const entry of entries) entry.reject(reason)
    }
  }

  const handleMessage = (raw: unknown) => {
    if (typeof raw !== 'string') return
    let frame: ServerFrame
    try {
      frame = JSON.parse(raw) as ServerFrame
    } catch {
      return
    }
    if (frame.t === 'res') {
      const waiter = pending.get(frame.id)
      if (!waiter) return
      pending.delete(frame.id)
      waiter.resolve(unpackSqlResult(frame.res))
      return
    }
    if (frame.t === 'sb') {
      options.onSideband?.(frame)
      if (frame.deleted || frame.stale !== undefined) {
        drop(new Error(frame.deleted ? 'session deleted' : 'runner lease moved'))
      }
    }
  }

  const ensureSocket = async (): Promise<WebSocket | undefined> => {
    if (closed || unsupported) return undefined
    if (socket && socket.readyState === 1) return socket
    if (connecting) return connecting
    const target = current()
    const fetcher = target.fetch
    if (typeof fetcher !== 'function') {
      unsupported = true
      return undefined
    }
    connecting = (async () => {
      try {
        const response = await fetcher.call(
          target,
          new Request('https://session.internal/internal/control?epoch=' + options.epoch, {
            headers: { upgrade: 'websocket' },
            method: 'GET',
          }),
        )
        const ws = (response as Response & { webSocket?: WebSocket | null }).webSocket
        if (response.status !== 101 || !ws) {
          if (response.status === 409) lastStatus = 'stale'
          else if (response.status === 410) lastStatus = 'deleted'
          else if (response.status === 404 || response.status === 400 || response.status === 426) {
            unsupported = true
            lastStatus = 'unavailable'
          }
          return undefined
        }
        const acceptable = ws as WebSocket & { accept?: () => void }
        if (typeof acceptable.accept === 'function') acceptable.accept()
        ws.addEventListener('message', (event) => handleMessage(event.data))
        ws.addEventListener('close', () => {
          if (socket === ws) drop(new Error('control socket closed'))
        })
        ws.addEventListener('error', () => {
          if (socket === ws) drop(new Error('control socket error'))
        })
        if (closed) {
          try {
            ws.close(1000, 'control closed')
          } catch {}
          return undefined
        }
        socket = ws
        lastStatus = 'connected'
        return ws
      } catch {
        return undefined
      } finally {
        connecting = undefined
      }
    })()
    return connecting
  }

  return {
    close() {
      closed = true
      drop(new Error('control channel closed'))
    },
    async connect() {
      const ws = await ensureSocket()
      if (ws) return 'connected'
      return lastStatus
    },
    get connected(): boolean {
      return !closed && socket !== undefined && socket.readyState === 1
    },
    async deliverEvents(request, watched) {
      if (!closed && !unsupported) {
        const ws = socket && socket.readyState === 1 ? socket : await ensureSocket()
        if (ws && ws.readyState === 1) {
          try {
            const frame: ClientFrame = { req: request, t: 'ev', watched }
            ws.send(JSON.stringify(frame))
            return { kind: 'delivered', watched }
          } catch {
            drop(new Error('control send failed'))
          }
        }
      }
      return current().deliverEvents(request)
    },
    heartbeat(requestId, handVersion) {
      if (closed || !socket || socket.readyState !== 1) return false
      try {
        const frame: ClientFrame = {
          hand_version: handVersion,
          ...(requestId === undefined ? {} : { request_id: requestId }),
          t: 'hb',
        }
        socket.send(JSON.stringify(frame))
        return true
      } catch {
        drop(new Error('control heartbeat failed'))
        return false
      }
    },
    async sqlTransaction(request) {
      if (!closed && !unsupported) {
        const ws = socket && socket.readyState === 1 ? socket : await ensureSocket()
        if (ws && ws.readyState === 1) {
          const id = nextId++
          try {
            return await new Promise<Lease.Deleted | Lease.transaction.ReturnType>(
              (resolve, reject) => {
                pending.set(id, { reject, resolve })
                const frame: ClientFrame = { id, req: packSqlRequest(request), t: 'sql' }
                ws.send(JSON.stringify(frame))
              },
            )
          } catch {
            pending.delete(id)
            drop(new Error('control sql failed'))
            if (request.access !== 'read') throw new Error('control sql write interrupted')
          }
        }
      }
      return current().sqlTransaction(request)
    },
  }
}

export declare namespace create {
  type Options = {
    epoch: number
    onSideband?: ((frame: SidebandFrame) => void) | undefined
  }
}
