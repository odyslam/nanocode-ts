import { DurableObject } from 'cloudflare:workers'
import type * as Bash from '../bash/Bash.ts'
import type * as Command from '../bash/Command.ts'
import type * as FileSystem from '../bash/FileSystem.ts'
import type * as GitHub from '../bash/GitHub.ts'
import type * as Python from '../bash/Python.ts'
import type * as SqlFileSystem from '../bash/SqlFileSystem.ts'
import * as Contracts from '../Contracts.ts'
import type * as HostCells from '../HostCells.ts'
import * as EventHub from '../EventHub.ts'
import * as Remote from '../Remote.ts'
import type * as AppRunner from './internal/AppRunner.ts'
import * as Blobs from './internal/Blobs.ts'
import * as Checkpoints from './internal/Checkpoints.ts'
import * as ControlChannel from './internal/ControlChannel.ts'
import * as Executor from './internal/Executor.ts'
import * as HandToken from './internal/HandToken.ts'
import { headerJson, json } from './internal/Http.ts'
import * as IsolateMemory from './internal/IsolateMemory.ts'
import * as Lease from './internal/Lease.ts'
import * as Metadata from './internal/Metadata.ts'
import * as Replies from './internal/Replies.ts'
import {
  codexSwitches,
  eventPageSize,
  eventStreamKeepaliveMs,
  eventTailBytes,
  finishLevers,
  recoveryDelayMs,
  remoteMaxFrameBytes,
  remoteTimeoutMs,
  waitUntilSliceMs,
} from './internal/SessionOptions.ts'
import type * as Plans from './Plans.ts'
import * as Relay from './Relay.ts'
import * as Sql from './Sql.ts'

export type Env = {
  CLAUDE_MODEL?: string
  LOADER?: WorkerLoader
  SELF?: Fetcher
  SESSIONS: DurableObjectNamespace
  WORKERS_AI_ACCOUNT_ID?: string
}

export type Thinking = Contracts.Thinking

export const thinkingLevels: readonly Contracts.Thinking[] = [
  'none',
  'low',
  'medium',
  'high',
  'xhigh',
  'max',
]

export const claudeOrchestrations: readonly Contracts.ClaudeOrchestration[] = [
  'code_mode',
  'direct',
]

export const refusalFallbacks: readonly Contracts.RefusalFallback[] = ['return_once', 'session']

export const defaultProvider: Contracts.ModelProvider = 'claude'

export { codexSwitches, finishLevers }

export const codexLimits = ['context_window', 'max_output_tokens', 'min_wait_ms'] as const

export const resultEfforts: readonly Contracts.Effort[] = ['low', 'medium', 'high', 'xhigh', 'max']

export const codexOrchestrations: readonly Contracts.CodexOrchestration[] = [
  'code_mode',
  'direct',
  'jobs',
]

export type SessionAuthority = {
  account_id: string
  executor_id?: string
  session_id: string
  session_name?: string
}

export type TurnComplete = {
  account: string
  name: string
  report: Contracts.TurnReport
  request_id: string
  scope: string
  session_id: string
  status: Contracts.TurnReport['status']
}

export type SelfTicket = {
  action: 'cancel' | 'recover' | 'turn' | 'warm'
  alarm_at?: number | undefined
  call: {
    account: string
    descriptor: SessionDescriptor
    name: string
    object: string
    scope: string
  }
  expires_at: number
  payload?: unknown
}

export type SessionDescriptor = SessionAuthority & {
  async_tool_yield_ms?: number
  async_tools?: boolean
  brief_final?: boolean
  brief_finish?: boolean
  claude_orchestration?: Contracts.ClaudeOrchestration
  codesign?: boolean
  codex_orchestration?: Contracts.CodexOrchestration
  codex_subscription?: boolean
  compact_instructions?: boolean
  cyber_access_program?: Contracts.CyberAccessProgram
  context_window?: number
  deadline?: Contracts.Deadline
  escalate?: Contracts.Escalate
  expires_at?: number
  finish_ambiguity?: boolean
  finish_check?: boolean
  finish_check_min_requests?: number
  finish_retries?: number
  fold_finish?: boolean
  grant?: unknown
  hand?: string
  hand_token?: string
  headless?: boolean
  late_finish_check_ms?: number
  lean_cells?: boolean
  lean_tool_arguments?: boolean
  lenient_patches?: boolean
  low_effort_rounds?: boolean
  max_output_tokens?: number
  min_wait_ms?: number
  model?: string
  omit_media_on_empty_cut?: boolean
  payer?: Contracts.Payer
  persist_finish?: boolean
  project_instructions?: string
  provider?: Contracts.ModelProvider
  read_only?: boolean
  recorded?: boolean
  refusal_fallback?: Contracts.RefusalFallback
  result_effort?: Contracts.Effort
  session_name: string
  single_verification?: boolean
  skip_finish_check?: boolean
  stall_nudge_ms?: number
  stop_at_target?: boolean
  subagents?: boolean
  subscription: boolean
  thinking?: Contracts.Thinking
  tool_result_tokens?: number
  verification_requested?: boolean
  web_search?: boolean
  yield_floor_ms?: number
  yield_share?: number
}

export type ModelDispatch = {
  authority: SessionAuthority
  endpoint: string
  headers: [string, string][]
  length?: number
  origin: string | null
  payer?: Contracts.Payer
  provider?: Contracts.ModelProvider
  subagent: Contracts.Subagent | null
  subscription: boolean
}

export type SocketDispatch = Pick<
  ModelDispatch,
  | 'authority'
  | 'endpoint'
  | 'headers'
  | 'origin'
  | 'payer'
  | 'provider'
  | 'subagent'
  | 'subscription'
>

export type PrivateBinding = {
  fetch(request: Request): Promise<Response>
}

export type HostClaudeHook<T> = T & {
  authority: SessionAuthority
  grant?: unknown
}

export type HostToolCall = {
  authority: SessionAuthority
  context: Contracts.ToolCallContext
  grant?: unknown
  input: unknown
  name: string
}

export type Principal = {
  account: string
  expires_at?: number | null
  grant?: unknown
  read_only?: boolean
  recorded?: boolean
}

type Binding = {
  account: string
  name: string
}

type HandExecutor = Remote.Executor<WebSocket>

type Watch = {
  cursor: number
  live?: boolean
  watch: string
}

type Watcher = {
  descriptor: SessionDescriptor
  scope: string
  state: Watch
}

const decoder = new TextDecoder()

const encoder = new TextEncoder()

const handReplaced = 'another hand attached under this name'

const handTag = 'hand'

const invalidHand =
  'hand names are 1 to 48 lowercase letters, digits, _ or -, starting with a letter or digit; pass --name'

const ownerScope = 'owner'

function uuidv7(now = Date.now()): string {
  const bytes = new Uint8Array(16)
  crypto.getRandomValues(bytes)
  const ms = BigInt(now)
  bytes[0] = Number((ms >> 40n) & 0xffn)
  bytes[1] = Number((ms >> 32n) & 0xffn)
  bytes[2] = Number((ms >> 24n) & 0xffn)
  bytes[3] = Number((ms >> 16n) & 0xffn)
  bytes[4] = Number((ms >> 8n) & 0xffn)
  bytes[5] = Number(ms & 0xffn)
  bytes[6] = (bytes[6]! & 0x0f) | 0x70
  bytes[8] = (bytes[8]! & 0x3f) | 0x80
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

const tooLarge = "request exceeds the session's storage limit"

const controlTag = 'control'
const watchTag = 'watch'

const optionalTables = {
  hand_requests: [
    'CREATE TABLE IF NOT EXISTS hand_requests (hand TEXT NOT NULL, runtime TEXT NOT NULL, id INTEGER NOT NULL, scope TEXT NOT NULL, session_id TEXT NOT NULL, call_id TEXT NOT NULL, deadline INTEGER NOT NULL, max_deadline INTEGER, reply TEXT, replied INTEGER, PRIMARY KEY (hand, runtime, id)) WITHOUT ROWID',
    'CREATE INDEX IF NOT EXISTS hand_request_calls ON hand_requests (session_id, call_id)',
  ],
  hand_sockets: [
    'CREATE TABLE IF NOT EXISTS hand_sockets (connection TEXT PRIMARY KEY, scope TEXT NOT NULL, hand TEXT NOT NULL, catalog TEXT NOT NULL, descriptor TEXT NOT NULL DEFAULT "") WITHOUT ROWID',
  ],
  hand_updates: [
    'CREATE TABLE IF NOT EXISTS hand_updates (hand TEXT NOT NULL, runtime TEXT NOT NULL, id INTEGER NOT NULL, seq INTEGER NOT NULL, frame TEXT NOT NULL, PRIMARY KEY (hand, runtime, id, seq)) WITHOUT ROWID',
  ],
  pending_steers: [
    'CREATE TABLE IF NOT EXISTS pending_steers (id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, request_id TEXT NOT NULL, prompt TEXT NOT NULL, created_at INTEGER NOT NULL)',
  ],
  pending_turns: [Lease.pendingTurnsTable],
  subagent_directories: [
    'CREATE TABLE IF NOT EXISTS subagent_directories (scope TEXT PRIMARY KEY, body TEXT NOT NULL) WITHOUT ROWID',
  ],
  subagent_events: [
    'CREATE TABLE IF NOT EXISTS subagent_events (id INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, request_id TEXT NOT NULL, created_at INTEGER NOT NULL, event TEXT NOT NULL)',
    'CREATE INDEX IF NOT EXISTS subagent_events_scope ON subagent_events (scope, id)',
  ],
  open_reads: [
    'CREATE TABLE IF NOT EXISTS open_reads (scope TEXT PRIMARY KEY, reads TEXT NOT NULL) WITHOUT ROWID',
  ],
  turn_reports: [
    'CREATE TABLE IF NOT EXISTS turn_reports (scope TEXT NOT NULL, request_id TEXT NOT NULL, report TEXT NOT NULL, PRIMARY KEY (scope, request_id)) WITHOUT ROWID',
  ],
  watch_sockets: [
    'CREATE TABLE IF NOT EXISTS watch_sockets (id TEXT PRIMARY KEY, scope TEXT NOT NULL, descriptor TEXT NOT NULL) WITHOUT ROWID',
  ],
} as const

type OptionalTable = keyof typeof optionalTables

function handName(value: unknown): value is string {
  return typeof value === 'string' && Executor.idPattern.test(value)
}

function handRequestKey(hand: string, runtime: string, id: number): string {
  return `${hand}\0${runtime}\0${id}`
}

function isFatalHandFailure(failure: string): boolean {
  return /max_frame_bytes|JSON text frames|deadline elapsed|refused|session deleted/i.test(failure)
}

function runtimeOf(catalog: string | undefined): string | undefined {
  if (!catalog) return undefined
  try {
    const parsed = JSON.parse(catalog) as { runtime_id?: unknown }
    return typeof parsed.runtime_id === 'string' && parsed.runtime_id
      ? parsed.runtime_id
      : undefined
  } catch {
    return undefined
  }
}

function advertisedNameOf(catalog: string | undefined): string | undefined {
  if (!catalog) return undefined
  try {
    const parsed = JSON.parse(catalog) as { hand?: unknown; name?: unknown }
    const candidate = typeof parsed.name === 'string' ? parsed.name : parsed.hand
    return typeof candidate === 'string' && handName(candidate) ? candidate : undefined
  } catch {
    return undefined
  }
}

const defaultYieldMs = 10_000

const maxAwaitExtendMs = 600_000

const maxHandDeadlineExtendMs = 2 * maxAwaitExtendMs

function yieldValueMs(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
    ? Math.round(value)
    : undefined
}

function parseJsonObject(text: unknown): Record<string, unknown> | undefined {
  if (typeof text !== 'string') return undefined
  try {
    const parsed = JSON.parse(text) as unknown
    return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : undefined
  } catch {
    return undefined
  }
}

function parseExecPragma(source: unknown): Record<string, unknown> | undefined {
  if (typeof source !== 'string') return undefined
  const newline = source.indexOf('\n')
  const first = (newline === -1 ? source : source.slice(0, newline)).trimStart()
  if (!first.startsWith('// @exec:')) return undefined
  return parseJsonObject(first.slice('// @exec:'.length))
}

function requestedYield(options: { kind: string; operation: unknown }): number {
  if (typeof options.operation !== 'object' || options.operation === null) return 0
  const op = options.operation as Record<string, unknown>
  const variant = options.kind.toLowerCase()
  if (variant === 'call') {
    const runTime = yieldValueMs(op.run_time_ms)
    if (runTime !== undefined) return runTime
    const input =
      typeof op.input === 'object' && op.input !== null
        ? (op.input as Record<string, unknown>)
        : undefined
    const explicit = yieldValueMs(input?.yield_time_ms)
    if (op.name === 'exec_command' || op.name === 'write_stdin') {
      const context =
        typeof op.context === 'object' && op.context !== null
          ? (op.context as Record<string, unknown>)
          : undefined
      const settings =
        typeof context?.tool_settings === 'object' && context.tool_settings !== null
          ? (context.tool_settings as Record<string, unknown>)
          : undefined
      const minWait = yieldValueMs(settings?.min_wait_ms)
      const ms =
        explicit !== undefined && minWait !== undefined
          ? Math.max(explicit, minWait)
          : (explicit ?? minWait)
      if (ms !== undefined) return Math.min(ms, maxAwaitExtendMs)
    } else if (op.name === 'bash') {
      const secs = yieldValueMs(input?.timeout)
      return secs !== undefined && secs > 0
        ? Math.min(secs * 1_000, maxAwaitExtendMs)
        : maxAwaitExtendMs
    }
    return explicit ?? 0
  }
  if (variant === 'notices') return yieldValueMs(op.yield_time_ms) ?? 0
  if (variant === 'wait') {
    const parsed = parseJsonObject(op.input)
    if (parsed?.terminate === true) return 0
    return yieldValueMs(parsed?.yield_time_ms) ?? defaultYieldMs
  }
  if (variant === 'execute' || variant === 'exec') {
    const pragma = parseExecPragma(op.source)
    const fromPragma = yieldValueMs(pragma?.yield_time_ms)
    if (fromPragma !== undefined) return fromPragma
    const direct = yieldValueMs(op.yield_time_ms ?? op.timeout_ms)
    return direct ?? defaultYieldMs
  }
  return yieldValueMs(op.yield_time_ms ?? op.timeout_ms) ?? 0
}

function updateExtension(update: unknown): {
  awaitOnly: boolean
  extendMs: number | undefined
} {
  if (typeof update !== 'object' || update === null)
    return { awaitOnly: false, extendMs: undefined }
  const record = update as Record<string, unknown>
  const awaitMs = yieldValueMs(record.await_ms)
  if (awaitMs !== undefined)
    return { awaitOnly: true, extendMs: Math.min(awaitMs, maxAwaitExtendMs) }
  if (record.completed !== undefined || record.notification !== undefined)
    return { awaitOnly: false, extendMs: undefined }
  const input =
    typeof record.input === 'object' && record.input !== null
      ? (record.input as Record<string, unknown>)
      : undefined
  if (!input) return { awaitOnly: false, extendMs: undefined }
  if (record.name === 'Bash') {
    if (input.run_in_background === true) return { awaitOnly: false, extendMs: undefined }
    if (input.timeout === undefined) return { awaitOnly: false, extendMs: maxAwaitExtendMs }
    const ms = yieldValueMs(input.timeout)
    return {
      awaitOnly: false,
      extendMs: ms !== undefined && ms > 0 ? Math.min(ms, maxAwaitExtendMs) : undefined,
    }
  }
  if (record.name === 'bash') {
    if (input.timeout === undefined) return { awaitOnly: false, extendMs: maxAwaitExtendMs }
    const secs = yieldValueMs(input.timeout)
    return {
      awaitOnly: false,
      extendMs:
        secs !== undefined && secs > 0 ? Math.min(secs * 1_000, maxAwaitExtendMs) : undefined,
    }
  }
  if (record.name === 'exec_command' || record.name === 'write_stdin') {
    const ms = yieldValueMs(input.yield_time_ms)
    return {
      awaitOnly: false,
      extendMs: ms !== undefined && ms > 0 ? Math.min(ms, maxAwaitExtendMs) : undefined,
    }
  }
  return { awaitOnly: false, extendMs: undefined }
}

function resetAfterDelete(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error)
  return /deleted|reset|abort/i.test(message)
}

function sessionKey(options: Pick<Binding, 'account' | 'name'>): string {
  return JSON.stringify([options.account, options.name])
}

function sessionObject(env: Env, options: Binding): DurableObjectStub {
  return env.SESSIONS.get(env.SESSIONS.idFromName(sessionKey(options)))
}

// Builds the session object class and the Worker's routes around a runner. App.create passes the
// Worker runner; Objects.create passes one that calls it over a service binding, so this module
// never imports the runner and its wasm.
export function compose<E extends Env>(
  options: create.Options<E>,
  makeRunner: (options: Omit<AppRunner.create.Options<E>, 'app'>) => AppRunner.create.ReturnType<E>,
  composeOptions?: { remoteRunner?: boolean },
): create.ReturnType<E> {
  const remoteRunner = composeOptions?.remoteRunner === true
  const selfPrefix = (options.selfPathPrefix ?? '').replace(/\/+$/, '')
  const effectiveMaxCrashRecoveries = options.maxCrashRecoveries ?? 5
  const effectiveMaxHandDeadlineExtendMs =
    options.maxHandDeadlineExtendMs ?? maxHandDeadlineExtendMs
  const effectiveRecoveryDelayMs = options.recoveryDelayMs ?? recoveryDelayMs
  const effectiveRemoteTimeoutMs = options.remoteTimeoutMs ?? remoteTimeoutMs
  const recoverSliceMs = options.recoverSliceMs ?? options.backgroundSliceMs ?? waitUntilSliceMs
  const recoverHardCapMs = options.recoverHardCapMs
  const valueLimit = options.valueLimit ?? Sql.valueLimitBytes
  const runner = makeRunner({
    session: async (env, target) =>
      sessionObject(env, {
        account: target.account,
        name: target.name,
      }) as unknown as AppRunner.AgentSessionStub,
    valueLimit,
  })
  const plans = runner.plans
  const egress = (env: E): PrivateBinding =>
    plans ? plans.egress(env as E & Plans.Env) : options.egress(env)

  class AgentSession extends DurableObject<E> implements AppRunner.AgentSessionStub {
    private activeCache = new Map<string, { allowed: boolean; at: number }>()
    private readonly blobs: Blobs.Blobs
    private readonly cancelled = new Set<string>()
    private readonly checkpoints: Checkpoints.Checkpoints
    private readonly connections = new Map<
      string,
      { executor: HandExecutor; hand: string; runtime: string | undefined }
    >()
    private crash: number | undefined
    private readonly counts = {
      alarms: 0,
      events_written: 0,
      requests: 0,
      rpcs: 0,
    }
    private alarmAt: number | null | undefined = undefined
    private deleted = false
    private readonly eventHub: EventHub.EventHub
    private readonly handAuthority = new Map<string, SessionDescriptor>()
    private readonly handChecks = new Map<string, { allowed: boolean; at: number }>()
    private readonly handReplies = new Map<string, Set<(frame: string | null) => void>>()
    private handRequestCeilingReady = false
    private readonly handRequested = new Map<string, { deadline: number; maxDeadline: number }>()
    private handRequestsPruned = 0
    private readonly handSockets = new Map<WebSocket, HandExecutor>()
    private readonly handUpdates = new Map<
      string,
      { bytes: number; frames: string[]; overflowed: boolean }
    >()
    private readonly handWaitCancels = new Map<number, () => void>()
    private readonly handWaiters = new Map<string, Set<() => void>>()
    private handVersion = 0
    private leaseActiveAt: number | null = null
    private leaseEpoch = 0
    private leaseHeartbeatAt: number | null = null
    private leaseRequestId: string | null = null
    private lastActiveRequestId: string | null = null
    private recovering = false
    private readonly observesPublished: boolean
    private readonly selfTickets = new Map<string, SelfTicket>()
    private readonly hands = new Map<
      string,
      Map<string, { connection: string; executor: HandExecutor; ready: boolean }>
    >()
    private readonly heldCatalogs = new Map<string, { definitions: string; holders: number }>()
    private readonly metadata: Metadata.Metadata
    private opener: { epoch: number; scope: string } | undefined
    private sseWatchers = 0
    private readonly store: Sql.Host
    private readonly tables: Set<string>
    private readonly watchSockets = new Map<WebSocket, Watcher>()

    constructor(ctx: DurableObjectState, env: E) {
      super(ctx, env)
      this.checkpoints = Checkpoints.create(ctx.storage, { valueLimit })
      this.store = this.checkpoints
      this.metadata = Metadata.create(ctx.storage)
      this.tables = new Set(
        ctx.storage.sql
          .exec<{ name: string }>("SELECT name FROM sqlite_schema WHERE type = 'table'")
          .toArray()
          .map((row) => row.name),
      )
      if (!this.tables.has('metadata')) {
        ctx.storage.transactionSync(() => {
          ctx.storage.sql.exec(
            'CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID',
          )
          this.metadata.insert('schema', '1')
        })
        this.tables.add('metadata')
      }
      this.blobs = Blobs.create(ctx.storage, { partBytes: valueLimit })
      this.observesPublished = this.published !== AgentSession.prototype.published
      this.eventHub = EventHub.create(
        () => eventPageSize,
        () => eventTailBytes,
      )
      this.handVersion = Number(this.metadata.get('hand_version') ?? '0')
      ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'))
      this.restoreHands()
      this.restoreHandRequests()
      this.restoreWatchers()
    }

    async ackSteers(request: {
      epoch: number
      ids: readonly number[]
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'acked' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        if (this.tables.has('pending_steers') && request.ids.length > 0) {
          for (const id of request.ids)
            this.ctx.storage.sql.exec('DELETE FROM pending_steers WHERE id = ?', id)
        }
        return { kind: 'acked' }
      })
    }

    override async alarm(): Promise<void> {
      if (this.deleted) return
      this.counts.alarms++
      this.alarmAt = null
      if (this.leaseHeartbeatAt !== null && this.metadata.get('child_notices') === undefined) {
        const currentEpoch = Lease.current(this.metadata)
        if (currentEpoch > 0 && currentEpoch === this.leaseEpoch) {
          const due = this.leaseHeartbeatAt + effectiveRecoveryDelayMs
          if (due > Date.now()) {
            await this.writeAlarm(due)
            return
          }
        }
      }
      if (this.recovering && this.metadata.get('child_notices') === undefined) {
        await this.writeAlarm(Date.now() + effectiveRecoveryDelayMs)
        return
      }
      this.leaseHeartbeatAt = null
      this.leaseActiveAt = null
      this.leaseRequestId = null
      await this.recover()
    }

    async armRecoveryAlarm(request: { delay_ms: number; handoff?: boolean }): Promise<void> {
      if (this.deleted) return
      this.counts.rpcs++
      if (request.handoff) {
        this.leaseHeartbeatAt = null
        this.leaseActiveAt = null
        this.leaseRequestId = null
        this.metadata.set('recovery_handoff', '1')
      } else if (request.delay_ms === 0 && (this.recovering || this.isLeaseActive())) {
        return
      }
      const now = Date.now()
      const target = now + request.delay_ms
      if (
        !request.handoff &&
        typeof this.alarmAt === 'number' &&
        this.alarmAt > now &&
        this.alarmAt <= target
      )
        return
      await this.writeAlarm(target)
    }

    async claimSelfTicket(ticket: string): Promise<SelfTicket | null> {
      if (this.deleted) return null
      this.counts.rpcs++
      const now = Date.now()
      for (const [key, entry] of this.selfTickets) {
        if (entry.expires_at <= now) this.selfTickets.delete(key)
      }
      const found = this.selfTickets.get(ticket)
      if (!found) return null
      this.selfTickets.delete(ticket)
      return found
    }

    async clearRecoveryAlarm(request: { expected_alarm_at: number }): Promise<void> {
      if (this.deleted) return
      this.counts.rpcs++
      if (this.alarmAt === request.expected_alarm_at) {
        await this.releaseAlarm()
      }
    }

    private mintSelfTicket(entry: Omit<SelfTicket, 'expires_at'>): string {
      const now = Date.now()
      for (const [key, existing] of this.selfTickets) {
        if (existing.expires_at <= now) this.selfTickets.delete(key)
      }
      const ticket = crypto.randomUUID()
      this.selfTickets.set(ticket, { ...entry, expires_at: now + 30_000 })
      return ticket
    }

    private async dispatchSelf(
      route: 'recover' | 'watch-rpc',
      entry: Omit<SelfTicket, 'expires_at'>,
      signal?: AbortSignal,
    ): Promise<Response> {
      if (!this.env.SELF) {
        throw new Error(
          'AgentSession requires env.SELF service binding to dispatch ' +
            route +
            ' to the stateless Worker (in-DO runner execution is disabled)',
        )
      }
      const ticket = this.mintSelfTicket(entry)
      const url =
        'https://nanocode.internal' +
        selfPrefix +
        '/sessions/' +
        encodeURIComponent(entry.call.name) +
        '/' +
        route
      try {
        const response = await this.env.SELF.fetch(
          new Request(url, {
            body: JSON.stringify({ object: entry.call.object }),
            headers: {
              'content-type': 'application/json',
              'x-nanocode-self-ticket': ticket,
            },
            method: 'POST',
            ...(signal ? { signal } : {}),
          }),
        )
        if (!response.ok) this.selfTickets.delete(ticket)
        return response
      } catch (error) {
        this.selfTickets.delete(ticket)
        throw error
      }
    }

    private async recover(): Promise<void> {
      const authorityRaw = this.metadata.get('authority')
      if (!authorityRaw) return
      let authority: { account_id: string; session_name: string }
      try {
        authority = JSON.parse(authorityRaw) as { account_id: string; session_name: string }
      } catch {
        return
      }
      const storedProvider = this.metadata.get('model_provider')
      const descriptor: SessionDescriptor = {
        account_id: authority.account_id,
        codex_subscription: false,
        ...(storedProvider === 'antigravity' ||
        storedProvider === 'claude' ||
        storedProvider === 'codex' ||
        storedProvider === 'pi'
          ? { provider: storedProvider }
          : {}),
        session_id: this.metadata.get('session_id') ?? '',
        session_name: authority.session_name,
        subscription: false,
      }
      const isHandoff = this.metadata.get('recovery_handoff') === '1'
      if (isHandoff) this.metadata.delete('recovery_handoff')
      const prevFailures = Number(this.metadata.get('recovery_failures') ?? '0') || 0
      const nextFailures = isHandoff ? prevFailures : prevFailures + 1
      if (!isHandoff) {
        this.metadata.set('recovery_failures', String(nextFailures))
        if (nextFailures >= effectiveMaxCrashRecoveries + 2) {
          await this.failCrashLoopLocally(authority.account_id)
          return
        }
      }
      const restoreFailures = () => {
        if (this.deleted || isHandoff) return
        if (prevFailures > 0) this.metadata.set('recovery_failures', String(prevFailures))
        else this.metadata.delete('recovery_failures')
      }
      if (remoteRunner) {
        let state: 'busy' | 'done' | 'failed' = 'done'
        try {
          state = await runner.resumeSession(this.env, {
            account: authority.account_id,
            descriptor,
            name: authority.session_name,
            scope: ownerScope,
            stub: this,
          })
          if (this.deleted) return
          if (state === 'busy') {
            restoreFailures()
            await this.writeAlarm(Date.now() + effectiveRecoveryDelayMs)
          } else if (state === 'failed') {
            await this.writeAlarm(Date.now() + effectiveRecoveryDelayMs)
          }
        } catch {
          if (!this.deleted) await this.writeAlarm(Date.now() + effectiveRecoveryDelayMs)
          state = 'busy'
        } finally {
          if (state === 'failed') await runner.evict(authority.account_id, authority.session_name)
        }
        return
      }
      if (!this.env.SELF) {
        throw new Error(
          'AgentSession requires env.SELF service binding to dispatch recover to the stateless Worker (in-DO runner execution is disabled)',
        )
      }
      const safetyAlarmAt = Date.now() + effectiveRecoveryDelayMs
      await this.writeAlarm(safetyAlarmAt)
      this.recovering = true
      let completed = false
      let admitted = false
      let failed = false
      let capacity = false
      let busyActive = false
      try {
        const response = await this.dispatchSelf('recover', {
          action: 'recover',
          alarm_at: safetyAlarmAt,
          call: {
            account: authority.account_id,
            descriptor,
            name: authority.session_name,
            object: this.ctx.id.toString(),
            scope: ownerScope,
          },
        })
        const status = response.status
        if (status < 200 || status >= 300) {
          await response.body?.cancel().catch(() => undefined)
          if (status === 503) capacity = true
          failed = true
        } else {
          const text = await response.text()
          admitted = status === 202
          completed = admitted || text.includes('"dispatched":true')
          busyActive = text.includes('"busy_active":true')
        }
      } catch {
        failed = true
      } finally {
        this.recovering = false
      }
      if (this.deleted) return
      if (capacity || busyActive) restoreFailures()
      if (admitted && completed && !failed) {
        this.touchLeaseActive(
          this.leaseEpoch || Lease.current(this.metadata),
          this.metadata.get('active_request_id') ?? this.lastActiveRequestId ?? undefined,
        )
      }
      if (failed || !completed) {
        this.leaseHeartbeatAt = null
        this.leaseActiveAt = null
        this.leaseRequestId = null
        const delay = capacity
          ? Math.min(effectiveRecoveryDelayMs, 1_000 + Math.floor(Math.random() * 1_500))
          : effectiveRecoveryDelayMs
        const now = Date.now()
        if (
          capacity ||
          typeof this.alarmAt !== 'number' ||
          this.alarmAt <= now ||
          this.alarmAt > now + delay
        ) {
          await this.writeAlarm(now + delay)
        }
      }
    }

    private async releaseAlarm(): Promise<void> {
      this.leaseHeartbeatAt = null
      this.leaseActiveAt = null
      this.leaseRequestId = null
      if (this.deleted) return
      if (this.hasRows('pending_steers', ownerScope)) {
        this.metadata.set('recovery_handoff', '1')
        if (typeof this.alarmAt !== 'number')
          await this.writeAlarm(Date.now() + effectiveRecoveryDelayMs)
        return
      }
      this.alarmAt = null
      await this.ctx.storage.deleteAlarm()
    }

    private async writeAlarm(at: number): Promise<void> {
      if (this.deleted) return
      this.alarmAt = at
      await this.ctx.storage.setAlarm(at)
    }

    private async failCrashLoopLocally(account: string): Promise<void> {
      if (this.deleted) return
      const message = 'turn failed after repeated host crashes during recovery'
      const ids = new Set<string>()
      const activeId =
        this.metadata.get('active_request_id') ?? this.leaseRequestId ?? this.lastActiveRequestId
      if (activeId && this.readTurnReport(ownerScope, activeId) === undefined) ids.add(activeId)
      for (const pending of this.pendingTurns(ownerScope)) ids.add(pending.request_id)
      for (const steer of this.pendingSteers(ownerScope)) ids.add(steer.request_id)
      const childRaw = this.metadata.get('child')
      const childTurnRaw = this.metadata.get('child_turn')
      let childInfo: { parent?: string; spec?: { session_id?: string } } | undefined
      let childRequestId: string | undefined
      if (childRaw) {
        try {
          childInfo = JSON.parse(childRaw) as { parent?: string; spec?: { session_id?: string } }
        } catch {}
      }
      if (childTurnRaw) {
        try {
          const parsed = JSON.parse(childTurnRaw) as { request_id?: unknown }
          if (typeof parsed.request_id === 'string' && parsed.request_id) {
            childRequestId = parsed.request_id
            ids.add(parsed.request_id)
          }
        } catch {}
      }
      const failedReports: Contracts.TurnReport[] = []
      const sessionId = this.sessionId(ownerScope)
      this.ctx.storage.transactionSync(() => {
        this.ensureTable('turn_reports')
        for (const requestId of ids) {
          const entry: Contracts.TurnReport = {
            error: { code: 'crash_loop', message },
            ok: false,
            request_id: requestId,
            status: 'failed',
          }
          failedReports.push(entry)
          this.ctx.storage.sql.exec(
            'INSERT INTO turn_reports (scope, request_id, report) VALUES (?, ?, ?) ON CONFLICT(scope, request_id) DO UPDATE SET report = excluded.report',
            ownerScope,
            requestId,
            JSON.stringify(entry),
          )
        }
        if (this.tables.has('pending_turns'))
          this.ctx.storage.sql.exec('DELETE FROM pending_turns WHERE scope = ?', ownerScope)
        if (this.tables.has('pending_steers'))
          this.ctx.storage.sql.exec('DELETE FROM pending_steers WHERE scope = ?', ownerScope)
        this.metadata.delete('recovery_failures')
        this.metadata.delete('recovery_handoff')
        this.metadata.delete('active_request_id')
      })
      if (options.onTurnComplete && failedReports.length > 0) {
        const rawAuthority = this.metadata.get('authority')
        let sessionName = ''
        if (rawAuthority) {
          try {
            const parsed = JSON.parse(rawAuthority) as { session_name?: unknown }
            if (typeof parsed.session_name === 'string') sessionName = parsed.session_name
          } catch {}
        }
        for (const report of failedReports) {
          try {
            await Promise.resolve(
              options.onTurnComplete(
                {
                  account,
                  name: sessionName,
                  report,
                  request_id: report.request_id,
                  scope: ownerScope,
                  session_id: sessionId,
                  status: report.status,
                },
                this.env,
              ),
            )
          } catch {}
        }
      }
      if (childInfo?.parent && childInfo.spec?.session_id && childRequestId && this.env.SESSIONS) {
        try {
          let parentAccount = account
          let parentName = childInfo.parent
          try {
            const parsed = JSON.parse(childInfo.parent) as {
              account_id?: unknown
              session_name?: unknown
            }
            if (typeof parsed.account_id === 'string' && typeof parsed.session_name === 'string') {
              parentAccount = parsed.account_id
              parentName = parsed.session_name
            }
          } catch {}
          const parentStub = sessionObject(this.env, {
            account: parentAccount,
            name: parentName,
          }) as unknown as AppRunner.AgentSessionStub
          await parentStub.childDone({
            request_id: childRequestId,
            session_id: childInfo.spec.session_id,
            turn: { detail: message, status: 'failed' },
          })
        } catch {}
      }
      await this.releaseAlarm()
    }

    private isLeaseActive(): boolean {
      if (this.leaseActiveAt === null) return false
      const currentEpoch = Lease.current(this.metadata)
      if (currentEpoch <= 0 || currentEpoch !== this.leaseEpoch) return false
      return this.leaseActiveAt + effectiveRecoveryDelayMs > Date.now()
    }

    private isTurnActive(): boolean {
      return (
        this.alarmAt !== null ||
        this.leaseActiveAt !== null ||
        (this.tables.has('pending_turns') && this.hasRows('pending_turns'))
      )
    }

    private touchLease(epoch: number, requestId?: string | undefined): void {
      const now = Date.now()
      this.leaseEpoch = epoch
      this.leaseHeartbeatAt = now
      this.leaseActiveAt = now
      if (requestId !== undefined) {
        this.leaseRequestId = requestId
        this.lastActiveRequestId = requestId
      }
    }

    private touchLeaseActive(epoch: number, requestId?: string | undefined): void {
      this.leaseEpoch = epoch
      this.leaseActiveAt = Date.now()
      if (requestId !== undefined) {
        this.leaseRequestId = requestId
        this.lastActiveRequestId = requestId
      }
    }

    async begin(request: Lease.BeginRequest): Promise<Lease.Begun | Lease.Deleted> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      if (
        request.if_idle &&
        (request.reuse_epoch === undefined ||
          request.reuse_epoch !== Lease.current(this.metadata)) &&
        this.isLeaseActive()
      ) {
        return { kind: 'busy' }
      }
      const leased = this.metadata.transaction(() => {
        const currentEpoch = Lease.current(this.metadata)
        const reused =
          request.reuse_epoch !== undefined &&
          request.reuse_epoch === currentEpoch &&
          currentEpoch > 0
        const epoch = reused ? currentEpoch : Lease.take(this.metadata)
        const sessionId = this.sessionId(request.scope)
        if (request.child) {
          this.metadata.insert('child', request.child.info)
          this.metadata.set('child_turn', request.child.turn)
        }
        if (request.request_id !== undefined) {
          this.metadata.set('active_request_id', request.request_id)
        }
        const notices = this.metadata.get('child_notices')
        if (notices !== undefined) this.metadata.delete('child_notices')
        return { epoch, notices, reused, session_id: sessionId }
      })
      this.leaseEpoch = leased.epoch
      const pendingTurns = this.pendingTurns(request.scope)
      const hasGates = this.hasRows('mws_gate')
      let freshGates: boolean | undefined
      let readAhead: Lease.ReadAhead[] | undefined
      let workspaceInfo: { empty: boolean; instructions?: string | null | undefined } | undefined
      if (!leased.reused) {
        this.fenceControlSockets(leased.epoch)
        freshGates =
          !hasGates &&
          !this.tables.has('nanocode_formats') &&
          !this.tables.has('mws_gate') &&
          !this.tables.has('mws_root') &&
          !this.tables.has('mws_template') &&
          !this.tables.has('turns')
        if (hasGates) {
          const deterministic = Lease.readAhead(this.store, {
            session_id: leased.session_id,
            snapshot_seq: this.metadata.get(Lease.snapshotSeqKey(leased.session_id)),
            tables: this.tables,
          })
          const learned = this.openReadAhead(request.scope)
          readAhead = learned.length > 0 ? [...deterministic, ...learned] : deterministic
        }
        workspaceInfo = Lease.workspaceInstructions(this.store, {
          cwd: '/workspace',
          scope: request.scope,
          tables: this.tables,
        })
        this.opener = { epoch: leased.epoch, scope: request.scope }
        this.leaseHeartbeatAt = null
        if (request.request_id !== undefined) {
          this.touchLeaseActive(leased.epoch, request.request_id)
        } else if (request.active) {
          this.touchLeaseActive(
            leased.epoch,
            pendingTurns[0]?.request_id ?? this.lastActiveRequestId ?? undefined,
          )
        } else {
          this.leaseActiveAt = null
          this.leaseRequestId = null
        }
        for (const entry of this.connections.values()) entry.executor.claim({})
      } else if (request.request_id !== undefined) {
        this.touchLeaseActive(leased.epoch, request.request_id)
      } else if (request.active) {
        this.touchLeaseActive(
          leased.epoch,
          this.leaseRequestId ??
            pendingTurns[0]?.request_id ??
            this.lastActiveRequestId ??
            undefined,
        )
      }
      const child = this.metadata.get('child')
      const sessionDate = this.metadata.get(this.dateKey(request.scope))
      const crashFailures = Number(this.metadata.get('recovery_failures') ?? '0') || 0
      return {
        attached_hands: this.attachedHands(request.scope),
        ...(child === undefined ? {} : { child }),
        ...(leased.notices === undefined
          ? {}
          : { child_notices: JSON.parse(leased.notices) as Lease.ChildNotice[] }),
        ...(crashFailures >= effectiveMaxCrashRecoveries ? { crash_loop: true as const } : {}),
        epoch: leased.epoch,
        ...(freshGates ? { fresh_gates: true } : {}),
        has_gates: hasGates,
        has_subagent_events: this.hasRows('subagent_events'),
        kind: 'leased',
        metadata: {
          ...Lease.bound(this.metadata, request),
        },
        pending_turns: pendingTurns,
        ...(readAhead !== undefined ? { read_ahead: readAhead } : {}),
        recorded: this.metadata.get('recorded') === '1',
        session_date: sessionDate,
        session_id: leased.session_id,
        sideband: this.sideband(request.scope),
        value_limit: valueLimit,
        ...(workspaceInfo?.empty ? { workspace_empty: true } : {}),
        ...(workspaceInfo?.instructions !== undefined
          ? { workspace_instructions: workspaceInfo.instructions }
          : {}),
      }
    }

    async blobGet(request: Lease.get.Request): Promise<Lease.Deleted | Lease.get.ReturnType> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return Lease.get(this.blobs, {
        ...request,
        metadata: this.metadata,
        storage: this.ctx.storage,
      })
    }

    async blobPut(request: Lease.put.Request): Promise<Lease.Deleted | Lease.put.ReturnType> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return Lease.put(this.blobs, {
        ...request,
        metadata: this.metadata,
        storage: this.ctx.storage,
      })
    }

    async cancelTurn(request: Lease.CancelRequest): Promise<Lease.CancelResult | Lease.Deleted> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      this.cancelled.add(request.request_id)
      this.pushControl({ cancelled: [request.request_id], t: 'sb' })
      return { cancelled: false, running: true }
    }

    async childDone(request: Lease.ChildNotice): Promise<Lease.Deleted | { kind: 'stored' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      this.metadata.transaction(() => {
        const notices = JSON.parse(
          this.metadata.get('child_notices') ?? '[]',
        ) as Lease.ChildNotice[]
        const kept = notices.filter(
          (notice) =>
            notice.session_id !== request.session_id || notice.request_id !== request.request_id,
        )
        this.metadata.set('child_notices', JSON.stringify([...kept, request]))
        this.metadata.set('recovery_handoff', '1')
      })
      await this.writeAlarm(Date.now())
      return { kind: 'stored' }
    }

    async childPending(): Promise<AppRunner.ChildPending | Lease.Deleted | null> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const turn = this.metadata.get('child_turn')
      return turn === undefined ? null : (JSON.parse(turn) as AppRunner.ChildPending)
    }

    async clearCancelled(request: {
      epoch: number
      request_id: string
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'cleared' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.cancelled.delete(request.request_id)
      // A cancelled turn never runs again, so it leaves the queue too: one cancelled while queued
      // wrote no gate that would clear its row.
      if (this.tables.has('pending_turns'))
        this.ctx.storage.sql.exec(
          'DELETE FROM pending_turns WHERE request_id = ?',
          request.request_id,
        )
      return { kind: 'cleared' }
    }

    async deliverEvents(
      request: Lease.DeliverEventsRequest,
    ): Promise<Lease.Stale | { kind: 'delivered'; watched: boolean }> {
      if (this.deleted) return { deleted: true, epoch: 0, kind: 'stale' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      if (request.published?.length) {
        if (Lease.progressed(request.published)) this.metadata.delete('recovery_failures')
        this.published(request.scope, request.published, request.published_bytes ?? [])
      }
      if (request.live?.length) this.lived(request.scope, request.live)
      return { kind: 'delivered', watched: this.isWatched() }
    }

    async enqueueSteer(
      request: Lease.SteerRequest,
    ): Promise<Lease.Deleted | { accepted: boolean; id?: number; running: boolean }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch <= 0) return { accepted: false, running: false }
      if (this.alarmAt === undefined) this.alarmAt = await this.ctx.storage.getAlarm()
      const id = this.ctx.storage.transactionSync(() => {
        this.ensureTable('pending_steers')
        this.ctx.storage.sql.exec(
          'INSERT INTO pending_steers (scope, request_id, prompt, created_at) VALUES (?, ?, ?, ?)',
          request.scope,
          request.request_id,
          request.prompt,
          Date.now(),
        )
        const row = this.ctx.storage.sql
          .exec<{ id: number }>('SELECT last_insert_rowid() AS id')
          .one()
        return Number(row.id)
      })
      if (!this.recovering && !this.isLeaseActive()) {
        const target = Date.now() + effectiveRecoveryDelayMs
        if (this.alarmAt === null || this.alarmAt > target) {
          this.metadata.set('recovery_handoff', '1')
          await this.writeAlarm(target)
        }
      }
      return { accepted: true, id, running: true }
    }

    async enqueueTurn(request: {
      alarm_ms: number
      bind?: Record<string, string> | undefined
      epoch: number
      input: string
      request_id: string
      scope: string
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'queued' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const stored = this.metadata.transaction(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' as const }
        if (request.bind) {
          for (const [key, value] of Object.entries(request.bind)) {
            if (key.startsWith('hand:')) {
              if (value) this.metadata.set(key, value)
              else this.metadata.delete(key)
            } else {
              this.metadata.insert(key, value)
            }
          }
        }
        this.metadata.delete('recovery_failures')
        this.metadata.set('active_request_id', request.request_id)
        this.ensureTable('pending_turns')
        this.ctx.storage.sql.exec(
          'INSERT OR IGNORE INTO pending_turns (scope, request_id, input, created_at) VALUES (?, ?, ?, ?)',
          request.scope,
          request.request_id,
          request.input,
          Date.now(),
        )
        return { kind: 'queued' as const }
      })
      if (stored.kind === 'queued') {
        const now = Date.now()
        this.leaseEpoch = request.epoch
        this.leaseHeartbeatAt = null
        this.leaseActiveAt = now
        if (this.leaseRequestId === null) {
          this.leaseRequestId = request.request_id
          this.lastActiveRequestId = request.request_id
        }
        await this.writeAlarm(now + request.alarm_ms)
      }
      return stored
    }

    async heartbeat(request: {
      epoch: number
      request_id?: string | undefined
    }): Promise<
      Lease.Deleted | Lease.Stale | { cancelled?: string[]; hand_version: number; kind: 'ok' }
    > {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.touchLease(epoch, request.request_id)
      return this.cancelled.size > 0
        ? { cancelled: [...this.cancelled], hand_version: this.handVersion, kind: 'ok' }
        : { hand_version: this.handVersion, kind: 'ok' }
    }

    override async fetch(request: Request): Promise<Response> {
      this.counts.requests++
      const started = performance.now()
      const response = await this.serve(request)
      if (response.webSocket || response.status === 101) return response
      const headers = new Headers(response.headers)
      headers.append('server-timing', `session;dur=${Math.round(performance.now() - started)}`)
      return new Response(response.body, {
        headers,
        status: response.status,
        statusText: response.statusText,
      })
    }

    async handAllowed(request: {
      connection: string
      epoch: number
      scope?: string | undefined
    }): Promise<Lease.Deleted | Lease.Stale | { allowed: boolean; kind: 'checked' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      const resolved = request.scope
        ? this.resolveHand(request.scope, request.connection)
        : undefined
      const descriptor =
        this.handAuthority.get(resolved?.connection ?? request.connection) ??
        this.handAuthority.get(request.connection)
      if (!descriptor) return { allowed: true, kind: 'checked' }
      return { allowed: await this.allowed(descriptor), kind: 'checked' }
    }

    async handCancel(request: {
      epoch: number
      id: number
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'cancelled' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.handWaitCancels.get(request.id)?.()
      for (const entry of this.connections.values()) entry.executor.cancel(request.id)
      return { kind: 'cancelled' }
    }

    async handExecute(request: Lease.HandExecuteRequest): Promise<Lease.HandExecuteResult> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      // An ephemeral Worker runtime detaching locally must not close the DO's
      // persistent hand WebSocket; only protocol/runtime errors tear down the link.
      if (
        request.request.op === 'remote_close' &&
        request.request.reason === 'remote connection closed'
      )
        return { kind: 'result', value: null }
      if (request.request.op === 'remote_close') {
        const exact = this.connections.get(request.connection)
        if (!exact) return { kind: 'result', value: null }
        try {
          const value = await exact.executor.execute(request.request, request.id)
          return { kind: 'result', value }
        } catch (error) {
          return { error: error instanceof Error ? error.message : String(error), kind: 'refused' }
        }
      }
      for (let attempt = 0; attempt < 2; attempt++) {
        const resolved =
          request.request.op === 'remote_poll' && !this.isTurnActive()
            ? (this.resolveHand(request.scope, request.connection) ?? null)
            : await this.waitForHand(request.scope, request.connection, request.epoch, request.id)
        if (resolved && 'kind' in resolved) return resolved
        if (!resolved) return { error: 'hand is not connected', kind: 'refused' }
        if (request.request.op === 'remote_catalog') resolved.entry.executor.claim({})
        try {
          if (request.request.op === 'remote_send' && request.request.dispatches) {
            this.recordHandRequests(request.scope, request.connection, request.request)
          }
          const outgoing = this.mergePendingResumeFrames(
            request.request,
            request.scope,
            resolved.entry.hand,
            resolved.entry.executor,
          )
          const hadPendingBeforePoll =
            request.request.op === 'remote_poll' &&
            this.hasPendingHandRequests(resolved.entry.hand, resolved.entry.runtime)
          const value =
            request.request.op === 'remote_poll'
              ? await this.pollHandWithDeadline(
                  resolved.entry.executor,
                  resolved.entry.hand,
                  resolved.entry.runtime,
                  outgoing,
                  request.id,
                  request.epoch,
                )
              : await resolved.entry.executor.execute(outgoing, request.id)
          if (this.deleted) return { deleted: true, epoch: 0, kind: 'stale' }
          if (
            attempt === 0 &&
            request.request.op === 'remote_poll' &&
            value !== null &&
            typeof value === 'object' &&
            'closed' in value &&
            resolved.entry.executor.failure !== undefined &&
            !isFatalHandFailure(resolved.entry.executor.failure) &&
            this.isTurnActive() &&
            !this.deleted
          ) {
            const next = await this.waitForHand(
              request.scope,
              request.connection,
              request.epoch,
              request.id,
            )
            if (next && 'kind' in next) return next
            if (
              next &&
              (!hadPendingBeforePoll ||
                (resolved.entry.runtime !== undefined &&
                  next.entry.runtime === resolved.entry.runtime))
            ) {
              const bridged = await this.pollHandWithDeadline(
                next.entry.executor,
                next.entry.hand,
                next.entry.runtime,
                request.request,
                request.id,
                request.epoch,
              )
              return { kind: 'result', value: bridged }
            }
          }
          return { kind: 'result', value }
        } catch (error) {
          if (
            attempt === 0 &&
            error instanceof Contracts.RemoteRefusalError &&
            resolved.entry.executor.failure !== undefined
          )
            continue
          return { error: error instanceof Error ? error.message : String(error), kind: 'refused' }
        }
      }
      return { error: 'hand is not connected', kind: 'refused' }
    }

    async handList(request: {
      scope: string
    }): Promise<{ hands: Lease.AttachedHand[]; version: number }> {
      this.counts.rpcs++
      return { hands: this.attachedHands(request.scope), version: this.handVersion }
    }

    async handRecord(request: {
      connection: string
      epoch: number
      request: Contracts.RemoteRequest
      scope: string
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'recorded' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.recordHandRequests(request.scope, request.connection, request.request)
      return { kind: 'recorded' }
    }

    async takeCrash(): Promise<number | null> {
      const crash = this.crash
      this.crash = undefined
      return options.chaos && crash !== undefined ? crash : null
    }

    async handRecover(request: {
      call_id?: unknown
      epoch: number
      scope?: string | undefined
      session_id?: unknown
    }): Promise<Lease.Deleted | Lease.Stale | { frame: string | null; kind: 'recovered' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      this.touchLease(request.epoch)
      if (
        !this.tables.has('hand_requests') ||
        typeof request.session_id !== 'string' ||
        typeof request.call_id !== 'string'
      )
        return { frame: null, kind: 'recovered' }
      const row = (
        request.scope !== undefined
          ? this.ctx.storage.sql.exec<{
              deadline: number
              hand: string
              id: number
              reply: string | null
              runtime: string
              scope: string
            }>(
              'SELECT hand, runtime, id, scope, deadline, reply FROM hand_requests WHERE scope = ? AND session_id = ? AND call_id = ? ORDER BY deadline DESC LIMIT 1',
              request.scope,
              request.session_id,
              request.call_id,
            )
          : this.ctx.storage.sql.exec<{
              deadline: number
              hand: string
              id: number
              reply: string | null
              runtime: string
              scope: string
            }>(
              'SELECT hand, runtime, id, scope, deadline, reply FROM hand_requests WHERE session_id = ? AND call_id = ? ORDER BY deadline DESC LIMIT 1',
              request.session_id,
              request.call_id,
            )
      ).toArray()[0]
      if (!row) return { frame: null, kind: 'recovered' }
      if (row.reply !== null) {
        const updates = this.tables.has('hand_updates')
          ? this.ctx.storage.sql
              .exec<{ frame: string }>(
                'SELECT frame FROM hand_updates WHERE hand = ? AND runtime = ? AND id = ? ORDER BY seq',
                row.hand,
                row.runtime,
                row.id,
              )
              .toArray()
              .map((entry) => entry.frame)
          : []
        return { frame: Replies.complete(row.reply, updates), kind: 'recovered' }
      }
      const connectedNow = this.hands.get(row.scope)?.get(row.hand)
      if (
        connectedNow !== undefined &&
        (runtimeOf(connectedNow.executor.catalog) !== row.runtime ||
          connectedNow.executor.failure !== undefined)
      )
        return { frame: null, kind: 'recovered' }
      const hasLiveSocket = (
        entry: { connection: string; executor: HandExecutor; ready: boolean } | undefined,
      ): boolean =>
        entry !== undefined &&
        runtimeOf(entry.executor.catalog) === row.runtime &&
        entry.executor.failure === undefined &&
        this.handSockets.has(entry.executor.socket)
      const key = handRequestKey(row.hand, row.runtime, row.id)
      const minDeadline = Math.max(
        row.deadline,
        Date.now() + Math.min(effectiveRemoteTimeoutMs, 5_000),
      )
      const reconnectGraceMs = effectiveRemoteTimeoutMs
      let disconnectedSince: number | undefined = hasLiveSocket(connectedNow)
        ? undefined
        : Date.now()
      const tickMs = Math.min(1_000, Math.max(50, Math.floor(effectiveRecoveryDelayMs / 2)))
      return new Promise((resolve) => {
        const waiters = this.handReplies.get(key) ?? new Set()
        this.handReplies.set(key, waiters)
        let settled = false
        const finish = (result: Lease.Stale | { frame: string | null; kind: 'recovered' }) => {
          if (settled) return
          settled = true
          clearInterval(watch)
          waiters.delete(onReply)
          if (waiters.size === 0 && this.handReplies.get(key) === waiters)
            this.handReplies.delete(key)
          resolve(result)
        }
        const onReply = (frame: string | null) => {
          const current = Lease.current(this.metadata)
          if (current !== request.epoch) finish({ epoch: current, kind: 'stale' })
          else {
            this.touchLease(request.epoch)
            finish({ frame, kind: 'recovered' })
          }
        }
        waiters.add(onReply)
        const watch = setInterval(() => {
          if (this.deleted) {
            finish({ deleted: true, epoch: 0, kind: 'stale' })
            return
          }
          const current = Lease.current(this.metadata)
          if (current !== request.epoch) {
            finish({ epoch: current, kind: 'stale' })
            return
          }
          this.touchLease(request.epoch)
          const connected = this.hands.get(row.scope)?.get(row.hand)
          const restarted =
            connected !== undefined && runtimeOf(connected.executor.catalog) !== row.runtime
          const failed = connected !== undefined && connected.executor.failure !== undefined
          const now = Date.now()
          if (hasLiveSocket(connected)) disconnectedSince = undefined
          else if (disconnectedSince === undefined) disconnectedSince = now
          const disconnectedTooLong =
            disconnectedSince !== undefined && now - disconnectedSince >= reconnectGraceMs
          const deadline = Math.max(minDeadline, this.handRequested.get(key)?.deadline ?? 0)
          if (restarted || failed || disconnectedTooLong || now > deadline)
            finish({ frame: null, kind: 'recovered' })
        }, tickMs)
      })
    }

    async markRecorded(request: {
      epoch: number
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'recorded' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.metadata.transaction(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        this.metadata.set('recorded', '1')
        return { kind: 'recorded' }
      })
    }

    async leaseHeld(request: {
      epoch: number
      scope: string
    }): Promise<Lease.Deleted | { attached_hands: Lease.AttachedHand[]; held: boolean }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return {
        attached_hands: this.attachedHands(request.scope),
        held: request.epoch > 0 && Lease.current(this.metadata) === request.epoch,
      }
    }

    async readMeta(request: { scope: string }): Promise<AppRunner.ReadMeta | Lease.Deleted> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.describeRead(request)
    }

    /**
     * readMeta plus, in the same call, the gate log reads a read-only runtime makes when it
     * opens (Lease.readAhead), so a GET that opens one costs this one object request. It skips
     * them when no read-only open follows: no gate log, a turn log not yet moved onto it, or the
     * request id still queued in pending_turns.
     */
    async readOpen(request: {
      request_id?: string | undefined
      scope: string
      skip_read_ahead?: boolean | undefined
    }): Promise<AppRunner.ReadMeta | Lease.Deleted> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const meta = this.describeRead({ scope: request.scope })
      if (request.request_id !== undefined) {
        const stored = this.readTurnReport(request.scope, request.request_id)
        if (stored !== undefined) {
          return {
            ...meta,
            turn_report: stored,
          }
        }
      }
      const queued =
        request.request_id !== undefined &&
        meta.pending_turns.some((turn) => turn.request_id === request.request_id)
      if (queued) return meta
      if (
        request.request_id !== undefined &&
        this.tables.has('pending_steers') &&
        this.ctx.storage.sql
          .exec(
            'SELECT 1 FROM pending_steers WHERE scope = ? AND request_id = ? LIMIT 1',
            request.scope,
            request.request_id,
          )
          .toArray().length > 0
      )
        return { ...meta, pending_steer: true }
      if (
        request.request_id !== undefined &&
        ((this.isLeaseActive() && this.leaseRequestId === request.request_id) ||
          (this.recovering && this.lastActiveRequestId === request.request_id))
      ) {
        return {
          ...meta,
          active_running: true,
        }
      }
      if (request.skip_read_ahead || !meta.has_gates || meta.session_id === undefined) return meta
      return {
        ...meta,
        read_ahead: Lease.readAhead(this.store, {
          session_id: meta.session_id,
          snapshot_seq: this.metadata.get(Lease.snapshotSeqKey(meta.session_id)),
          tables: this.tables,
        }),
      }
    }

    private readTurnReport(scope: string, requestId: string): string | undefined {
      if (!this.tables.has('turn_reports')) return undefined
      const rows = this.ctx.storage.sql
        .exec<{ report: string }>(
          'SELECT report FROM turn_reports WHERE scope = ? AND request_id = ? LIMIT 1',
          scope,
          requestId,
        )
        .toArray()
      return rows[0]?.report
    }

    async saveTurnReport(request: {
      clear_cancelled?: boolean | undefined
      epoch?: number | undefined
      report: string
      request_id: string
      scope: string
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'saved' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        if (request.epoch !== undefined) {
          const epoch = Lease.current(this.metadata)
          if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        }
        this.ensureTable('turn_reports')
        if (request.epoch !== undefined) {
          this.ctx.storage.sql.exec(
            'INSERT INTO turn_reports (scope, request_id, report) VALUES (?, ?, ?) ON CONFLICT(scope, request_id) DO UPDATE SET report = excluded.report',
            request.scope,
            request.request_id,
            request.report,
          )
          this.metadata.delete('recovery_failures')
          if (this.metadata.get('active_request_id') === request.request_id)
            this.metadata.delete('active_request_id')
          if (request.clear_cancelled && this.tables.has('cancelled_turns')) {
            this.ctx.storage.sql.exec(
              'DELETE FROM cancelled_turns WHERE scope = ? AND request_id = ?',
              request.scope,
              request.request_id,
            )
          }
          if (this.leaseRequestId === request.request_id) {
            this.leaseRequestId = null
            if (!this.hasRows('pending_turns')) {
              this.leaseActiveAt = null
              this.leaseHeartbeatAt = null
            }
          }
        } else {
          this.ctx.storage.sql.exec(
            'INSERT OR IGNORE INTO turn_reports (scope, request_id, report) VALUES (?, ?, ?)',
            request.scope,
            request.request_id,
            request.report,
          )
        }
        return { kind: 'saved' }
      })
    }

    private deletedReadMeta(): AppRunner.ReadMeta {
      return {
        attached_hands: [],
        deleted: true,
        has_gates: false,
        has_subagent_events: false,
        lease_fresh: false,
        metadata: {},
        pending_turns: [],
        recorded: false,
        session_date: undefined,
        session_id: undefined,
        value_limit: valueLimit,
        watched: false,
      }
    }

    private describeRead(request: { scope: string }): AppRunner.ReadMeta {
      return {
        attached_hands: this.attachedHands(request.scope),
        has_gates: this.hasRows('mws_gate'),
        has_subagent_events: this.hasRows('subagent_events'),
        lease_fresh: this.isLeaseActive(),
        metadata: {
          ...Lease.bound(this.metadata, request),
        },
        pending_turns: this.pendingTurns(request.scope),
        recorded: this.metadata.get('recorded') === '1',
        session_date: this.metadata.get(this.dateKey(request.scope)),
        session_id: this.metadata.get(this.sessionKey(request.scope)),
        value_limit: valueLimit,
        watched: this.isWatched(),
      }
    }

    async appendSubagentEvents(request: {
      epoch: number
      events: ReadonlyArray<{ created_at: number; event: string; request_id: string }>
      scope: string
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'appended' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        if (request.events.length === 0) return { kind: 'appended' }
        this.ensureTable('subagent_events')
        for (const entry of request.events) {
          this.ctx.storage.sql.exec(
            'INSERT INTO subagent_events (scope, request_id, created_at, event) VALUES (?, ?, ?, ?)',
            request.scope,
            entry.request_id,
            entry.created_at,
            entry.event,
          )
        }
        return { kind: 'appended' }
      })
    }

    async readSubagentEvents(request: {
      after_id: number
      limit: number
      scope: string
    }): Promise<Lease.Deleted | { events: Contracts.LoggedEvent[]; has_more: boolean }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      if (!this.tables.has('subagent_events')) return { events: [], has_more: false }
      const rows = this.ctx.storage.sql
        .exec(
          'SELECT id, request_id, created_at, event FROM subagent_events WHERE scope = ? AND id > ? ORDER BY id ASC LIMIT ?',
          request.scope,
          request.after_id,
          request.limit + 1,
        )
        .toArray()
      const hasMore = rows.length > request.limit
      const slice = hasMore ? rows.slice(0, request.limit) : rows
      const events: Contracts.LoggedEvent[] = slice.map((row) => {
        const raw = String(row.event)
        let parsed: unknown = raw
        try {
          parsed = JSON.parse(raw)
        } catch {}
        return {
          created_at: Number(row.created_at),
          event: parsed,
          request_id: String(row.request_id),
          seq: Number(row.id),
        }
      })
      return { events, has_more: hasMore }
    }

    async saveMetadata(request: {
      entries: Record<string, string>
      epoch: number
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'saved' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.metadata.transaction(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        for (const [key, value] of Object.entries(request.entries)) this.metadata.set(key, value)
        return { kind: 'saved' }
      })
    }

    async saveSubagentDirectory(request: {
      body: string
      epoch: number
      scope: string
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'saved' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return this.ctx.storage.transactionSync(() => {
        const epoch = Lease.current(this.metadata)
        if (epoch !== request.epoch) return { epoch, kind: 'stale' }
        this.ensureTable('subagent_directories')
        this.ctx.storage.sql.exec(
          'INSERT INTO subagent_directories (scope, body) VALUES (?, ?) ON CONFLICT(scope) DO UPDATE SET body = excluded.body',
          request.scope,
          request.body,
        )
        return { kind: 'saved' }
      })
    }

    async setAlarm(request: {
      delay_ms: number | null
      epoch: number
    }): Promise<Lease.Deleted | Lease.Stale | { kind: 'set' }> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const epoch = Lease.current(this.metadata)
      if (epoch !== request.epoch) return { epoch, kind: 'stale' }
      if (request.delay_ms === null) {
        this.metadata.transaction(() => {
          this.metadata.delete('recovery_failures')
          this.metadata.delete('recovery_handoff')
          this.metadata.delete('active_request_id')
        })
        await this.releaseAlarm()
      } else {
        await this.writeAlarm(Date.now() + request.delay_ms)
      }
      return { kind: 'set' }
    }

    async sqlRead(request: Lease.read.Request): Promise<Lease.Deleted | Lease.read.ReturnType> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      return Lease.read(this.store, request)
    }

    async sqlTransaction(
      request: Lease.transaction.Request,
    ): Promise<Lease.Deleted | Lease.transaction.ReturnType> {
      if (this.deleted) return { kind: 'deleted' }
      this.counts.rpcs++
      const result = Lease.transaction(this.store, { ...request, metadata: this.metadata })
      if (result.kind === 'rows') {
        if (request.access !== 'read') {
          for (const statement of request.statements) {
            const sql = statement[0]
            if (typeof sql !== 'string') continue
            if (sql.includes('mws_gate')) this.tables.add('mws_gate')
            if (sql.includes('mws_root')) this.tables.add('mws_root')
            if (sql.includes('mws_spill')) this.tables.add('mws_spill')
            if (sql.includes('mws_template')) this.tables.add('mws_template')
            if (sql.includes('nanocode_files')) this.tables.add('nanocode_files')
            if (sql.includes('nanocode_formats')) this.tables.add('nanocode_formats')
            if (sql.includes('pending_turns')) this.tables.add('pending_turns')
          }
          if (request.open_reads !== undefined && this.opener?.epoch === request.epoch)
            this.learnOpenReads(this.opener.scope, request.open_reads)
          if (request.clear_pending_turn !== undefined && this.tables.has('pending_turns')) {
            this.ctx.storage.sql.exec(
              'DELETE FROM pending_turns WHERE request_id = ?',
              request.clear_pending_turn,
            )
            if (request.epoch === this.leaseEpoch) {
              this.touchLeaseActive(request.epoch, request.clear_pending_turn)
            }
          } else if (
            request.epoch !== undefined &&
            request.epoch === this.leaseEpoch &&
            this.leaseActiveAt !== null
          ) {
            this.touchLeaseActive(request.epoch)
          }
          if (request.turn_report !== undefined) {
            const report = request.turn_report
            this.ensureTable('turn_reports')
            this.ctx.storage.sql.exec(
              'INSERT INTO turn_reports (scope, request_id, report) VALUES (?, ?, ?) ON CONFLICT(scope, request_id) DO UPDATE SET report = excluded.report',
              report.scope,
              report.request_id,
              report.report,
            )
            this.metadata.delete('recovery_failures')
            if (this.metadata.get('active_request_id') === report.request_id)
              this.metadata.delete('active_request_id')
            if (this.leaseRequestId === report.request_id) {
              this.leaseRequestId = null
              if (!this.hasRows('pending_turns')) {
                this.leaseActiveAt = null
                this.leaseHeartbeatAt = null
              }
            }
          }
          if (request.clear_cancelled !== undefined) {
            this.cancelled.delete(request.clear_cancelled)
            if (this.tables.has('cancelled_turns')) {
              this.ctx.storage.sql.exec(
                'DELETE FROM cancelled_turns WHERE scope = ? AND request_id = ?',
                ownerScope,
                request.clear_cancelled,
              )
            }
          }
          if (!this.deleted) {
            if (request.alarm_ms === null) {
              if (!this.hasRows('pending_turns')) await this.releaseAlarm().catch(() => undefined)
            } else if (request.alarm_ms !== undefined) {
              await this.writeAlarm(Date.now() + request.alarm_ms).catch(() => undefined)
            }
          }
        }
        return {
          kind: 'rows',
          rows: result.rows,
          sideband: this.sideband(ownerScope),
        }
      }
      return result
    }

    async subagentDirectory(request: { scope: string }): Promise<string | null> {
      this.counts.rpcs++
      if (!this.tables.has('subagent_directories')) return null
      const row = this.ctx.storage.sql
        .exec<{ body: string }>(
          'SELECT body FROM subagent_directories WHERE scope = ?',
          request.scope,
        )
        .toArray()[0]
      return row?.body ?? null
    }

    override async webSocketClose(socket: WebSocket, code: number, reason: string): Promise<void> {
      if (this.deleted) {
        this.handSockets.delete(socket)
        this.watchSockets.delete(socket)
        try {
          socket.close(code, reason)
        } catch {}
        return
      }
      const executor = this.handSockets.get(socket)
      if (executor) {
        if (code === Remote.handLeft) {
          this.failPendingHandRequests(socket)
          executor.disconnected(reason)
        } else executor.park()
        this.handSockets.delete(socket)
      }
      this.forgetWatcher(socket)
      try {
        socket.close(code, reason)
      } catch {}
    }

    override async webSocketError(socket: WebSocket): Promise<void> {
      if (this.deleted) {
        this.handSockets.delete(socket)
        this.watchSockets.delete(socket)
        return
      }
      const executor = this.handSockets.get(socket)
      if (executor) {
        executor.park()
        this.handSockets.delete(socket)
      }
      this.forgetWatcher(socket)
    }

    override async webSocketMessage(
      socket: WebSocket,
      message: string | ArrayBuffer,
    ): Promise<void> {
      if (this.deleted) {
        try {
          socket.close(1000, 'session deleted')
        } catch {}
        return
      }
      if (this.handSockets.has(socket)) {
        this.handFrame(socket, message)
        return
      }
      if (this.ctx.getTags(socket).includes(controlTag)) {
        await this.controlMessage(socket, message)
        return
      }
      if (this.ctx.getTags(socket).includes(watchTag)) {
        await this.watcherMessage(socket, message)
        return
      }
      try {
        socket.close(1011, 'unexpected websocket message')
      } catch {}
    }

    private async allowed(descriptor: SessionDescriptor): Promise<boolean> {
      if (descriptor.expires_at !== undefined && descriptor.expires_at <= Date.now()) return false
      if (!options.active) return true
      const cacheKey = JSON.stringify([descriptor.account_id, descriptor.grant ?? null])
      const ttl = options.activeCacheMs ?? 30_000
      const hit = this.activeCache.get(cacheKey)
      if (hit && Date.now() - hit.at < ttl) return hit.allowed
      const allowed = await options.active(descriptor.account_id, descriptor.grant, this.env)
      this.activeCache.set(cacheKey, { allowed, at: Date.now() })
      return allowed
    }

    private attachControl(url: URL, request: Request): Response {
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket')
        return json({ error: 'control channel requires WebSocket upgrade' }, 426)
      const requested = Number(url.searchParams.get('epoch') ?? '0')
      const current = Lease.current(this.metadata)
      if (!Number.isSafeInteger(requested) || requested <= 0 || requested !== current)
        return json({ current, error: 'stale runner epoch' }, 409)
      const [client, server] = Object.values(new WebSocketPair()) as [WebSocket, WebSocket]
      this.ctx.acceptWebSocket(server, [controlTag, 'epoch:' + requested])
      return new Response(null, { status: 101, webSocket: client })
    }

    private controlEpoch(socket: WebSocket): number {
      for (const tag of this.ctx.getTags(socket)) {
        if (tag.startsWith('epoch:')) return Number(tag.slice(6)) || 0
      }
      return 0
    }

    private pushControl(frame: ControlChannel.SidebandFrame): void {
      const encoded = JSON.stringify(frame)
      for (const socket of this.ctx.getWebSockets(controlTag)) {
        try {
          socket.send(encoded)
        } catch {}
      }
    }

    private fenceControlSockets(currentEpoch: number): void {
      const encoded = JSON.stringify({ stale: currentEpoch, t: 'sb' })
      for (const socket of this.ctx.getWebSockets(controlTag)) {
        if (this.controlEpoch(socket) === currentEpoch) continue
        try {
          socket.send(encoded)
        } catch {}
        try {
          socket.close(1000, 'runner lease moved')
        } catch {}
      }
    }

    private async controlMessage(socket: WebSocket, message: string | ArrayBuffer): Promise<void> {
      if (typeof message !== 'string') return
      let frame: ControlChannel.ClientFrame
      try {
        frame = JSON.parse(message) as ControlChannel.ClientFrame
      } catch {
        return
      }
      const epoch = this.controlEpoch(socket)
      if (frame.t === 'sql') {
        const res = await this.sqlTransaction(ControlChannel.unpackSqlRequest(frame.req))
        const reply: ControlChannel.ServerFrame = {
          id: frame.id,
          res: ControlChannel.packSqlResult(res),
          t: 'res',
        }
        try {
          socket.send(JSON.stringify(reply))
        } catch {}
        return
      }
      if (frame.t === 'ev') {
        const res = await this.deliverEvents(frame.req)
        if (res.kind === 'stale') {
          try {
            socket.send(
              JSON.stringify({
                ...(res.deleted ? { deleted: true } : {}),
                stale: res.epoch,
                t: 'sb',
              }),
            )
            socket.close(1000, res.deleted ? 'session deleted' : 'runner lease moved')
          } catch {}
        } else if (res.watched !== frame.watched) {
          try {
            socket.send(JSON.stringify({ t: 'sb', watched: res.watched }))
          } catch {}
        }
        return
      }
      if (frame.t === 'hb') {
        const res = await this.heartbeat({
          epoch,
          ...(frame.request_id === undefined ? {} : { request_id: frame.request_id }),
        })
        if (res.kind === 'deleted') {
          try {
            socket.send(JSON.stringify({ deleted: true, t: 'sb' }))
            socket.close(1000, 'session deleted')
          } catch {}
          return
        }
        if (res.kind === 'stale') {
          try {
            socket.send(
              JSON.stringify({
                ...(res.deleted ? { deleted: true } : {}),
                stale: res.epoch,
                t: 'sb',
              }),
            )
            socket.close(1000, res.deleted ? 'session deleted' : 'runner lease moved')
          } catch {}
          return
        }
        if (res.cancelled?.length || res.hand_version > frame.hand_version) {
          try {
            socket.send(
              JSON.stringify({
                ...(res.cancelled?.length ? { cancelled: res.cancelled } : {}),
                ...(res.hand_version > frame.hand_version
                  ? { hand_version: res.hand_version }
                  : {}),
                t: 'sb',
              }),
            )
          } catch {}
        }
      }
    }

    private attachHand(
      scope: string,
      requested: string | undefined,
      request: Request,
      descriptor: SessionDescriptor,
    ): Response {
      if (requested !== undefined && !handName(requested))
        return json({ error: 'invalid hand' }, 400)
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket')
        return json({ error: 'hands attach over WebSocket' }, 426)
      if (Remote.negotiateWireRequest(request) !== Remote.wireProtocol)
        return json({ error: 'hand requires nanocode-wire: zstd-stream' }, 426)
      const accepted: Record<string, string> = Remote.wireAccepted(request)
      const offered = request.headers.get(Remote.catalogHeader) ?? undefined
      const held = offered === undefined ? undefined : this.heldCatalogs.get(offered)
      if (held) accepted[Remote.catalogHeader] = offered!
      const [client, server] = Object.values(new WebSocketPair()) as [WebSocket, WebSocket]
      this.ctx.acceptWebSocket(server, [handTag])
      const executor = Remote.accept(
        server,
        this.handLimits(),
        held && { catalog_hash: offered!, definitions: held.definitions },
      )
      try {
        executor.sendFrame(Remote.handAccepted)
      } catch {}
      this.handSockets.set(server, executor)
      this.ctx.waitUntil(this.registerHand(scope, requested, executor, descriptor))
      return new Response(null, { headers: accepted, status: 101, webSocket: client })
    }

    private attachWatcher(
      scope: string,
      url: URL,
      request: Request,
      descriptor: SessionDescriptor,
    ): Response {
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket')
        return json({ error: 'socket requires WebSocket upgrade' }, 426)
      const after = Number(url.searchParams.get('after') ?? '0')
      if (!Number.isSafeInteger(after) || after < 0)
        return json({ error: 'invalid event cursor' }, 400)
      const live = url.searchParams.get('live') === '1'
      const [client, server] = Object.values(new WebSocketPair()) as [WebSocket, WebSocket]
      const watchId = crypto.randomUUID()
      const state: Watch = { cursor: after, ...(live ? { live: true } : {}), watch: watchId }
      this.ctx.acceptWebSocket(server, [watchTag])
      server.serializeAttachment(state)
      this.ensureTable('watch_sockets')
      this.ctx.storage.sql.exec(
        'INSERT INTO watch_sockets (id, scope, descriptor) VALUES (?, ?, ?)',
        watchId,
        scope,
        JSON.stringify(descriptor),
      )
      const wasWatched = this.isWatched()
      this.watchSockets.set(server, { descriptor, scope, state })
      if (!wasWatched) this.pushControl({ t: 'sb', watched: true })
      return new Response(null, {
        headers: Remote.bearerAccepted(request),
        status: 101,
        webSocket: client,
      })
    }

    private attachedHands(scope: string): Lease.AttachedHand[] {
      const scoped = this.hands.get(scope)
      if (!scoped) return []
      const list: Lease.AttachedHand[] = []
      for (const [hand, entry] of scoped) {
        if (entry.ready) list.push({ connection: entry.connection, hand })
      }
      return list
    }

    private dateKey(scope: string): string {
      return scope === ownerScope ? 'session_date' : `session_date:${scope}`
    }

    private deliver(socket: WebSocket, state: Watch, event: Contracts.LoggedEvent): void {
      if (event.seq <= state.cursor) return
      try {
        socket.send(JSON.stringify({ event, type: 'event' }))
        state.cursor = event.seq
      } catch {
        this.forgetWatcher(socket)
      }
    }

    private async destroy(): Promise<Response> {
      this.deleted = true
      this.pushControl({ deleted: true, t: 'sb' })
      this.notifyAllHandWaiters()
      const sockets = this.ctx.getWebSockets()
      const executors = new Set<HandExecutor>()
      for (const executor of this.handSockets.values()) executors.add(executor)
      for (const entry of this.connections.values()) executors.add(entry.executor)
      const closedSockets = new Set<WebSocket>()
      for (const executor of executors) {
        closedSockets.add(executor.socket)
        try {
          await executor.dispose('session deleted', 'session deleted')
        } catch {}
      }
      for (const socket of sockets) {
        if (closedSockets.has(socket)) continue
        try {
          socket.close(1000, 'session deleted')
        } catch {}
      }
      this.handSockets.clear()
      for (const waiters of this.handReplies.values()) {
        for (const wake of waiters) wake(null)
      }
      this.handReplies.clear()
      this.handRequested.clear()
      this.handUpdates.clear()
      this.watchSockets.clear()
      this.hands.clear()
      this.connections.clear()
      this.alarmAt = null
      await this.ctx.storage.deleteAlarm()
      await this.ctx.storage.deleteAll()
      this.metadata.reset()
      this.tables.clear()
      return json({ deleted: true })
    }

    private detachHand(scope: string, hand: string, connection: string): void {
      if (this.deleted) return
      const scoped = this.hands.get(scope)
      if (scoped?.get(hand)?.connection === connection) {
        scoped.delete(hand)
        this.bumpHandVersion()
      }
      this.connections.delete(connection)
      this.handAuthority.delete(connection)
      this.handChecks.delete(connection)
      if (this.tables.has('hand_sockets'))
        this.ctx.storage.sql.exec('DELETE FROM hand_sockets WHERE connection = ?', connection)
    }

    private bumpHandVersion(): void {
      if (this.deleted) return
      this.handVersion++
      this.metadata.set('hand_version', String(this.handVersion))
      this.pushControl({ hand_version: this.handVersion, t: 'sb' })
    }

    private notifyHandWaiters(scope: string, hand: string): void {
      const key = `${scope}\0${hand}`
      const waiters = this.handWaiters.get(key)
      if (!waiters) return
      this.handWaiters.delete(key)
      for (const wake of waiters) wake()
    }

    private notifyAllHandWaiters(): void {
      for (const waiters of this.handWaiters.values()) {
        for (const wake of waiters) wake()
      }
      this.handWaiters.clear()
      for (const cancel of this.handWaitCancels.values()) cancel()
      this.handWaitCancels.clear()
    }

    private resolveHand(
      scope: string,
      connection: string,
    ):
      | {
          connection: string
          entry: { executor: HandExecutor; hand: string; runtime?: string | undefined }
        }
      | undefined {
      const exact = this.connections.get(connection)
      if (exact) {
        const current = this.hands.get(scope)?.get(exact.hand)
        if (current && current.connection !== connection) {
          const replacement = this.connections.get(current.connection)
          if (replacement && replacement.executor.failure === undefined)
            return { connection: current.connection, entry: replacement }
        }
        if (exact.executor.failure === undefined) return { connection, entry: exact }
      }
      const hash = connection.lastIndexOf('#')
      const hand = hash > 0 ? connection.slice(0, hash) : connection
      const current = this.hands.get(scope)?.get(hand)
      if (!current) return undefined
      const entry = this.connections.get(current.connection)
      return entry && entry.executor.failure === undefined
        ? { connection: current.connection, entry }
        : undefined
    }

    private async waitForHand(
      scope: string,
      connection: string,
      epoch: number,
      id: number,
    ): Promise<
      | Lease.Stale
      | {
          connection: string
          entry: { executor: HandExecutor; hand: string; runtime?: string | undefined }
        }
      | null
    > {
      const immediate = this.resolveHand(scope, connection)
      if (immediate) return immediate
      const hash = connection.lastIndexOf('#')
      const hand = hash > 0 ? connection.slice(0, hash) : connection
      const key = `${scope}\0${hand}`
      const deadline = Date.now() + effectiveRemoteTimeoutMs
      const tickMs = Math.min(1_000, Math.max(50, Math.floor(effectiveRecoveryDelayMs / 2)))
      let cancelled = false
      let wakeNow: (() => void) | undefined
      const onCancel = () => {
        cancelled = true
        wakeNow?.()
      }
      this.handWaitCancels.set(id, onCancel)
      try {
        while (!this.deleted && !cancelled) {
          const currentEpoch = Lease.current(this.metadata)
          if (currentEpoch !== epoch) return { epoch: currentEpoch, kind: 'stale' }
          const resolved = this.resolveHand(scope, connection)
          if (resolved) return resolved
          const remaining = deadline - Date.now()
          if (remaining <= 0) return null
          this.touchLease(epoch)
          await new Promise<void>((resolve) => {
            let settled = false
            const done = () => {
              if (settled) return
              settled = true
              clearTimeout(timer)
              const set = this.handWaiters.get(key)
              if (set) {
                set.delete(done)
                if (set.size === 0) this.handWaiters.delete(key)
              }
              if (wakeNow === done) wakeNow = undefined
              resolve()
            }
            wakeNow = done
            let set = this.handWaiters.get(key)
            if (!set) this.handWaiters.set(key, (set = new Set()))
            set.add(done)
            const timer = setTimeout(done, Math.min(tickMs, remaining))
            if (cancelled || this.deleted || this.resolveHand(scope, connection)) done()
          })
        }
        return null
      } finally {
        if (this.handWaitCancels.get(id) === onCancel) this.handWaitCancels.delete(id)
      }
    }

    private ensureTable(name: OptionalTable): void {
      if (this.tables.has(name)) return
      for (const statement of optionalTables[name]) this.ctx.storage.sql.exec(statement)
      this.tables.add(name)
    }

    private forgetWatcher(socket: WebSocket): void {
      if (this.deleted) {
        this.watchSockets.delete(socket)
        return
      }
      const watcher = this.watchSockets.get(socket)
      if (!watcher) return
      this.watchSockets.delete(socket)
      if (this.tables.has('watch_sockets'))
        this.ctx.storage.sql.exec('DELETE FROM watch_sockets WHERE id = ?', watcher.state.watch)
      if (!this.isWatched()) this.pushControl({ t: 'sb', watched: false })
    }

    private hasPendingHandRequests(hand: string, runtime: string | undefined): boolean {
      if (!runtime) return false
      const prefix = `${hand}\0${runtime}\0`
      for (const key of this.handRequested.keys()) {
        if (key.startsWith(prefix)) return true
      }
      return false
    }

    private maxPendingHandDeadline(hand: string, runtime: string | undefined): number | undefined {
      if (!runtime) return undefined
      const prefix = `${hand}\0${runtime}\0`
      let latest: number | undefined
      for (const [key, tracked] of this.handRequested) {
        if (!key.startsWith(prefix)) continue
        if (latest === undefined || tracked.maxDeadline > latest) latest = tracked.maxDeadline
      }
      return latest
    }

    private expirePendingHandRequests(hand: string, runtime: string, now: number): void {
      const prefix = `${hand}\0${runtime}\0`
      const expired: { id: number; key: string }[] = []
      for (const [key, tracked] of this.handRequested) {
        if (key.startsWith(prefix) && now > tracked.maxDeadline) {
          const id = Number(key.slice(prefix.length))
          if (Number.isFinite(id)) expired.push({ id, key })
        }
      }
      if (expired.length === 0) return
      if (this.tables.has('hand_requests') && !this.deleted) {
        this.ctx.storage.transactionSync(() => {
          for (const item of expired) {
            this.ctx.storage.sql.exec(
              'DELETE FROM hand_requests WHERE hand = ? AND runtime = ? AND id = ? AND reply IS NULL',
              hand,
              runtime,
              item.id,
            )
          }
          if (this.tables.has('hand_updates')) {
            this.ctx.storage.sql.exec(
              'DELETE FROM hand_updates WHERE NOT EXISTS (SELECT 1 FROM hand_requests WHERE hand_requests.hand = hand_updates.hand AND hand_requests.runtime = hand_updates.runtime AND hand_requests.id = hand_updates.id)',
            )
          }
        })
      }
      for (const item of expired) {
        this.handRequested.delete(item.key)
        this.handUpdates.delete(item.key)
        const waiters = this.handReplies.get(item.key)
        if (waiters) {
          this.handReplies.delete(item.key)
          for (const wake of waiters) wake(null)
        }
      }
    }

    private async pollHandWithDeadline(
      executor: HandExecutor,
      hand: string,
      runtime: string | undefined,
      outgoing: Contracts.RemoteRequest,
      id: number,
      epoch: number,
    ): Promise<unknown> {
      const pending = executor.execute(outgoing, id)
      if (!runtime || !this.hasPendingHandRequests(hand, runtime)) return pending
      const tickMs = Math.min(1_000, Math.max(50, Math.floor(effectiveRecoveryDelayMs / 2)))
      let settled = false
      let timer: ReturnType<typeof setInterval> | undefined
      return new Promise((resolve, reject) => {
        const cleanup = () => {
          if (timer !== undefined) {
            clearInterval(timer)
            timer = undefined
          }
        }
        timer = setInterval(() => {
          if (settled) return
          if (this.deleted || Lease.current(this.metadata) !== epoch) {
            settled = true
            cleanup()
            executor.cancel(id)
            resolve({ closed: 'session deleted' })
            return
          }
          const latest = this.maxPendingHandDeadline(hand, runtime)
          if (latest === undefined) return
          const now = Date.now()
          if (now > latest) {
            settled = true
            cleanup()
            this.expirePendingHandRequests(hand, runtime, now)
            executor.cancel(id)
            resolve({ closed: 'hand request deadline elapsed' })
          }
        }, tickMs)
        pending.then(
          (value) => {
            if (settled) return
            settled = true
            cleanup()
            resolve(value)
          },
          (error) => {
            if (settled) return
            settled = true
            cleanup()
            reject(error)
          },
        )
      })
    }

    private handFrame(socket: WebSocket, message: string | ArrayBuffer): void {
      if (this.deleted) return
      const executor = this.handSockets.get(socket)
      if (!executor) return
      const wasFailed = executor.failure !== undefined
      executor.receive(message, (text) => this.recordHandReply(socket, text))
      if (!wasFailed && executor.failure !== undefined) {
        this.failPendingHandRequests(socket)
      }
    }

    private handLimits() {
      return {
        max_frame_bytes: remoteMaxFrameBytes,
        resumes: true,
        timeout_ms: effectiveRemoteTimeoutMs,
      }
    }

    private openReadAhead(scope: string): Lease.ReadAhead[] {
      if (!this.tables.has('open_reads')) return []
      const row = this.ctx.storage.sql
        .exec<{ reads: string }>('SELECT reads FROM open_reads WHERE scope = ?', scope)
        .toArray()[0]
      return row === undefined ? [] : Lease.openReadAhead(this.store, row.reads)
    }

    private learnOpenReads(scope: string, reads: Lease.OpenRead[]): void {
      const packed = Lease.packOpenReads(reads)
      if (packed === undefined) {
        if (this.tables.has('open_reads'))
          this.ctx.storage.sql.exec('DELETE FROM open_reads WHERE scope = ?', scope)
        return
      }
      this.ensureTable('open_reads')
      this.ctx.storage.sql.exec(
        'INSERT INTO open_reads (scope, reads) VALUES (?, ?) ON CONFLICT(scope) DO UPDATE SET reads = excluded.reads',
        scope,
        packed,
      )
    }

    private hasRows(table: string, scope?: string): boolean {
      if (!this.tables.has(table)) return false
      const sql = this.ctx.storage.sql
      const rows =
        scope === undefined
          ? sql.exec(`SELECT 1 FROM ${table} LIMIT 1`)
          : sql.exec(`SELECT 1 FROM ${table} WHERE scope = ? LIMIT 1`, scope)
      return !rows.raw().next().done
    }

    private indexHand(
      scope: string,
      hand: string,
      connection: string,
      executor: HandExecutor,
      ready: boolean,
    ): void {
      let scoped = this.hands.get(scope)
      if (!scoped) this.hands.set(scope, (scoped = new Map()))
      scoped.set(hand, { connection, executor, ready })
      this.connections.set(connection, { executor, hand, runtime: runtimeOf(executor.catalog) })
      this.bumpHandVersion()
      this.notifyHandWaiters(scope, hand)
      void executor.closed.then(() => this.detachHand(scope, hand, connection))
    }

    private isWatched(): boolean {
      return this.observesPublished || this.watchSockets.size > 0 || this.sseWatchers > 0
    }

    private lived(scope: string, events: Contracts.LoggedEvent[]): void {
      if (!events.length || this.deleted) return
      this.eventHub.live(events)
      for (const [socket, watcher] of this.watchSockets) {
        if (watcher.scope !== scope || !watcher.state.live) continue
        try {
          socket.send(JSON.stringify({ events, type: 'live' }))
        } catch {
          this.forgetWatcher(socket)
        }
      }
    }

    private pendingSteers(scope: string): Lease.PendingSteer[] {
      if (!this.tables.has('pending_steers')) return []
      return this.ctx.storage.sql
        .exec<{
          created_at: number
          id: number
          prompt: string
          request_id: string
          scope: string
        }>(
          'SELECT id, scope, request_id, prompt, created_at FROM pending_steers WHERE scope = ? ORDER BY id',
          scope,
        )
        .toArray()
        .map((row) => ({
          created_at: Number(row.created_at),
          id: Number(row.id),
          prompt: row.prompt,
          request_id: row.request_id,
          scope: row.scope,
        }))
    }

    private pendingTurns(scope: string): Lease.PendingTurn[] {
      if (!this.tables.has('pending_turns')) return []
      return this.ctx.storage.sql
        .exec<{ input: string; request_id: string; scope: string }>(
          'SELECT scope, request_id, input FROM pending_turns WHERE scope = ? ORDER BY created_at',
          scope,
        )
        .toArray()
    }

    private published(scope: string, events: Contracts.LoggedEvent[], bytes: number[]): void {
      if (!events.length || this.deleted) return
      this.counts.events_written += events.length
      if (scope === ownerScope) this.eventHub.publish(events, bytes)
      for (const [socket, watcher] of this.watchSockets) {
        if (watcher.scope !== scope) continue
        const before = watcher.state.cursor
        for (const event of events) this.deliver(socket, watcher.state, event)
        if (watcher.state.cursor !== before) socket.serializeAttachment(watcher.state)
      }
    }

    private recordHandReply(socket: WebSocket, text: string): void {
      if (this.deleted || !this.tables.has('hand_requests')) return
      if (!text.includes('"type":"update"') && !text.includes('"type":"reply"')) return
      const attachment = socket.deserializeAttachment() as { connection?: string } | null
      const identity = attachment?.connection
        ? this.connections.get(attachment.connection)
        : undefined
      if (!identity?.runtime) return
      let parsed: { id?: unknown; type?: unknown; update?: unknown }
      try {
        parsed = JSON.parse(text) as { id?: unknown; type?: unknown; update?: unknown }
      } catch {
        return
      }
      if (typeof parsed.id !== 'number') return
      const key = handRequestKey(identity.hand, identity.runtime, parsed.id)
      if (parsed.type === 'update') {
        const extension = updateExtension(parsed.update)
        const tracked = this.handRequested.get(key)
        if (extension.extendMs !== undefined && tracked !== undefined) {
          this.ensureHandRequestCeilingColumn()
          const candidate = Math.min(
            Date.now() + effectiveRemoteTimeoutMs + extension.extendMs,
            tracked.maxDeadline,
          )
          if (candidate > tracked.deadline) {
            tracked.deadline = candidate
            this.ctx.storage.sql.exec(
              'UPDATE hand_requests SET deadline = MAX(deadline, ?), max_deadline = COALESCE(max_deadline, ?) WHERE hand = ? AND runtime = ? AND id = ?',
              candidate,
              tracked.maxDeadline,
              identity.hand,
              identity.runtime,
              parsed.id,
            )
          }
        }
        if (extension.awaitOnly) return
        const entry = this.handUpdates.get(key)
        if (!entry || entry.overflowed) return
        const max = 16 * this.handLimits().max_frame_bytes
        if (entry.bytes + text.length > max) {
          entry.bytes = max
          entry.frames = []
          entry.overflowed = true
        } else {
          entry.bytes += text.length
          entry.frames.push(text)
        }
        return
      }
      if (parsed.type === 'reply') {
        const entry = this.handUpdates.get(key)
        const updates = entry?.frames ?? []
        const incomplete = entry?.overflowed === true && text.includes('"delivered":true')
        this.handUpdates.delete(key)
        if (!incomplete && this.handRequested.delete(key)) {
          this.ctx.storage.transactionSync(() => {
            this.ctx.storage.sql.exec(
              'UPDATE hand_requests SET reply = ?, replied = ? WHERE hand = ? AND runtime = ? AND id = ?',
              text,
              Date.now(),
              identity.hand,
              identity.runtime!,
              parsed.id as number,
            )
            if (updates.length > 0 && text.includes('"delivered":true')) {
              this.ensureTable('hand_updates')
              for (let seq = 0; seq < updates.length; seq++) {
                this.ctx.storage.sql.exec(
                  'INSERT OR REPLACE INTO hand_updates (hand, runtime, id, seq, frame) VALUES (?, ?, ?, ?, ?)',
                  identity.hand,
                  identity.runtime!,
                  parsed.id as number,
                  seq,
                  updates[seq]!,
                )
              }
            }
          })
        }
        if (!incomplete) {
          const completed =
            updates.length > 0 && text.includes('"delivered":true')
              ? Replies.complete(text, updates)
              : text
          const waiters = this.handReplies.get(key)
          if (waiters) {
            this.handReplies.delete(key)
            for (const waiter of waiters) waiter(completed)
          }
        }
      }
    }

    private recordHandRequests(
      scope: string,
      connection: string,
      request: Contracts.RemoteRequest,
    ): void {
      const identity =
        this.resolveHand(scope, connection)?.entry ?? this.connections.get(connection)
      if (!identity?.runtime) return
      const refused = new Set(request.refused ?? [])
      const now = Date.now()
      const timeout = effectiveRemoteTimeoutMs
      const rows: {
        call_id: string
        deadline: number
        id: number
        max_deadline: number
        session_id: string
      }[] = []
      for (const [index, frame] of (request.frames ?? []).entries()) {
        if (refused.has(index) || !frame.includes('"type":"request"')) continue
        let parsed: { id?: unknown; operation?: Record<string, unknown>; type?: unknown }
        try {
          parsed = JSON.parse(frame) as {
            id?: unknown
            operation?: Record<string, unknown>
            type?: unknown
          }
        } catch {
          continue
        }
        const entry = parsed.operation ? Object.entries(parsed.operation)[0] : undefined
        if (!entry) continue
        const [kind, operation] = entry
        const context = (
          operation as { context?: { call_id?: unknown; session_id?: unknown } } | undefined
        )?.context
        if (
          parsed.type !== 'request' ||
          typeof parsed.id !== 'number' ||
          typeof context?.session_id !== 'string' ||
          typeof context.call_id !== 'string'
        )
          continue
        const deadline = now + timeout + requestedYield({ kind, operation })
        rows.push({
          call_id: context.call_id,
          deadline,
          id: parsed.id,
          max_deadline: deadline + effectiveMaxHandDeadlineExtendMs,
          session_id: context.session_id,
        })
      }
      const prune = now - this.handRequestsPruned >= timeout
      if (!rows.length && !prune) return
      this.ctx.storage.transactionSync(() => {
        this.ensureTable('hand_requests')
        this.ensureHandRequestCeilingColumn()
        this.ensureTable('hand_updates')
        for (const row of rows)
          this.ctx.storage.sql.exec(
            'INSERT OR REPLACE INTO hand_requests (hand, runtime, id, scope, session_id, call_id, deadline, max_deadline) VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
            identity.hand,
            identity.runtime!,
            row.id,
            scope,
            row.session_id,
            row.call_id,
            row.deadline,
            row.max_deadline,
          )
        if (!prune) return
        this.ctx.storage.sql.exec(
          'DELETE FROM hand_requests WHERE replied < ? OR deadline < ?',
          now - timeout,
          now - timeout,
        )
        this.ctx.storage.sql.exec(
          'DELETE FROM hand_updates WHERE NOT EXISTS (SELECT 1 FROM hand_requests WHERE hand_requests.hand = hand_updates.hand AND hand_requests.runtime = hand_updates.runtime AND hand_requests.id = hand_updates.id)',
        )
      })
      for (const row of rows) {
        const key = handRequestKey(identity.hand, identity.runtime, row.id)
        this.handRequested.set(key, { deadline: row.deadline, maxDeadline: row.max_deadline })
        this.handUpdates.set(key, { bytes: 0, frames: [], overflowed: false })
      }
      if (prune) this.handRequestsPruned = now
    }

    private async registerHand(
      scope: string,
      requested: string | undefined,
      executor: HandExecutor,
      descriptor: SessionDescriptor,
    ): Promise<void> {
      try {
        await executor.ready()
      } catch {
        this.handSockets.delete(executor.socket)
        return
      }
      if (this.deleted) {
        this.handSockets.delete(executor.socket)
        await executor.dispose('session deleted', 'session deleted').catch(() => undefined)
        return
      }
      const hand = requested ?? advertisedNameOf(executor.catalog)
      if (!hand || !handName(hand)) {
        this.handSockets.delete(executor.socket)
        executor.refuse(invalidHand)
        return
      }
      const runtimeId = runtimeOf(executor.catalog)
      const resumed = this.hands.get(scope)?.get(hand)
      if (
        resumed &&
        runtimeId !== undefined &&
        resumed.executor.failure === undefined &&
        runtimeOf(resumed.executor.catalog) === runtimeId
      ) {
        const earlier = resumed.executor.socket
        if (resumed.executor.rebind(executor.socket, executor.catalog!, executor.wire)) {
          this.handSockets.delete(earlier)
          this.handSockets.set(executor.socket, resumed.executor)
          executor.socket.serializeAttachment({ connection: resumed.connection })
          this.handAuthority.set(resumed.connection, descriptor)
          this.ctx.storage.sql.exec(
            'UPDATE hand_sockets SET descriptor = ? WHERE connection = ?',
            JSON.stringify(descriptor),
            resumed.connection,
          )
          if (earlier !== executor.socket) {
            try {
              earlier.close(1000, 'the hand reconnected')
            } catch {}
          }
          this.resumeHandRequests(scope, hand, resumed.executor)
          this.notifyHandWaiters(scope, hand)
          return
        }
      }
      const connection = `${hand}#${crypto.randomUUID()}`
      this.ensureTable('hand_sockets')
      this.ctx.storage.sql.exec(
        'INSERT INTO hand_sockets (connection, scope, hand, catalog, descriptor) VALUES (?, ?, ?, ?, ?)',
        connection,
        scope,
        hand,
        executor.catalog!,
        JSON.stringify(descriptor),
      )
      this.handAuthority.set(connection, descriptor)
      executor.socket.serializeAttachment({ connection })
      const previous = this.hands.get(scope)?.get(hand)
      this.indexHand(scope, hand, connection, executor, true)
      this.resumeHandRequests(scope, hand, executor)
      if (previous) {
        const previousRuntime = runtimeOf(previous.executor.catalog)
        if (previousRuntime && runtimeId && previousRuntime !== runtimeId)
          previous.executor.refuse(handReplaced)
        else await previous.executor.dispose()
      }
    }

    private ensureHandRequestCeilingColumn(): void {
      if (!this.tables.has('hand_requests') || this.handRequestCeilingReady) return
      const columns = this.ctx.storage.sql
        .exec<{ name: string }>('PRAGMA table_info(hand_requests)')
        .toArray()
      if (!columns.some((column) => column.name === 'max_deadline')) {
        this.ctx.storage.sql.exec('ALTER TABLE hand_requests ADD COLUMN max_deadline INTEGER')
      }
      this.handRequestCeilingReady = true
    }

    private failPendingHandRequests(socket: WebSocket): void {
      if (this.deleted || !this.tables.has('hand_requests')) return
      const attachment = socket.deserializeAttachment() as { connection?: string } | null
      const identity = attachment?.connection
        ? this.connections.get(attachment.connection)
        : undefined
      if (!identity?.runtime) return
      const rows = this.ctx.storage.sql
        .exec<{ id: number }>(
          'SELECT id FROM hand_requests WHERE hand = ? AND runtime = ? AND reply IS NULL',
          identity.hand,
          identity.runtime,
        )
        .toArray()
      if (rows.length === 0) return
      this.ctx.storage.transactionSync(() => {
        this.ctx.storage.sql.exec(
          'DELETE FROM hand_requests WHERE hand = ? AND runtime = ? AND reply IS NULL',
          identity.hand,
          identity.runtime!,
        )
        if (this.tables.has('hand_updates')) {
          this.ctx.storage.sql.exec(
            'DELETE FROM hand_updates WHERE NOT EXISTS (SELECT 1 FROM hand_requests WHERE hand_requests.hand = hand_updates.hand AND hand_requests.runtime = hand_updates.runtime AND hand_requests.id = hand_updates.id)',
          )
        }
      })
      for (const row of rows) {
        const key = handRequestKey(identity.hand, identity.runtime, row.id)
        this.handRequested.delete(key)
        this.handUpdates.delete(key)
        const waiters = this.handReplies.get(key)
        if (waiters) {
          this.handReplies.delete(key)
          for (const wake of waiters) wake(null)
        }
      }
    }

    private restoreHandRequests(): void {
      if (!this.tables.has('hand_requests')) return
      this.ensureHandRequestCeilingColumn()
      for (const row of this.ctx.storage.sql
        .exec<{
          deadline: number
          hand: string
          id: number
          max_deadline: number | null
          runtime: string
        }>(
          'SELECT hand, runtime, id, deadline, max_deadline FROM hand_requests WHERE reply IS NULL',
        )
        .toArray()) {
        const key = handRequestKey(row.hand, row.runtime, row.id)
        const maxDeadline = row.max_deadline ?? row.deadline + effectiveMaxHandDeadlineExtendMs
        this.handRequested.set(key, { deadline: row.deadline, maxDeadline })
        this.handUpdates.set(key, { bytes: 0, frames: [], overflowed: false })
      }
    }

    private resumeHandRequests(scope: string, hand: string, executor: HandExecutor): void {
      if (!this.tables.has('hand_requests')) return
      const runtime = runtimeOf(executor.catalog)
      this.ctx.storage.sql.exec(
        'DELETE FROM hand_requests WHERE scope = ? AND hand = ? AND runtime != ?',
        scope,
        hand,
        runtime ?? '',
      )
      const pending = this.pendingHandRequestIds(scope, hand, executor)
      if (!pending.length) return
      try {
        executor.sendFrame(JSON.stringify({ pending, type: 'resume' }))
      } catch {}
    }

    private pendingHandRequestIds(scope: string, hand: string, executor: HandExecutor): number[] {
      if (!this.tables.has('hand_requests')) return []
      const runtime = runtimeOf(executor.catalog)
      if (!runtime) return []
      return this.ctx.storage.sql
        .exec<{ id: number }>(
          'SELECT id FROM hand_requests WHERE scope = ? AND hand = ? AND runtime = ? AND reply IS NULL',
          scope,
          hand,
          runtime,
        )
        .toArray()
        .map((row) => row.id)
    }

    private mergePendingResumeFrames(
      request: Lease.HandExecuteRequest['request'],
      scope: string,
      hand: string,
      executor: HandExecutor,
    ): Lease.HandExecuteRequest['request'] {
      if (request.op !== 'remote_send' || !Array.isArray(request.frames)) return request
      let pending: number[] | undefined
      let changed = false
      const frames = request.frames.map((frame: string) => {
        if (typeof frame !== 'string' || !frame.includes('"resume"')) return frame
        try {
          const parsed = JSON.parse(frame) as { pending?: unknown; type?: unknown }
          if (parsed.type !== 'resume' || !Array.isArray(parsed.pending)) return frame
          pending ??= this.pendingHandRequestIds(scope, hand, executor)
          if (pending.length === 0) return frame
          const merged = new Set<number>()
          for (const id of parsed.pending) if (typeof id === 'number') merged.add(id)
          for (const id of pending) merged.add(id)
          if (merged.size === parsed.pending.length) return frame
          changed = true
          return JSON.stringify({ ...parsed, pending: [...merged] })
        } catch {
          return frame
        }
      })
      return changed ? { ...request, frames } : request
    }

    private restoreHands(): void {
      if (!this.tables.has('hand_sockets')) return
      const rows = new Map(
        this.ctx.storage.sql
          .exec<{
            catalog: string
            connection: string
            descriptor: string
            hand: string
            scope: string
          }>('SELECT connection, scope, hand, catalog, descriptor FROM hand_sockets')
          .toArray()
          .map((row) => [row.connection, row]),
      )
      const live = new Set<string>()
      for (const socket of this.ctx.getWebSockets(handTag)) {
        const attachment = socket.deserializeAttachment() as { connection?: string } | null
        const row = attachment?.connection ? rows.get(attachment.connection) : undefined
        if (!row) {
          try {
            socket.close(1011, 'hand registration was lost')
          } catch {}
          continue
        }
        // Stateful zstd-stream encoder/decoder windows do not survive DO hibernation.
        // Close the hibernated socket with 1012 (Service Restart) so the hand reconnects
        // immediately with a fresh zstd-stream (and 0-byte catalog when held).
        try {
          socket.close(1012, 'hand wire stream reset after hibernation')
        } catch {}
        if (runtimeOf(row.catalog) === undefined) continue
        live.add(row.connection)
        const executor = Remote.restore(socket, {
          catalog: row.catalog,
          policy: this.handLimits(),
        })
        executor.park('hand wire stream reset after hibernation')
        if (row.descriptor) {
          try {
            this.handAuthority.set(row.connection, JSON.parse(row.descriptor) as SessionDescriptor)
          } catch {}
        }
        this.indexHand(row.scope, row.hand, row.connection, executor, true)
      }
      let purged = false
      for (const connection of rows.keys()) {
        if (!live.has(connection)) {
          this.ctx.storage.sql.exec('DELETE FROM hand_sockets WHERE connection = ?', connection)
          purged = true
        }
      }
      if (purged) this.bumpHandVersion()
    }

    private restoreWatchers(): void {
      if (!this.tables.has('watch_sockets')) return
      const rows = new Map(
        this.ctx.storage.sql
          .exec<{ descriptor: string; id: string; scope: string }>(
            'SELECT id, scope, descriptor FROM watch_sockets',
          )
          .toArray()
          .map((row) => [row.id, row]),
      )
      const live = new Set<string>()
      for (const socket of this.ctx.getWebSockets(watchTag)) {
        const state = socket.deserializeAttachment() as Watch | null
        const row = state?.watch ? rows.get(state.watch) : undefined
        if (!state || !row) {
          try {
            socket.close(1011, 'watch registration was lost')
          } catch {}
          continue
        }
        live.add(row.id)
        try {
          const descriptor = JSON.parse(row.descriptor) as SessionDescriptor
          this.watchSockets.set(socket, { descriptor, scope: row.scope, state })
        } catch {
          try {
            socket.close(1011, 'watch registration was corrupted')
          } catch {}
        }
      }
      for (const id of rows.keys()) {
        if (!live.has(id)) this.ctx.storage.sql.exec('DELETE FROM watch_sockets WHERE id = ?', id)
      }
    }

    private async serve(request: Request): Promise<Response> {
      const url = new URL(request.url)
      const parts = url.pathname.split('/')
      if (parts[2] === 'prestart' && request.method === 'POST') {
        this.metadata.set('prestarted', '1')
        return new Response(null, { status: 204 })
      }
      if (parts[2] === 'delete' && request.method === 'POST') return this.destroy()
      if (this.deleted) return json({ error: 'session deleted' }, 410)
      if (parts[2] === 'control' && request.method === 'GET')
        return this.attachControl(url, request)

      const header = request.headers.get('x-nanocode-descriptor')
      if (!header) return json({ error: 'missing session descriptor' }, 400)
      const descriptor = JSON.parse(header) as SessionDescriptor
      if (descriptor.hand_token !== undefined) {
        const expected = this.metadata.get('hand_token')
        if (!expected) return Relay.refuse(request, { reason: 'unauthorized', status: 401 })
        const actualBytes = encoder.encode(descriptor.hand_token)
        const expectedBytes = encoder.encode(expected)
        if (
          actualBytes.byteLength !== expectedBytes.byteLength ||
          !(
            crypto.subtle as unknown as {
              timingSafeEqual(a: Uint8Array, b: Uint8Array): boolean
            }
          ).timingSafeEqual(actualBytes, expectedBytes)
        )
          return Relay.refuse(request, { reason: 'unauthorized', status: 401 })
      }

      const scope = ownerScope
      if (parts[2] === 'metrics' && request.method === 'GET') {
        return json({
          alarm_at: await this.ctx.storage.getAlarm(),
          attached_hands: this.attachedHands(scope).length,
          checkpoints: this.checkpoints.metrics,
          counts: this.counts,
          database_bytes: this.ctx.storage.sql.databaseSize,
          log: this.checkpoints.log,
          mode: 'worker-runner',
          object_id: this.ctx.id.toString(),
          resident_runtimes: 0,
          runner_epoch: Lease.current(this.metadata),
          watched: this.isWatched(),
        })
      }

      if (parts[2] === 'blobs' && parts.length === 4 && request.method === 'GET') {
        const bytes = this.blobs.get(decodeURIComponent(parts[3]!))
        if (bytes === null) return json({ error: 'blob not found' }, 404)
        return new Response(bytes as Uint8Array<ArrayBuffer>, {
          headers: {
            'cache-control': 'private, max-age=31536000, immutable',
            'content-type': 'application/octet-stream',
          },
        })
      }

      if (parts[2] === 'socket') return this.attachWatcher(scope, url, request, descriptor)

      if (parts[2] === 'events' && request.method === 'GET') {
        const after = Math.max(
          Number(url.searchParams.get('after') ?? '0'),
          Number(request.headers.get('last-event-id') ?? '0'),
        )
        const keepalive = eventStreamKeepaliveMs
        const live = url.searchParams.get('live') === '1'
        this.sseWatchers++
        const response = this.eventHub.stream(
          after,
          keepalive,
          async (cursor) =>
            this.eventHub.recent(cursor) ?? { events: [], has_more: false, next_cursor: cursor },
          undefined,
          { live, signal: request.signal },
        )
        if (!response.body) {
          this.sseWatchers = Math.max(0, this.sseWatchers - 1)
          return response
        }
        const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>()
        void response.body
          .pipeTo(writable, { signal: request.signal })
          .catch(() => undefined)
          .finally(() => {
            this.sseWatchers = Math.max(0, this.sseWatchers - 1)
          })
        return new Response(readable, { headers: response.headers, status: response.status })
      }

      if (parts[2] === 'hands') {
        if (request.method === 'POST' && parts.length === 3) {
          if (descriptor.read_only) return json({ error: 'session access is read-only' }, 403)
          const secret = HandToken.secret()
          this.metadata.set('hand_token', secret)
          return json({ token: HandToken.encode({ account: descriptor.account_id, secret }) })
        }
        if (request.method === 'GET' && parts.length === 3 && !request.headers.get('upgrade')) {
          return json({
            hands: this.attachedHands(scope).map((entry) => ({
              connection: entry.connection,
              name: entry.hand,
            })),
            tools_only: options.hands === 'attached',
          })
        }
        const requested = parts[3] === undefined ? undefined : decodeURIComponent(parts[3])
        return this.attachHand(scope, requested, request, descriptor)
      }

      if (parts[2] === 'crash' && options.chaos && request.method === 'POST') {
        const after = Number(
          ((await request.json().catch(() => null)) as { after_ms?: unknown } | null)?.after_ms ??
            0,
        )
        if (!Number.isSafeInteger(after) || after < 0)
          return json({ error: 'after_ms must be a nonnegative integer' }, 400)
        this.crash = after
        return json({ armed: true, after_ms: after })
      }

      return json({ error: 'route not found' }, 404)
    }

    private sessionId(scope: string): string {
      const key = this.sessionKey(scope)
      const existing = this.metadata.get(key)
      if (existing) return existing
      const created = uuidv7()
      this.metadata.insert(key, created)
      this.metadata.insert(this.dateKey(scope), new Date().toISOString().slice(0, 10))
      return created
    }

    private sessionKey(scope: string): string {
      return scope === ownerScope ? 'session_id' : `session_id:${scope}`
    }

    private sideband(scope: string): Lease.Sideband {
      return {
        cancelled: [...this.cancelled],
        hand_version: this.handVersion,
        pending_steers: this.pendingSteers(scope),
        watched: this.isWatched(),
      }
    }

    private async watcherMessage(socket: WebSocket, message: string | ArrayBuffer): Promise<void> {
      const watcher = this.watchSockets.get(socket)
      if (!watcher) {
        try {
          socket.close(1011, 'watch registration was lost')
        } catch {}
        return
      }
      if (!(await this.allowed(watcher.descriptor))) {
        try {
          socket.close(1008, 'session access revoked')
        } catch {}
        this.forgetWatcher(socket)
        return
      }
      let input: Record<string, unknown>
      try {
        input = JSON.parse(
          typeof message === 'string' ? message : decoder.decode(message),
        ) as Record<string, unknown>
      } catch {
        socket.send(JSON.stringify({ error: 'messages must be JSON', type: 'error' }))
        return
      }
      const call = {
        account: watcher.descriptor.account_id,
        descriptor: watcher.descriptor,
        name: watcher.descriptor.session_name,
        object: this.ctx.id.toString(),
        scope: watcher.scope,
      }
      const params: AppRunner.SessionParams = {
        account: call.account,
        descriptor: call.descriptor,
        name: call.name,
        scope: call.scope,
        stub: this,
      }
      if (input.type === 'turn') {
        const turn: Record<string, unknown> = { ...input }
        delete turn.type
        const response = remoteRunner
          ? await runner.handleTurn(
              new Request('https://session.internal/internal/turns', {
                body: JSON.stringify(turn),
                headers: { 'content-type': 'application/json' },
                method: 'POST',
              }),
              this.env,
              undefined,
              params,
            )
          : await this.dispatchSelf('watch-rpc', { action: 'turn', call, payload: turn })
        socket.send(
          JSON.stringify({
            body: await response.json(),
            request_id: turn.request_id,
            status: response.status,
            type: 'turn',
          }),
        )
      } else if (input.type === 'cancel' && typeof input.request_id === 'string') {
        const response = remoteRunner
          ? await runner.handleCancel(input.request_id, this.env, params)
          : await this.dispatchSelf('watch-rpc', {
              action: 'cancel',
              call,
              payload: input.request_id,
            })
        socket.send(
          JSON.stringify({
            body: await response.json(),
            request_id: input.request_id,
            status: response.status,
            type: 'cancel',
          }),
        )
      } else if (input.type === 'warm') {
        const response = remoteRunner
          ? await runner.handleWarm(
              new Request('https://session.internal/internal/warm', {
                body: '{}',
                headers: { 'content-type': 'application/json' },
                method: 'POST',
              }),
              this.env,
              params,
            )
          : await this.dispatchSelf('watch-rpc', { action: 'warm', call })
        await response.body?.cancel()
        socket.send(JSON.stringify({ type: 'warm', warmed: response.ok }))
      } else {
        socket.send(JSON.stringify({ error: 'unknown message type', type: 'error' }))
      }
    }
  }

  async function fetch(request: Request, env: E, ctx?: ExecutionContext): Promise<Response> {
    const started = performance.now()
    const url = new URL(request.url)
    const planned = await plans?.routes(request, env as E & Plans.Env)
    if (planned) return planned

    const selfRoute =
      request.method === 'POST'
        ? /^\/sessions\/([^/]+)\/(recover|watch-rpc)$/.exec(url.pathname)
        : null
    if (selfRoute) {
      const ticket = request.headers.get('x-nanocode-self-ticket')
      if (!ticket) return json({ error: 'forbidden' }, 403)
      let body: { object?: unknown }
      try {
        body = (await request.json()) as { object?: unknown }
      } catch {
        return json({ error: 'invalid json' }, 400)
      }
      if (typeof body.object !== 'string' || !body.object)
        return json({ error: 'missing object id' }, 400)
      const stub = env.SESSIONS.get(
        env.SESSIONS.idFromString(body.object),
      ) as unknown as AppRunner.AgentSessionStub
      const claimed = await stub.claimSelfTicket(ticket)
      if (!claimed) return json({ error: 'forbidden' }, 403)
      const kind = selfRoute[2]
      const params: AppRunner.SessionParams = {
        account: claimed.call.account,
        descriptor: claimed.call.descriptor,
        name: claimed.call.name,
        scope: claimed.call.scope,
        stub,
      }
      if (kind === 'recover') {
        if (claimed.action !== 'recover') return json({ error: 'forbidden' }, 403)
        const admitted = runner.admitRecover
          ? await runner.admitRecover(params)
          : { admitted: true as const }
        if (!admitted.admitted) {
          return new Response(
            JSON.stringify({
              dispatched: false,
              error: 'worker isolate at memory capacity; retry',
              retryable: true,
              state: 'busy',
            }),
            {
              headers: {
                'content-type': 'application/json; charset=utf-8',
                'retry-after': '1',
              },
              status: 503,
            },
          )
        }
        const sliceAbort = new AbortController()
        let workDone = false
        const abortSlice = (reason: string) => {
          if (workDone || sliceAbort.signal.aborted) return
          sliceAbort.abort(new Error(reason))
        }
        const workerHardCap =
          recoverHardCapMs === undefined
            ? undefined
            : setTimeout(() => abortSlice('recover worker hard cap'), recoverHardCapMs)
        const work = async (): Promise<'busy' | 'done' | 'failed'> => {
          let state: 'busy' | 'done' | 'failed' = 'done'
          try {
            state = await runner.resumeSession(
              env,
              params,
              {},
              {
                maxDurationMs: recoverSliceMs,
                reservation: admitted.reservation,
                signal: sliceAbort.signal,
              },
            )
            if (sliceAbort.signal.aborted) {
              await stub.armRecoveryAlarm({ delay_ms: 250, handoff: true }).catch(() => undefined)
              state = 'busy'
            } else if (state === 'busy') {
              await stub
                .armRecoveryAlarm({ delay_ms: effectiveRecoveryDelayMs, handoff: true })
                .catch(() => undefined)
            } else if (state === 'failed') {
              await stub
                .armRecoveryAlarm({ delay_ms: effectiveRecoveryDelayMs })
                .catch(() => undefined)
            } else if (typeof claimed.alarm_at === 'number') {
              await stub
                .clearRecoveryAlarm({ expected_alarm_at: claimed.alarm_at })
                .catch(() => undefined)
            }
          } catch {
            state = 'failed'
            await stub
              .armRecoveryAlarm({ delay_ms: effectiveRecoveryDelayMs })
              .catch(() => undefined)
          } finally {
            workDone = true
            if (workerHardCap !== undefined) clearTimeout(workerHardCap)
            admitted.reservation?.release()
            if (state === 'failed' || sliceAbort.signal.aborted)
              await runner.evict(claimed.call.account, claimed.call.name)
          }
          return state
        }
        const stream = new ReadableStream<Uint8Array>({
          cancel() {
            abortSlice('recover response cancelled')
          },
          async start(controller) {
            controller.enqueue(new TextEncoder().encode('\n'))
            try {
              const state = await work()
              if (sliceAbort.signal.aborted) {
                controller.close()
                return
              }
              controller.enqueue(
                new TextEncoder().encode(
                  JSON.stringify({
                    ...(state === 'busy' ? { busy_active: true } : {}),
                    dispatched: true,
                    state,
                  }),
                ),
              )
              controller.close()
            } catch (error) {
              controller.error(error)
            }
          },
        })
        return new Response(stream, {
          headers: { 'content-type': 'application/json; charset=utf-8' },
        })
      }
      if (claimed.action === 'turn') {
        return runner.handleTurn(
          new Request('https://session.internal/internal/turns', {
            body: JSON.stringify(claimed.payload ?? {}),
            headers: { 'content-type': 'application/json' },
            method: 'POST',
          }),
          env,
          undefined,
          params,
        )
      }
      if (claimed.action === 'cancel' && typeof claimed.payload === 'string') {
        return runner.handleCancel(claimed.payload, env, params)
      }
      if (claimed.action === 'warm') {
        return runner.handleWarm(
          new Request('https://session.internal/internal/warm', {
            body: '{}',
            headers: { 'content-type': 'application/json' },
            method: 'POST',
          }),
          env,
          params,
        )
      }
      return json({ error: 'forbidden' }, 403)
    }

    const minted = HandToken.pattern.exec(Remote.bearerToken(request) ?? '')
    const handing =
      minted && /^\/sessions\/[^/]+\/hands(?:\/[^/]+)?$/.test(url.pathname) ? minted : null
    const principal = handing
      ? HandToken.account(handing[1]!)
      : await options.authenticate(request, env)
    if (!principal) return Relay.refuse(request, { reason: 'unauthorized', status: 401 })

    const account = typeof principal === 'string' ? principal : principal.account
    const claude = env.CLAUDE_MODEL ?? 'claude-opus-5-5'
    if (url.pathname === '/health')
      return json({
        mode: 'worker-runner',
        model: claude,
        models: { claude, codex: 'gpt-6.1-sol' },
        ok: true,
      })

    const head = request.method === 'HEAD'
    if (url.pathname === '/metrics' && (request.method === 'GET' || head))
      return egress(env).fetch(
        new Request(
          url.searchParams.get('probe') === 'codex'
            ? 'https://egress.internal/probe/codex'
            : 'https://egress.internal/metrics',
        ),
      )

    const files = /^\/sessions\/([^/]+)\/files(\/.*)?$/.exec(url.pathname)
    const match = files
      ? undefined
      : /^\/sessions\/([^/]+)(?:\/(turns|events|metrics|socket|hands|crash|warm|subagents|side_question|blobs)(?:\/([^/]+)(?:\/(budget|cancel|close|events|interrupt|messages|side_question))?)?)?$/.exec(
          url.pathname,
        )
    const routed = (() => {
      if (files) return true
      if (!match) return false
      const route = match[2]
      const item = match[3]
      const action = match[4]
      if (route === 'subagents') return action !== 'cancel'
      if (action !== undefined) return route === 'turns' && action === 'cancel'
      return item === undefined || route === 'turns' || route === 'hands' || route === 'blobs'
    })()
    if (!routed) return json({ error: 'route not found' }, 404)

    let name: string
    try {
      name = decodeURIComponent((files ?? match)![1]!)
    } catch {
      return json({ error: 'invalid session encoding' }, 400)
    }
    if (!name || name.includes('\0')) return json({ error: 'invalid session name' }, 400)
    if (Number(request.headers.get('content-length') ?? 0) > valueLimit)
      return json({ error: tooLarge }, 413)

    const subscription = false
    const caller = typeof principal === 'object' ? principal : undefined
    const descriptor: SessionDescriptor = {
      account_id: account,
      codex_subscription: subscription,
      ...(typeof caller?.expires_at === 'number' ? { expires_at: caller.expires_at } : {}),
      ...(caller?.grant !== undefined ? { grant: caller.grant } : {}),
      ...(handing ? { hand_token: handing[2]! } : {}),
      ...(caller?.read_only ? { read_only: true } : {}),
      ...(caller?.recorded ? { recorded: true } : {}),
      session_id: '',
      session_name: name,
      subscription,
    }

    const route = match?.[2]
    const item = match?.[3] === undefined ? undefined : decodeURIComponent(match[3])
    const action = match?.[4]

    if (
      files ||
      route === 'turns' ||
      route === 'warm' ||
      route === 'events' ||
      route === 'side_question' ||
      route === 'subagents'
    ) {
      const stub = sessionObject(env, { account, name }) as unknown as AppRunner.AgentSessionStub
      const params: AppRunner.SessionParams = {
        account,
        descriptor,
        name,
        scope: ownerScope,
        stub,
      }
      try {
        if (files) return await runner.handleFiles(request, env, params, files[2] ?? '')
        if (route === 'turns') {
          if (action === 'cancel' && item !== undefined)
            return await runner.handleCancel(item, env, params)
          if (item !== undefined && request.method === 'GET')
            return await runner.handleReadTurn(item, env, ctx, params)
          return await runner.handleTurn(request, env, ctx, params)
        }
        if (route === 'warm') return await runner.handleWarm(request, env, params)
        if (route === 'events') {
          if (
            url.searchParams.get('live') === '1' &&
            request.headers.get('accept')?.includes('text/event-stream')
          ) {
            const headers = new Headers(request.headers)
            headers.delete('authorization')
            headers.set('x-nanocode-descriptor', headerJson(descriptor))
            const target = new URL(request.url)
            target.pathname = '/internal/events'
            return await stub.fetch(
              new Request(target, { headers, method: 'GET', signal: request.signal }),
            )
          }
          return await runner.handleEvents(request, env, params)
        }
        if (route === 'side_question') return await runner.handleSideQuestion(request, env, params)
        if (route === 'subagents')
          return await runner.handleSubagents(request, env, ctx, params, item, action)
      } catch (error) {
        if (error instanceof IsolateMemory.CapacityError) {
          return new Response(
            JSON.stringify({
              error: error.message,
              retryable: true,
            }),
            {
              headers: {
                'content-type': 'application/json; charset=utf-8',
                'retry-after': '1',
              },
              status: 503,
            },
          )
        }
        throw error
      }
    }

    let path = `/internal/${route ?? 'metrics'}`
    if (action) path += `/${match![3]}/${action}`
    else if (match?.[3]) path += `/${match[3]}`

    const headers = new Headers(request.headers)
    headers.delete('authorization')
    if (head) headers.delete('upgrade')
    headers.set('x-nanocode-descriptor', headerJson(descriptor))
    const target = new URL(request.url)
    target.pathname = path

    const resolving = performance.now()
    const session = sessionObject(env, { account, name })
    const resolved = performance.now() - resolving
    const response = await session.fetch(
      new Request(target, {
        body: head ? null : request.body,
        headers,
        method: head ? 'GET' : request.method,
        redirect: 'manual',
      }),
    )
    if (response.webSocket) return response
    const responseHeaders = new Headers(response.headers)
    responseHeaders.append(
      'server-timing',
      `public_pre_session;dur=${resolving - started}, session_resolve;dur=${resolved}, session_response;dur=${performance.now() - resolving - resolved}, session_route;desc=object`,
    )
    if (head) await response.body?.cancel()
    return new Response(head ? null : response.body, {
      headers: responseHeaders,
      status: response.status,
      statusText: response.statusText,
    })
  }

  async function deleteSession(
    env: E,
    target: { account: string; name: string },
  ): Promise<boolean> {
    const stub = sessionObject(env, { account: target.account, name: target.name })
    let response: Response
    try {
      response = await stub.fetch(
        new Request('https://session.internal/internal/delete', { method: 'POST' }),
      )
    } catch (error) {
      if (resetAfterDelete(error)) {
        await runner.evict(target.account, target.name, { deferActive: true })
        return true
      }
      throw error
    }
    await response.body?.cancel()
    await runner.evict(target.account, target.name, { deferActive: true })
    return response.ok || response.status === 410
  }

  async function evictSession(target: { account: string; name: string }): Promise<void> {
    await runner.evict(target.account, target.name)
  }

  return { AgentSession, deleteSession, evictSession, fetch }
}

export declare namespace create {
  type Limits = Pick<
    Contracts.AgentConfiguration,
    'auto_compact_window_tokens' | 'headless' | 'max_tokens' | 'subagent_models'
  >

  type Options<E extends Env> = {
    loopGuard?(
      call: { authority: SessionAuthority; grant: unknown; invocation: Contracts.GuardInvocation },
      env: E,
      signal: AbortSignal,
    ): Promise<Contracts.GuardDecision>
    beforeModelDispatch?(
      call: { dispatch: ModelDispatch; grant: unknown },
      env: E,
      signal: AbortSignal,
    ): Promise<void>
    active?(account: string, grant: unknown, env: E): Promise<boolean> | boolean
    activeCacheMs?: number
    authenticate(
      request: Request,
      env: E,
    ): Promise<string | Principal | null> | string | Principal | null
    backgroundSliceMs?: number
    cells?: HostCells.Cells | ((env: E) => HostCells.Cells | undefined)
    cellYieldMs?: number
    chaos?: boolean
    claudeHooks?: {
      before?(
        call: HostClaudeHook<Contracts.ClaudeBeforeTool>,
        env: E,
        signal: AbortSignal,
      ): Promise<Contracts.ClaudeToolDecision>
      lifecycle?: {
        call(
          call: HostClaudeHook<Contracts.ClaudeLifecycleCall>,
          env: E,
          signal: AbortSignal,
        ): Promise<Contracts.ClaudeLifecycleOutcome>
        events: readonly Contracts.ClaudeLifecycleEvent['hook_event_name'][]
      }
    }
    codeMode?: {
      fetch?(authority: SessionAuthority, env: E, subagent?: Contracts.Subagent): typeof fetch
    }
    durableSubagents?: boolean
    egress(env: E): PrivateBinding
    github?: {
      token?(
        env: E,
        authority: SessionAuthority,
      ): string | null | undefined | Promise<string | null | undefined>
    }
    handInstructions?: string
    hands?: 'always' | 'attached'
    harnesses?: 'both' | 'session'
    hedge?: Contracts.AgentConfiguration['hedge']
    instructions?: string
    isolateMemoryBudgetBytes?: number
    limits?(session: Session, env: E): Limits | undefined | Promise<Limits | undefined>
    maxConcurrentActiveRuntimes?: number
    maxConcurrentSubagents?: number
    maxCrashRecoveries?: number
    maxHandDeadlineExtendMs?: number
    maxZeroOutputModelCalls?: number
    modelStreamIdleMs?: number
    module?: WebAssembly.Module | Promise<WebAssembly.Module> | (() => Promise<WebAssembly.Module>)
    resumeModule?:
      | WebAssembly.Module
      | Promise<WebAssembly.Module>
      | (() => Promise<WebAssembly.Module>)
    mcp?: {
      fetch?(authority: SessionAuthority, env: E, subagent?: Contracts.Subagent): typeof fetch
      servers:
        | Contracts.McpServer[]
        | ((authority: SessionAuthority, env: E) => Contracts.McpServer[])
      store?(env: E): Contracts.McpStore | undefined
    }
    onTurnComplete?(event: TurnComplete, env: E): void | Promise<void>
    payers?: readonly Contracts.Payer[]
    plans?: Plans.Options<E>
    recordSession?(account: string, name: string, env: E): Promise<boolean> | boolean
    recoverHardCapMs?: number
    recoverSliceMs?: number
    recoveryDelayMs?: number
    remoteSubagents?: boolean
    remoteTimeoutMs?: number
    retainedTurns?: number
    selfPathPrefix?: string
    subagentBudgets?: boolean
    subagents?: boolean
    subscription?(
      account: string,
      env: E,
      provider: Contracts.ModelProvider,
      model?: string,
    ): Promise<boolean> | boolean
    tools?: {
      call(call: HostToolCall, env: E, signal: AbortSignal): Promise<unknown>
      definitions: Contracts.HostTool[]
      recover?(call: Omit<HostToolCall, 'input'>, env: E, signal: AbortSignal): Promise<unknown>
    }
    valueLimit?: number
    version?(env: E): string | undefined
    workspace?:
      | false
      | {
          blobs?(authority: SessionAuthority, env: E): SqlFileSystem.BlobStore | undefined
          commands?:
            | Record<string, Command.Handler>
            | ((authority: SessionAuthority, env: E) => Record<string, Command.Handler>)
          cwd?: string
          env?:
            | Record<string, string>
            | ((
                authority: SessionAuthority,
                env: E,
              ) => Record<string, string> | Promise<Record<string, string>>)
          externalThresholdBytes?: number
          files?: Record<string, string>
          github?: GitHub.Options
          interpreter?:
            | WebAssembly.Module
            | Promise<WebAssembly.Module>
            | (() => Promise<WebAssembly.Module>)
            | false
          limits?: Partial<Bash.Limits>
          maxFileBytes?: number
          mounts?(authority: SessionAuthority, env: E): Record<string, FileSystem.FileSystem>
          psh?:
            | WebAssembly.Module
            | Promise<WebAssembly.Module>
            | (() => Promise<WebAssembly.Module>)
          python?(env: E): import('./Python.ts').Service | undefined
          pythonCpuMs?: number
          pythonData?(
            env: E,
          ): Uint8Array | ArrayBuffer | Promise<Uint8Array | ArrayBuffer | undefined>
          pythonModule?:
            | WebAssembly.Module
            | Promise<WebAssembly.Module>
            | (() => Promise<WebAssembly.Module>)
            | false
          pythonSci?(
            env: E,
          ):
            | Python.Sci
            | { fetch(input: string, init?: RequestInit): Promise<Response> }
            | undefined
          pythonUnavailable?: string
          resolve?(input: {
            authority: SessionAuthority
            env: E
            fs: FileSystem.FileSystem
          }):
            | { cwd?: string; env?: Record<string, string> }
            | Promise<{ cwd?: string; env?: Record<string, string> }>
          sandbox?(env: E): import('./Sandbox.ts').Service | undefined
        }
  }

  type ReturnType<E extends Env> = {
    AgentSession: new (
      ctx: DurableObjectState,
      env: E,
    ) => DurableObject<E> & AppRunner.AgentSessionStub & { alarm(): Promise<void> }
    deleteSession(env: E, options: { account: string; name: string }): Promise<boolean>
    evictSession(options: { account: string; name: string }): Promise<void>
    fetch(request: Request, env: E, ctx?: ExecutionContext): Promise<Response>
  }

  type Session = {
    authority: SessionAuthority
    model: string | undefined
    provider: Contracts.ModelProvider
  }
}
