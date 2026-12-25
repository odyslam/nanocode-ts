import * as zlib from 'node:zlib'
import {
  type DriveContext,
  type DurableSessions,
  EffectFailure,
  Fatal,
  type Harness,
  type HostTool,
  hostToolIO,
  Restart,
  type SessionState,
  type Submission,
} from 'durable-harness'
import * as LiveEvent from '../client/LiveEvent.ts'
import * as PlanModels from '../client/Plans.ts'
import * as Contracts from '../Contracts.ts'
import * as AgentRuntime from '../AgentRuntime.ts'
import * as Remote from '../Remote.ts'
import * as Gateway from './Gateway.ts'
import * as Journal from './Journal.ts'
import * as Wasm from './Wasm.ts'
import * as FileSystem from '../bash/FileSystem.ts'
import * as InstructionsCache from '../internal/InstructionsCache.ts'
import type * as WasmModule from '../internal/WasmModule.ts'
import * as GitHub from '../bash/GitHub.ts'
import type * as Python from '../bash/Python.ts'
import * as Files from '../internal/Files.ts'
import * as Published from '../internal/Published.ts'
import * as HandStreams from './Hands.ts'
import * as Attachments from './internal/Attachments.ts'
import * as Base91 from './internal/Base91.ts'
import * as Egress from './internal/Egress.ts'

export const cancelText = '\u0000nanocode:cancel'

export const defaultEventCoalesceMs = 50

export const defaultRetainedTurns = 8

export const defaultRotateEvents = 400

export const defaultRotateGrowth = 4

export const effortCommand = /^\/effort\s+(\S+)\s*$/

export const handChannel = /^[A-Za-z0-9_-]{16,64}$/

export const rotateKey = 'nanocode.rotate'

export const scope = 'session'

export const sessionKey = 'nanocode.session'

export const subagentText = '\u0000nanocode:subagent '

export const successorAttribute = 'nanocode.successor'

export const waitPollMs = 250

const adoptedKey = 'nanocode.adopted'

const streamedWasmCalls = 20

const liveBatchType = 'live_batch'

const liveCompressThreshold = 256

const liveDeflateLevel = 6

export type DriveReport = {
  run_id: string
  attempt: number
  opened: boolean
  duration_ms: number
  replay_ms: number
  open_ms: number
  journal: Journal.Stats
  model_requests: number
  tool_calls: number
  models: ModelCall[]
  outcome: 'idle' | 'settled' | 'stopped' | 'failed'
  error?: string
  migration?: Migration
}

type Bound = {
  counts: Counts
  ctx: DriveContext
  flushLive(): void
  journal: Journal.Journal
  live(event: unknown): void
  publish: (events: Contracts.LoggedEvent[]) => void
}

type Counts = {
  migration?: Migration
  model_requests: number
  models: ModelCall[]
  open_ms: number
  tool_calls: number
}

type Gates = { retained_turns: number }

type Rotating = {
  dispose?: (() => Promise<void>) | undefined
  due(): boolean
  hold?: Journal.Hold | undefined
  key: string
}

type Layout = { gates: Gates }

const gateWrite = (transaction: Journal.Transaction) => transaction.operation === 'mws_gate'

const setupOperations = new Set(['format', 'mws_claim', 'mws_put_record', 'mws_put_template'])

const setupWrite = (transaction: Journal.Transaction) =>
  transaction.kind === 'log' && setupOperations.has(transaction.operation)

const textEncoder = new TextEncoder()

const textDecoder = new TextDecoder()

async function ensureParentDirs(fs: FileSystem.FileSystem, target: string): Promise<void> {
  const slash = target.lastIndexOf('/')
  if (slash <= 0) return
  const parts = target.slice(0, slash).split('/').filter(Boolean)
  let current = ''
  for (const part of parts) {
    current += '/' + part
    if (!(await fs.stat(current))) await fs.mkdir(current)
  }
}

function lazyWorkspaceHost(
  fs: FileSystem.FileSystem,
  cwd: string,
  loadShell: () => Promise<Contracts.WorkspaceHost>,
): Contracts.WorkspaceHost {
  const maxReadBytes = Math.floor((64 * 1024 * 1024) / 6)
  const host: Contracts.WorkspaceHost = {
    read: async (path) => {
      const target = FileSystem.resolvePath(cwd, path)
      const stat = await fs.stat(target)
      if (!stat) return null
      if (stat.kind !== 'file') throw new FileSystem.FsError('EISDIR', target)
      if (stat.size > maxReadBytes) return (await loadShell()).read(path)
      return textDecoder.decode(await fs.read(target))
    },
    write: async (path, contents) => {
      const target = FileSystem.resolvePath(cwd, path)
      await ensureParentDirs(fs, target)
      await fs.write(target, textEncoder.encode(contents))
      if (InstructionsCache.isInstructionFile(target)) InstructionsCache.invalidate(fs, target)
    },
    readBytes: (path) => fs.read(FileSystem.resolvePath(cwd, path)),
    writeBytes: async (path, data, append) => {
      const target = FileSystem.resolvePath(cwd, path)
      await ensureParentDirs(fs, target)
      await fs.write(target, data, append)
      if (InstructionsCache.isInstructionFile(target)) InstructionsCache.invalidate(fs, target)
    },
    remove: async (path) => {
      const target = FileSystem.resolvePath(cwd, path)
      await fs.remove(target)
      InstructionsCache.invalidate(fs, target)
    },
    run: async (request, signal) => (await loadShell()).run(request, signal),
    wasm: async (request, signal) => {
      const shell = await loadShell()
      if (!shell.wasm) throw new Error('self workspace does not run WebAssembly')
      return shell.wasm(request, signal)
    },
  }
  InstructionsCache.attachAnchor(host, (path) =>
    InstructionsCache.resolveAnchor(fs, FileSystem.resolvePath(cwd, path)),
  )
  return host
}

const handoffBytes = 64 * 1024 * 1024

const successors = new WeakMap<object, Map<string, string>>()

type WaitingCache = {
  checkedEffects: number
  checkedSubmissions: number
  openEffects: Map<number, SessionState['effectOrder'][number]>
  pending: Submission[]
  resolved: Set<string>
}

const waitingCaches = new WeakMap<SessionState, WaitingCache>()

type EffortCache = {
  changes: { id: string; thinking: Contracts.Thinking }[]
  checked: number
  pending: Set<string>
}

const effortCaches = new WeakMap<SessionState, EffortCache>()

type LiveCoalescer = {
  emit(event: unknown): void
  flush(): void
}

const immediateLiveTypes = new Set(['effort', 'error', 'idle', 'steered', 'subagent_control'])

const silentLive: LiveCoalescer = { emit: () => undefined, flush: () => undefined }

export function expandLive(event: unknown): readonly unknown[] | undefined {
  if (!event || typeof event !== 'object') return undefined
  const candidate = event as { type?: unknown; z?: unknown }
  if (candidate.type !== liveBatchType || typeof candidate.z !== 'string') return undefined
  try {
    const parsed = JSON.parse(zlib.inflateRawSync(Base91.decode(candidate.z)).toString('utf8'))
    return Array.isArray(parsed) ? parsed : undefined
  } catch {
    return undefined
  }
}

function isImmediateLive(event: unknown): boolean {
  const type = (event as { type?: unknown } | undefined)?.type
  return typeof type === 'string' && immediateLiveTypes.has(type)
}

function liveCoalescer(ctx: DriveContext, coalesceMs: number): LiveCoalescer {
  const pending: unknown[] = []
  let timer: ReturnType<typeof setTimeout> | undefined

  const emitSegment = (segment: unknown[]) => {
    if (segment.length === 0) return
    const json = Buffer.from(JSON.stringify(segment))
    if (json.length >= liveCompressThreshold) {
      const encoded = Base91.encode(zlib.deflateRawSync(json, { level: liveDeflateLevel }))
      if (encoded.length + 32 < json.length) {
        ctx.live({ type: liveBatchType, z: encoded })
        return
      }
    }
    for (const event of segment) ctx.live(event)
  }

  const flush = () => {
    if (timer !== undefined) {
      clearTimeout(timer)
      timer = undefined
    }
    if (pending.length === 0) return
    const batch = pending.splice(0)
    let segment: unknown[] = []
    for (const event of batch) {
      if (isImmediateLive(event)) {
        emitSegment(segment)
        segment = []
        ctx.live(event)
      } else {
        segment.push(event)
      }
    }
    emitSegment(segment)
  }

  return {
    emit(event) {
      if (coalesceMs <= 0 || isImmediateLive(event)) {
        pending.push(event)
        flush()
        return
      }
      pending.push(event)
      if (timer === undefined) timer = setTimeout(flush, coalesceMs)
    },
    flush,
  }
}

type Warm = Journal.Retained & {
  bound: Bound
  files: FileSystem.FileSystem | undefined
  owner: symbol
  runtime: AgentRuntime.AgentRuntime
}

export type Hands = {
  holdMs?: number
  maxFrameBytes?: number
  name?: string
  relay?(channel: string): string
  timeoutMs?: number
  upgrade?: HandStreams.UpgradeWebSocket
}

export type Migration =
  | { outcome: 'migrated'; duration_ms: number }
  | { outcome: 'refused'; duration_ms: number; error: string }

export type ModelCall = {
  index: number
  replayed: boolean
  first_output_ms: number | null
  duration_ms: number
  input_tokens: number
  cached_tokens: number
  output_tokens: number
}

export type ServiceTier = Contracts.ServiceTier

export type SubagentCommand =
  | { action: 'close' | 'interrupt'; agent_id: number }
  | {
      action: 'send_user_message'
      agent_id: number
      message: string
      priority?: Contracts.MessagePriority | undefined
    }
  | { action: 'side_question'; agent_id: number; question: string }

export type SubagentOutcome = { error: string } | { ok: unknown }

export type Session = {
  code_mode?: boolean
  gates?: { retained_turns: number }
  log_query?: boolean
  max_tokens?: number
  model?: string
  payer?: Contracts.Payer
  provider: Contracts.ModelProvider
  service_tier?: Contracts.ServiceTier
  session_id: string
  thinking?: Contracts.Thinking
  tools?: readonly string[]
  web_search?: boolean
  workspace?: string
  workspace_tools?:
    | Contracts.WorkspaceTools
    | Partial<Record<Contracts.ToolProvider, Contracts.WorkspaceTools>>
}

export type Rotate = {
  events: number
  growth?: number | undefined
  sessions(): Pick<DurableSessions, 'inspect' | 'send' | 'start'>
}

type Rotated = {
  from: string
  prior?: number | undefined
  seed?: Journal.Seed | undefined
  session: Session
}

export type Thinking = Contracts.Thinking

export class MigrationError extends Error {
  override name = 'Harness.MigrationError'
}

export type Subscription = {
  dispatch: Gateway.Dispatch
  socket?: NonNullable<Contracts.RuntimeOptions['socket']> | undefined
}

function openSocket(url: string, signal: AbortSignal): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const node =
      typeof (globalThis as { process?: { versions?: { node?: string } } }).process?.versions
        ?.node === 'string'
    const socket = node
      ? new (WebSocket as unknown as new (url: string, init: unknown) => WebSocket)(url, {
          headers: { [Remote.wireHeader]: Remote.wireProtocol },
        })
      : new WebSocket(url, Remote.wireProtocols())
    socket.binaryType = 'arraybuffer'
    const fail = (reason: string) => {
      try {
        socket.close()
      } catch {}
      reject(new Error(reason))
    }
    socket.addEventListener('open', () => resolve(socket), { once: true })
    socket.addEventListener('error', () => fail('the hand relay refused the connection'), {
      once: true,
    })
    signal.addEventListener('abort', () => fail('the hand relay did not answer in time'), {
      once: true,
    })
  })
}

const settledKey = (batches: number) => `nanocode.settled:${batches}`

const ulid = /^wrun_([0-9A-HJKMNP-TV-Z]{26})$/

const crockford = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'

function runSessionUuid(runId: string): string | undefined {
  const match = ulid.exec(runId)
  if (!match) return undefined
  let value = 0n
  for (const char of match[1]!) value = (value << 5n) | BigInt(crockford.indexOf(char))
  const bytes = new Uint8Array(16)
  for (let index = 15; index >= 0; index--) {
    bytes[index] = Number(value & 255n)
    value >>= 8n
  }
  bytes[6] = (bytes[6]! & 15) | 112
  bytes[8] = (bytes[8]! & 63) | 128
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

/**
 * The spec version world-local mints new runs at, until durable-harness creates sessions at the newest spec its fold
 * reads. world-local 5.4+ mints spec 10, where a step's creation is recorded on its `step_started` alone, and
 * durable-harness 0.0.2 folds the `step_created` a spec 8 World commits ahead of it: on a spec 10 run every effect
 * closes as superseded and the session fails after its restarts. world-local reads this when the World is made
 * (durable-harness `getWorld()`, after `create`); an explicit setting wins.
 */
function pinSpecVersion(): void {
  if (typeof process === 'undefined' || !process.env) return
  process.env.WORKFLOW_SPEC_VERSION ??= '8'
}

const worldPageSize = 512

type LocalWorldNode = {
  env?: Record<string, string | undefined>
  getBuiltinModule?: (id: string) => unknown
}

function createLocalWorld(): void {
  const node = (globalThis as { process?: LocalWorldNode }).process
  const env = node?.env
  if (!env || typeof node.getBuiltinModule !== 'function') return
  const target = env.WORKFLOW_TARGET_WORLD || (env.VERCEL_DEPLOYMENT_ID ? 'vercel' : 'local')
  if (target !== 'local' && target !== '@workflow/world-local') return
  const fs = node.getBuiltinModule('node:fs') as typeof import('node:fs') | undefined
  const path = node.getBuiltinModule('node:path') as typeof import('node:path') | undefined
  const sqlite = node.getBuiltinModule('node:sqlite') as typeof import('node:sqlite') | undefined
  if (!fs || !path || !sqlite) return
  const dir = env.WORKFLOW_LOCAL_DATA_DIR || '.workflow-data'
  const file = path.join(dir, 'world.db')
  if (fs.existsSync(file)) return
  fs.mkdirSync(dir, { recursive: true })
  const db = new sqlite.DatabaseSync(file)
  try {
    db.exec(
      `PRAGMA page_size = ${worldPageSize}; PRAGMA auto_vacuum = NONE; PRAGMA journal_mode = WAL`,
    )
  } finally {
    db.close()
  }
}

export function create(options: create.Options = {}): create.ReturnType {
  pinSpecVersion()
  createLocalWorld()
  const tools = new Map((options.tools ?? []).map((tool) => [tool.name, tool]))
  const definitions = [...tools.values()].map((tool) => ({
    name: tool.name,
    description: tool.description,
    parameters: tool.inputSchema as Record<string, unknown>,
    ...(tool.replay === 'safe' ? { effect: 'idempotent' as const } : {}),
  }))
  const dispatch = options.dispatch ?? Gateway.dispatch()
  const gateway = options.endpoint ? options.gateway : 'vercel'
  const gateLog = options.gateLog ?? { retainedTurns: defaultRetainedTurns }
  const owner = Symbol(options.name ?? 'nanocode')
  const handoffs = Journal.replicas({ bytes: handoffBytes })

  async function run(
    ctx: DriveContext,
    journal: Journal.Journal,
    session: Session,
    layout: Layout,
    counts: Counts,
    live: LiveCoalescer,
    arrived: Promise<void> | undefined,
    warm: Warm | undefined,
    settled: () => Promise<void>,
    rotating: Rotating = { due: () => false, key: rotateKey },
    workspaceSetup: { active: boolean } = { active: false },
  ): Promise<Warm | undefined> {
    const opening = performance.now()
    const channel = (ctx.config as { hand?: unknown } | undefined)?.hand
    const hands = options.hands || undefined
    const handed = hands !== undefined && typeof channel === 'string' && handChannel.test(channel)
    const executor =
      hands && typeof channel === 'string' && handChannel.test(channel)
        ? await Remote.connect(
            (signal) =>
              hands.relay
                ? openSocket(hands.relay(channel), signal)
                : HandStreams.dial(ctx.world, { resumes: true, runId: ctx.runId, signal }),
            {
              max_frame_bytes: hands.maxFrameBytes ?? 1_048_576,
              timeout_ms: hands.timeoutMs ?? 30_000,
              ...(hands.relay ? {} : { resumes: true }),
            },
          ).catch(() => undefined)
        : undefined
    const handName = hands?.name ?? 'browser'
    const connection = executor ? handName + '#' + Contracts.sessionUuid() : undefined
    const account = (ctx.config as { account?: unknown } | undefined)?.account
    const plan =
      session.payer !== 'deployment' &&
      session.payer !== 'wallet' &&
      typeof account === 'string' &&
      options.subscription
        ? await options.subscription({
            account,
            provider: session.provider,
            ...(session.model ? { model: session.model } : {}),
          })
        : undefined
    if (session.payer === 'plan' && !plan)
      throw new Error(
        `the ${PlanModels.name(Contracts.wireProvider(session.provider, session.model))} plan that pays for this session is signed out; sign in again or start a new session`,
      )
    const wallet = session.payer === 'wallet' ? options.wallet?.(ctx.runId) : undefined
    if (session.payer === 'wallet' && !wallet)
      throw new Error('this deployment has no Tempo account to pay for models')
    const retains = !handed && !plan && !wallet
    if (warm && !retains) warm.dispose()
    const reused = retains ? warm : undefined
    const bound: Bound = reused?.bound ?? {
      counts,
      ctx,
      flushLive: () => undefined,
      journal,
      live: () => undefined,
      publish: () => undefined,
    }
    Object.assign(bound, {
      counts,
      ctx,
      flushLive: live.flush,
      journal,
      live: live.emit,
      publish: live === silentLive ? () => undefined : publisher(live.emit),
    })
    const gates = { retained_turns: options.gateLog?.retainedTurns ?? layout.gates.retained_turns }
    const sql: Contracts.SqlHost = {
      sole_writer: true,
      transaction: (kind, operation, statements, access) =>
        bound.journal.transaction(kind, operation, statements, access),
    }
    const moduleSource: WasmModule.Source =
      options.module ??
      (lean(options) && session.provider === 'claude' && !handed ? Wasm.gates : Wasm.load)
    const resumeSource: WasmModule.Source | undefined =
      options.resumeModule ?? (Wasm.hasResume() ? Wasm.resume : undefined)
    const runtime =
      reused?.runtime ??
      (await AgentRuntime.instantiate(moduleSource, sql, {
        log_retained_turns: gates.retained_turns,
        resume: true,
        ...(resumeSource ? { resume_module: resumeSource } : {}),
        published: (events) => {
          for (const logged of events) {
            const call = modelCall(logged)
            if (!call) continue
            bound.counts.models.push(call)
            bound.live({ type: 'usage', ...call })
          }
          bound.publish(events)
        },
      }))
    runtime.reads(live === silentLive ? ['model.call.completed'] : 'all')
    const configuredFetch = options.sessionFetch?.(ctx.runId) ?? options.fetch
    const githubToken = options.github?.token
    const cellFetch = GitHub.wrap(Egress.guard(configuredFetch), {
      token: githubToken ? () => githubToken(ctx.runId) : undefined,
    })
    const workspaceModules =
      reused || options.workspace === false
        ? undefined
        : await Promise.all([import('../bash/Sources.ts'), import('../bash/SqlFileSystem.ts')])
    const files = reused
      ? reused.files
      : workspaceModules?.[1].create(sql, {
          scope,
          sources: workspaceModules[0].create({
            fetch: Egress.guard(),
            ...(githubToken ? { token: () => githubToken(ctx.runId) } : {}),
          }),
        })
    const workspaceOptions = options.workspace === false ? undefined : options.workspace
    const workspaceCwd = workspaceOptions?.cwd ?? '/workspace'
    let shellPromise: Promise<Contracts.WorkspaceHost> | undefined
    const loadShellHost = () => {
      if (!shellPromise) {
        shellPromise = (async () => {
          const bashModule = await import('../bash/Bash.ts')
          workspaceSetup.active = true
          try {
            const created = await bashModule.create({
              fs: files!,
              cwd: workspaceCwd,
              python: workspaceOptions?.python ?? {},
              ...(workspaceOptions?.files ? { files: workspaceOptions.files } : {}),
              ...(workspaceOptions?.github ? { github: workspaceOptions.github } : {}),
              ...(workspaceOptions?.psh ? { psh: workspaceOptions.psh } : {}),
              ...(configuredFetch ? { fetch: cellFetch } : {}),
            })
            return created.workspace()
          } finally {
            workspaceSetup.active = false
          }
        })().catch((error: unknown) => {
          shellPromise = undefined
          throw error
        })
      }
      return shellPromise
    }
    const workspaceHost: Contracts.WorkspaceHost | undefined =
      !workspaceModules || !files || options.workspace === false
        ? undefined
        : workspaceOptions?.files
          ? await loadShellHost()
          : lazyWorkspaceHost(files, workspaceCwd, loadShellHost)
    const mcpServers = options.mcp?.servers ?? []
    const mcpFetch =
      options.mcp?.fetch?.(ctx.runId) ??
      ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))
    const stop = () => void runtime.dispose().catch(() => undefined)
    let held: Journal.Hold | undefined
    let unhint: (() => void) | undefined
    let kept: Warm | undefined
    ctx.signal.addEventListener('abort', stop, { once: true })
    try {
      try {
        if (!reused)
          await runtime.open(
            {
              scope,
              session_id: session.session_id,
              provider: session.provider,
              model: session.model,
              thinking: session.thinking,
              max_tokens: session.max_tokens,
              ...(session.provider === 'codex' && session.max_tokens !== undefined
                ? { codex_options: { max_output_tokens: session.max_tokens } }
                : {}),
              service_tier: session.service_tier,
              subagents: options.subagents,
              ...(session.gates && options.gateLog?.durableSubagents
                ? { subagent_facts: 'resume' }
                : {}),
              ...(options.codeMode === false ? { code_mode: false } : {}),
              instructions:
                executor && options.handInstructions
                  ? [options.instructions, options.handInstructions].filter(Boolean).join('\n\n')
                  : options.instructions,
              subscription: plan !== undefined,
              ...(plan && session.provider === 'antigravity'
                ? { google: { auth: 'antigravity' as const } }
                : {}),
              endpoint: plan
                ? Gateway.planEndpoint(session.provider, session.model)
                : wallet
                  ? Gateway.walletEndpoint(session.provider, session.model)
                  : (options.endpoint ?? Gateway.endpoint(session.provider, session.model)),
              gateway: plan || wallet ? undefined : gateway,
              event_coalesce_ms: defaultEventCoalesceMs,
              stream_tool_input: true,
              ...(executor ? { hands: true } : {}),
              tools: definitions,
              ...(session.web_search === false ? { web_search: false } : {}),
              ...(mcpServers.length ? { mcp_servers: mcpServers } : {}),
              ...(workspaceHost ? { workspace: workspaceCwd } : {}),
              ...((session.provider === 'codex' || session.provider === 'claude') && workspaceHost
                ? { environment: { cwd: workspaceCwd } }
                : {}),
            },
            {
              ...(workspaceHost ? { workspace: workspaceHost } : {}),
              fetch: async (input, init) => {
                await bound.journal.cover()
                return cellFetch(input, init)
              },
              ...(options.mcp?.store || options.mcp?.failureMs !== undefined
                ? {
                    mcp: {
                      ...(options.mcp.failureMs !== undefined
                        ? { failureMs: options.mcp.failureMs }
                        : {}),
                      ...(options.mcp.store ? { store: options.mcp.store } : {}),
                    },
                  }
                : {}),
              ...(executor
                ? {
                    remote: {
                      failed: () => executor.failure !== undefined,
                      execute: async (request: { op: string; durable?: boolean }, id: number) => {
                        await bound.journal.cover()
                        if (request.op === 'remote_send' && request.durable !== false)
                          await bound.journal.durable()
                        return executor.execute(
                          request as Parameters<typeof executor.execute>[0],
                          id,
                        )
                      },
                      cancel: (id: number) => executor.cancel(id),
                      dispose: () => executor.dispose(),
                    },
                  }
                : {}),
              dispatch: async (request, signal) => {
                await bound.journal.cover()
                const body =
                  request.body instanceof Uint8Array
                    ? request.body
                    : new Uint8Array(await new Response(request.body).arrayBuffer())
                if (request.provider == null && mcpServers.length)
                  return mcpFetch(request.endpoint, {
                    method: request.method,
                    headers: request.headers,
                    body:
                      request.method === 'GET' || request.method === 'HEAD'
                        ? undefined
                        : (body as Uint8Array<ArrayBuffer>),
                    signal,
                  })
                bound.counts.model_requests++
                const whole = { ...request, body }
                return plan
                  ? plan.dispatch(whole, signal)
                  : wallet
                    ? wallet(whole, signal)
                    : dispatch(whole, signal)
              },
              ...(plan?.socket
                ? {
                    socket: {
                      open: async (request, signal, timing) => {
                        await bound.journal.cover()
                        return plan.socket!.open(request, signal, timing)
                      },
                      admit: (origin, subagent) => plan.socket!.admit(origin, subagent),
                      ...(plan.socket.release
                        ? { release: (spare) => plan.socket!.release!(spare) }
                        : {}),
                    },
                  }
                : {}),
              tools: {
                call: async (name, input, signal, { call_id }) => {
                  bound.counts.tool_calls++
                  await bound.journal.cover()
                  return callTool(bound.ctx, bound.journal, tools, name, input, signal, {
                    callId: call_id,
                  })
                },
              },
            },
          )
      } catch (error) {
        if (error instanceof Contracts.HostFailureError && error.permanent)
          throw new Fatal(`nanocode refused its configuration: ${error.message}`)
        throw error
      }
      if (executor && connection) {
        executor.claim(runtime)
        await runtime.attach(handName, connection)
      }
      counts.open_ms = performance.now() - opening
      if (arrived) {
        if (!plan && !wallet && !options.endpoint) void Gateway.preconnect()
        await arrived
      }
      let applied: Contracts.Thinking | undefined
      const placed = new Set<string>()
      let read = waiting(ctx.state()).length > 0
      let seen = 0
      const hints = hintCounter()
      unhint = ctx.onHint?.(hints.listener)
      held = journal.hold()
      for (;;) {
        if (read) read = false
        else if (!unhint || hints.count !== seen) {
          seen = hints.count
          await ctx.refresh()
        }
        if (rotatedAway(ctx.state(), rotating.key)) return undefined
        const pending = waiting(ctx.state()).filter((submission) => !placed.has(submission.id))
        let thinking =
          pending[0] && effort(ctx.state(), { before: pending[0].id, initial: session.thinking })
        for (const submission of pending) {
          const placement = await place(
            ctx,
            journal,
            runtime,
            submission,
            thinking,
            options.maxPrompts,
            executor ? handName : undefined,
            files,
            options.promptImages?.(session) ?? true,
          )
          thinking = placement.thinking
          if (placement.submitted) placed.add(submission.id)
        }
        const next = (await runtime.pending(scope))[0]
        if (!next) {
          if (await runtime.settle()) {
            if (rotating.due()) {
              await settled()
              rotating.hold = held
              rotating.dispose = () => runtime.dispose()
              held = undefined
              return undefined
            }
            if (options.lingerMs && ctx.onHint && !ctx.signal.aborted) {
              await held.end()
              await settled()
              held = journal.hold()
              if (await lingered(ctx, options.lingerMs)) {
                read = true
                continue
              }
            }
            if (retains && !ctx.signal.aborted)
              kept = {
                bound,
                bytes: runtime.metrics.wasm_memory_bytes,
                dispose: stop,
                files,
                owner,
                runtime,
              }
            return kept
          }
          await held.begin()
          await changed(runtime, ctx.signal)
          continue
        }
        const wanted = (next.metadata as { thinking?: Contracts.Thinking } | null)?.thinking
        if (wanted && wanted !== applied) {
          await runtime.setThinking(wanted)
          applied = wanted
        }
        await held.arm()
        const driving = runtime.drive(next.report.request_id)
        const steering = steer(
          ctx,
          journal,
          runtime,
          driving,
          next.report.request_id,
          options.maxPrompts,
          placed,
        )
        const driven = await driving
        await steering
        if (ctx.signal.aborted) return undefined
        if (driven.retry) {
          if (ctx.attempt === 0)
            throw new Restart(
              `nanocode asked to reopen its runtime for ${driven.request_id ?? next.report.request_id}`,
            )
          throw new Error(
            `nanocode asked again to reopen its runtime for ${driven.request_id ?? next.report.request_id}`,
          )
        }
        if (driven.waiting) await changed(runtime, ctx.signal)
      }
    } catch (error) {
      if (ctx.signal.aborted) return undefined
      throw error
    } finally {
      ctx.signal.removeEventListener('abort', stop)
      unhint?.()
      await held?.end()
      await executor?.dispose().catch(() => undefined)
      if (!kept && !rotating.dispose) await runtime.dispose().catch(() => undefined)
    }
  }

  return {
    name: options.name ?? 'nanocode',
    modelCalls: 'self',
    async agents(state) {
      const session = recordedSession(state)
      if (!session?.gates)
        throw new Error('only a gate log session lists its subagents from its runtime')

      const journal = Journal.read(state, options.replicas)
      const warm = journal.retained as Warm | undefined
      if (warm?.owner === owner && warm.runtime.reusable)
        try {
          return await warm.runtime.subagents.agents()
        } finally {
          journal.close()
        }

      const runtime = await AgentRuntime.instantiate(
        options.module ?? Wasm.load,
        {
          sole_writer: true,
          transaction: (_kind, _operation, statements, access) =>
            journal.sql.run(statements, access),
        },
        {
          log_retained_turns: options.gateLog?.retainedTurns ?? session.gates.retained_turns,
          published: () => undefined,
        },
      )
      const agentWorkspace =
        session.workspace ??
        (options.workspace === false ? undefined : (options.workspace?.cwd ?? '/workspace'))
      const agentWorkspaceTools = session.workspace_tools
      try {
        await runtime.open(
          {
            scope,
            session_id: session.session_id,
            provider: session.provider,
            model: session.model,
            thinking: session.thinking,
            max_tokens: session.max_tokens,
            service_tier: session.service_tier,
            subagents: options.subagents,
            ...(options.gateLog?.durableSubagents ? { subagent_facts: 'list' } : {}),
            ...((session.code_mode ?? options.codeMode) === false ? { code_mode: false } : {}),
            subscription: false,
            endpoint: options.endpoint ?? Gateway.endpoint(session.provider, session.model),
            gateway,
            ...(session.log_query ? { log_query: true } : {}),
            tools: definitions,
            ...(session.web_search === false ? { web_search: false } : {}),
            ...(agentWorkspace ? { workspace: agentWorkspace } : {}),
            ...(agentWorkspace && agentWorkspaceTools
              ? { workspace_tools: agentWorkspaceTools }
              : {}),
          },
          {
            dispatch: () => Promise.reject(new Error('a subagent listing sends no model requests')),
            tools: {
              call: () => Promise.reject(new Error('a subagent listing runs no host tools')),
            },
          },
        )
        return await runtime.subagents.agents()
      } finally {
        await runtime.dispose().catch(() => undefined)
        journal.close()
      }
    },
    async drive(driven) {
      const ctx: DriveContext =
        options.live === false ? { ...driven, live: () => undefined } : driven
      const started = performance.now()
      const warm =
        ctx.onHint && ctx.state().submissions.length === 0 ? options.warmed?.(ctx.runId) : undefined
      const arrived = warm ? arrival(ctx, warm) : undefined
      const rotated = (ctx.config as { rotated?: Rotated } | undefined)?.rotated
      const needsAdopt = rotated !== undefined && !adopted(ctx.state())
      const rotateAt = Journal.writable(ctx.state(), { key: rotateKey })
      const rotating = ctx.state().effects.get(rotateAt)?.status
      if (rotating === 'completed' && gateLog.rotate)
        await rotate(ctx, {
          handoffs,
          hold: undefined,
          key: rotateAt,
          replicas: options.replicas,
          rotation: gateLog.rotate,
          session: undefined,
        })
      if (
        rotatedAway(ctx.state(), rotateAt) ||
        (rotating !== 'pending' &&
          !needsAdopt &&
          !arrived &&
          isIdle(ctx.state(), { batches: Journal.count(ctx.state()) }))
      ) {
        options.report?.({
          run_id: ctx.runId,
          attempt: ctx.attempt,
          opened: false,
          duration_ms: performance.now() - started,
          replay_ms: 0,
          journal: {
            replayed_batches: 0,
            replayed_transactions: 0,
            batches: 0,
            transactions: 0,
            reads: 0,
            batch_wait_ms: 0,
          },
          model_requests: 0,
          tool_calls: 0,
          models: [],
          open_ms: 0,
          outcome: 'idle',
        })
        return
      }
      const chosen = (
        ctx.config as
          | {
              nanocode?: {
                provider?: Contracts.ModelProvider
                model?: string
                thinking?: Contracts.Thinking
                max_tokens?: number
                service_tier?: Contracts.ServiceTier
                payer?: Contracts.Payer
              }
            }
          | undefined
      )?.nanocode
      const provider = chosen?.provider ?? options.provider ?? 'claude'
      const model = chosen?.provider ? chosen.model : options.model
      const thinking = chosen?.provider ? chosen.thinking : options.thinking
      const max_tokens = chosen?.provider ? chosen.max_tokens : undefined
      const service_tier = chosen?.provider ? chosen.service_tier : undefined
      const payer = chosen?.provider ? chosen.payer : undefined
      const recorded = recordedSession(ctx.state())
      const rotation = gateLog.rotate
      const layout: Layout = {
        gates:
          (!recorded && rotated?.session.gates) ||
          (recorded
            ? (recorded.gates ??
              Journal.base(ctx.state())?.gates ?? { retained_turns: gateLog.retainedTurns })
            : { retained_turns: gateLog.retainedTurns }),
      }
      await Journal.load(ctx.world, ctx.state())
      const workspaceSetup = { active: false }
      const journal = Journal.create(ctx, {
        coalesce: (transaction) =>
          setupWrite(transaction) || (workspaceSetup.active && transaction.kind === 'store'),
        fold: true,
        places: gateWrite,
        replicas: options.replicas,
      })
      const replay_ms = performance.now() - started
      const counts: Counts = { model_requests: 0, tool_calls: 0, models: [], open_ms: 0 }
      const reusable = (() => {
        const retained = journal.retained as Warm | undefined
        if (retained?.owner === owner) return retained
        retained?.dispose()
        return undefined
      })()
      let outcome: DriveReport['outcome'] = 'idle'
      let failure: unknown
      let served = false
      let turnStarted = started
      const report = (ended: DriveReport['outcome'], error?: unknown) =>
        options.report?.({
          run_id: ctx.runId,
          attempt: ctx.attempt,
          opened: ended !== 'idle',
          duration_ms: performance.now() - turnStarted,
          replay_ms: served ? 0 : replay_ms,
          journal: { ...journal.stats },
          ...counts,
          models: [...counts.models],
          outcome: ended,
          ...(error !== undefined
            ? {
                error: error instanceof Error ? `${error.name}: ${error.message}` : String(error),
              }
            : {}),
        })
      const settle = async (mark = true) => {
        await journal.settle()
        if (mark && !holdClosed(ctx.state()))
          await ctx.effect(
            Journal.writable(ctx.state(), { key: settledKey(journal.batches) }),
            { name: 'nanocode.settled', replay: 'safe', input: {} },
            async () => true,
          )
      }
      let kept: Warm | undefined
      let ran = false
      let moved = false
      let rotatingDispose: (() => Promise<void>) | undefined
      const live = options.live === false ? silentLive : liveCoalescer(ctx, defaultEventCoalesceMs)
      try {
        const derived =
          recordedSession(ctx.state()) || rotated ? undefined : runSessionUuid(ctx.runId)
        const sessionWorkspace =
          options.workspace === false ? undefined : (options.workspace?.cwd ?? '/workspace')
        const chosenSession: Session = rotated?.session ?? {
          session_id: derived ?? Contracts.sessionUuid(),
          provider,
          ...(model ? { model } : {}),
          ...(thinking ? { thinking } : {}),
          ...(max_tokens ? { max_tokens } : {}),
          ...(service_tier ? { service_tier } : {}),
          ...(payer ? { payer } : {}),
          ...(options.codeMode === false ? { code_mode: false } : {}),
          ...(definitions.length ? { tools: definitions.map((tool) => tool.name) } : {}),
          ...(sessionWorkspace ? { workspace: sessionWorkspace } : {}),
          gates: layout.gates,
        }
        const recording = ctx.effect(
          Journal.writable(ctx.state(), { key: sessionKey }),
          {
            name: sessionKey,
            replay: 'safe',
            input: {
              provider,
              model,
              thinking,
              ...(max_tokens ? { max_tokens } : {}),
              ...(service_tier ? { service_tier } : {}),
              ...(payer ? { payer } : {}),
            },
          },
          async (): Promise<Session> => chosenSession,
        )
        const recorded = recording.then((stored) => {
          if (derived && JSON.stringify(stored) !== JSON.stringify(chosenSession))
            throw new Restart(`${sessionKey} was recorded by another drive`)
          return stored
        })
        if (derived) recorded.catch((error: unknown) => ctx.halt?.(error))
        const session = derived ? chosenSession : await recorded
        if (rotated && !(await adopt(ctx, journal, rotation, rotated, handoffs, options.replicas)))
          return
        if (needsAdopt && !arrived && isIdle(ctx.state(), { batches: Journal.count(ctx.state()) }))
          return
        const growth = rotation?.growth === undefined ? defaultRotateGrowth : rotation.growth
        const rotating: Rotating = {
          key: rotateAt,
          due: () =>
            rotation !== undefined &&
            layout.gates !== undefined &&
            ctx.state().eventCount >= rotation.events &&
            (growth <= 0 || ctx.state().eventCount * growth >= (rotated?.prior ?? 0)),
        }
        ran = true
        const settled = async () => {
          await settle(!rotating.due())
          live.emit({ type: 'idle' })
          report('settled')
          served = true
          journal.resetStats()
          counts.model_requests = 0
          counts.models.length = 0
          counts.open_ms = 0
          counts.tool_calls = 0
          delete counts.migration
          turnStarted = performance.now()
        }
        kept = await run(
          ctx,
          journal,
          session,
          layout,
          counts,
          live,
          arrived,
          reusable,
          settled,
          rotating,
          workspaceSetup,
        )
        rotatingDispose = rotating.dispose
        await recorded
        if (ctx.signal.aborted) {
          outcome = 'stopped'
          throw ctx.signal.reason
        }
        if (rotation && rotating.hold) {
          moved = true
          const handoff = journal.takeReplica()
          if (handoff) {
            handoff.retained?.dispose()
            handoff.retained = undefined
            handoffs.keep(handoff)
          }
          try {
            await rotate(ctx, {
              handoffs,
              hold: rotating.hold,
              key: rotateAt,
              replicas: options.replicas,
              rotation,
              session,
            })
          } finally {
            await rotating.hold.end().catch(() => undefined)
          }
          return
        }
        if (served && waiting(ctx.state()).length === 0 && journal.idle) return
        await settle()
        if (arrived && ctx.state().submissions.length === 0) return
        live.emit({ type: 'idle' })
        outcome = 'settled'
      } catch (error) {
        if (outcome !== 'stopped') outcome = 'failed'
        failure = error
        throw error
      } finally {
        live.flush()
        const owned = ran ? kept : reusable
        const retain = !moved && (outcome === 'settled' || outcome === 'idle') ? owned : undefined
        journal.close({ retain })
        await rotatingDispose?.().catch(() => undefined)
        if (moved || rotatedAway(ctx.state(), rotateAt)) {
          const dropped = options.replicas?.take(ctx.runId)
          dropped?.retained?.dispose()
          dropped?.sql.close()
        }
        for (const candidate of [owned, reusable])
          if (candidate && candidate.runtime !== retain?.runtime) candidate.dispose()
        report(outcome, failure)
      }
    },
  }
}

export declare namespace create {
  type ReturnType = Harness & {
    agents(state: SessionState): Promise<Contracts.AgentDirectoryEntry[]>
  }

  type Options = {
    codeMode?: boolean
    dispatch?: Gateway.Dispatch
    endpoint?: string
    fetch?: typeof fetch
    gateLog?: {
      durableSubagents?: boolean
      retainedTurns: number
      rotate?: Rotate | undefined
    }
    gateway?: 'vercel'
    github?: {
      token?(sessionId: string): string | null | undefined | Promise<string | null | undefined>
    }
    handInstructions?: string
    hands?: false | Hands
    instructions?: string
    lingerMs?: number
    /**
     * Whether drives write UI events (text deltas, tool calls, usage, errors, idle) to the session's `<runId>_live`
     * stream. Default `true`. `false` is for headless sessions that nobody watches live: no drive writes a live
     * chunk, so `sessions.live` and `sessions.liveEntries` yield nothing from nanocode, while the session's log,
     * turns, replies and resumes are unchanged. Live events durable-harness writes itself, such as a failed drive's,
     * are not affected.
     */
    live?: boolean
    maxPrompts?: number
    mcp?: {
      failureMs?: number
      fetch?(sessionId: string): typeof fetch
      servers: Contracts.McpServer[]
      store?: Contracts.McpStore
    }
    model?: string
    module?: WasmModule.Source
    resumeModule?: WasmModule.Source
    name?: string
    promptImages?: (session: Session) => boolean
    provider?: Contracts.ModelProvider
    replicas?: Journal.Replicas
    report?: (report: DriveReport) => void
    sessionFetch?(sessionId: string): typeof fetch
    subscription?(session: {
      account: string
      provider: Contracts.ModelProvider
      model?: string
    }): Promise<Subscription | undefined> | Subscription | undefined
    subagents?: boolean
    thinking?: Contracts.AgentConfiguration['thinking']
    tools?: HostTool[]
    wallet?(sessionId: string): Gateway.Dispatch
    warmed?(sessionId: string): AbortSignal | undefined
    workspace?:
      | false
      | {
          cwd?: string
          files?: Record<string, string>
          github?: GitHub.Options
          psh?:
            | WebAssembly.Module
            | Promise<WebAssembly.Module>
            | (() => Promise<WebAssembly.Module>)
          // python3's options: sci: PythonSci.local() runs scripts that import polars in this process.
          python?: Python.Options
        }
  }
}

export function effort(
  state: SessionState,
  options: effort.Options,
): Contracts.Thinking | undefined {
  let cache = effortCaches.get(state)
  if (!cache || cache.checked > state.submissions.length) {
    cache = { changes: [], checked: 0, pending: new Set() }
    effortCaches.set(state, cache)
  }
  for (const id of cache.pending) {
    const record = state.effects.get(`nanocode.place:${id}`)
    if (!record || record.status === 'running' || record.status === 'pending') continue
    cache.pending.delete(id)
    const output = record.output as { thinking?: Contracts.Thinking } | undefined
    if (output?.thinking) cache.changes.push({ id, thinking: output.thinking })
  }
  for (; cache.checked < state.submissions.length; cache.checked++) {
    const submission = state.submissions[cache.checked]!
    if (submission.kind !== 'prompt' || !effortCommand.test(submission.text ?? '')) continue
    const record = state.effects.get(`nanocode.place:${submission.id}`)
    const output = record?.output as { thinking?: Contracts.Thinking } | undefined
    if (output?.thinking) cache.changes.push({ id: submission.id, thinking: output.thinking })
    else if (!record || record.status === 'running' || record.status === 'pending')
      cache.pending.add(submission.id)
  }
  if (cache.changes.length === 0) return options.initial
  let current = options.initial
  for (const change of cache.changes) {
    if (change.id === options.before) break
    if (options.before) {
      const at = state.submissions.findIndex((submission) => submission.id === change.id)
      const stop = state.submissions.findIndex((submission) => submission.id === options.before)
      if (stop >= 0 && at >= stop) break
    }
    current = change.thinking
  }
  return current
}

export declare namespace effort {
  type Options = {
    before: string
    initial: Contracts.Thinking | undefined
  }
}

export function exceeds(state: SessionState, options: exceeds.Options): boolean {
  const { id, limit } = options
  if (limit === undefined) return false
  let index = 0
  for (const submission of state.submissions) {
    if (submission.id === id) return index >= limit
    if (
      submission.kind !== 'chaos' &&
      submission.kind !== 'withdraw' &&
      !cancels(submission) &&
      !commanded(submission)
    )
      index++
  }
  return false
}

export declare namespace exceeds {
  type Options = {
    id: string
    limit: number | undefined
  }
}

export function lean(options: create.Options): boolean {
  return (
    options.codeMode === false &&
    options.subagents === false &&
    options.workspace === false &&
    !options.mcp?.servers.length
  )
}

export function recordedSession(state: SessionState): Session | undefined {
  const record = state.effects.get(Journal.attempt(state, { key: sessionKey }))
  return record?.status === 'completed' ? (record.output as Session) : undefined
}

export function isIdle(state: SessionState, options: isIdle.Options): boolean {
  const { batches } = options
  return (
    waiting(state).length === 0 &&
    (batches === 0 ||
      state.effects.get(Journal.attempt(state, { key: settledKey(batches) }))?.status ===
        'completed' ||
      ((recordedSession(state)?.gates !== undefined || Journal.base(state) !== undefined) &&
        holdClosed(state)))
  )
}

export async function head(world: DriveContext['world'], sessionId: string): Promise<string> {
  let known = successors.get(world)
  if (!known) {
    known = new Map()
    successors.set(world, known)
  }
  for (let id = sessionId; ; ) {
    const cached = known.get(id)
    if (cached !== undefined) {
      id = cached
      continue
    }
    const next = await successor(world, id)
    if (next === undefined) return id
    known.set(id, next)
    id = next
  }
}

async function successor(world: DriveContext['world'], runId: string): Promise<string | undefined> {
  const run = await world.runs.get(runId, { resolveData: 'none' })
  if (run.status !== 'completed') return undefined
  const named = run.attributes?.[successorAttribute]
  if (named !== undefined) return named
  const output = (await world.runs.get(runId, { resolveData: 'all' })).output as
    | { successor?: unknown }
    | undefined
  return typeof output?.successor === 'string' ? output.successor : undefined
}

async function snapshot(
  world: DriveContext['world'],
  options: snapshot.Options,
): Promise<Journal.Transaction[]> {
  const { handoffs, replicas, state } = options
  await Journal.load(world, state)
  const { replica } = Journal.open(state, {
    keep: (kept) => {
      if (replicas) replicas.keep(kept)
      else {
        kept.sql.close()
        kept.retained?.dispose()
      }
    },
    take: (id) => handoffs.take(id) ?? replicas?.take(id),
  })
  try {
    replica.sql.pruneRetiredGates()
    return replica.sql.snapshot()
  } finally {
    replica.sql.close()
  }
}

declare namespace snapshot {
  type Options = {
    handoffs: Journal.Replicas
    replicas: Journal.Replicas | undefined
    state: SessionState
  }
}

async function adopt(
  ctx: DriveContext,
  journal: Journal.Journal,
  rotation: Rotate | undefined,
  rotated: Rotated,
  handoffs: Journal.Replicas,
  replicas: Journal.Replicas | undefined,
): Promise<boolean> {
  const seeding = journal.batches === 0
  if (!seeding && adopted(ctx.state())) return true
  if (!rotation)
    throw new Error(
      `nanocode: ${ctx.runId} continues ${rotated.from}, and this harness has no gateLog.rotate to read it`,
    )

  const sessions = rotation.sessions()
  const run = await ctx.world.runs.get(rotated.from, { resolveData: 'none' })
  const attribute = run.attributes?.[successorAttribute]
  const previous =
    run.status === 'completed' && attribute !== undefined
      ? undefined
      : await sessions.inspect(rotated.from)
  const named = (() => {
    if (attribute !== undefined || !previous) return attribute
    const record = previous.effects.get(Journal.attempt(previous, { key: rotateKey }))
    return record?.status === 'completed' ? record.output : undefined
  })()
  if (!previous && named === undefined)
    throw new Fatal(
      `nanocode: ${ctx.runId} continues ${rotated.from}, whose data the World deleted before this run read it`,
    )
  if (named !== ctx.runId) return false

  if (seeding) {
    const transactions = await (async () => {
      if (rotated.seed) return Journal.carried(ctx.world, { ...rotated.seed, run: ctx.runId })
      if (previous) return snapshot(ctx.world, { handoffs, replicas, state: previous })
      throw new Fatal(
        `nanocode: ${ctx.runId} continues ${rotated.from}, whose data the World deleted before this run read it`,
      )
    })()
    await journal.seed(transactions, {
      ...(rotated.session.gates ? { base: { gates: rotated.session.gates } } : {}),
      carry: true,
      ...(rotated.seed ? { written: rotated.seed } : {}),
    })
  }

  if (adopted(ctx.state())) return true
  if (previous) await forward(sessions, previous, ctx.runId)
  if (!previous || previous.status === 'completed')
    await ctx.effect(
      Journal.writable(ctx.state(), { key: adoptedKey }),
      { name: adoptedKey, replay: 'safe', input: {} },
      async () => true,
    )
  await ctx.refresh()
  return true
}

async function forward(
  sessions: ReturnType<Rotate['sessions']>,
  state: SessionState,
  successor: string,
): Promise<void> {
  for (const submission of waiting(state))
    await sessions.send(
      successor,
      submission.text ?? '',
      submission.kind as Exclude<Submission['kind'], 'withdraw'>,
      { identity: submission.id },
    )
}

async function rotate(ctx: DriveContext, options: rotate.Options): Promise<void> {
  const { handoffs, hold, key, replicas, rotation, session } = options
  const sessions = rotation.sessions()
  const successor = (await ctx.effect(
    key,
    { name: rotateKey, replay: 'safe', input: {} },
    async () => {
      if (!session) throw new Error(`nanocode: ${ctx.runId} has no session to rotate`)
      const thinking = effort(ctx.state(), { before: '', initial: session.thinking })
      const prior = (ctx.config as { rotated?: Rotated } | undefined)?.rotated?.prior ?? 0
      const packed = Journal.pack(
        await snapshot(ctx.world, { handoffs, replicas, state: ctx.state() }),
      )
      const next: Rotated = {
        from: ctx.runId,
        prior: prior + ctx.state().eventCount,
        seed: packed.seed,
        session: { ...session, ...(thinking ? { thinking } : {}) },
      }
      const started = await sessions.start({
        config: { ...(ctx.config as Record<string, unknown> | undefined), rotated: next },
      })
      await Journal.carry(ctx.world, { body: packed.body, run: started.sessionId })
      return started.sessionId
    },
  )) as string
  await hold?.end()
  await ctx.refresh()
  await forward(sessions, ctx.state(), successor)
  try {
    await ctx.world.events.create(ctx.runId, {
      eventType: 'attr_set',
      eventData: {
        changes: [{ key: successorAttribute, value: successor }],
        writer: { type: 'workflow' },
      },
    })
    await ctx.world.events.create(ctx.runId, {
      eventType: 'run_completed',
      eventData: { output: { successor } },
    })
  } catch (error) {
    if ((await ctx.world.runs.get(ctx.runId)).status !== 'completed') throw error
  }
  await ctx.refresh()
  await forward(sessions, ctx.state(), successor)
}

function hintCounter(): { readonly count: number; listener(hint: { eventType: string }): void } {
  let count = 0
  return {
    get count() {
      return count
    },
    listener(hint) {
      if (hint.eventType === 'hook_received') count++
    },
  }
}

declare namespace rotate {
  type Options = {
    handoffs: Journal.Replicas
    hold: Journal.Hold | undefined
    key: string
    replicas: Journal.Replicas | undefined
    rotation: Rotate
    session: Session | undefined
  }
}

function adopted(state: SessionState): boolean {
  return state.effects.get(Journal.attempt(state, { key: adoptedKey }))?.status === 'completed'
}

function rotatedAway(state: SessionState, key: string): boolean {
  const status = state.effects.get(key)?.status
  return status === 'running' || status === 'completed'
}

function requestOf(ctx: DriveContext, id: string): string {
  return (ctx.config as { rotated?: Rotated } | undefined)?.rotated ? `${ctx.runId}.${id}` : id
}

function holdClosed(state: SessionState): boolean {
  for (let n = state.effectOrder.length - 1; n >= 0; n--)
    if (
      state.effectOrder[n]!.name === Journal.holdStep ||
      state.effectOrder[n]!.name === Journal.heldStep
    )
      return state.effectOrder[n]!.status === 'completed'
  return true
}

export declare namespace isIdle {
  type Options = {
    batches: number
  }
}

export function waiting(state: SessionState): Submission[] {
  let cache = waitingCaches.get(state)
  if (
    !cache ||
    cache.checkedEffects > state.effectOrder.length ||
    cache.checkedSubmissions > state.submissions.length
  ) {
    cache = {
      checkedEffects: 0,
      checkedSubmissions: 0,
      openEffects: new Map(),
      pending: [],
      resolved: new Set(),
    }
    waitingCaches.set(state, cache)
  }
  const resolves = (record: SessionState['effectOrder'][number]) =>
    record.status === 'completed' || record.status === 'failed' || record.name === Journal.heldStep
  for (const [index, previous] of cache.openEffects) {
    const current = state.effectOrder[index]
    if (!current) {
      cache.openEffects.delete(index)
      continue
    }
    if (current !== previous) cache.openEffects.set(index, current)
    if (resolves(current)) {
      for (const id of current.placed) cache.resolved.add(id)
      cache.openEffects.delete(index)
    }
  }
  for (; cache.checkedEffects < state.effectOrder.length; cache.checkedEffects++) {
    const record = state.effectOrder[cache.checkedEffects]!
    if (resolves(record)) {
      for (const id of record.placed) cache.resolved.add(id)
    } else if (record.placed.length > 0) {
      cache.openEffects.set(cache.checkedEffects, record)
    }
  }
  for (; cache.checkedSubmissions < state.submissions.length; cache.checkedSubmissions++) {
    const submission = state.submissions[cache.checkedSubmissions]!
    if (submission.kind !== 'chaos' && submission.kind !== 'withdraw')
      cache.pending.push(submission)
  }
  if (cache.pending.length === 0) return []
  const remaining: Submission[] = []
  for (const submission of cache.pending) {
    if (!state.withdrawn.has(submission.id) && !cache.resolved.has(submission.id))
      remaining.push(submission)
  }
  cache.pending = remaining
  return [...remaining]
}

async function place(
  ctx: DriveContext,
  journal: Journal.Journal,
  runtime: AgentRuntime.AgentRuntime,
  submission: Submission,
  thinking: Contracts.Thinking | undefined,
  limit: number | undefined,
  hand?: string,
  workspace?: FileSystem.FileSystem,
  seesImages = true,
): Promise<{ thinking: Contracts.Thinking | undefined; submitted?: true }> {
  if (cancels(submission)) {
    await cancelTurn(
      ctx,
      journal,
      runtime,
      submission,
      (await runtime.pending(scope))[0]?.report.request_id,
    )
    return { thinking }
  }
  const command = commanded(submission)
  if (command) {
    await control(ctx, journal, runtime, submission, command)
    return { thinking }
  }
  if (exceeds(ctx.state(), { id: submission.id, limit })) {
    await ctx.effect(
      `nanocode.place:${submission.id}`,
      {
        name: 'nanocode.refused',
        replay: 'safe',
        placed: [submission.id],
        input: { request_id: submission.id },
      },
      async () => ({ refused: 'limit' }),
    )
    ctx.live({
      type: 'error',
      message: `this session takes at most ${limit} prompts; start a new session`,
      request_id: submission.id,
    })
    return { thinking }
  }
  const effortLevel =
    submission.kind === 'prompt' ? effortCommand.exec(submission.text ?? '') : null
  if (effortLevel) {
    const level = effortLevel[1] as Contracts.Thinking
    const outcome = (await ctx.effect(
      `nanocode.place:${submission.id}`,
      {
        name: 'nanocode.effort',
        replay: 'safe',
        placed: [submission.id],
        input: { thinking: level },
      },
      () =>
        runtime.checkThinking(level).then(
          () => ({ thinking: level }),
          (error: unknown) => ({ error: error instanceof Error ? error.message : String(error) }),
        ),
    )) as { thinking?: Contracts.Thinking; error?: string }
    ctx.live(
      outcome.thinking
        ? { type: 'effort', thinking: outcome.thinking, request_id: submission.id }
        : { type: 'error', message: outcome.error, request_id: submission.id },
    )
    return { thinking: outcome.thinking ?? thinking }
  }
  const attached = Attachments.parse(submission.text ?? '')
  const images: string[] = []
  for (const file of attached.files) {
    if (workspace) await Files.write(workspace, file.path, file.bytes)
    const type = Files.sniff(file.bytes)
    if (
      seesImages &&
      Files.promptImageTypes.has(type) &&
      images.length < Files.maxPromptAttachments
    )
      images.push(Files.dataUrl(file.bytes, type))
  }
  const submitted = await runtime.submit(scope, {
    request_id: requestOf(ctx, submission.id),
    prompt: attached.text,
    ...(images.length ? { images } : {}),
    ...(hand ? { hand } : {}),
    metadata: { kind: submission.kind, ...(thinking ? { thinking } : {}) },
  })
  journal.place([submission.id])
  if (submitted.submitted === 'too_large')
    ctx.live({
      type: 'error',
      message: `the prompt needs ${submitted.bytes} bytes and the session log stores ${submitted.limit}`,
    })
  else if (submitted.submitted === 'conflict')
    ctx.live({
      type: 'error',
      message: `message ${submission.id} was already submitted with another prompt`,
    })
  return { thinking, submitted: true }
}

async function steer(
  ctx: DriveContext,
  journal: Journal.Journal,
  runtime: AgentRuntime.AgentRuntime,
  driving: Promise<unknown>,
  active: string,
  limit: number | undefined,
  placed: Set<string>,
): Promise<void> {
  let done = false
  const finished = driving.then(
    () => {
      done = true
    },
    () => {
      done = true
    },
  )
  for (;;) {
    await Promise.race([finished, submitted(ctx)])
    if (done || ctx.signal.aborted) return
    await ctx.refresh()
    for (const submission of waiting(ctx.state())) {
      if (placed.has(submission.id)) continue
      if (cancels(submission)) {
        await cancelTurn(ctx, journal, runtime, submission, active)
        continue
      }
      const command = commanded(submission)
      if (command) {
        await control(ctx, journal, runtime, submission, command)
        continue
      }
      if (submission.kind !== 'steer' || exceeds(ctx.state(), { id: submission.id, limit }))
        continue
      const attached = Attachments.parse(submission.text ?? '')
      if (attached.files.length > 0) continue
      if (!(await runtime.steer(requestOf(ctx, submission.id), attached.text))) continue
      journal.place([submission.id])
      placed.add(submission.id)
      ctx.live({ type: 'steered', request_id: submission.id })
    }
  }
}

async function cancelTurn(
  ctx: DriveContext,
  journal: Journal.Journal,
  runtime: AgentRuntime.AgentRuntime,
  submission: Submission,
  active: string | undefined,
): Promise<void> {
  const turn = active
    ? (await runtime.cancel(scope, active, { cancelled: true, error: 'request cancelled' })).turn
    : null
  await journal.durable()
  await ctx.effect(
    `nanocode.place:${submission.id}`,
    {
      name: 'nanocode.cancel',
      replay: 'safe',
      placed: [submission.id],
      input: { request_id: active ?? null },
    },
    async () => ({ cancelled: turn?.report.status ?? null }),
  )
}

async function control(
  ctx: DriveContext,
  journal: Journal.Journal,
  runtime: AgentRuntime.AgentRuntime,
  submission: Submission,
  command: SubagentCommand,
): Promise<void> {
  const outcome = (await ctx.effect(
    `nanocode.place:${submission.id}`,
    { name: 'nanocode.subagent', replay: 'safe', placed: [submission.id], input: command },
    async (): Promise<SubagentOutcome> => {
      try {
        if (command.action === 'close')
          return { ok: { agents: await runtime.subagents.close(command.agent_id) } }
        if (command.action === 'interrupt')
          return { ok: { agents: await runtime.subagents.interrupt(command.agent_id) } }
        if (command.action === 'send_user_message') {
          const receipt = await runtime.subagents.sendUserMessage(command.agent_id, {
            message: command.message,
            priority: command.priority,
          })
          await journal.durable()
          return { ok: receipt }
        }
        if (command.action === 'side_question')
          return {
            ok: await runtime.subagents.sideQuestion(command.agent_id, {
              question: command.question,
            }),
          }
        return { error: `unknown subagent action ${(command as { action: unknown }).action}` }
      } catch (error) {
        return { error: error instanceof Error ? error.message : String(error) }
      }
    },
  )) as SubagentOutcome
  ctx.live({ type: 'subagent_control', request_id: submission.id, ...command, ...outcome } as never)
}

export function commanded(submission: Submission): SubagentCommand | undefined {
  if (submission.kind !== 'steer' || !submission.text?.startsWith(subagentText)) return undefined
  try {
    return JSON.parse(submission.text.slice(subagentText.length)) as SubagentCommand
  } catch {
    return undefined
  }
}

function submitted(ctx: DriveContext): Promise<void> {
  return new Promise((resolve) => {
    let unsubscribe: (() => void) | undefined
    const timer = ctx.onHint ? undefined : setTimeout(done, waitPollMs)
    unsubscribe = ctx.onHint?.((hint) => {
      if (hint.eventType === 'hook_received') done()
    })
    function done() {
      clearTimeout(timer)
      unsubscribe?.()
      resolve()
    }
  })
}

async function callTool(
  ctx: DriveContext,
  journal: Journal.Journal,
  tools: Map<string, HostTool>,
  name: string,
  input: unknown,
  signal: AbortSignal,
  options: { callId: string },
): Promise<unknown> {
  const { callId } = options
  const tool = tools.get(name)
  if (!tool) throw new Error(`no host tool is named ${name}`)
  if (tool.replay === 'safe') return tool.execute(input, { ctx, progress: () => undefined, signal })
  try {
    await journal.durable()
    return await ctx.effect(
      `tool:${callId}`,
      { name: `tool.${name}`, replay: tool.replay, input },
      (io) =>
        tool.execute(input, hostToolIO(io, ctx, { signal: AbortSignal.any([signal, io.signal]) })),
    )
  } catch (error) {
    if (error instanceof EffectFailure)
      throw new Error(
        error.error.interrupted
          ? `${name} was interrupted before it reported a result, so it may have run`
          : error.message,
      )
    ctx.halt?.(error)
    throw error
  }
}

function arrival(ctx: DriveContext, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      off?.()
      signal.removeEventListener('abort', done)
      ctx.signal.removeEventListener('abort', done)
      resolve()
    }
    const off = ctx.onHint?.((hint) => {
      if (hint.eventType === 'hook_received') void ctx.refresh().then(done, done)
    })
    signal.addEventListener('abort', done, { once: true })
    ctx.signal.addEventListener('abort', done, { once: true })
    void ctx.refresh().then(() => {
      if (signal.aborted || waiting(ctx.state()).length > 0) done()
    }, done)
  })
}

async function lingered(ctx: DriveContext, ms: number): Promise<boolean> {
  const idle = AbortSignal.timeout(ms)
  for (;;) {
    if (waiting(ctx.state()).length > 0) return true
    if (idle.aborted || ctx.signal.aborted) return false
    await arrival(ctx, idle)
  }
}

function changed(runtime: AgentRuntime.AgentRuntime, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, waitPollMs)
    void runtime.changed(signal).then(() => {
      clearTimeout(timer)
      resolve()
    })
  })
}

function modelCall(logged: Contracts.LoggedEvent): ModelCall | undefined {
  const known = Published.agentType(logged)
  if (known !== undefined && known !== 'model.call.completed') return undefined
  const body = logged.event as {
    source?: string
    event?: {
      type: string
      payload: {
        call_index: number
        duration_ns: number
        time_to_first_output_ns: number | null
        timing?: { replayed?: boolean }
        usage?: {
          input_tokens?: number
          input_tokens_details?: { cached_tokens?: number }
          output_tokens?: number
        }
      }
    }
  }
  if (body.source !== 'agent' || body.event?.type !== 'model.call.completed') return undefined
  const { call_index, duration_ns, time_to_first_output_ns, timing, usage } = body.event.payload
  return {
    index: call_index,
    replayed: timing?.replayed ?? false,
    first_output_ms: time_to_first_output_ns === null ? null : time_to_first_output_ns / 1e6,
    duration_ms: duration_ns / 1e6,
    input_tokens: usage?.input_tokens ?? 0,
    cached_tokens: usage?.input_tokens_details?.cached_tokens ?? 0,
    output_tokens: usage?.output_tokens ?? 0,
  }
}

function cancels(submission: Submission): boolean {
  return submission.kind === 'steer' && submission.text === cancelText
}

function publisher(emit: (event: unknown) => void): (events: Contracts.LoggedEvent[]) => void {
  const calls = new Map<string, number>()
  const quiet = new Set<string>()
  const streamedText = new Set<string>()
  return (events) => {
    for (const logged of events) {
      if (
        (logged.event as { event?: { type?: unknown } } | undefined)?.event?.type ===
        'assistant.message'
      )
        continue
      const live = LiveEvent.fromLogged(logged) as
        | (Record<string, unknown> & { type: string })
        | undefined
      if (!live) continue
      const parent = typeof live['parent'] === 'string' ? live['parent'] : undefined
      const id = typeof live['call_id'] === 'string' ? live['call_id'] : undefined
      const requestId = typeof live['request_id'] === 'string' ? live['request_id'] : undefined
      if (live.type === 'text' && requestId && typeof live['delta'] === 'string' && live['delta'])
        streamedText.add(requestId)
      if (live.type === 'turn' && requestId) {
        if (streamedText.delete(requestId) && live['status'] === 'completed') delete live['message']
      }
      if (live.type === 'tool_end') {
        if (typeof live['structured'] !== 'object' || live['structured'] === null)
          delete live['structured']
      }
      if (
        live.type === 'tool_start' &&
        parent &&
        id &&
        live['name'] === 'wasm' &&
        (live['args'] as { op?: unknown } | undefined)?.op === 'call'
      ) {
        const count = (calls.get(parent) ?? 0) + 1
        calls.set(parent, count)
        if (count > streamedWasmCalls) {
          quiet.add(id)
          continue
        }
      }
      if (
        (live.type === 'tool_end' || live.type === 'tool_input' || live.type === 'tool_output') &&
        id &&
        quiet.has(id)
      ) {
        if (live.type === 'tool_end') quiet.delete(id)
        continue
      }
      if (live.type === 'tool_end' && id && calls.has(id)) {
        const skipped = (calls.get(id) ?? 0) - streamedWasmCalls
        calls.delete(id)
        if (skipped > 0)
          emit({
            type: 'tool_output',
            call_id: id,
            text: skipped + ' more wasm calls in this cell were not streamed',
          })
      }
      emit(live)
    }
  }
}
