import type * as Bash from '../../bash/Bash.ts'
import * as Contracts from '../../Contracts.ts'
import * as HostCells from '../../HostCells.ts'
import type * as Remote from '../../Remote.ts'
import type * as App from '../App.ts'
import { headerJson } from './Http.ts'

export type Child = { parent: string; parent_session_id: string; spec: Contracts.ChildOpen }

export type Fetch = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>

export type HandExecutor = Remote.Executor<WebSocket>

export type Host = {
  blocked(): boolean
  chaos(name: string): void
  children: {
    cancel(id: string, requestId: string): Promise<void>
    close(id: string): Promise<void>
    open(spec: Contracts.ChildOpen): void
    pending(
      id: string,
    ): Promise<{ instruction_revision: number | null; prompt: string; request_id: string } | null>
    run(
      id: string,
      requestId: string,
      prompt: string,
      revision: number | null,
    ): Promise<Contracts.ChildStart>
    steer(id: string, requestId: string, steerId: string | null, prompt: string): Promise<boolean>
    wait(id: string, requestId: string): Promise<Contracts.ChildTurn>
  }
  count(name: 'host_tool_calls' | 'model_dispatches'): void
  diagnostic(header: string | null, timing: Contracts.RuntimeTiming): void
  dispatched(): void
  dispatching(): void
  durable(): Promise<void>
  egress(): App.PrivateBinding
  finishing(id: string): Record<string, unknown>
  grant(): unknown
  hand: {
    active(change: 1 | -1): void
    allowed(connection: string): Promise<boolean>
    cancel(id: number): void
    executor(connection: string): HandExecutor | undefined
    record(connection: string, request: Contracts.RemoteRequest): Promise<void> | void
    recover(request: { call_id?: unknown; session_id?: unknown }): Promise<{ frame: string } | null>
  }
  modelStarted(): void
  modelStreamOutcome?(outcome: { producedOutput: boolean; stalled: boolean }): void
  parent: {
    subagent(): Promise<Contracts.Subagent | null>
    tool(name: string, input: unknown, context: unknown): Promise<unknown>
  }
  signal?: (() => AbortSignal) | undefined
  sleep: ((milliseconds: number, signal: AbortSignal) => Promise<void>) | undefined
  spares: {
    adopt(
      request: Contracts.SpareSocket['request'],
      signal: AbortSignal,
    ): Promise<Contracts.SpareSocket | undefined>
    keep(spare: Contracts.SpareSocket): void
    park(request: Contracts.SpareSocket['request'], handshake: Promise<Response>): void
    take(request: Contracts.SpareSocket['request']): Contracts.SpareSocket | undefined
  }
}

export const codexSwitches = [
  'compact_instructions',
  'lean_tool_arguments',
  'lenient_patches',
  'verification_requested',
  'single_verification',
] as const

export const finishLevers = [
  'async_tools',
  'brief_final',
  'brief_finish',
  'finish_ambiguity',
  'finish_check',
  'fold_finish',
  'headless',
  'lean_cells',
  'low_effort_rounds',
  'omit_media_on_empty_cut',
  'persist_finish',
  'skip_finish_check',
  'stop_at_target',
] as const

const cellInterruptChecks = 500

export const recoveryDelayMs = 30_000
export const eventPageDefaultBytes = 2 * 1024 * 1024
export const eventPageMaxBytes = 16 * 1024 * 1024
export const eventPageSize = 128
export const eventTailBytes = 4 * 1024 * 1024
export const eventCoalesceMs = 100
export const eventStreamKeepaliveMs = 5_000
export const modelSocketLingerMs = 30_000
export const remoteMaxFrameBytes = 1024 * 1024
export const remoteTimeoutMs = 30_000

export const waitUntilSliceMs = 20_000

export const waitUntilHardCapMs = 24_000
export const runtimeMemoryBudgetBytes = 48 * 1024 * 1024
export const isolateMemoryBudgetBytes = 80 * 1024 * 1024
export const isolateReadCeilingBytes = 104 * 1024 * 1024
export const maxConcurrentActiveRuntimes = 12
export const maxConcurrentReadOnlyRuntimes = 4
export const runtimeFloorBytes = 4 * 1024 * 1024
export const runtimeJsOverheadBytes = 1_572_864
export const workspaceShellOverheadBytes = 4 * 1024 * 1024
export const snapshotGates = 96
export const snapshotBytes = 4 * 1024 * 1024

export function codexOptions(
  descriptor: App.SessionDescriptor,
): Contracts.CodexOptions | undefined {
  const options: Contracts.CodexOptions = {}
  for (const name of codexSwitches) if (descriptor[name] === true) options[name] = true
  if (descriptor.cyber_access_program !== undefined)
    options.cyber_access_program = descriptor.cyber_access_program
  if (descriptor.max_output_tokens !== undefined)
    options.max_output_tokens = descriptor.max_output_tokens
  if (descriptor.min_wait_ms !== undefined) options.min_wait_ms = descriptor.min_wait_ms
  return Object.keys(options).length === 0 ? undefined : options
}

export function config<E extends App.Env>(
  descriptor: App.SessionDescriptor,
  options: config.Options<E>,
): Contracts.AgentConfiguration {
  const {
    app,
    attached,
    both,
    child,
    codexEndpoint,
    date,
    enabled,
    env,
    hands,
    limits,
    mcpServers,
    model,
    other,
    otherLimits,
    provider,
    scope,
    sessionId,
    shell,
  } = options
  const wire = Contracts.wireProvider(provider, model)
  const codex =
    app.beforeModelDispatch && provider === 'codex' && descriptor.subscription
      ? { ...codexOptions(descriptor), subscription_https: true }
      : codexOptions(descriptor)

  return {
    scope,
    session_id: sessionId,
    provider,
    model,
    ...(descriptor.thinking === undefined ? {} : { thinking: descriptor.thinking }),
    ...limits,
    ...((descriptor.provider === 'claude' || descriptor.provider === 'pi') &&
    descriptor.max_output_tokens !== undefined
      ? { max_tokens: descriptor.max_output_tokens }
      : {}),
    ...(descriptor.context_window === undefined
      ? {}
      : { auto_compact_window_tokens: descriptor.context_window }),
    ...(codex === undefined ? {} : { codex_options: codex }),
    subscription: descriptor.subscription,
    endpoint:
      provider === 'codex'
        ? wire === 'claude'
          ? 'https://api.anthropic.com/v1'
          : codexEndpoint
        : provider === 'antigravity'
          ? descriptor.subscription
            ? 'https://daily-cloudcode-pa.googleapis.com'
            : 'https://generativelanguage.googleapis.com'
          : provider === 'pi'
            ? wire === 'claude'
              ? `https://api.anthropic.com/v1/messages${descriptor.subscription ? '?beta=true' : ''}`
              : codexEndpoint
            : wire === 'codex'
              ? `${codexEndpoint}/responses`
              : `https://api.anthropic.com/v1/messages${descriptor.subscription ? '?beta=true' : ''}`,
    ...(descriptor.provider === 'antigravity' && descriptor.subscription
      ? { google: { auth: 'antigravity' as const } }
      : {}),
    ...(provider === 'codex' && wire === 'codex' && workersAiModel(descriptor.model)
      ? {
          gateway: 'workers_ai' as const,
          cloudflare_account_id: env.WORKERS_AI_ACCOUNT_ID,
        }
      : {}),
    ...(both
      ? {
          providers: {
            [other]: {
              endpoint:
                other === 'codex'
                  ? 'https://api.openai.com/v1'
                  : 'https://api.anthropic.com/v1/messages',
              ...(otherLimits?.max_tokens === undefined
                ? {}
                : { max_tokens: otherLimits.max_tokens }),
              ...(app.instructions ? { instructions: app.instructions } : {}),
            },
          },
        }
      : {}),
    remote: enabled,
    executor: descriptor.executor_id,
    ...(child
      ? { subagents: false, child_lineage: child.spec.lineage }
      : provider === 'pi' || provider === 'antigravity'
        ? { subagents: false }
        : (descriptor.subagents ?? app.subagents) === undefined
          ? {}
          : { subagents: descriptor.subagents ?? app.subagents }),
    ...(app.remoteSubagents && !child && provider !== 'pi' && provider !== 'antigravity'
      ? { remote_children: true }
      : {}),
    ...((app.durableSubagents || app.remoteSubagents) &&
    !child &&
    provider !== 'pi' &&
    provider !== 'antigravity' &&
    (descriptor.subagents ?? app.subagents) !== false
      ? { subagent_facts: 'resume' as const }
      : {}),
    ...(app.hedge ? { hedge: app.hedge } : {}),
    ...(app.maxConcurrentSubagents === undefined
      ? !child && descriptor.provider === 'codex'
        ? { max_concurrent_subagents: 3 }
        : {}
      : { max_concurrent_subagents: app.maxConcurrentSubagents }),
    ...(app.subagentBudgets ? { subagent_budgets: true } : {}),
    cell_interrupt_checks: cellInterruptChecks,
    cell_memory_bytes: Math.floor(runtimeMemoryBudgetBytes / 2),
    ...(app.cells || env.LOADER || HostCells.available() ? { host_cells: true } : {}),
    cell_yield_ms:
      app.cellYieldMs ?? Math.max(45_000, (app.recoveryDelayMs ?? recoveryDelayMs) + 15_000),
    ...(descriptor.claude_orchestration === undefined
      ? {}
      : { claude_orchestration: descriptor.claude_orchestration }),
    ...(descriptor.codex_orchestration === undefined
      ? {}
      : { codex_orchestration: descriptor.codex_orchestration }),
    ...(descriptor.codesign === false ? { codesign: false } : {}),
    ...(descriptor.deadline === undefined ? {} : { deadline: descriptor.deadline }),
    ...(descriptor.escalate === undefined ? {} : { escalate: descriptor.escalate }),
    ...(descriptor.tool_result_tokens === undefined
      ? {}
      : { tool_result_tokens: descriptor.tool_result_tokens }),
    ...(descriptor.finish_check_min_requests === undefined
      ? {}
      : { finish_check_min_requests: descriptor.finish_check_min_requests }),
    ...(descriptor.finish_retries === undefined
      ? {}
      : { finish_retries: descriptor.finish_retries }),
    ...(descriptor.late_finish_check_ms === undefined
      ? {}
      : { late_finish_check_ms: descriptor.late_finish_check_ms }),
    ...(descriptor.result_effort === undefined ? {} : { result_effort: descriptor.result_effort }),
    ...(descriptor.async_tool_yield_ms === undefined
      ? {}
      : { async_tool_yield_ms: descriptor.async_tool_yield_ms }),
    ...(descriptor.yield_floor_ms === undefined
      ? {}
      : { yield_floor_ms: descriptor.yield_floor_ms }),
    ...(descriptor.stall_nudge_ms === undefined
      ? {}
      : { stall_nudge_ms: descriptor.stall_nudge_ms }),
    ...(descriptor.yield_share === undefined ? {} : { yield_share: descriptor.yield_share }),
    ...(descriptor.refusal_fallback === undefined
      ? {}
      : { refusal_fallback: descriptor.refusal_fallback }),
    ...Object.fromEntries(
      finishLevers.filter((lever) => descriptor[lever] === true).map((lever) => [lever, true]),
    ),
    ...withHand(app.instructions, hands ? app.handInstructions : undefined),
    hands,
    attached_hands: attached,
    ...(descriptor.hand === undefined ? {} : { prompt_hand: descriptor.hand }),
    event_coalesce_ms: eventCoalesceMs,
    live_deltas: true,
    ...(descriptor.web_search === undefined ? {} : { web_search: descriptor.web_search }),
    stream_tool_input: true,
    tools: child
      ? [...(app.tools?.definitions ?? []), ...child.spec.tools]
      : app.tools?.definitions,
    ...(mcpServers.length ? { mcp_servers: mcpServers } : {}),
    ...(shell ? { workspace: shell.cwd } : {}),
    ...((descriptor.provider === 'codex' || descriptor.provider === 'claude' || both) &&
    app.workspace !== false
      ? {
          environment: {
            cwd: shell?.cwd ?? app.workspace?.cwd ?? '/workspace',
            date: date(),
          },
        }
      : {}),
  }
}

export declare namespace config {
  type Options<E extends App.Env> = {
    app: App.create.Options<E>
    attached: readonly { connection: string; hand: string }[]
    both: boolean
    child: Child | undefined
    codexEndpoint: string
    date(): string
    enabled: boolean
    env: E
    hands: boolean
    limits: App.create.Limits | undefined
    mcpServers: Contracts.McpServer[]
    model: string | undefined
    other: 'claude' | 'codex'
    otherLimits: App.create.Limits | undefined
    provider: Contracts.ModelProvider
    scope: string
    sessionId: string
    shell: Pick<Bash.Bash, 'cwd' | 'workspace'> | undefined
  }
}

export function modelBody(request: {
  body: Uint8Array | ReadableStream<Uint8Array>
  length: number
}): Uint8Array<ArrayBuffer> | ReadableStream<Uint8Array> {
  return request.body instanceof Uint8Array
    ? (request.body as Uint8Array<ArrayBuffer>)
    : request.body
}

export function raced<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) return Promise.reject(signal.reason)
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason)
    signal.addEventListener('abort', abort, { once: true })
    promise.then(
      (value) => {
        signal.removeEventListener('abort', abort)
        resolve(value)
      },
      (error: unknown) => {
        signal.removeEventListener('abort', abort)
        reject(error)
      },
    )
  })
}

function combineSignals(signal: AbortSignal, hostSignal: AbortSignal | undefined): AbortSignal {
  if (!hostSignal || signal === hostSignal) return signal
  if (typeof AbortSignal.any === 'function') return AbortSignal.any([signal, hostSignal])
  const controller = new AbortController()
  const abort = (source: AbortSignal) => {
    if (!controller.signal.aborted) controller.abort(source.reason)
  }
  if (signal.aborted) abort(signal)
  else if (hostSignal.aborted) abort(hostSignal)
  else {
    signal.addEventListener('abort', () => abort(signal), { once: true })
    hostSignal.addEventListener('abort', () => abort(hostSignal), { once: true })
  }
  return controller.signal
}

export function runtime<E extends App.Env>(
  descriptor: App.SessionDescriptor,
  options: runtime.Options<E>,
): Contracts.RuntimeOptions {
  const { app, authority, child, codexEndpoint, env, host, mcp, outbound, shell } = options
  const owner = {}

  const cells =
    typeof app.cells === 'function'
      ? app.cells(env)
      : (app.cells ??
        (env.LOADER
          ? HostCells.create({
              evaluate: (() => {
                const loader = env.LOADER!
                let pending: Promise<HostCells.Evaluate> | undefined
                return async (source, context) => {
                  const evaluate = await (pending ??= import('../LoaderCells.ts').then((mod) =>
                    mod.create({ loader }),
                  ))
                  return evaluate(source, context)
                }
              })(),
            })
          : HostCells.available()
            ? HostCells.create()
            : undefined))

  return {
    ...(app.loopGuard
      ? {
          loopGuard: async (invocation, signal) => {
            const combined = combineSignals(signal, host.signal?.())
            const check = () => {
              combined.throwIfAborted()
              if (host.blocked()) throw new Error('request authority stopped')
            }
            check()
            await host.durable()
            check()
            const decision = await app.loopGuard!(
              { authority, grant: host.grant(), invocation },
              env,
              combined,
            )
            check()
            return decision
          },
        }
      : {}),
    ...(cells ? { cells } : {}),
    ...(shell ? { workspace: shell.workspace() } : {}),
    ...(descriptor.project_instructions && !child
      ? { instructions: descriptor.project_instructions }
      : {}),
    ...(mcp.store || mcp.waitUntil
      ? {
          mcp: {
            ...(mcp.store ? { store: mcp.store } : {}),
            ...(mcp.waitUntil ? { waitUntil: mcp.waitUntil } : {}),
          },
        }
      : {}),
    fetch: (input, init, subagent) =>
      subagent ? options.fetch.guarded(subagent)(input, init) : options.fetch.cell(input, init),
    ...(app.remoteSubagents && !child
      ? {
          children: {
            open: async (spec: Contracts.ChildOpen) => {
              host.children.open(spec)
            },
            pending: (id: string) => host.children.pending(id),
            run: (id: string, requestId: string, prompt: string, revision: number | null) =>
              host.children.run(id, requestId, prompt, revision),
            steer: (id: string, requestId: string, steerId: string | null, prompt: string) =>
              host.children.steer(id, requestId, steerId, prompt),
            cancel: async (id: string, requestId: string | null) => {
              if (requestId === null)
                throw new Error('a remote child cancels only an identified turn')
              await host.children.cancel(id, requestId)
            },
            close: (id: string) => host.children.close(id),
            wait: (id: string, requestId: string) => host.children.wait(id, requestId),
          },
        }
      : {}),
    ...(child
      ? {
          childTool: (name: string, input: unknown, context: unknown) =>
            host.parent.tool(name, input, context),
          childSubagent: () => host.parent.subagent(),
        }
      : {}),
    ...(app.claudeHooks
      ? {
          claudeHooks: {
            ...(app.claudeHooks.before
              ? {
                  before: async (call: Contracts.ClaudeBeforeTool, signal: AbortSignal) => {
                    if (host.blocked()) throw new Error('request authority stopped')
                    await host.durable()
                    if (host.blocked()) throw new Error('request authority stopped')
                    const combined = combineSignals(signal, host.signal?.())
                    combined.throwIfAborted()
                    const result = await app.claudeHooks!.before!(
                      { ...call, authority, grant: host.grant() },
                      env,
                      combined,
                    )
                    combined.throwIfAborted()
                    if (host.blocked()) throw new Error('request authority stopped')
                    return result
                  },
                }
              : {}),
            ...(app.claudeHooks.lifecycle
              ? {
                  lifecycle: {
                    call: async (call: Contracts.ClaudeLifecycleCall, signal: AbortSignal) => {
                      if (host.blocked()) throw new Error('request authority stopped')
                      await host.durable()
                      if (host.blocked()) throw new Error('request authority stopped')
                      const combined = combineSignals(signal, host.signal?.())
                      combined.throwIfAborted()
                      const result = await app.claudeHooks!.lifecycle!.call(
                        { ...call, authority, grant: host.grant() },
                        env,
                        combined,
                      )
                      combined.throwIfAborted()
                      if (host.blocked()) throw new Error('request authority stopped')
                      return result
                    },
                    events: app.claudeHooks.lifecycle.events,
                  },
                }
              : {}),
          },
        }
      : {}),
    tools: app.tools && {
      call: async (name, input, signal, context) => {
        if (host.blocked()) throw new Error('request authority stopped')
        await host.durable()
        host.count('host_tool_calls')
        host.chaos(name)
        return app.tools!.call(
          {
            authority: {
              account_id: authority.account_id,
              session_id: authority.session_id,
              session_name: authority.session_name,
            },
            name,
            input,
            context,
            grant: host.grant(),
          },
          env,
          combineSignals(signal, host.signal?.()),
        )
      },
      ...(app.tools.recover
        ? {
            recover: async (
              name: string,
              signal: AbortSignal,
              context: Contracts.ToolCallContext,
            ) => {
              if (host.blocked()) throw new Error('request authority stopped')
              await host.durable()
              return app.tools!.recover!(
                {
                  authority: {
                    account_id: authority.account_id,
                    session_id: authority.session_id,
                    session_name: authority.session_name,
                  },
                  context,
                  grant: host.grant(),
                  name,
                },
                env,
                combineSignals(signal, host.signal?.()),
              )
            },
          }
        : {}),
    },
    remote: {
      failed: () => outbound.failed(),
      execute: async (request: any, id: number) => {
        if (request.op === 'remote_recover') return host.hand.recover(request)
        if (request.op === 'remote_record') {
          if (request.connection != null) await host.hand.record(request.connection, request)
          return null
        }
        const executor =
          request.connection != null
            ? host.hand.executor(request.connection)
            : await outbound.connecting
        if (!executor)
          throw new Contracts.RemoteRefusalError(
            request.connection != null
              ? 'hand is not connected'
              : 'remote executor is not configured',
          )
        if (request.connection != null && request.op === 'remote_catalog') executor.claim(owner)
        else if (request.connection != null && !executor.owns(owner)) {
          if (request.op === 'remote_send')
            throw new Contracts.RemoteRefusalError('hand connection moved to a newer runtime')
          return request.op === 'remote_poll'
            ? { closed: 'connection moved to a newer runtime' }
            : null
        }
        if (request.op === 'remote_send' && request.durable !== false) {
          try {
            await host.durable()
          } catch (error) {
            throw new Contracts.RemoteRefusalError(
              error instanceof Error ? error.message : String(error),
            )
          }
        }
        if (request.op === 'remote_send' && request.dispatches && host.blocked()) {
          setTimeout(() => void executor.dispose(), 0)
          throw new Contracts.RemoteRefusalError('request authority stopped')
        }
        if (
          request.op === 'remote_send' &&
          request.connection != null &&
          !(await host.hand.allowed(request.connection))
        ) {
          setTimeout(() => void executor.dispose(), 0)
          throw new Contracts.RemoteRefusalError("the hand's access token expired or was revoked")
        }
        if (request.op === 'remote_send' && request.dispatches && request.connection != null)
          void Promise.resolve(host.hand.record(request.connection, request)).catch(() => undefined)
        host.hand.active(1)
        try {
          const hostSignal = host.signal?.()
          const executing = executor.execute(
            request.op === 'remote_send' && request.connection != null
              ? attributed(request)
              : request,
            id,
          )
          if (!hostSignal) return await executing
          if (hostSignal.aborted) {
            executor.cancel(id)
            throw hostSignal.reason
          }
          const onHostAbort = () => executor.cancel(id)
          hostSignal.addEventListener('abort', onHostAbort, { once: true })
          try {
            return await raced(executing, hostSignal)
          } finally {
            hostSignal.removeEventListener('abort', onHostAbort)
          }
        } finally {
          host.hand.active(-1)
        }
      },
      cancel: (id) => {
        outbound.cancel(id)
        host.hand.cancel(id)
      },
      dispose: async () => {
        await outbound.connecting?.then(
          (value) => value.dispose(),
          () => {},
        )
      },
    },
    dispatch: async (request, signal, timing) => {
      if (host.blocked()) throw new Error('request authority stopped')
      const combinedSignal = combineSignals(signal, host.signal?.())
      host.dispatched()
      host.count('model_dispatches')
      if (request.provider == null && mcp.servers.length) {
        if (!(request.body instanceof Uint8Array))
          throw new Error('an MCP request body must arrive whole')
        const listing = (request.subagent ? mcp.fetch(request.subagent) : mcp.session)(
          request.endpoint,
          {
            method: request.method,
            headers: request.headers,
            body:
              request.method === 'GET' || request.method === 'HEAD'
                ? undefined
                : (request.body as Uint8Array<ArrayBuffer>),
            signal: combinedSignal,
          },
        )
        host.dispatching()
        return listing
      }
      const sessionWireProvider = Contracts.wireProvider(
        descriptor.provider ?? 'claude',
        descriptor.model,
      )
      const dispatch: App.ModelDispatch = {
        endpoint: request.endpoint,
        headers: request.headers,
        authority,
        length: request.length,
        origin: request.origin,
        provider: request.provider ?? sessionWireProvider,
        subagent: request.subagent,
        subscription:
          request.provider != null && request.provider !== sessionWireProvider
            ? false
            : descriptor.subscription,
        ...(descriptor.payer ? { payer: descriptor.payer } : {}),
      }
      if (app.beforeModelDispatch) {
        combinedSignal.throwIfAborted()
        await host.durable()
        if (host.blocked()) throw new Error('request authority stopped')
        combinedSignal.throwIfAborted()
        await app.beforeModelDispatch({ dispatch, grant: host.grant() }, env, combinedSignal)
        combinedSignal.throwIfAborted()
        if (host.blocked()) throw new Error('request authority stopped')
      }
      host.modelStarted()
      const responding = host.egress().fetch(
        new Request('https://egress.internal/model', {
          method: 'POST',
          signal: combinedSignal,
          headers: {
            'content-type': 'application/octet-stream',
            'x-nanocode-model': headerJson(dispatch),
          },
          body: modelBody(request),
        }),
      )
      host.dispatching()
      const response = await responding
      const diagnostic = response.headers.get('x-nanocode-model-diagnostic')
      const contentType = (response.headers.get('content-type') ?? '').toLowerCase()
      const streamIdleMs = options.app.modelStreamIdleMs ?? 300_000
      const headerIdleMs = Number(response.headers.get('x-nanocode-stream-idle-ms'))
      const effectiveStreamIdleMs =
        Number.isFinite(headerIdleMs) && headerIdleMs > 0
          ? streamIdleMs > 0
            ? Math.min(headerIdleMs, streamIdleMs)
            : headerIdleMs
          : streamIdleMs
      const watchedBody =
        response.ok &&
        response.body &&
        contentType.includes('text/event-stream') &&
        (effectiveStreamIdleMs > 0 || host.modelStreamOutcome !== undefined)
          ? watchEventStream(
              response.body,
              effectiveStreamIdleMs,
              combinedSignal,
              host.modelStreamOutcome,
            )
          : response.body
      if (diagnostic) {
        host.diagnostic(diagnostic, timing)
        const headers = new Headers(response.headers)
        headers.delete('x-nanocode-model-diagnostic')
        return new Response(watchedBody, {
          status: response.status,
          statusText: response.statusText,
          headers,
        })
      }
      if (watchedBody !== response.body) {
        return new Response(watchedBody, {
          status: response.status,
          statusText: response.statusText,
          headers: response.headers,
        })
      }
      return response
    },
    finishing: (id) => host.finishing(id),
    ...(host.sleep === undefined ? {} : { sleep: host.sleep }),
    ...(app.beforeModelDispatch
      ? {}
      : {
          socket: {
            open: async (request, signal, timing) => {
              if (host.blocked()) throw new Error('request authority stopped')
              const combinedSignal = combineSignals(signal, host.signal?.())
              host.dispatched()
              const spare =
                host.spares.take(request) ?? (await host.spares.adopt(request, combinedSignal))
              if (spare) {
                host.dispatching()
                return {
                  status: spare.status,
                  headers: spare.headers,
                  socket: spare.socket,
                  ...(spare.idle_ms === undefined ? {} : { idle_ms: spare.idle_ms }),
                  text: async () => '',
                }
              }
              const handshake = host.egress().fetch(
                new Request('https://egress.internal/socket', {
                  headers: {
                    upgrade: 'websocket',
                    'x-nanocode-socket': headerJson({
                      authority,
                      provider: request.provider,
                      endpoint: codexEndpoint + '/responses',
                      headers: request.headers,
                      origin: request.origin,
                      subagent: request.subagent,
                      subscription: descriptor.subscription,
                      ...(descriptor.payer ? { payer: descriptor.payer } : {}),
                    } satisfies App.SocketDispatch),
                  },
                }),
              )
              host.dispatching()
              let response: Response
              try {
                response = await raced(handshake, combinedSignal)
              } catch (error) {
                if (combinedSignal.aborted) host.spares.park(request, handshake)
                throw error
              }
              host.diagnostic(response.headers.get('x-nanocode-model-diagnostic'), timing)
              const socket = response.status === 101 ? (response.webSocket ?? undefined) : undefined
              socket?.accept()
              return {
                status: response.status,
                headers: response.headers,
                socket,
                idle_ms: Number(response.headers.get('x-nanocode-stream-idle-ms')),
                text: () => response.text(),
              }
            },
            admit: async () => {
              host.dispatching()
              if (host.blocked()) throw new Error('request authority stopped')
            },
            release: (spare) => host.spares.keep(spare),
          },
        }),
  }
}

export declare namespace runtime {
  type Options<E extends App.Env> = {
    app: App.create.Options<E>
    authority: App.SessionAuthority
    child: Child | undefined
    codexEndpoint: string
    env: E
    fetch: { cell: typeof fetch; guarded(subagent: Contracts.Subagent): typeof fetch }
    host: Host
    mcp: {
      fetch(subagent?: Contracts.Subagent): Fetch
      servers: Contracts.McpServer[]
      session: Fetch
      store: Contracts.McpStore | undefined
      waitUntil?: ((promise: Promise<unknown>) => void) | undefined
    }
    outbound: {
      cancel(id: number): void
      connecting: Promise<HandExecutor> | undefined
      failed(): boolean
    }
    shell: Pick<Bash.Bash, 'cwd' | 'workspace'> | undefined
    valueLimit: number
  }
}

export const workersAiModel = (model: string | undefined): boolean =>
  model === 'glm-5.3' || (model?.startsWith('@cf/') ?? false)

function attributed(request: Contracts.RemoteRequest): Contracts.RemoteRequest {
  if (!request.frames || !request.origins?.some((entry) => entry.subagent)) return request

  const frames = [...request.frames]
  for (const entry of request.origins) {
    const frame = frames[entry.index]
    if (!entry.subagent || frame === undefined || !frame.endsWith('}')) continue
    frames[entry.index] = `${frame.slice(0, -1)},"subagent":${JSON.stringify(entry.subagent)}}`
  }
  return { ...request, frames }
}

function sseLineHasOutput(line: string): boolean {
  if (!line.startsWith('data:')) return false
  const payload = line.slice(5).trim()
  if (!payload || payload === '[DONE]') return false
  try {
    const parsed = JSON.parse(payload) as Record<string, unknown>
    const type = parsed.type
    if (type === 'ping' || type === 'message_start' || type === 'message_stop') return false
    if (type === 'message_delta') {
      const usage = parsed.usage as { output_tokens?: unknown } | undefined
      return typeof usage?.output_tokens === 'number' && usage.output_tokens > 0
    }
    if (type === 'response.created' || type === 'response.in_progress') return false
    if (type === 'response.completed') {
      const response = parsed.response as
        | { output?: unknown[]; usage?: { output_tokens?: unknown } }
        | undefined
      const tokens = response?.usage?.output_tokens
      return (
        (typeof tokens === 'number' && tokens > 0) ||
        (Array.isArray(response?.output) && response.output.length > 0)
      )
    }
    return true
  } catch {
    return true
  }
}

function watchEventStream(
  body: ReadableStream<Uint8Array>,
  idleMs: number,
  signal: AbortSignal,
  onOutcome: ((outcome: { producedOutput: boolean; stalled: boolean }) => void) | undefined,
): ReadableStream<Uint8Array> {
  const reader = body.getReader()
  const decoder = new TextDecoder()
  let carry = ''
  let producedOutput = false
  let settled = false
  let timer: ReturnType<typeof setTimeout> | undefined

  const finish = (stalled: boolean) => {
    if (settled) return
    settled = true
    if (timer !== undefined) {
      clearTimeout(timer)
      timer = undefined
    }
    onOutcome?.({ producedOutput, stalled })
  }

  return new ReadableStream<Uint8Array>({
    start(controller) {
      const armTimer = () => {
        if (idleMs <= 0 || settled) return
        if (timer !== undefined) clearTimeout(timer)
        timer = setTimeout(() => {
          if (settled) return
          finish(true)
          void reader.cancel().catch(() => undefined)
          controller.error(new Error('provider response stream timed out without output'))
        }, idleMs)
      }
      const onAbort = () => {
        if (settled) return
        settled = true
        if (timer !== undefined) {
          clearTimeout(timer)
          timer = undefined
        }
        void reader.cancel().catch(() => undefined)
      }
      if (signal.aborted) onAbort()
      else signal.addEventListener('abort', onAbort, { once: true })
      armTimer()
      void (async () => {
        try {
          for (;;) {
            const next = await reader.read()
            if (settled) return
            if (next.done) {
              const tail = carry + decoder.decode()
              if (tail && sseLineHasOutput(tail)) producedOutput = true
              finish(false)
              controller.close()
              return
            }
            if (next.value.byteLength > 0) {
              const text = carry + decoder.decode(next.value, { stream: true })
              const lines = text.split(/\r?\n/)
              carry = lines.pop() ?? ''
              let chunkProgress = false
              for (const line of lines) {
                if (sseLineHasOutput(line)) {
                  producedOutput = true
                  chunkProgress = true
                }
              }
              if (chunkProgress) armTimer()
              controller.enqueue(next.value)
            }
          }
        } catch (error) {
          if (!settled) {
            finish(false)
            controller.error(error)
          }
        } finally {
          signal.removeEventListener('abort', onAbort)
        }
      })()
    },
    cancel(reason) {
      if (!settled) finish(false)
      return reader.cancel(reason)
    },
  })
}

function withHand(
  instructions: string | undefined,
  hand: string | undefined,
): { instructions?: string } {
  const text = [instructions, hand].filter(Boolean).join('\n\n')
  return text ? { instructions: text } : {}
}
