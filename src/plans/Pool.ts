import * as Egress from './Egress.ts'
import type * as Plans from './Plans.ts'
import * as Translate from './Translate.ts'

export type Candidate = {
  readonly plan: Plans.Provider
  readonly subject: string
}

export type Entry = {
  readonly calls: number
  readonly costMicro: number
  readonly failures: number
  readonly lastAt: number
  readonly virtualCost: number
}

export type Lease = {
  readonly at: number
  readonly id: string
  readonly key: string
  readonly resource: Resource
}

export type Policy = {
  readonly callTimeoutMs?: number | undefined
  readonly creditConcurrency: number
  readonly creditRestMs: number
  readonly defaultCallMicro: number
  readonly failoverAttempts: number
  readonly inputMicroPerMillion: number
  readonly leaseTtlMs: number
  readonly maxLedgerEntries: number
  readonly outputMicroPerMillion: number
  readonly planConcurrency: number
  readonly rateLimitFallbackMs: number
  readonly revokedRestMs: number
  readonly usageTailChars: number
}

export type Resource =
  | { readonly kind: 'credit' }
  | { readonly kind: 'plan'; readonly plan: Plans.Provider; readonly subject: string }

export type State = {
  readonly entries: Record<string, Entry>
  readonly rest: Record<string, number>
}

export type Usage = {
  readonly completion_tokens?: number | undefined
  readonly input_tokens?: number | undefined
  readonly output_tokens?: number | undefined
  readonly prompt_tokens?: number | undefined
}

const microScale = 1_000_000

export function acquire(state: State, options: acquire.Options): acquire.ReturnType {
  const flights = options.flights
  const now = options.now
  const policy = options.policy
  const counts = inFlightCounts(flights, { leaseTtlMs: policy.leaseTtlMs, now })
  const exclude = options.exclude
  const seen = new Set<string>()
  const ready = options.candidates.filter((candidate) => {
    const normalized = candidate.subject.toLowerCase()
    const key = planKey(normalized, candidate.plan)
    if (seen.has(key)) return false
    seen.add(key)
    if (exclude?.has(key)) return false
    return restingUntil(state, { key, now }) === null
  })

  const creditReady =
    options.creditEligible &&
    !exclude?.has('credit') &&
    restingUntil(state, { key: 'credit', now }) === null
  const creditActive = counts.get('credit') ?? 0
  const readyKeys = ready.map((candidate) =>
    planKey(candidate.subject.toLowerCase(), candidate.plan),
  )
  const base = baselineVirtual(state.entries, readyKeys)

  const chosen: Resource | null = (() => {
    if (ready.length > 0) {
      const scored = ready.map((candidate, index) => {
        const subject = candidate.subject.toLowerCase()
        const key = planKey(subject, candidate.plan)
        const entry = state.entries[key]
        const active = counts.get(key) ?? 0
        const virtualCost = (entry?.virtualCost ?? base) + active * policy.defaultCallMicro
        return {
          active,
          calls: entry?.calls ?? 0,
          index,
          lastAt: entry?.lastAt ?? 0,
          plan: candidate.plan,
          subject,
          virtualCost,
        }
      })
      scored.sort((a, b) => {
        if (a.active !== b.active) return a.active - b.active
        if (a.virtualCost !== b.virtualCost) return a.virtualCost - b.virtualCost
        if (a.calls !== b.calls) return a.calls - b.calls
        if (a.lastAt !== b.lastAt) return a.lastAt - b.lastAt
        return a.index - b.index
      })
      const best = scored[0]!
      if (
        creditReady &&
        best.active >= policy.planConcurrency &&
        creditActive < policy.creditConcurrency
      ) {
        return { kind: 'credit' }
      }
      return { kind: 'plan', plan: best.plan, subject: best.subject }
    }
    if (creditReady) return { kind: 'credit' }
    return null
  })()

  if (!chosen) return { acquired: null, state }

  const key = resourceKey(chosen)
  const nextEntries: Record<string, Entry> = state.entries[key]
    ? state.entries
    : trimEntries(
        {
          ...state.entries,
          [key]: {
            calls: 0,
            costMicro: 0,
            failures: 0,
            lastAt: 0,
            virtualCost: chosen.kind === 'plan' ? base : 0,
          },
        },
        policy.maxLedgerEntries,
      )
  const lease: Lease = {
    at: now,
    id: options.leaseId ?? crypto.randomUUID(),
    key,
    resource: chosen,
  }
  flights.set(lease.id, lease)

  return {
    acquired: { lease, resource: chosen },
    state: { entries: nextEntries, rest: state.rest },
  }
}

export declare namespace acquire {
  type Options = {
    readonly candidates: readonly Candidate[]
    readonly creditEligible: boolean
    readonly exclude?: ReadonlySet<string> | undefined
    readonly flights: Map<string, Lease>
    readonly leaseId?: string | undefined
    readonly now: number
    readonly policy: Policy
  }
  type ReturnType = {
    readonly acquired: { readonly lease: Lease; readonly resource: Resource } | null
    readonly state: State
  }
}

export function clearRest(state: State, options: clearRest.Options = {}): State {
  if (!options.key) return { entries: state.entries, rest: {} }
  const nextRest = { ...state.rest }
  delete nextRest[options.key]
  return { entries: state.entries, rest: nextRest }
}

export declare namespace clearRest {
  type Options = {
    readonly key?: string | undefined
  }
}

export function emptyState(): State {
  return { entries: {}, rest: {} }
}

export function endpointFor(provider: Plans.Provider): string {
  if (provider === 'codex') return Egress.codexResponses
  if (provider === 'antigravity') {
    return 'https://daily-cloudcode-pa.googleapis.com/v1internal:streamGenerateContent?alt=sse'
  }
  return 'https://api.anthropic.com/v1/messages?beta=true'
}

export function estimateCostMicro(
  usage: Usage | undefined,
  options: estimateCostMicro.Options,
): number {
  const policy = options.policy
  if (!usage) return policy.defaultCallMicro
  const input = usage.input_tokens ?? usage.prompt_tokens ?? 0
  const output = usage.output_tokens ?? usage.completion_tokens ?? 0
  if (input <= 0 && output <= 0) return policy.defaultCallMicro
  const micro = Math.round(
    (input * policy.inputMicroPerMillion + output * policy.outputMicroPerMillion) / microScale,
  )
  return Math.max(1, micro)
}

export declare namespace estimateCostMicro {
  type Options = {
    readonly policy: Policy
  }
}

export function inFlightCounts(
  flights: Map<string, Lease>,
  options: inFlightCounts.Options,
): Map<string, number> {
  for (const [id, lease] of flights) {
    if (options.now - lease.at >= options.leaseTtlMs) flights.delete(id)
  }
  const counts = new Map<string, number>()
  for (const lease of flights.values()) {
    counts.set(lease.key, (counts.get(lease.key) ?? 0) + 1)
  }
  return counts
}

export declare namespace inFlightCounts {
  type Options = {
    readonly leaseTtlMs: number
    readonly now: number
  }
}

export function meterResponse(response: Response, options: meterResponse.Options): Response {
  const contentType = response.headers.get('content-type') ?? ''
  if (!response.body) {
    void options.onDone(options.policy.defaultCallMicro).catch(() => undefined)
    return response
  }
  if (!contentType.includes('text/event-stream')) {
    const clone = response.clone()
    void clone
      .text()
      .then((text) =>
        options.onDone(estimateCostMicro(parseUsageFromText(text), { policy: options.policy })),
      )
      .catch(() => options.onDone(options.policy.defaultCallMicro))
      .catch(() => undefined)
    return response
  }

  const decoder = new TextDecoder()
  let settled = false
  let tail = ''
  const finish = async (text: string) => {
    if (settled) return
    settled = true
    await options
      .onDone(estimateCostMicro(parseUsageFromText(text), { policy: options.policy }))
      .catch(() => undefined)
  }

  const transform = new TransformStream<Uint8Array, Uint8Array>({
    flush() {
      return finish(tail)
    },
    transform(chunk, controller) {
      const combined = tail + decoder.decode(chunk, { stream: true })
      tail =
        combined.length > options.policy.usageTailChars
          ? combined.slice(-options.policy.usageTailChars)
          : combined
      controller.enqueue(chunk)
    },
  })

  const reader = response.body.getReader()
  const readable = new ReadableStream<Uint8Array>({
    async cancel(reason) {
      await reader.cancel(reason).catch(() => undefined)
      await finish(tail)
    },
    async pull(controller) {
      try {
        const step = await reader.read()
        if (step.done) {
          controller.close()
          return
        }
        controller.enqueue(step.value)
      } catch (error) {
        await finish(tail)
        controller.error(error)
      }
    },
  })

  return new Response(readable.pipeThrough(transform), {
    headers: response.headers,
    status: response.status,
    statusText: response.statusText,
  })
}

export declare namespace meterResponse {
  type Options = {
    readonly onDone: (costMicro: number) => Promise<void>
    readonly policy: Policy
  }
}

export function parseRetryUntil(response: Response, options: parseRetryUntil.Options): number {
  const now = options.now
  const retryAfter = response.headers.get('retry-after')
  if (retryAfter) {
    const secs = Number(retryAfter)
    if (Number.isFinite(secs) && secs > 0) return now + Math.round(secs * 1000)
    const at = Date.parse(retryAfter)
    if (Number.isFinite(at) && at > now) return at
  }

  const reset =
    response.headers.get('anthropic-ratelimit-unified-reset') ??
    response.headers.get('x-ratelimit-reset')
  if (reset) {
    const num = Number(reset)
    if (Number.isFinite(num) && num > 0) {
      const ms = num > 1_000_000_000 ? num * 1000 : now + num * 1000
      if (ms > now) return ms
    }
  }

  const iso = /resets?_at["':\s]+([0-9T:.Z+-]+)/i.exec(options.detail)?.[1]
  if (iso) {
    const at = Date.parse(iso)
    if (Number.isFinite(at) && at > now) return at
  }

  return now + options.fallbackMs
}

export declare namespace parseRetryUntil {
  type Options = {
    readonly detail: string
    readonly fallbackMs: number
    readonly now: number
  }
}

export function parseUsageFromText(text: string): Usage | undefined {
  let input = 0
  let output = 0
  for (const match of text.matchAll(/"(?:input_tokens|prompt_tokens)"\s*:\s*(\d+)/g)) {
    const val = Number(match[1])
    if (val > input) input = val
  }
  for (const match of text.matchAll(/"(?:output_tokens|completion_tokens)"\s*:\s*(\d+)/g)) {
    const val = Number(match[1])
    if (val > output) output = val
  }
  if (input <= 0 && output <= 0) return undefined
  return { input_tokens: input, output_tokens: output }
}

export function planKey(subject: string, plan?: Plans.Provider): string {
  const normalized = subject.toLowerCase()
  return plan ? 'plan:' + plan + ':' + normalized : 'plan:' + normalized
}

export function resourceKey(resource: Resource): string {
  return resource.kind === 'credit' ? 'credit' : planKey(resource.subject, resource.plan)
}

export function restingUntil(state: State, options: restingUntil.Options): number | null {
  const until = state.rest[options.key]
  return until !== undefined && until > options.now ? until : null
}

export declare namespace restingUntil {
  type Options = {
    readonly key: string
    readonly now: number
  }
}

export async function route(request: Request, options: route.Options): Promise<Response> {
  const url = new URL(request.url)
  if (url.pathname !== '/model') return options.sendCredit(request)

  const dispatch = parseDispatch(request)
  const provider: Plans.Provider =
    dispatch.provider === 'codex'
      ? 'codex'
      : dispatch.provider === 'antigravity'
        ? 'antigravity'
        : 'claude'
  const rawBuffer = await request.arrayBuffer()
  const rawBytes = new Uint8Array(rawBuffer)
  const excluded = new Set<string>()
  const nowFn = options.now ?? (() => Date.now())
  const policy = options.policy

  const makeCreditRequest = () =>
    new Request(request.url, {
      body: rawBuffer.slice(0),
      headers: request.headers,
      method: request.method,
      signal: request.signal,
    })

  const makeSignal = () =>
    policy.callTimeoutMs !== undefined && policy.callTimeoutMs > 0
      ? AbortSignal.any([request.signal, AbortSignal.timeout(policy.callTimeoutMs)])
      : request.signal

  const attempt = async (depth: number, lastFailure: Response | null): Promise<Response> => {
    const acquired = await options.acquire({
      accountId: dispatch.authority?.account_id,
      exclude: [...excluded],
      provider,
    })
    if (acquired === undefined) return options.sendCredit(makeCreditRequest())
    if (acquired === null) return lastFailure ?? options.sendCredit(makeCreditRequest())

    const lease = acquired.lease
    const resource = acquired.resource

    if (resource.kind === 'plan') {
      const crossToClaude = provider === 'codex' && resource.plan === 'claude'
      const crossToCodex = provider === 'claude' && resource.plan === 'codex'
      const prepared = (() => {
        try {
          const parsed = JSON.parse(new TextDecoder().decode(rawBytes)) as Record<string, unknown>
          const rawModel = String(parsed['model'] ?? dispatch.model ?? '')
          const model = Translate.planModel(rawModel, { provider: resource.plan })
          const next = (() => {
            if (crossToCodex) return Translate.anthropicToResponses(parsed, { model })
            if (crossToClaude) return Translate.responsesToAnthropic(parsed, { model })
            return { ...parsed, model }
          })()
          return {
            body: new Uint8Array(new TextEncoder().encode(JSON.stringify(next))),
            model,
          }
        } catch {
          const model = Translate.planModel(String(dispatch.model ?? ''), {
            provider: resource.plan,
          })
          return { body: rawBytes, model }
        }
      })()

      let response: Response
      try {
        response = await options.sendPlan({
          body: prepared.body,
          endpoint: endpointFor(resource.plan),
          headers: Translate.normalizeHeaders(dispatch, { provider: resource.plan }),
          provider: resource.plan,
          signal: makeSignal(),
          subject: resource.subject,
        })
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error)
        await options.settle(lease.id, { now: nowFn(), ok: false, revoked: true })
        excluded.add(lease.key)
        const failed = Response.json(
          { error: { message, type: 'api_error' }, type: 'error' },
          { status: 503 },
        )
        if (depth + 1 < policy.failoverAttempts) return attempt(depth + 1, failed)
        return failed
      }

      if (response.ok) {
        const shaped = (() => {
          if (crossToCodex) {
            return Translate.responsesToAnthropicStream(response, { model: prepared.model })
          }
          if (crossToClaude) {
            return Translate.anthropicToResponsesStream(response, { model: prepared.model })
          }
          return response
        })()
        return meterResponse(shaped, {
          onDone: (costMicro) => options.settle(lease.id, { costMicro, now: nowFn(), ok: true }),
          policy,
        })
      }

      const detail = await response
        .clone()
        .text()
        .catch(() => '')
      const now = nowFn()
      const limited = response.status === 429
      const authFailed = response.status === 401 || response.status === 403
      const unavailable = response.status === 503 || response.status >= 500
      await options.settle(lease.id, {
        now,
        ok: false,
        ...(limited
          ? {
              rateLimitedUntil: parseRetryUntil(response, {
                detail,
                fallbackMs: policy.rateLimitFallbackMs,
                now,
              }),
            }
          : {}),
        ...(authFailed ? { revoked: true } : {}),
      })
      excluded.add(lease.key)
      if ((limited || authFailed || unavailable) && depth + 1 < policy.failoverAttempts) {
        return attempt(depth + 1, response)
      }
      return response
    }

    const response = await options.sendCredit(makeCreditRequest())
    if (response.ok) {
      return meterResponse(response, {
        onDone: (costMicro) => options.settle(lease.id, { costMicro, now: nowFn(), ok: true }),
        policy,
      })
    }

    const unpaid = response.status === 402
    await options.settle(lease.id, {
      ...(unpaid ? { creditExhausted: true } : {}),
      now: nowFn(),
      ok: false,
    })
    excluded.add(lease.key)
    if (unpaid && depth + 1 < policy.failoverAttempts) {
      return attempt(depth + 1, response)
    }
    return response
  }

  return attempt(0, null)
}

export declare namespace route {
  type Acquired = {
    readonly lease: Lease
    readonly resource: Resource
  }
  type AcquireInput = {
    readonly accountId: string | undefined
    readonly exclude: readonly string[]
    readonly provider: Plans.Provider
  }
  type Options = {
    readonly acquire: (input: AcquireInput) => Promise<Acquired | null | undefined>
    readonly now?: (() => number) | undefined
    readonly policy: Policy
    readonly sendCredit: (request: Request) => Promise<Response>
    readonly sendPlan: (input: SendPlanInput) => Promise<Response>
    readonly settle: (leaseId: string, outcome: settle.Outcome) => Promise<void>
  }
  type SendPlanInput = {
    readonly body: Uint8Array
    readonly endpoint: string
    readonly headers: readonly (readonly [string, string])[]
    readonly provider: Plans.Provider
    readonly signal: AbortSignal
    readonly subject: string
  }
}

export function settle(state: State, options: settle.Options): settle.ReturnType {
  const lease = options.flights.get(options.leaseId) ?? null
  if (lease) options.flights.delete(options.leaseId)
  if (!lease) return { lease: null, state }

  const existing = state.entries[lease.key] ?? {
    calls: 0,
    costMicro: 0,
    failures: 0,
    lastAt: 0,
    virtualCost: 0,
  }
  const policy = options.policy
  const outcome = options.outcome

  if (outcome.ok) {
    const charge = Math.max(1, Math.round(outcome.costMicro ?? policy.defaultCallMicro))
    const nextEntries = trimEntries(
      {
        ...state.entries,
        [lease.key]: {
          calls: existing.calls + 1,
          costMicro: existing.costMicro + charge,
          failures: existing.failures,
          lastAt: outcome.now,
          virtualCost: existing.virtualCost + charge,
        },
      },
      policy.maxLedgerEntries,
    )
    return { lease, state: { entries: nextEntries, rest: state.rest } }
  }

  const nextEntries = trimEntries(
    {
      ...state.entries,
      [lease.key]: {
        ...existing,
        failures: existing.failures + 1,
        lastAt: outcome.now,
      },
    },
    policy.maxLedgerEntries,
  )
  const nextRest = { ...state.rest }
  if (lease.resource.kind === 'plan') {
    const until =
      outcome.rateLimitedUntil !== undefined
        ? outcome.rateLimitedUntil
        : outcome.revoked
          ? outcome.now + policy.revokedRestMs
          : undefined
    if (until !== undefined && until > (nextRest[lease.key] ?? 0)) nextRest[lease.key] = until
  } else if (outcome.creditExhausted) {
    const until = outcome.now + policy.creditRestMs
    if (until > (nextRest['credit'] ?? 0)) nextRest['credit'] = until
  }

  return { lease, state: { entries: nextEntries, rest: nextRest } }
}

export declare namespace settle {
  type Options = {
    readonly flights: Map<string, Lease>
    readonly leaseId: string
    readonly outcome: Outcome
    readonly policy: Policy
  }
  type Outcome = {
    readonly costMicro?: number | undefined
    readonly creditExhausted?: boolean | undefined
    readonly now: number
    readonly ok: boolean
    readonly rateLimitedUntil?: number | undefined
    readonly revoked?: boolean | undefined
  }
  type ReturnType = {
    readonly lease: Lease | null
    readonly state: State
  }
}

type DispatchHeader = {
  readonly authority?: { readonly account_id?: string | undefined } | undefined
  readonly headers?: readonly (readonly [string, string])[] | undefined
  readonly model?: string | undefined
  readonly provider?: string | undefined
}

function baselineVirtual(entries: Record<string, Entry>, keys: readonly string[]): number {
  let min = Infinity
  for (const key of keys) {
    const existing = entries[key]
    if (existing && existing.virtualCost < min) min = existing.virtualCost
  }
  return Number.isFinite(min) ? min : 0
}

function parseDispatch(request: Request): DispatchHeader {
  try {
    return JSON.parse(request.headers.get('x-nanocode-model') ?? '{}') as DispatchHeader
  } catch {
    return {}
  }
}

function trimEntries(entries: Record<string, Entry>, limit: number): Record<string, Entry> {
  const keys = Object.keys(entries)
  if (keys.length <= limit) return entries
  const keep = keys
    .sort((a, b) => (entries[b]?.lastAt ?? 0) - (entries[a]?.lastAt ?? 0))
    .slice(0, limit)
  const trimmed: Record<string, Entry> = {}
  for (const key of keep) {
    const entry = entries[key]
    if (entry) trimmed[key] = entry
  }
  return trimmed
}
