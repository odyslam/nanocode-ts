import * as Base64 from '../internal/Base64.ts'
import type * as Contracts from '../Contracts.ts'
import type * as App from './App.ts'

const requestHeaders: Record<Contracts.ModelProvider, RegExp> = {
  antigravity: /^(accept|content-type|x-goog-api-client|x-goog-user-project)$/,
  claude: /^(accept|content-type|anthropic-version|anthropic-beta|x-nanocode-hedge)$/,
  codex:
    /^(accept|content-type|openai-beta|originator|session_id|session-id|thread-id|x-client-request-id|x-codex-beta-features|x-codex-exclude|x-codex-exclude-stream-fields|x-codex-turn-metadata|x-codex-turn-state|x-codex-window-id|x-nanocode-hedge|x-openai-internal-codex-responses-lite|x-session-affinity)$/,
  pi: /^(accept|content-type|anthropic-version|anthropic-beta|openai-beta|originator|session_id|session-id|thread-id|x-nanocode-hedge)$/,
}

const responseHeader =
  /^(content-type|request-id|x-request-id|retry-after|retry-after-ms|x-should-retry|x-codex-turn-state|x-codex-websocket-max-message-bytes|x-reasoning-included|anthropic-ratelimit-[a-z0-9-]+|x-ratelimit-[a-z0-9-]+|openai-model|openai-processing-ms|cf-aig-[a-z0-9-]+)$/

function json(value: unknown, status = 200): Response {
  return Response.json(value, { status, headers: { 'cache-control': 'no-store' } })
}

function shape(query: unknown): {
  input_items: number
  continued: boolean
  model?: unknown
  effort?: unknown
} {
  const body =
    typeof query === 'object' && query !== null
      ? (query as {
          input?: unknown
          messages?: unknown
          previous_response_id?: unknown
          model?: unknown
          output_config?: { effort?: unknown }
          reasoning?: { effort?: unknown }
          thinking?: { type?: unknown }
        })
      : {}
  const items = Array.isArray(body.input)
    ? body.input
    : Array.isArray(body.messages)
      ? body.messages
      : []
  return {
    input_items: items.length,
    continued: typeof body.previous_response_id === 'string',
    model: body.model,
    effort:
      body.output_config?.effort ??
      body.reasoning?.effort ??
      (body.thinking?.type === 'disabled' ? 'none' : undefined),
  }
}

function modelError(
  provider: Contracts.ModelProvider,
  status: number,
  type: string,
  message: string,
): Response {
  if (provider === 'codex') return json({ error: { type, message } }, status)
  return json({ type: 'error', error: { type, message } }, status)
}

export const cloudflareMaxConcurrentFetches = 6

type FetchLimiter = {
  acquire(signal?: AbortSignal | undefined): Promise<() => void>
}

function createFetchLimiter(limit: number): FetchLimiter {
  if (!Number.isSafeInteger(limit) || limit <= 0)
    throw new RangeError('maxConcurrentFetches must be a positive integer')
  let active = 0
  const waiters: Array<() => void> = []

  const release = () => {
    const next = waiters.shift()
    if (next) next()
    else if (active > 0) active--
  }

  return {
    acquire(signal?: AbortSignal | undefined): Promise<() => void> {
      if (signal?.aborted)
        return Promise.reject(signal.reason ?? new DOMException('Aborted', 'AbortError'))
      const grant = (): (() => void) => {
        let released = false
        return () => {
          if (released) return
          released = true
          release()
        }
      }
      if (active < limit) {
        active++
        return Promise.resolve(grant())
      }
      return new Promise<() => void>((resolve, reject) => {
        const onAbort = () => {
          const index = waiters.indexOf(wake)
          if (index >= 0) waiters.splice(index, 1)
          reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'))
        }
        const wake = () => {
          signal?.removeEventListener('abort', onAbort)
          resolve(grant())
        }
        waiters.push(wake)
        signal?.addEventListener('abort', onAbort, { once: true })
      })
    },
  }
}

async function firstByte(
  limiter: FetchLimiter,
  start: (signal: AbortSignal) => Promise<Response>,
  signal: AbortSignal,
  firstByteMs: number,
): Promise<
  | {
      done?: boolean
      first?: Uint8Array
      reader?: ReadableStreamDefaultReader<Uint8Array>
      release: () => void
      response: Response
    }
  | undefined
> {
  const release = await limiter.acquire(signal)
  const controller = new AbortController()
  const abort = () => controller.abort(signal.reason)
  signal.addEventListener('abort', abort, { once: true })
  let timer: ReturnType<typeof setTimeout> | undefined
  let timedOut = false
  const expired = new Promise<undefined>((resolve) => {
    timer = setTimeout(() => {
      timedOut = true
      controller.abort('first byte timeout')
      resolve(undefined)
    }, firstByteMs)
  })
  const attempt = (async () => {
    const response = await start(controller.signal)
    if (!response.body) return { release, response }
    const reader = response.body.getReader()
    const chunk = await reader.read()
    if (chunk.done) {
      reader.releaseLock()
      return { done: true, release, response }
    }
    return { first: chunk.value, reader, release, response }
  })()
  try {
    const winner = await Promise.race([expired, attempt])
    if (!winner) {
      void attempt
        .then(
          (settled) =>
            settled.reader?.cancel().catch(() => undefined) ??
            settled.response.body?.cancel().catch(() => undefined),
          () => undefined,
        )
        .finally(release)
      return undefined
    }
    if (!winner.reader) release()
    return winner
  } catch (error) {
    if (!timedOut) release()
    throw error
  } finally {
    if (timer !== undefined) clearTimeout(timer)
    signal.removeEventListener('abort', abort)
  }
}

function replay(
  first: Uint8Array | undefined,
  reader: ReadableStreamDefaultReader<Uint8Array>,
  onDone?: (() => void) | undefined,
): ReadableStream<Uint8Array> {
  let pending = first
  let finished = false
  const finish = () => {
    if (finished) return
    finished = true
    onDone?.()
  }
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (pending) {
        controller.enqueue(pending)
        pending = undefined
        return
      }
      try {
        const chunk = await reader.read()
        if (chunk.done) {
          finish()
          controller.close()
        } else {
          controller.enqueue(chunk.value)
        }
      } catch (error) {
        finish()
        throw error
      }
    },
    cancel(reason) {
      return reader.cancel(reason).finally(finish)
    },
  })
}

function catalogModel(model: string): string {
  return `anthropic/${model.replace(/-(\d+)-(\d+)$/, '-$1.$2')}`
}

async function getGatewayUrl(ai: Ai, gateway: string, provider: string): Promise<string> {
  const opened = ai.gateway(gateway)
  try {
    return await opened.getUrl(provider)
  } finally {
    ;(opened as Partial<Disposable>)[Symbol.dispose]?.()
  }
}

async function readJsonBody(
  request: Request,
): Promise<{ bodyBytes: number; query: Record<string, unknown> } | undefined> {
  const buffer = await request.arrayBuffer()
  const bodyBytes = buffer.byteLength
  try {
    return { bodyBytes, query: JSON.parse(new TextDecoder().decode(buffer)) }
  } catch {
    return undefined
  }
}

async function image(
  limiter: FetchLimiter,
  ai: Ai,
  gateway: string,
  query: Record<string, unknown>,
  signal: AbortSignal,
): Promise<Response> {
  const { images, model, ...rest } = query
  const inputs = Array.isArray(images)
    ? images.map((item) =>
        typeof item === 'object' && item !== null
          ? (item as { image_url?: unknown }).image_url
          : item,
      )
    : undefined
  if (inputs && !inputs.every((item) => typeof item === 'string'))
    return modelError('codex', 400, 'invalid_request_error', 'image edits take inline images only')
  const releaseRun = await limiter.acquire(signal)
  let run: Response
  try {
    run = (await ai.run(
      `openai/${typeof model === 'string' ? model : 'gpt-image-2'}`,
      { ...rest, ...(inputs ? { images: inputs } : {}) },
      { gateway: { id: gateway }, returnRawResponse: true, signal },
    )) as unknown as Response
  } catch (error) {
    releaseRun()
    throw error
  }
  if (!run.ok) {
    if (!run.body) {
      releaseRun()
      return new Response(null, {
        status: run.status,
        headers: { 'content-type': run.headers.get('content-type') ?? 'application/json' },
      })
    }
    return new Response(replay(undefined, run.body.getReader(), releaseRun), {
      status: run.status,
      headers: { 'content-type': run.headers.get('content-type') ?? 'application/json' },
    })
  }
  let url: unknown
  try {
    url = ((await run.json()) as { result?: { image?: unknown } }).result?.image
  } finally {
    releaseRun()
  }
  if (typeof url !== 'string')
    return modelError('codex', 502, 'api_error', 'image model returned no image')
  const releaseFile = await limiter.acquire(signal)
  let bytes: Uint8Array
  try {
    const file = await fetch(url, { signal })
    if (!file.ok) {
      await file.body?.cancel().catch(() => undefined)
      return modelError('codex', 502, 'api_error', 'image download returned HTTP ' + file.status)
    }
    bytes = new Uint8Array(await file.arrayBuffer())
  } finally {
    releaseFile()
  }
  return json({ created: Math.floor(Date.now() / 1000), data: [{ b64_json: Base64.encode(bytes) }] })
}

async function model(
  limiter: FetchLimiter,
  ai: Ai,
  gateway: string,
  serviceTier: string,
  token: string | undefined,
  firstByteMs: number,
  request: Request,
): Promise<Response> {
  let dispatch: App.ModelDispatch
  try {
    dispatch = JSON.parse(request.headers.get('x-nanocode-model') ?? '')
  } catch {
    return modelError('claude', 400, 'invalid_request_error', 'invalid model dispatch')
  }
  const provider = dispatch.provider ?? 'claude'
  const allowed = requestHeaders[provider]
  if (!allowed)
    return modelError('claude', 400, 'invalid_request_error', 'unsupported model provider')
  if (provider === 'antigravity')
    return modelError(
      provider,
      400,
      'invalid_request_error',
      'AI Gateway does not support the antigravity provider',
    )
  if (dispatch.subscription)
    return modelError(
      provider,
      409,
      'invalid_request_error',
      'AI Gateway uses API-key authentication; set MODEL_AUTH to api_key',
    )
  const headers: Record<string, string> = {}
  for (const [name, value] of dispatch.headers) {
    const key = name.toLowerCase()
    if (!allowed.test(key)) continue
    headers[key] = key in headers ? headers[key] + ', ' + value : value
  }
  const authHeader =
    token !== undefined
      ? 'Bearer ' + token
      : (request.headers.get('cf-aig-authorization') ?? undefined)
  const route = authHeader === undefined ? undefined : streamedRoute(provider, dispatch.endpoint)
  const needsServiceTier = Boolean(serviceTier && route?.path === '/responses')
  if (authHeader !== undefined && route && !needsServiceTier) {
    const bodyBytes = dispatch.length ?? Number(request.headers.get('content-length') ?? NaN)
    const streamHeaders: Record<string, string> = {
      ...headers,
      'cf-aig-authorization': authHeader,
      ...(Number.isFinite(bodyBytes) && bodyBytes >= 0 && !('content-length' in headers)
        ? { 'content-length': String(bodyBytes) }
        : {}),
    }
    return relay(limiter, provider, firstByteMs, request.signal, bodyBytes, async (signal) =>
      fetch((await getGatewayUrl(ai, gateway, route.provider)) + route.path, {
        method: 'POST',
        headers: streamHeaders,
        body: request.body,
        signal,
      }),
    )
  }
  const parsed = await readJsonBody(request)
  if (!parsed)
    return modelError(provider, 400, 'invalid_request_error', 'model request body is not JSON')
  const { bodyBytes } = parsed
  let pendingQuery: Record<string, unknown> | undefined = parsed.query
  if (provider === 'claude' && typeof pendingQuery.model !== 'string')
    return modelError(provider, 400, 'invalid_request_error', 'model request names no model')
  if (provider === 'codex' && /\/images\/(?:generations|edits)$/.test(dispatch.endpoint))
    return image(limiter, ai, gateway, pendingQuery, request.signal)
  const meta = shape(pendingQuery)
  const countTokens =
    provider === 'claude' && new URL(dispatch.endpoint).pathname.endsWith('/count_tokens')
  const start = async (signal: AbortSignal): Promise<Response> => {
    const query = pendingQuery!
    pendingQuery = undefined
    if (provider === 'claude') {
      if (countTokens) {
        const gatewayRun = ai.gateway(gateway)
        try {
          return await gatewayRun.run(
            { provider: 'anthropic', endpoint: 'v1/messages/count_tokens', headers, query },
            { signal },
          )
        } finally {
          ;(gatewayRun as Partial<Disposable>)[Symbol.dispose]?.()
        }
      }
      const catalog = catalogModel(String(query.model))
      return (await ai.run(
        catalog,
        { ...query, model: catalog },
        { gateway: { id: gateway }, returnRawResponse: true, extraHeaders: headers, signal },
      )) as unknown as Response
    }
    const gatewayRun = ai.gateway(gateway)
    try {
      const codexEndpoint = new URL(dispatch.endpoint).pathname.endsWith('/responses/compact')
        ? 'responses/compact'
        : 'responses'
      return await gatewayRun.run(
        dispatch.endpoint.endsWith('/chat/completions')
          ? { provider: 'workers-ai', endpoint: 'v1/chat/completions', headers, query }
          : {
              provider: 'openai',
              endpoint: codexEndpoint,
              headers,
              query:
                serviceTier && codexEndpoint === 'responses'
                  ? { ...query, service_tier: serviceTier }
                  : query,
            },
        { signal },
      )
    } finally {
      ;(gatewayRun as Partial<Disposable>)[Symbol.dispose]?.()
    }
  }
  const started = Date.now()
  const first = await firstByte(limiter, start, request.signal, firstByteMs)
  if (!first) {
    const response = modelError(
      provider,
      504,
      'timeout_error',
      'the model sent no response within ' + Math.round(firstByteMs / 1000) + ' s; retrying',
    )
    response.headers.set('x-should-retry', 'true')
    response.headers.set(
      'x-nanocode-model-diagnostic',
      JSON.stringify({
        provider,
        transport: provider === 'claude' && !countTokens ? 'unified' : 'gateway',
        status: 504,
        first_byte_timeout_ms: firstByteMs,
        waited_ms: Date.now() - started,
        body_bytes: bodyBytes,
        ...meta,
      }),
    )
    return response
  }
  const upstream = first.response
  const forwarded = new Headers({ 'cache-control': 'no-store' })
  for (const [name, value] of upstream.headers)
    if (responseHeader.test(name)) forwarded.set(name, value)
  forwarded.set(
    'x-nanocode-model-diagnostic',
    JSON.stringify({
      provider,
      transport: provider === 'claude' && !countTokens ? 'unified' : 'gateway',
      status: upstream.status,
      body_bytes: bodyBytes,
      ...meta,
    }),
  )
  return new Response(
    first.reader
      ? replay(first.first, first.reader, first.release)
      : first.done
        ? null
        : upstream.body,
    {
      status: upstream.status,
      headers: forwarded,
    },
  )
}

function streamedRoute(
  provider: Contracts.ModelProvider,
  endpoint: string,
): { path: string; provider: string } | undefined {
  const pathname = new URL(endpoint).pathname
  if (provider === 'claude')
    return {
      path: pathname.endsWith('/count_tokens') ? '/v1/messages/count_tokens' : '/v1/messages',
      provider: 'anthropic',
    }
  if (provider === 'codex') {
    if (pathname.endsWith('/responses/compact'))
      return { path: '/responses/compact', provider: 'openai' }
    if (pathname.endsWith('/responses')) return { path: '/responses', provider: 'openai' }
    if (pathname.endsWith('/chat/completions'))
      return { path: '/v1/chat/completions', provider: 'workers-ai' }
    return undefined
  }
  if (provider === 'pi') {
    if (pathname.endsWith('/count_tokens'))
      return { path: '/v1/messages/count_tokens', provider: 'anthropic' }
    if (pathname.endsWith('/messages')) return { path: '/v1/messages', provider: 'anthropic' }
    if (pathname.endsWith('/responses/compact'))
      return { path: '/responses/compact', provider: 'openai' }
    if (pathname.endsWith('/responses')) return { path: '/responses', provider: 'openai' }
    if (pathname.endsWith('/chat/completions'))
      return { path: '/v1/chat/completions', provider: 'workers-ai' }
  }
  return undefined
}

async function relay(
  limiter: FetchLimiter,
  provider: Contracts.ModelProvider,
  firstByteMs: number,
  signal: AbortSignal,
  bodyBytes: number,
  start: (signal: AbortSignal) => Promise<Response>,
): Promise<Response> {
  const started = Date.now()
  const first = await firstByte(limiter, start, signal, firstByteMs)
  const diagnostic = (status: number) => ({
    provider,
    transport: 'gateway-fetch',
    status,
    ...(Number.isFinite(bodyBytes) ? { body_bytes: bodyBytes } : {}),
  })
  if (!first) {
    const response = modelError(
      provider,
      504,
      'timeout_error',
      'the model sent no response within ' + Math.round(firstByteMs / 1000) + ' s; retrying',
    )
    response.headers.set('x-should-retry', 'true')
    response.headers.set(
      'x-nanocode-model-diagnostic',
      JSON.stringify({
        ...diagnostic(504),
        first_byte_timeout_ms: firstByteMs,
        waited_ms: Date.now() - started,
      }),
    )
    return response
  }
  const upstream = first.response
  const forwarded = new Headers({ 'cache-control': 'no-store' })
  for (const [name, value] of upstream.headers)
    if (responseHeader.test(name)) forwarded.set(name, value)
  forwarded.set('x-nanocode-model-diagnostic', JSON.stringify(diagnostic(upstream.status)))
  return new Response(
    first.reader
      ? replay(first.first, first.reader, first.release)
      : first.done
        ? null
        : upstream.body,
    {
      status: upstream.status,
      headers: forwarded,
    },
  )
}

async function warm(
  limiter: FetchLimiter,
  ai: Ai,
  gateway: string,
  serviceTier: string,
  request: Request,
): Promise<Response> {
  let dispatch: { provider?: unknown; model?: unknown }
  try {
    dispatch = JSON.parse(request.headers.get('x-nanocode-model') ?? '')
  } catch {
    return json({ error: 'invalid model dispatch' }, 400)
  }
  if (typeof dispatch.model !== 'string') return json({ error: 'warm-up names no model' }, 400)
  if (dispatch.provider === 'antigravity')
    return json({ error: 'AI Gateway does not support the antigravity provider' }, 400)
  const release = await limiter.acquire(request.signal)
  let upstream: Response
  try {
    if (dispatch.provider === 'codex') {
      const opened = ai.gateway(gateway)
      try {
        upstream = await opened.run({
          provider: 'openai',
          endpoint: 'responses',
          headers: { 'content-type': 'application/json' },
          query: {
            model: dispatch.model,
            input: 'ok',
            max_output_tokens: 16,
            reasoning: { effort: 'low' },
            store: false,
            ...(serviceTier ? { service_tier: serviceTier } : {}),
          },
        })
      } finally {
        ;(opened as Partial<Disposable>)[Symbol.dispose]?.()
      }
    } else {
      const catalog = catalogModel(dispatch.model)
      upstream = (await ai.run(
        catalog,
        { model: catalog, max_tokens: 1, messages: [{ role: 'user', content: 'ok' }] },
        {
          gateway: { id: gateway },
          returnRawResponse: true,
          extraHeaders: { 'anthropic-version': '2023-06-01', 'content-type': 'application/json' },
        },
      )) as unknown as Response
    }
    await upstream.body?.cancel()
  } finally {
    release()
  }
  return new Response(null, {
    status: upstream.ok ? 204 : 502,
    headers: { 'cache-control': 'no-store' },
  })
}

async function prime(
  limiter: FetchLimiter,
  ai: Ai,
  gateway: string,
  request: Request,
): Promise<Response> {
  let dispatch: { provider?: unknown; model?: unknown }
  try {
    dispatch = JSON.parse(request.headers.get('x-nanocode-model') ?? '')
  } catch {
    return json({ error: 'invalid model dispatch' }, 400)
  }
  if (typeof dispatch.model !== 'string') return json({ error: 'prime names no model' }, 400)
  if (dispatch.provider === 'antigravity')
    return json({ error: 'AI Gateway does not support the antigravity provider' }, 400)
  const release = await limiter.acquire(request.signal)
  let upstream: Response
  try {
    if (dispatch.provider === 'codex') {
      const opened = ai.gateway(gateway)
      try {
        upstream = await opened.run({
          provider: 'openai',
          endpoint: 'responses',
          headers: { 'content-type': 'application/json' },
          query: { model: dispatch.model, input: 'ok', max_output_tokens: 0, store: false },
        })
      } finally {
        ;(opened as Partial<Disposable>)[Symbol.dispose]?.()
      }
    } else {
      const catalog = catalogModel(dispatch.model)
      upstream = (await ai.run(
        catalog,
        { model: catalog, max_tokens: 0, messages: [{ role: 'user', content: 'ok' }] },
        {
          gateway: { id: gateway },
          returnRawResponse: true,
          extraHeaders: { 'anthropic-version': '2023-06-01', 'content-type': 'application/json' },
        },
      )) as unknown as Response
    }
    await upstream.body?.cancel()
  } finally {
    release()
  }
  return new Response(null, { status: 204, headers: { 'cache-control': 'no-store' } })
}

export function create(ai: Ai, options: create.Options): App.PrivateBinding {
  const firstByteMs = options.firstByteMs ?? 45_000
  const gateway = options.id
  const limiter = createFetchLimiter(options.maxConcurrentFetches ?? cloudflareMaxConcurrentFetches)
  const serviceTier = options.serviceTier ?? ''
  const token = options.token
  if (token !== undefined && serviceTier) throw new StreamedServiceTierError()

  return {
    async fetch(request: Request): Promise<Response> {
      const { pathname } = new URL(request.url)
      if (pathname === '/model' && request.method === 'POST')
        return model(limiter, ai, gateway, serviceTier, token, firstByteMs, request)
      if (pathname === '/warm' && request.method === 'POST')
        return warm(limiter, ai, gateway, serviceTier, request)
      if (pathname === '/prime' && request.method === 'POST')
        return prime(limiter, ai, gateway, request)
      if (pathname === '/socket')
        return json(
          {
            error: {
              type: 'invalid_request_error',
              message: 'AI Gateway carries model requests over HTTPS only',
            },
          },
          426,
        )
      if (pathname === '/remote')
        return json(
          { error: 'this deployment has no remote executors; attach a hand instead' },
          501,
        )
      if (pathname === '/metrics') return json({ ok: true, egress: 'ai-gateway' })
      return json({ error: 'not_found' }, 404)
    },
  }
}

export declare namespace create {
  type Options = {
    firstByteMs?: number | undefined
    id: string
    maxConcurrentFetches?: number | undefined
    serviceTier?: string | undefined
    token?: string | undefined
  }
}

export class StreamedServiceTierError extends Error {
  override name = 'Gateway.StreamedServiceTierError'

  constructor() {
    super(
      'Gateway.create streams model bodies when token is set and cannot add serviceTier to them: set the session service_tier instead',
    )
  }
}
