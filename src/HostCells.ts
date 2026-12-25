import type * as Contracts from './Contracts.ts'

export type Cells = {
  cancel(id: number): void
  execute(request: Request, id: number): Promise<unknown>
}

export type Evaluate = (
  source: string,
  globals: Readonly<Record<string, unknown>>,
) => Promise<unknown>

export type Request = { op: string } & Record<string, unknown>

type Content =
  | { text: string; type: 'input_text' }
  | { detail: string; image_url: string; type: 'input_image' }

type Status = 'completed' | 'failed' | 'running'

type Call = { host: boolean; id: number; input: unknown; name: string }

type Tool = { description: string; kind: string; name: string; tool_name: string }

type Cell = {
  calls: Map<number, { reject(error: unknown): void; resolve(value: unknown): void }>
  done: Status | undefined
  finished: Promise<void>
  id: number
  maxTokens: number | undefined
  next: number
  notifications: string[]
  output: Content[]
  pull: ((call: Call | null) => void) | undefined
  queue: Call[]
  session: string
  settle(): void
  timers: Set<ReturnType<typeof setTimeout>>
  wake: (() => void) | undefined
  yielded: boolean
}

type Report = {
  content: readonly Content[]
  notifications: readonly string[]
  status: Status
  truncated: boolean
  wall_ms: number
}

const exitSignal = Symbol('exit')

const pragma = '// @exec:'

export function available(): boolean {
  try {
    return typeof new (asyncFunction())('return 1') === 'function'
  } catch {
    return false
  }
}

export function create(options: create.Options = {}): Cells {
  const cells = new Map<number, Cell>()
  const pulls = new Map<number, Cell>()
  const stored = new Map<string, Map<string, string>>()
  const evaluate = options.evaluate ?? (available() ? evaluateHere : undefined)

  const ensure = (id: number): Cell => {
    const existing = cells.get(id)
    if (existing) return existing

    let settle = () => {}
    const finished = new Promise<void>((resolve) => {
      settle = resolve
    })
    const cell: Cell = {
      calls: new Map(),
      done: undefined,
      finished,
      id,
      maxTokens: undefined,
      next: 0,
      notifications: [],
      output: [],
      pull: undefined,
      queue: [],
      session: '',
      settle,
      timers: new Set(),
      wake: undefined,
      yielded: false,
    }
    cells.set(id, cell)
    return cell
  }

  const finish = (cell: Cell, status: Status) => {
    if (cell.done) return

    cell.done = status
    for (const timer of cell.timers) clearTimeout(timer)
    cell.timers.clear()
    for (const pending of cell.calls.values()) pending.reject(new Error('the cell ended'))
    cell.calls.clear()
    cell.queue.length = 0
    cell.pull?.(null)
    cell.pull = undefined
    cell.settle()
    cell.wake?.()
  }

  const report = (cell: Cell, since: number): Report => {
    const status = cell.done ?? 'running'
    if (status !== 'running') cells.delete(cell.id)

    const limited = limit(cell.output.splice(0), cell.maxTokens)
    return {
      content: limited.content,
      notifications: cell.notifications.splice(0),
      status,
      truncated: limited.truncated,
      wall_ms: performance.now() - since,
    }
  }

  const settled = async (
    cell: Cell,
    timing: { since: number; yieldMs: number },
  ): Promise<Report> => {
    const { since, yieldMs } = timing
    if (cell.done || cell.yielded) {
      cell.yielded = false
      return report(cell, since)
    }

    let timer: ReturnType<typeof setTimeout> | undefined
    await new Promise<void>((resolve) => {
      cell.wake = resolve
      timer = setTimeout(resolve, yieldMs)
    })
    if (timer !== undefined) clearTimeout(timer)
    cell.wake = undefined
    cell.yielded = false
    return report(cell, since)
  }

  const call = (cell: Cell, request: { host: boolean; input: unknown; name: string }) => {
    if (cell.done) return Promise.reject(new Error('the cell ended'))

    const id = ++cell.next
    const promise = new Promise<unknown>((resolve, reject) => {
      cell.calls.set(id, { reject, resolve })
    })
    const queued: Call = {
      host: request.host,
      id,
      input: request.input === undefined ? {} : request.input,
      name: request.name,
    }
    const pull = cell.pull
    cell.pull = undefined
    if (pull) pull(queued)
    else cell.queue.push(queued)
    return promise
  }

  const globals = (cell: Cell, request: Request): Record<string, unknown> => {
    const declared = (request.tools ?? []) as readonly Tool[]
    const byName = new Map<string, Tool>()
    for (const tool of declared) {
      byName.set(tool.name, tool)
      byName.set(tool.tool_name, tool)
    }
    const invoke = (name: string, input: unknown) =>
      call(cell, { host: false, input, name }).catch((error: unknown) => {
        throw toolFailure(name, error)
      })
    const tools: Record<string, unknown> = new Proxy(Object.create(null) as Record<string, unknown>, {
      get(target, name) {
        if (typeof name !== 'string' || name === 'then') return undefined
        if (name in target) return target[name]

        const tool = byName.get(name)
        const fn = tool
          ? (input: unknown) => invoke(tool.tool_name, input)
          : () => Promise.reject(unavailable(name))
        target[name] = fn
        return fn
      },
      has(_, name) {
        return typeof name === 'string' && byName.has(name)
      },
      ownKeys() {
        return declared.map((tool) => tool.name)
      },
      getOwnPropertyDescriptor(_, name): PropertyDescriptor | undefined {
        if (typeof name !== 'string' || !byName.has(name)) return undefined
        return { configurable: true, enumerable: true, value: tools[name] }
      },
    })
    const text = (value: unknown) => {
      const line = stringify(value)
      const last = cell.output.at(-1)
      if (last?.type === 'input_text') last.text += '\n' + line
      else cell.output.push({ text: line, type: 'input_text' })
    }
    const session = stored.get(cell.session) ?? new Map<string, string>()
    stored.set(cell.session, session)
    const shell = workspaceShell(options, cell)
    const aliases: Record<string, unknown> = {}
    for (const name of ['exec_command', 'write_stdin', 'apply_patch'])
      if (byName.has(name)) aliases[name] = alias(name, (input) => invoke(name, input))
    return {
      ...aliases,
      ALL_TOOLS: Object.freeze(
        declared.map((tool) => Object.freeze({ description: tool.description, name: tool.name })),
      ),
      bash: shell,
      clearTimeout(timer: ReturnType<typeof setTimeout>) {
        cell.timers.delete(timer)
        clearTimeout(timer)
      },
      console: {
        error: (...values: unknown[]) => text(values.map(stringify).join(' ')),
        info: (...values: unknown[]) => text(values.map(stringify).join(' ')),
        log: (...values: unknown[]) => text(values.map(stringify).join(' ')),
        warn: (...values: unknown[]) => text(values.map(stringify).join(' ')),
      },
      copy(from: unknown, to: unknown) {
        return call(cell, { host: true, input: copyRequest(from, to), name: '__nanocode_copy' })
      },
      exit() {
        throw exitSignal
      },
      fetch(input: string | URL | globalThis.Request, init?: RequestInit) {
        if (!options.fetch) return globalThis.fetch(input, init)
        const url = input instanceof globalThis.Request ? input.url : String(input)
        return options.fetch(url, init ?? {}, (request.subagent ?? null) as Contracts.Subagent | null)
      },
      image(value: unknown, detail?: string) {
        for (const item of Array.isArray(value) ? value : [value])
          cell.output.push(normalizeImage(item, detail))
      },
      load(key: unknown) {
        const encoded = session.get(String(key))
        return encoded === undefined ? undefined : JSON.parse(encoded)
      },
      notify(value: unknown) {
        const notification = stringify(value)
        if (!notification.trim()) throw new TypeError('notify expects non-empty text')
        cell.notifications.push(notification)
      },
      require(name: unknown) {
        throw new Error('require(' + JSON.stringify(name) + ') is not available: cells cannot load modules')
      },
      setTimeout(callback: (...args: unknown[]) => void, delay?: number, ...args: unknown[]) {
        if (typeof callback !== 'function') throw new TypeError('setTimeout expects a function callback')
        const timer = setTimeout(() => {
          cell.timers.delete(timer)
          if (!cell.done) callback(...args)
        }, delay)
        cell.timers.add(timer)
        return timer
      },
      store(key: unknown, value: unknown) {
        const encoded = JSON.stringify(value)
        if (encoded === undefined)
          throw new TypeError(
            'Unable to store ' + JSON.stringify(String(key)) + '. Only plain serializable objects can be stored.',
          )
        session.set(String(key), encoded)
      },
      text,
      tools,
      yield_control() {
        cell.yielded = true
        cell.wake?.()
      },
    }
  }

  const start = (cell: Cell, request: Request) => {
    const source = String(request.source)
    const parsed = parsePragma(source)
    cell.maxTokens = parsed.maxTokens
    if (!evaluate) {
      cell.output.push({
        text:
          'Code Mode cells need JavaScript evaluation in this host: this isolate refuses eval and new Function, and no evaluate callback was configured.',
        type: 'input_text',
      })
      finish(cell, 'failed')
      return parsed.yieldMs
    }

    const scope = globals(cell, request)
    void Promise.resolve()
      .then(() => evaluate(parsed.body, scope))
      .then(
        () => finish(cell, 'completed'),
        (error: unknown) => {
          if (error === exitSignal) return finish(cell, 'completed')
          if (!cell.done) {
            const text = thrownText(error)
            const last = cell.output.at(-1)
            if (last?.type === 'input_text') last.text += '\n' + text
            else cell.output.push({ text, type: 'input_text' })
          }
          finish(cell, 'failed')
        },
      )
    return parsed.yieldMs
  }

  const execute = async (request: Request, id: number): Promise<unknown> => {
    switch (request.op) {
      case 'host_cell_exec': {
        const since = performance.now()
        const cell = ensure(Number(request.cell))
        cell.session = String(request.session_id)
        const yieldMs = start(cell, request) ?? Number(request.yield_ms)
        return settled(cell, { since, yieldMs })
      }
      case 'host_cell_next': {
        const cell = cells.get(Number(request.cell))
        if (!cell || cell.done) return null
        const queued = cell.queue.shift()
        if (queued) return queued
        pulls.set(id, cell)
        return new Promise<Call | null>((resolve) => {
          cell.pull = (next) => {
            pulls.delete(id)
            resolve(next)
          }
        })
      }
      case 'host_cell_settle': {
        const cell = cells.get(Number(request.cell))
        const pending = cell?.calls.get(Number(request.id))
        if (!cell || !pending) return null
        cell.calls.delete(Number(request.id))
        if (request.ok === true) pending.resolve(request.value)
        else pending.reject(request.value)
        return null
      }
      case 'host_cell_wait': {
        const since = performance.now()
        const cell = cells.get(Number(request.cell))
        if (!cell) throw new Error('exec cell ' + String(request.cell) + ' is not running')
        if (typeof request.max_tokens === 'number') cell.maxTokens = request.max_tokens
        if (request.terminate === true) {
          cell.output.push({ text: 'The cell was terminated.', type: 'input_text' })
          finish(cell, 'failed')
        }
        return settled(cell, { since, yieldMs: Number(request.yield_ms) })
      }
      case 'host_cell_cancel': {
        for (const cell of [...cells.values()])
          if (cell.session === request.session_id) {
            finish(cell, 'failed')
            cells.delete(cell.id)
          }
        return null
      }
    }
    throw new Error('unknown host cell operation: ' + request.op)
  }

  return {
    cancel(id) {
      const cell = pulls.get(id)
      if (!cell) return
      pulls.delete(id)
      cell.pull = undefined
    },
    execute,
  }
}

export declare namespace create {
  type Options = {
    evaluate?: Evaluate | undefined
    fetch?: Contracts.RuntimeOptions['fetch'] | undefined
    workspace?: { host: Contracts.WorkspaceHost; root: string } | undefined
  }
}

function asyncFunction(): new (...args: string[]) => (...args: unknown[]) => Promise<unknown> {
  return Object.getPrototypeOf(async () => {}).constructor
}

function evaluateHere(source: string, globals: Readonly<Record<string, unknown>>) {
  const names = Object.keys(globals)
  const fn = new (asyncFunction())(...names, '"use strict";' + source)
  return fn(...names.map((name) => globals[name]))
}

function parsePragma(source: string): { body: string; maxTokens: number | undefined; yieldMs: number | undefined } {
  if (!source.startsWith(pragma)) return { body: source, maxTokens: undefined, yieldMs: undefined }

  const end = source.indexOf('\n')
  const line = end < 0 ? source : source.slice(0, end)
  const parsed = (() => {
    try {
      return JSON.parse(line.slice(pragma.length)) as Record<string, unknown>
    } catch {
      return {}
    }
  })()
  return {
    body: end < 0 ? '' : source.slice(end + 1),
    maxTokens: typeof parsed.max_output_tokens === 'number' ? parsed.max_output_tokens : undefined,
    yieldMs: typeof parsed.yield_time_ms === 'number' ? parsed.yield_time_ms : undefined,
  }
}

function limit(content: Content[], maxTokens: number | undefined) {
  if (maxTokens === undefined) return { content, truncated: false }

  const budget = maxTokens * 3
  const text = content.flatMap((item) => (item.type === 'input_text' ? [item.text] : [])).join('\n')
  if (text.length <= budget) return { content, truncated: false }

  const half = Math.floor(budget / 2)
  const kept =
    'Warning: truncated output (original token count: ' +
    Math.ceil(text.length / 3) +
    ')\nTotal output lines: ' +
    text.split('\n').length +
    '\n\n' +
    text.slice(0, half) +
    '\n…' +
    Math.ceil((text.length - budget) / 3) +
    ' tokens truncated…\n' +
    text.slice(text.length - half)
  return {
    content: [
      { text: kept, type: 'input_text' } as Content,
      ...content.filter((item) => item.type !== 'input_text'),
    ],
    truncated: true,
  }
}

function alias(name: string, invoke: (input: unknown) => Promise<unknown>) {
  if (name === 'exec_command')
    return (input: unknown, options?: Record<string, unknown>) =>
      invoke(typeof input === 'string' ? { cmd: input, ...options } : input)
  if (name === 'apply_patch')
    return (input: unknown) =>
      invoke(
        typeof input === 'string'
          ? input
          : ((input as { input?: unknown; patch?: unknown } | null)?.input ??
              (input as { patch?: unknown } | null)?.patch ??
              input),
      )
  return invoke
}

function copyRequest(from: unknown, to: unknown) {
  const target = (spec: unknown) => {
    if (typeof spec === 'string') {
      const colon = spec.indexOf(':')
      if (colon > 1 && !spec.startsWith('/') && /^[A-Za-z0-9._-]+$/.test(spec.slice(0, colon)))
        return { hand: spec.slice(0, colon), path: spec.slice(colon + 1) }
      return { hand: null, path: spec }
    }
    const value = spec as { hand?: unknown; path?: unknown } | null
    if (typeof value?.path === 'string')
      return { hand: typeof value.hand === 'string' ? value.hand : null, path: value.path }
    throw new TypeError('copy targets must be "path", "hand:path", or { hand?, path }')
  }
  const source = target(from)
  const destination = target(to)
  return {
    from_hand: source.hand,
    from_path: source.path,
    to_hand: destination.hand,
    to_path: destination.path,
  }
}

function workspaceShell(options: create.Options, cell: Cell) {
  const workspace = options.workspace
  const run = async (command: string, settings: Record<string, unknown> = {}) => {
    if (!workspace) throw new Error('bash needs a workspace on this host')
    const env = settings.env !== null && typeof settings.env === 'object' ? Object.entries(settings.env) : []
    const prefix = env.map((entry) => 'export ' + entry[0] + '=' + quote(String(entry[1])) + '; ').join('')
    const cwd = typeof settings.cwd === 'string' && settings.cwd ? settings.cwd : workspace.root
    const timeout = typeof settings.timeout === 'number' ? settings.timeout : null
    const controller = new AbortController()
    if (cell.done) controller.abort()
    const result = await workspace.host.run(
      {
        command: prefix + command,
        cwd,
        timeout_ms: timeout === null ? null : timeout > 1000 ? timeout : timeout * 1000,
        ...(typeof settings.stdin === 'string' ? { stdin: settings.stdin } : {}),
      },
      controller.signal,
    )
    return {
      exitCode: result.exit_code,
      stderr: result.stderr,
      stdout: result.stdout,
      ...(result.truncated ? { truncated: true } : {}),
    }
  }
  const bash = (script: unknown, ...values: unknown[]) => {
    if (Array.isArray(script) && Array.isArray((script as unknown as TemplateStringsArray).raw))
      return run(
        (script as unknown as TemplateStringsArray).raw.reduce(
          (out, part, index) =>
            out +
            part +
            (index < values.length
              ? Array.isArray(values[index])
                ? (values[index] as unknown[]).map(quote).join(' ')
                : quote(values[index])
              : ''),
          '',
        ),
      )
    if (typeof script === 'string')
      return run(script, (values[0] ?? {}) as Record<string, unknown>)
    const settings = (script ?? {}) as Record<string, unknown>
    const command = settings.command ?? settings.cmd ?? settings.script
    if (typeof command !== 'string')
      throw new TypeError('bash expects a command string, a tagged template or { command, cwd?, stdin?, env?, timeout? }')
    return run(command, settings)
  }
  const path = (name: unknown) => {
    const text = String(name)
    return text.startsWith('/') || !workspace ? text : workspace.root.replace(/\/+$/, '') + '/' + text
  }
  bash.readFile = async (name: unknown, encoding?: string | null) => {
    if (!workspace) throw new Error('bash needs a workspace on this host')
    if (workspace.host.readBytes) {
      const bytes = await workspace.host.readBytes(path(name))
      return encoding === null ? bytes : new TextDecoder().decode(bytes)
    }
    const text = await workspace.host.read(path(name))
    if (text === null) throw new Error('no such file: ' + String(name))
    return encoding === null ? new TextEncoder().encode(text) : text
  }
  const write = async (name: unknown, content: unknown, append: boolean) => {
    if (!workspace) throw new Error('bash needs a workspace on this host')
    const bytes =
      content instanceof Uint8Array
        ? content
        : new TextEncoder().encode(
            typeof content === 'string' ? content : JSON.stringify(content, null, 2),
          )
    if (workspace.host.writeBytes) return workspace.host.writeBytes(path(name), bytes, append)
    const before = append ? ((await workspace.host.read(path(name))) ?? '') : ''
    return workspace.host.write(path(name), before + new TextDecoder().decode(bytes))
  }
  bash.writeFile = (name: unknown, content: unknown) => write(name, content, false)
  bash.appendFile = (name: unknown, content: unknown) => write(name, content, true)
  return bash
}

function quote(value: unknown): string {
  const text =
    typeof value === 'string'
      ? value
      : typeof value === 'number' || typeof value === 'boolean'
        ? String(value)
        : (JSON.stringify(value) ?? '')
  return /^[\w@%+=:,./-]+$/.test(text) ? text : "'" + text.replace(/'/g, "'\\''") + "'"
}

function normalizeImage(value: unknown, detail: string | undefined): Content {
  const fields = (value ?? {}) as { data?: unknown; detail?: unknown; image_url?: unknown; mimeType?: unknown; type?: unknown }
  const url = (() => {
    if (typeof value === 'string') return value
    if (typeof fields.image_url === 'string') return fields.image_url
    if (fields.type === 'image' && typeof fields.data === 'string')
      return fields.data.startsWith('data:')
        ? fields.data
        : 'data:' + (typeof fields.mimeType === 'string' ? fields.mimeType : 'application/octet-stream') + ';base64,' + fields.data
    throw new TypeError('image expects a data URL string, { image_url, detail? } or an MCP image block')
  })()
  if (!/^data:/i.test(url)) throw new TypeError('image expects a base64 data URI')
  const selected = (detail ?? (typeof fields.detail === 'string' ? fields.detail : 'high')).toLowerCase()
  if (!['auto', 'high', 'low', 'original'].includes(selected))
    throw new TypeError('image detail must be one of: auto, low, high, original')
  return { detail: selected, image_url: url, type: 'input_image' }
}

function isError(value: unknown): value is Error {
  return value instanceof Error || Object.prototype.toString.call(value) === '[object Error]'
}

function stringify(value: unknown): string {
  if (typeof value === 'string') return value
  if (value === null || typeof value !== 'object') return String(value)
  if (isError(value)) return String(value)
  const process = value as { exit_code?: unknown; output?: unknown }
  if (typeof process.output === 'string' && typeof process.exit_code === 'number')
    return 'exit_code: ' + process.exit_code + (process.output ? '\n' + process.output : '')
  try {
    return JSON.stringify(value, (_, item: unknown) => (typeof item === 'bigint' ? item + 'n' : item)) ?? String(value)
  } catch {
    return String(value)
  }
}

function thrownText(value: unknown): string {
  if (isError(value)) return typeof value.stack === 'string' && value.stack ? value.stack : String(value)
  if (typeof value === 'string' && value) return value
  return 'Uncaught ' + stringify(value)
}

function failureText(payload: unknown): string {
  if (typeof payload === 'string') return payload
  if (payload === null || typeof payload !== 'object') return payload === undefined ? '' : String(payload)
  const fields = payload as Record<string, unknown>
  for (const key of ['message', 'error', 'detail'])
    if (typeof fields[key] === 'string' && fields[key]) return fields[key]
  return JSON.stringify(payload) ?? ''
}

function toolFailure(name: string, payload: unknown): Error {
  if (payload instanceof Error) return payload
  const error = Object.assign(new Error(failureText(payload) || 'tool ' + name + ' failed'), { tool: name })
  if (payload !== null && typeof payload === 'object')
    for (const key of Object.keys(payload))
      if (key !== 'message' && key !== 'name' && key !== 'stack')
        Object.assign(error, { [key]: (payload as Record<string, unknown>)[key] })
  return error
}

function unavailable(name: string): Error {
  return Object.assign(
    new Error(
      'TOOL_NOT_AVAILABLE: Tool "' +
        name +
        '" is not available in this Code Mode execution. Check ALL_TOOLS for callable names. A tool exposed directly by the host may need to be called through its direct tool entry instead.',
    ),
    { code: 'TOOL_NOT_AVAILABLE', tool: name },
  )
}
