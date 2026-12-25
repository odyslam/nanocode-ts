import * as AgentRuntime from '../AgentRuntime.ts'
import type * as Contracts from '../Contracts.ts'

export * as Sql from './Sql.ts'

export async function run(options: run.Options): Promise<Contracts.TurnReport> {
  if (options.configuration.session_id !== options.session)
    throw new Error('Native session mismatch')
  await check(options)
  const runtime = await AgentRuntime.instantiate(options.module, options.sql, {
    resume: true,
    ...(options.published ? { published: options.published } : {}),
  })
  try {
    await check(options)
    await runtime.open(options.configuration, options.runtime)
    return await drive(runtime, options)
  } finally {
    await runtime.dispose()
  }
}

export declare namespace run {
  type Options = drive.Options & {
    configuration: Contracts.AgentConfiguration
    module: WebAssembly.Module
    published?: Contracts.HostOptions['published']
    runtime: Contracts.RuntimeOptions
    sql: Contracts.SqlHost
  }
}

async function check(options: drive.Options) {
  options.signal.throwIfAborted()
  await options.check()
  options.signal.throwIfAborted()
}

export async function drive(
  runtime: AgentRuntime.AgentRuntime,
  options: drive.Options,
): Promise<Contracts.TurnReport> {
  const { session, request, prompt, metadata, signal } = options
  if (!request || request === options.recover) throw new Error('A fresh native request is required')
  await check(options)
  const pending = await runtime.pending(session)
  if (pending.length) {
    const prior = pending[0]?.report.request_id
    if (pending.length !== 1 || !prior || options.recover !== prior)
      throw new Error('Pending native execution requires review')
    await check(options)
    await runtime.cancel(session, prior, {})
    if ((await runtime.pending(session)).length)
      throw new Error('Native cancellation is unconfirmed')
  }
  await check(options)
  const submitted = await runtime.submit(session, { request_id: request, prompt, metadata })
  if (submitted.submitted !== 'accepted')
    throw new Error('Native admission is uncertain; do not replay')
  let cancellation: Promise<unknown> | undefined
  const cancel = () => {
    cancellation ??= runtime.cancel(session, request, {}).catch(() => undefined)
  }
  signal.addEventListener('abort', cancel, { once: true })
  try {
    for (;;) {
      await check(options)
      const driven = await runtime.drive(request)
      if (
        driven.retry ||
        driven.idle ||
        driven.busy ||
        (driven.request_id && driven.request_id !== request)
      )
        throw new Error('Native execution is incomplete; do not replay')
      if (driven.finished) {
        if (driven.finished.report.request_id !== request)
          throw new Error('Unexpected native receipt')
        await check(options)
        return driven.finished.report
      }
      if (driven.waiting) await runtime.changed(signal)
      else if (driven.resumed !== request) throw new Error('Unexpected native continuation')
    }
  } catch (error) {
    cancel()
    await cancellation
    throw error
  } finally {
    signal.removeEventListener('abort', cancel)
  }
}

export declare namespace drive {
  type Options = {
    session: string
    request: string
    prompt: string
    metadata: unknown
    recover: string | null
    signal: AbortSignal
    check(): Promise<void>
  }
}
