import * as assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import type * as AppTypes from '../src/cloudflare/internal/AppEntry.ts'
import * as Remote from '../src/Remote.ts'
import * as SessionOptions from '../src/cloudflare/internal/SessionOptions.ts'
import { installDstHooks } from './dst/hooks.ts'
import {
  SimDurableObjectState,
  SimWebSocket,
  createExecutionContext,
  runInWorkerActor,
  runtimeRegistry,
  wrapDoActor,
} from './dst/sim.ts'

installDstHooks()
const App = await import('../src/cloudflare/internal/AppEntry.ts')

async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms))
}

function makeEnv(
  doMap: Map<string, { instance: unknown; state: SimDurableObjectState }>,
  AgentSessionClass: new (ctx: unknown, env: unknown) => unknown,
  selfFetch?: (request: Request, env: AppTypes.Env) => Promise<Response>,
): AppTypes.Env {
  const env: Record<string, unknown> = {}
  if (selfFetch) {
    env.SELF = {
      fetch(input: RequestInfo | URL, init?: RequestInit) {
        const request = input instanceof Request ? input : new Request(input, init)
        return runInWorkerActor(() => selfFetch(request, env as unknown as AppTypes.Env))
      },
    }
  }
  env.SESSIONS = {
    get(id: { name?: string; toString(): string }) {
      const raw = id.name ?? id.toString()
      const key = raw.startsWith('do:') ? raw.slice(3) : raw
      let entry = doMap.get(key)
      if (!entry) {
        const state = new SimDurableObjectState(key)
        const instance = wrapDoActor(new AgentSessionClass(state, env) as object)
        entry = { instance, state }
        doMap.set(key, entry)
      }
      return entry.instance
    },
    idFromName(name: string) {
      return { name, toString: () => 'do:' + name }
    },
    idFromString(raw: string) {
      const name = raw.startsWith('do:') ? raw.slice(3) : raw
      return { name, toString: () => 'do:' + name }
    },
  }
  return env as unknown as AppTypes.Env
}

function makeDoHarness(
  options: {
    maxCrashRecoveries?: number
    maxHandDeadlineExtendMs?: number
    recoveryDelayMs?: number
    remoteTimeoutMs?: number
  } = {},
) {
  const created = App.create({
    egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
    ...(options.maxCrashRecoveries === undefined
      ? {}
      : { maxCrashRecoveries: options.maxCrashRecoveries }),
    ...(options.maxHandDeadlineExtendMs === undefined
      ? {}
      : { maxHandDeadlineExtendMs: options.maxHandDeadlineExtendMs }),
    provider: 'claude',
    recoveryDelayMs: options.recoveryDelayMs ?? 40,
    remoteTimeoutMs: options.remoteTimeoutMs ?? 120,
  })
  const doState = new SimDurableObjectState('deadlock-test')
  const env = {
    SESSIONS: {
      get: () => {
        throw new Error('unused')
      },
      idFromName: () => {
        throw new Error('unused')
      },
    },
  } as unknown as AppTypes.Env

  const instantiate = () =>
    new (created.AgentSession as unknown as new (
      state: SimDurableObjectState,
      env: AppTypes.Env,
    ) => InstanceType<typeof created.AgentSession>)(doState, env)

  return { doState, instantiate }
}

async function attachHand(
  session: ReturnType<ReturnType<typeof makeDoHarness>['instantiate']>,
  doState: SimDurableObjectState,
  options: { hand: string; runtimeId: string },
) {
  const descriptor = {
    account: 'acct-deadlock',
    author: 'owner',
    provider: 'claude',
    scope: 'owner',
    session_id: 's-deadlock',
    session_name: 'deadlock-sess',
    subscription: false,
  }
  const req = new Request('https://session.internal/internal/hands/' + options.hand, {
    headers: {
      [Remote.wireHeader]: Remote.wireProtocol,
      upgrade: 'websocket',
      'x-nanocode-descriptor': JSON.stringify(descriptor),
    },
    method: 'GET',
  })
  const res = await session.fetch(req)
  assert.equal(res.status, 101)
  assert.equal(res.headers.get(Remote.wireHeader), Remote.wireProtocol)
  const clientWs = (res as unknown as { webSocket: SimWebSocket }).webSocket
  const serverWs = clientWs.peer!
  const wire = new Remote.WireEncoder()
  const sendFrame = (frame: string) =>
    session.webSocketMessage(serverWs as unknown as WebSocket, wire.encodeOne(frame).buffer)
  await sendFrame(
    JSON.stringify({
      definitions: [],
      hand: options.hand,
      runtime_id: options.runtimeId,
      type: 'catalog',
    }),
  )
  await doState.flushWaitUntil()
  const list = await session.handList({ scope: 'owner' })
  return { connection: list.hands[0]!.connection, sendFrame, serverWs }
}

describe('cloudflare session deletion, crash-loop bounds, and deadlock prevention', () => {
  it('deleted session DO RPCs and WS handlers never throw uncaught Error: session deleted', async () => {
    const { doState, instantiate } = makeDoHarness()
    const session = instantiate()
    const { connection, serverWs } = await attachHand(session, doState, {
      hand: 'box',
      runtimeId: 'rt-del',
    })
    const begun = await session.begin({ active: true, request_id: 'req-del', scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    const epoch = begun.epoch

    const delRes = await session.fetch(
      new Request('https://session.internal/internal/delete', { method: 'POST' }),
    )
    assert.equal(delRes.status, 200)

    const beginAfter = await session.begin({ scope: 'owner' })
    assert.equal(beginAfter.kind, 'deleted')

    const hb = await session.heartbeat({ epoch, request_id: 'req-del' })
    assert.equal(hb.kind, 'deleted')

    const hc = await session.handCancel({ epoch, id: 1 })
    assert.equal(hc.kind, 'deleted')

    const he = await session.handExecute({
      connection,
      epoch,
      id: 2,
      request: { op: 'remote_poll' },
      scope: 'owner',
    })
    assert.equal(he.kind, 'deleted')

    const hr = await session.handRecord({
      connection,
      epoch,
      request: { dispatches: [], frame: '{}', op: 'remote_send' },
      scope: 'owner',
    })
    assert.equal(hr.kind, 'deleted')

    const hrec = await session.handRecover({ call_id: 'c1', epoch, scope: 'owner' })
    assert.equal(hrec.kind, 'deleted')

    const tx = await session.sqlTransaction({
      access: 'write',
      database: 'store',
      epoch,
      label: 'after-delete',
      statements: [['SELECT 1']],
    })
    assert.equal(tx.kind, 'deleted')

    const rd = await session.sqlRead({
      database: 'store',
      label: 'after-delete',
      statements: [['SELECT 1']],
    })
    assert.equal(rd.kind, 'deleted')

    const meta = await session.readOpen({ request_id: 'req-del', scope: 'owner' })
    assert.equal('kind' in meta && meta.kind, 'deleted')

    const cancelled = await session.cancelTurn({ request_id: 'req-del', scope: 'owner' })
    assert.equal('kind' in cancelled && cancelled.kind, 'deleted')

    const steered = await session.enqueueSteer({
      prompt: 'after delete',
      request_id: 'req-steer',
      scope: 'owner',
    })
    assert.equal('kind' in steered && steered.kind, 'deleted')

    const childDone = await session.childDone({
      request_id: 'req-c',
      session_id: 'child-1',
      turn: { status: 'completed' },
    })
    assert.equal(childDone.kind, 'deleted')

    const held = await session.leaseHeld({ epoch, scope: 'owner' })
    assert.equal('kind' in held && held.kind, 'deleted')

    await session.webSocketMessage(serverWs as unknown as WebSocket, '{"type":"ping"}')
    await session.webSocketClose(serverWs as unknown as WebSocket, 1000, 'bye')
    await session.alarm()
    doState.close()
  })

  it('bounds consecutive crash recoveries, settles turn as failed, clears alarm, and notifies parent DO', async () => {
    runtimeRegistry.reset()
    const doMap = new Map<string, { instance: unknown; state: SimDurableObjectState }>()
    let recoverCalls = 0
    let forceRecoverFailure = true

    const app = App.create({
      authenticate: async () => 'acct-crash',
      egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
      maxCrashRecoveries: 3,
      recoveryDelayMs: 40,
    })

    const env = makeEnv(
      doMap,
      app.AgentSession as unknown as new (ctx: unknown, env: unknown) => unknown,
      async (request, currentEnv) => {
        if (request.url.endsWith('/recover')) {
          recoverCalls++
          if (forceRecoverFailure && recoverCalls <= 2) {
            return new Response('Worker OOM crash', { status: 500 })
          }
        }
        return app.fetch(request, currentEnv)
      },
    )

    const parentKey = JSON.stringify(['acct-crash', 'parent-sess'])
    const childKey = JSON.stringify(['acct-crash', 'child-sess'])
    const parentStub = (
      env.SESSIONS as unknown as {
        get(id: unknown): {
          begin(req: unknown): Promise<{ epoch?: number; kind: string }>
          readMeta(req: { scope: string }): Promise<{ metadata: Record<string, string> }>
        }
        idFromName(n: string): unknown
      }
    ).get((env.SESSIONS as unknown as { idFromName(n: string): unknown }).idFromName(parentKey))
    await parentStub.begin({ scope: 'owner' })

    const childStub = (
      env.SESSIONS as unknown as {
        get(id: unknown): {
          alarm(): Promise<void>
          begin(req: unknown): Promise<{ epoch?: number; kind: string }>
          enqueueTurn(req: unknown): Promise<unknown>
          readOpen(req: { request_id: string; scope: string }): Promise<{ turn_report?: string }>
          saveMetadata(req: { entries: Record<string, string>; epoch: number }): Promise<unknown>
        }
        idFromName(n: string): unknown
      }
    ).get((env.SESSIONS as unknown as { idFromName(n: string): unknown }).idFromName(childKey))

    const childInfo = JSON.stringify({
      parent: JSON.stringify({ account_id: 'acct-crash', session_name: 'parent-sess' }),
      parent_session_id: 'parent-sid',
      spec: {
        role: 'worker',
        session_id: 'child-sid-1',
        task: 'crash loop task',
        tools: [],
      },
    })
    const childTurn = JSON.stringify({
      prompt: 'do work',
      request_id: 'req-child-crash',
    })

    const crashCtx = createExecutionContext(true)
    const begun = await childStub.begin({
      child: { info: childInfo, turn: childTurn },
      request_id: 'req-child-crash',
      scope: 'owner',
    })
    assert.equal(begun.kind, 'leased')
    const childEntry = doMap.get(childKey)!
    await childStub.saveMetadata({
      entries: {
        authority: JSON.stringify({ account_id: 'acct-crash', session_name: 'child-sess' }),
      },
      epoch: begun.epoch!,
    })
    await childStub.enqueueTurn({
      alarm_ms: 40,
      epoch: begun.epoch!,
      input: JSON.stringify({ prompt: 'do work' }),
      request_id: 'req-child-crash',
      scope: 'owner',
    })
    void crashCtx

    await childStub.alarm()
    assert.equal(recoverCalls, 1)
    assert.ok(childEntry.state.alarmAt !== null, 'alarm 1 should re-arm')

    await childStub.alarm()
    assert.equal(recoverCalls, 2)
    assert.ok(childEntry.state.alarmAt !== null, 'alarm 2 should re-arm')

    forceRecoverFailure = false
    await childStub.alarm()
    assert.equal(recoverCalls, 3)
    assert.equal(childEntry.state.alarmAt, null, 'alarm 3 hits maxCrashRecoveries and clears alarm')

    const readAfter = await childStub.readOpen({ request_id: 'req-child-crash', scope: 'owner' })
    assert.ok(readAfter.turn_report, 'failed turn_report must be persisted')
    const report = JSON.parse(readAfter.turn_report) as {
      error?: { code?: string }
      status: string
    }
    assert.equal(report.status, 'failed')
    assert.equal(report.error?.code, 'crash_loop')

    const parentEntry = doMap.get(parentKey)!
    const noticesRow = parentEntry.state.sqlStorage
      .exec<{ notices: string | null }>(
        "SELECT json_extract(value, '$.child_notices') AS notices FROM metadata WHERE key = ''",
      )
      .toArray()[0]
    assert.ok(noticesRow?.notices, 'parent DO must receive childDone notice on crash-loop settle')
    const notices = JSON.parse(noticesRow.notices) as Array<{
      request_id: string
      session_id: string
      turn: { status: string }
    }>
    assert.equal(notices.length, 1)
    assert.equal(notices[0]!.session_id, 'child-sid-1')
    assert.equal(notices[0]!.request_id, 'req-child-crash')
    assert.equal(notices[0]!.turn.status, 'failed')

    for (const entry of doMap.values()) entry.state.close()
  })

  it('DO-side OOM fallback settles crash loop and notifies parent even when every /recover returns 500', async () => {
    runtimeRegistry.reset()
    const doMap = new Map<string, { instance: unknown; state: SimDurableObjectState }>()
    let recoverCalls = 0
    const app = App.create({
      authenticate: async () => 'acct-oom',
      egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
      maxCrashRecoveries: 2,
      recoveryDelayMs: 40,
    })

    const env = makeEnv(
      doMap,
      app.AgentSession as unknown as new (ctx: unknown, env: unknown) => unknown,
      async (request) => {
        if (request.url.endsWith('/recover')) {
          recoverCalls++
          return new Response('Worker OOM', { status: 500 })
        }
        return new Response('unexpected', { status: 500 })
      },
    )

    const parentKey = JSON.stringify(['acct-oom', 'parent-oom'])
    const childKey = JSON.stringify(['acct-oom', 'child-oom'])
    const sessions = env.SESSIONS as unknown as {
      get(id: unknown): {
        alarm(): Promise<void>
        begin(req: unknown): Promise<{ epoch?: number; kind: string }>
        enqueueTurn(req: unknown): Promise<unknown>
        readOpen(req: { request_id: string; scope: string }): Promise<{ turn_report?: string }>
        saveMetadata(req: { entries: Record<string, string>; epoch: number }): Promise<unknown>
      }
      idFromName(n: string): unknown
    }
    const parentStub = sessions.get(sessions.idFromName(parentKey))
    await parentStub.begin({ scope: 'owner' })
    const childStub = sessions.get(sessions.idFromName(childKey))
    const begun = await childStub.begin({
      child: {
        info: JSON.stringify({
          parent: JSON.stringify({ account_id: 'acct-oom', session_name: 'parent-oom' }),
          parent_session_id: 'p-sid',
          spec: { role: 'worker', session_id: 'child-oom-sid', task: 'oom', tools: [] },
        }),
        turn: JSON.stringify({ prompt: 'oom', request_id: 'req-oom-1' }),
      },
      request_id: 'req-oom-1',
      scope: 'owner',
    })
    assert.equal(begun.kind, 'leased')
    const childEntry = doMap.get(childKey)!
    await childStub.saveMetadata({
      entries: {
        authority: JSON.stringify({ account_id: 'acct-oom', session_name: 'child-oom' }),
      },
      epoch: begun.epoch!,
    })
    await childStub.enqueueTurn({
      alarm_ms: 40,
      epoch: begun.epoch!,
      input: JSON.stringify({ prompt: 'oom' }),
      request_id: 'req-oom-1',
      scope: 'owner',
    })

    for (let i = 0; i < 4; i++) {
      await childStub.alarm()
    }
    assert.equal(
      recoverCalls,
      3,
      '4th alarm triggers DO-side fallback before dispatching 500 again',
    )
    assert.equal(childEntry.state.alarmAt, null, 'DO-side fallback clears alarm')

    const readAfter = await childStub.readOpen({ request_id: 'req-oom-1', scope: 'owner' })
    assert.ok(readAfter.turn_report)
    assert.equal((JSON.parse(readAfter.turn_report) as { status: string }).status, 'failed')

    const parentEntry = doMap.get(parentKey)!
    const noticesRow = parentEntry.state.sqlStorage
      .exec<{ notices: string | null }>(
        "SELECT json_extract(value, '$.child_notices') AS notices FROM metadata WHERE key = ''",
      )
      .toArray()[0]
    assert.ok(noticesRow?.notices, 'DO-side fallback must notify parent DO via childDone')
    const notices = JSON.parse(noticesRow.notices) as Array<{
      request_id: string
      session_id: string
      turn: { status: string }
    }>
    assert.equal(notices[0]!.session_id, 'child-oom-sid')
    assert.equal(notices[0]!.turn.status, 'failed')

    for (const entry of doMap.values()) entry.state.close()
  })

  it('oversized >1 MiB hand reply fails remote_poll cleanly without storing undecodable reply or bridging onto reconnected hand', async () => {
    const { doState, instantiate } = makeDoHarness({
      maxHandDeadlineExtendMs: 500,
      recoveryDelayMs: 40,
      remoteTimeoutMs: 120,
    })
    const session = instantiate()
    const { connection, sendFrame } = await attachHand(session, doState, {
      hand: 'box',
      runtimeId: 'rt-png-1',
    })
    const begun = await session.begin({ active: true, request_id: 'req-png', scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    const epoch = begun.epoch

    const frame = JSON.stringify({
      id: 1,
      operation: {
        Execute: {
          code: 'await tools.Read({file_path:"big.png"})',
          context: { call_id: 'call-png-1', session_id: 's-deadlock' },
        },
      },
      type: 'request',
    })
    await session.handExecute({
      connection,
      epoch,
      id: 10,
      request: {
        dispatches: [{ call_id: 'call-png-1', id: 1, kind: 'code' }],
        frames: [frame],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const pollPromise = session.handExecute({
      connection,
      epoch,
      id: 11,
      request: { op: 'remote_poll' },
      scope: 'owner',
    })
    await sleep(10)

    const oversizedReply = JSON.stringify({
      id: 1,
      result: { Ok: { output: 'A'.repeat(1_100_000) } },
      type: 'reply',
    })
    await sendFrame(oversizedReply)

    const reconnected = await attachHand(session, doState, {
      hand: 'box',
      runtimeId: 'rt-png-1',
    })
    void reconnected

    const polled = await pollPromise
    assert.equal(polled.kind, 'result')
    assert.ok(
      typeof polled.value === 'object' &&
        polled.value !== null &&
        'closed' in polled.value &&
        String((polled.value as { closed: unknown }).closed).includes('max_frame_bytes'),
      'remote_poll must surface max_frame_bytes failure instead of bridging and deadlocking: ' +
        JSON.stringify(polled),
    )

    const rows = doState.sqlStorage
      .exec<{ reply: string | null }>('SELECT reply FROM hand_requests WHERE id = 1')
      .toArray()
    assert.equal(
      rows.length,
      0,
      'oversized undecodable reply must not remain stored in hand_requests',
    )
    doState.close()
  })

  it('unblocks live silent remote_poll once hand_requests max_deadline elapses', async () => {
    const { doState, instantiate } = makeDoHarness({
      maxHandDeadlineExtendMs: 60,
      recoveryDelayMs: 40,
      remoteTimeoutMs: 50,
    })
    const session = instantiate()
    const { connection } = await attachHand(session, doState, {
      hand: 'box',
      runtimeId: 'rt-silent',
    })
    const begun = await session.begin({ active: true, request_id: 'req-silent', scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    const epoch = begun.epoch

    const frame = JSON.stringify({
      id: 1,
      operation: {
        Execute: {
          code: 'for(;;){}',
          context: { call_id: 'call-silent', session_id: 's-deadlock' },
          yield_time_ms: 20,
        },
      },
      type: 'request',
    })
    await session.handExecute({
      connection,
      epoch,
      id: 20,
      request: {
        dispatches: [{ call_id: 'call-silent', id: 1, kind: 'code' }],
        frames: [frame],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const started = Date.now()
    const polled = await session.handExecute({
      connection,
      epoch,
      id: 21,
      request: { op: 'remote_poll' },
      scope: 'owner',
    })
    const elapsed = Date.now() - started

    assert.equal(polled.kind, 'result')
    assert.deepEqual(polled.value, { closed: 'hand request deadline elapsed' })
    assert.ok(elapsed < 1_500, 'silent live remote_poll must unblock promptly after max_deadline')

    const rows = doState.sqlStorage
      .exec<{ id: number }>('SELECT id FROM hand_requests WHERE id = 1')
      .toArray()
    assert.equal(rows.length, 0, 'expired hand_requests row must be removed')
    doState.close()
  })

  it('does not bridge remote_poll onto a restarted hand with a different runtime_id while a request is in flight', async () => {
    const { doState, instantiate } = makeDoHarness({
      maxHandDeadlineExtendMs: 500,
      recoveryDelayMs: 40,
      remoteTimeoutMs: 80,
    })
    const session = instantiate()
    const first = await attachHand(session, doState, {
      hand: 'box',
      runtimeId: 'rt-old',
    })
    const begun = await session.begin({ active: true, request_id: 'req-restart', scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    const epoch = begun.epoch

    const frame = JSON.stringify({
      id: 1,
      operation: {
        Execute: {
          code: 'await work()',
          context: { call_id: 'call-restart', session_id: 's-deadlock' },
        },
      },
      type: 'request',
    })
    await session.handExecute({
      connection: first.connection,
      epoch,
      id: 30,
      request: {
        dispatches: [{ call_id: 'call-restart', id: 1, kind: 'code' }],
        frames: [frame],
        op: 'remote_send',
      },
      scope: 'owner',
    })

    const pollPromise = session.handExecute({
      connection: first.connection,
      epoch,
      id: 31,
      request: { op: 'remote_poll' },
      scope: 'owner',
    })
    await sleep(10)

    await session.webSocketClose(first.serverWs as unknown as WebSocket, 4001, 'hand restarted')
    await sleep(10)
    await attachHand(session, doState, { hand: 'box', runtimeId: 'rt-new' })

    const polled = await pollPromise
    assert.equal(polled.kind, 'result')
    assert.ok(
      typeof polled.value === 'object' && polled.value !== null && 'closed' in polled.value,
      'remote_poll must return closed instead of silently bridging to a different runtime_id',
    )
    doState.close()
  })

  it('aborts ping-only 0-output SSE v1/messages streams at modelStreamIdleMs and breaks consecutive 0-output zombie loops', async () => {
    const outcomes: Array<{ producedOutput: boolean; stalled: boolean }> = []
    let pingTimer: ReturnType<typeof setInterval> | undefined
    const encoder = new TextEncoder()

    const descriptor: AppTypes.SessionDescriptor = {
      account_id: 'acct-stream',
      codex_subscription: false,
      provider: 'claude',
      session_id: 's-stream',
      session_name: 'stream-sess',
      subscription: false,
    }
    const opts = SessionOptions.runtime(descriptor, {
      app: {
        authenticate: async () => 'acct-stream',
        egress: () => ({
          async fetch() {
            const stream = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(
                  encoder.encode(
                    'event: message_start\ndata: {"type":"message_start","message":{"id":"m1","usage":{"output_tokens":0}}}\n\n',
                  ),
                )
                pingTimer = setInterval(() => {
                  try {
                    controller.enqueue(encoder.encode('event: ping\ndata: {"type":"ping"}\n\n'))
                  } catch {
                    if (pingTimer !== undefined) clearInterval(pingTimer)
                  }
                }, 20)
              },
              cancel() {
                if (pingTimer !== undefined) clearInterval(pingTimer)
              },
            })
            return new Response(stream, {
              headers: { 'content-type': 'text/event-stream; charset=utf-8' },
              status: 200,
            })
          },
        }),
        modelStreamIdleMs: 90,
      },
      authority: {
        account_id: 'acct-stream',
        descriptor: {
          account_id: 'acct-stream',
          codex_subscription: false,
          provider: 'claude',
          session_id: 's-stream',
          session_name: 'stream-sess',
          subscription: false,
        },
        session_id: 's-stream',
        session_name: 'stream-sess',
      },
      child: undefined,
      codexEndpoint: 'https://api.openai.com/v1/responses',
      env: {} as AppTypes.Env,
      fetch: {
        cell: fetch,
        guarded: () => fetch,
      },
      host: {
        blocked: () => false,
        children: {
          cancel: async () => {},
          open: async () => ({ session_id: 'c' }),
          pending: async () => null,
          run: async () => ({ status: 'completed' }),
        },
        count: () => {},
        diagnostic: () => {},
        dispatched: () => {},
        dispatching: () => {},
        egress: () => ({
          async fetch() {
            const stream = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(
                  encoder.encode(
                    'event: message_start\ndata: {"type":"message_start","message":{"id":"m1","usage":{"output_tokens":0}}}\n\n',
                  ),
                )
                pingTimer = setInterval(() => {
                  try {
                    controller.enqueue(encoder.encode('event: ping\ndata: {"type":"ping"}\n\n'))
                  } catch {
                    if (pingTimer !== undefined) clearInterval(pingTimer)
                  }
                }, 20)
              },
              cancel() {
                if (pingTimer !== undefined) clearInterval(pingTimer)
              },
            })
            return new Response(stream, {
              headers: { 'content-type': 'text/event-stream; charset=utf-8' },
              status: 200,
            })
          },
        }),
        finishing: () => false,
        hand: {
          allowed: async () => true,
          cancel: () => {},
          execute: async () => ({}),
          list: () => [],
          record: async () => {},
          recover: async () => null,
        },
        modelStarted: () => {},
        modelStreamOutcome: (outcome) => {
          outcomes.push(outcome)
        },
        parent: {
          subagent: async () => null,
          tool: async () => ({}),
        },
        spares: {
          adopt: async () => undefined,
          keep: () => {},
          take: () => undefined,
        },
      },
      mcp: {
        fetch: () => fetch,
        servers: [],
        session: fetch,
        store: undefined,
      },
      outbound: {
        cancel: () => {},
        connecting: undefined,
        failed: () => false,
      },
      shell: undefined,
      valueLimit: 2_097_152,
    })

    const response = await opts.dispatch!(
      {
        body: new Uint8Array(),
        endpoint: 'https://api.anthropic.com/v1/messages',
        headers: [],
        length: 0,
        method: 'POST',
        origin: 'root',
        provider: 'claude',
      },
      new AbortController().signal,
      { created_at: Date.now() },
    )
    const reader = response.body!.getReader()
    await assert.rejects(async () => {
      for (;;) {
        const next = await reader.read()
        if (next.done) break
      }
    }, /timed out without output/)
    if (pingTimer !== undefined) clearInterval(pingTimer)
    assert.deepEqual(outcomes, [{ producedOutput: false, stalled: true }])
  })

  it('breaks consecutive 0-output model retry loops in AppRunner at maxZeroOutputModelCalls', async () => {
    runtimeRegistry.reset()
    const doMap = new Map<string, { instance: unknown; state: SimDurableObjectState }>()
    const encoder = new TextEncoder()
    let modelCalls = 0
    const app = App.create({
      authenticate: async () => 'acct-zero',
      egress: () => ({
        async fetch() {
          modelCalls++
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                encoder.encode(
                  'event: message_start\ndata: {"type":"message_start","message":{"id":"m0","usage":{"output_tokens":0}}}\n\n' +
                    'event: message_delta\ndata: {"type":"message_delta","usage":{"output_tokens":0}}\n\n' +
                    'event: message_stop\ndata: {"type":"message_stop"}\n\n',
                ),
              )
              controller.close()
            },
          })
          return new Response(stream, {
            headers: { 'content-type': 'text/event-stream; charset=utf-8' },
            status: 200,
          })
        },
      }),
      maxZeroOutputModelCalls: 3,
      modelStreamIdleMs: 500,
    })

    const env = makeEnv(
      doMap,
      app.AgentSession as unknown as new (ctx: unknown, env: unknown) => unknown,
      (request, currentEnv) => app.fetch(request, currentEnv),
    )

    runtimeRegistry.faults.onDriveStep = async (step) => {
      const info = step as unknown as {
        options?: { dispatch?: (...args: unknown[]) => Promise<Response> }
        signal?: AbortSignal
      }
      for (let i = 0; i < 10; i++) {
        if (info.signal?.aborted) throw new Error('aborted')
        const res = await info.options!.dispatch!(
          {
            body: new Uint8Array(),
            endpoint: 'https://api.anthropic.com/v1/messages',
            headers: [],
            length: 0,
            method: 'POST',
            origin: 'root',
            provider: 'claude',
          },
          info.signal ?? new AbortController().signal,
          { created_at: Date.now() },
        )
        const reader = res.body!.getReader()
        for (;;) {
          const next = await reader.read()
          if (next.done) break
        }
      }
    }

    try {
      const res = await app.fetch(
        new Request('https://test.local/sessions/zero-loop/turns', {
          body: JSON.stringify({ prompt: 'loop forever', request_id: 'req-zero-1' }),
          headers: { 'content-type': 'application/json' },
          method: 'POST',
        }),
        env,
      )
      assert.equal(res.status, 200)
      const body = (await res.json()) as { error?: { code?: string }; status: string }
      assert.equal(body.status, 'failed')
      assert.equal(body.error?.code, 'zero_output_loop')
      assert.equal(modelCalls, 3, 'loop must break right after 3 consecutive 0-output streams')
    } finally {
      runtimeRegistry.faults.onDriveStep = undefined
      for (const entry of doMap.values()) entry.state.close()
    }
  })

  it('excludes 503 capacity backpressure and clean handoffs from crash-loop limit and resets on progress', async () => {
    runtimeRegistry.reset()
    const doMap = new Map<string, { instance: unknown; state: SimDurableObjectState }>()
    let recoverMode: '503' | '500' | 'ok' = '503'
    const app = App.create({
      authenticate: async () => 'acct-prog',
      egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
      maxCrashRecoveries: 2,
      recoveryDelayMs: 40,
    })

    const env = makeEnv(
      doMap,
      app.AgentSession as unknown as new (ctx: unknown, env: unknown) => unknown,
      async (request, currentEnv) => {
        if (request.url.endsWith('/recover')) {
          if (recoverMode === '503') return new Response('at capacity', { status: 503 })
          if (recoverMode === '500') return new Response('crash', { status: 500 })
        }
        return app.fetch(request, currentEnv)
      },
    )

    const key = JSON.stringify(['acct-prog', 'prog-sess'])
    const sessions = env.SESSIONS as unknown as {
      get(id: unknown): {
        alarm(): Promise<void>
        armRecoveryAlarm(req: { delay_ms: number; handoff?: boolean }): Promise<void>
        begin(req: unknown): Promise<{ crash_loop?: true; epoch?: number; kind: string }>
        deliverEvents(req: unknown): Promise<unknown>
        saveMetadata(req: { entries: Record<string, string>; epoch: number }): Promise<unknown>
      }
      idFromName(n: string): unknown
    }
    const stub = sessions.get(sessions.idFromName(key))
    const begun = await stub.begin({ request_id: 'req-p1', scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    await stub.saveMetadata({
      entries: {
        authority: JSON.stringify({ account_id: 'acct-prog', session_name: 'prog-sess' }),
      },
      epoch: begun.epoch!,
    })

    for (let i = 0; i < 4; i++) await stub.alarm()
    const after503 = await stub.begin({ scope: 'owner' })
    assert.equal(after503.kind, 'leased')
    assert.equal(
      after503.crash_loop,
      undefined,
      '503 capacity responses must not trigger crash_loop',
    )

    recoverMode = '500'
    await stub.armRecoveryAlarm({ delay_ms: 40, handoff: true })
    await stub.alarm()
    const afterHandoff = await stub.begin({ scope: 'owner' })
    assert.equal(afterHandoff.kind, 'leased')
    assert.equal(
      afterHandoff.crash_loop,
      undefined,
      'clean handoff alarm must not count as a crash',
    )

    await stub.alarm()
    await stub.deliverEvents({
      epoch: afterHandoff.epoch!,
      published: [
        {
          created_at: Date.now(),
          event: {
            event: { payload: { content: 'ok', status: 'success' }, type: 'tool.result' },
            source: 'agent',
          },
          request_id: 'req-p1',
          seq: 1,
        },
      ],
      scope: 'owner',
    })
    await stub.alarm()
    const afterProgressReset = await stub.begin({ scope: 'owner' })
    assert.equal(afterProgressReset.kind, 'leased')
    assert.equal(
      afterProgressReset.crash_loop,
      undefined,
      'a completed tool result must reset consecutive crash_recoveries counter',
    )

    for (const entry of doMap.values()) entry.state.close()
  })

  it('counts recoveries that only repeat model output toward the crash-loop limit', async () => {
    runtimeRegistry.reset()
    const doMap = new Map<string, { instance: unknown; state: SimDurableObjectState }>()
    const maxCrashRecoveries = 2
    const app = App.create({
      authenticate: async () => 'acct-replay',
      egress: () => ({ fetch: () => Promise.resolve(new Response('ok')) }),
      maxCrashRecoveries,
      recoveryDelayMs: 40,
    })

    const env = makeEnv(
      doMap,
      app.AgentSession as unknown as new (ctx: unknown, env: unknown) => unknown,
      async (request, currentEnv) => {
        if (request.url.endsWith('/recover')) return new Response('crash', { status: 500 })
        return app.fetch(request, currentEnv)
      },
    )

    const key = JSON.stringify(['acct-replay', 'replay-sess'])
    const sessions = env.SESSIONS as unknown as {
      get(id: unknown): {
        alarm(): Promise<void>
        begin(req: unknown): Promise<{ crash_loop?: true; epoch?: number; kind: string }>
        deliverEvents(req: unknown): Promise<unknown>
        saveMetadata(req: { entries: Record<string, string>; epoch: number }): Promise<unknown>
      }
      idFromName(n: string): unknown
    }
    const stub = sessions.get(sessions.idFromName(key))
    const begun = await stub.begin({ request_id: 'req-r1', scope: 'owner' })
    assert.equal(begun.kind, 'leased')
    await stub.saveMetadata({
      entries: {
        authority: JSON.stringify({ account_id: 'acct-replay', session_name: 'replay-sess' }),
      },
      epoch: begun.epoch!,
    })

    const replayed = [
      { payload: { usage: { output_tokens: 42 } }, type: 'model.call.completed' },
      { payload: { text: 'Rendering the preview again.' }, type: 'assistant.message' },
    ]
    const outcomes: string[] = []
    let seq = 0
    for (let attempt = 0; attempt < maxCrashRecoveries; attempt++) {
      await stub.alarm()
      const lease = await stub.begin({ scope: 'owner' })
      outcomes.push(lease.crash_loop ? 'crash_loop' : lease.kind)
      if (lease.crash_loop) break
      await stub.deliverEvents({
        epoch: lease.epoch!,
        published: replayed.map((event) => ({
          created_at: Date.now(),
          event: { event, source: 'agent' },
          request_id: 'req-r1',
          seq: ++seq,
        })),
        scope: 'owner',
      })
    }

    assert.deepEqual(
      outcomes,
      ['leased', 'crash_loop'],
      'model output that every recovery repeats must not reset the crash-loop budget',
    )

    for (const entry of doMap.values()) entry.state.close()
  })
})
