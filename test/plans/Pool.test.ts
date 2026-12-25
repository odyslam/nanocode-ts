import * as assert from 'node:assert/strict'
import { test } from 'node:test'
import * as Pool from '../../src/plans/Pool.ts'

const policy: Pool.Policy = {
  callTimeoutMs: 30_000,
  creditConcurrency: 4,
  creditRestMs: 30_000,
  defaultCallMicro: 25_000,
  failoverAttempts: 4,
  inputMicroPerMillion: 3_000_000,
  leaseTtlMs: 300_000,
  maxLedgerEntries: 64,
  outputMicroPerMillion: 15_000_000,
  planConcurrency: 2,
  rateLimitFallbackMs: 60_000,
  revokedRestMs: 300_000,
  usageTailChars: 8_192,
}

function encodeSse(events: readonly (readonly [string, unknown])[]): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder()
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const pair of events) {
        controller.enqueue(
          encoder.encode('event: ' + pair[0] + '\ndata: ' + JSON.stringify(pair[1]) + '\n\n'),
        )
      }
      controller.close()
    },
  })
}

test('planKey scopes by plan when provided and preserves legacy format when omitted', () => {
  assert.equal(Pool.planKey('Rider:Alice'), 'plan:rider:alice')
  assert.equal(Pool.planKey('Rider:Alice', 'claude'), 'plan:claude:rider:alice')
  assert.equal(Pool.planKey('Rider:Alice', 'codex'), 'plan:codex:rider:alice')
  assert.equal(Pool.resourceKey({ kind: 'credit' }), 'credit')
  assert.equal(
    Pool.resourceKey({ kind: 'plan', plan: 'claude', subject: 'Rider:Alice' }),
    'plan:claude:rider:alice',
  )
  assert.equal(
    Pool.resourceKey({ kind: 'plan', plan: 'codex', subject: 'Rider:Alice' }),
    'plan:codex:rider:alice',
  )
})

test('same contributor lending claude and codex has independent rest, virtualCost, inFlight, and exclude', () => {
  const candidates: Pool.Candidate[] = [
    { plan: 'claude', subject: 'rider:dual' },
    { plan: 'codex', subject: 'rider:dual' },
  ]
  const flights = new Map<string, Pool.Lease>()
  const now = 1_000_000
  let state = Pool.emptyState()

  const first = Pool.acquire(state, {
    candidates,
    creditEligible: false,
    flights,
    leaseId: 'lease-claude-1',
    now,
    policy,
  })
  state = first.state
  assert.ok(first.acquired)
  assert.equal(first.acquired.lease.key, 'plan:claude:rider:dual')
  assert.deepEqual(first.acquired.resource, {
    kind: 'plan',
    plan: 'claude',
    subject: 'rider:dual',
  })

  const second = Pool.acquire(state, {
    candidates,
    creditEligible: false,
    flights,
    leaseId: 'lease-codex-1',
    now,
    policy,
  })
  state = second.state
  assert.ok(second.acquired)
  assert.equal(second.acquired.lease.key, 'plan:codex:rider:dual')
  assert.deepEqual(second.acquired.resource, {
    kind: 'plan',
    plan: 'codex',
    subject: 'rider:dual',
  })

  const counts = Pool.inFlightCounts(flights, { leaseTtlMs: policy.leaseTtlMs, now })
  assert.equal(counts.get('plan:claude:rider:dual'), 1)
  assert.equal(counts.get('plan:codex:rider:dual'), 1)

  state = Pool.settle(state, {
    flights,
    leaseId: 'lease-claude-1',
    outcome: { now, ok: false, rateLimitedUntil: now + 60_000 },
    policy,
  }).state

  assert.equal(
    Pool.restingUntil(state, { key: Pool.planKey('rider:dual', 'claude'), now }),
    now + 60_000,
  )
  assert.equal(Pool.restingUntil(state, { key: Pool.planKey('rider:dual', 'codex'), now }), null)
  assert.equal(Pool.restingUntil(state, { key: Pool.planKey('rider:dual'), now }), null)

  state = Pool.settle(state, {
    flights,
    leaseId: 'lease-codex-1',
    outcome: { costMicro: 42_000, now, ok: true },
    policy,
  }).state

  assert.equal(state.entries[Pool.planKey('rider:dual', 'codex')]?.virtualCost, 42_000)
  assert.equal(state.entries[Pool.planKey('rider:dual', 'codex')]?.calls, 1)
  assert.equal(state.entries[Pool.planKey('rider:dual', 'claude')]?.virtualCost, 0)
  assert.equal(state.entries[Pool.planKey('rider:dual', 'claude')]?.calls, 0)

  const afterRest = Pool.acquire(state, {
    candidates,
    creditEligible: false,
    flights,
    leaseId: 'lease-codex-2',
    now: now + 1_000,
    policy,
  })
  assert.ok(afterRest.acquired)
  assert.equal(afterRest.acquired.lease.key, 'plan:codex:rider:dual')

  const excludedClaude = Pool.acquire(Pool.clearRest(state), {
    candidates,
    creditEligible: false,
    exclude: new Set([Pool.planKey('rider:dual', 'claude')]),
    flights: new Map(),
    leaseId: 'lease-excluded',
    now: now + 1_000,
    policy,
  })
  assert.ok(excludedClaude.acquired)
  assert.equal(excludedClaude.acquired.lease.key, 'plan:codex:rider:dual')
})

test('restingUntil remains backward-compatible with exact legacy unscoped keys', () => {
  const now = 5_000
  const state: Pool.State = {
    entries: {},
    rest: { [Pool.planKey('rider:legacy')]: now + 10_000 },
  }
  assert.equal(Pool.restingUntil(state, { key: 'plan:rider:legacy', now }), now + 10_000)
  assert.equal(Pool.restingUntil(state, { key: 'plan:claude:rider:legacy', now }), null)
})

test('Pool.route fails over symmetrically from codex to claude on the same contributor', async () => {
  const candidates: Pool.Candidate[] = [
    { plan: 'codex', subject: 'rider:dual' },
    { plan: 'claude', subject: 'rider:dual' },
  ]
  const flights = new Map<string, Pool.Lease>()
  let state = Pool.emptyState()
  const now = 2_000_000
  let seq = 0
  let sentToClaude: {
    body: Record<string, unknown>
    endpoint: string
    headers: readonly (readonly [string, string])[]
  } | null = null

  const request = new Request('https://egress.internal/model', {
    body: JSON.stringify({
      input: [
        { content: [{ text: 'check repo', type: 'input_text' }], role: 'user', type: 'message' },
      ],
      instructions: 'Be concise.',
      max_output_tokens: 2048,
      model: 'gpt-6.2-sol',
      stream: true,
      tools: [
        {
          description: 'Read a file',
          name: 'read_file',
          parameters: { properties: { path: { type: 'string' } }, type: 'object' },
          type: 'function',
        },
      ],
    }),
    headers: {
      'content-type': 'application/json',
      'x-nanocode-model': JSON.stringify({
        authority: { account_id: 'acc-1' },
        headers: [['content-type', 'application/json']],
        model: 'gpt-6.2-sol',
        provider: 'codex',
      }),
    },
    method: 'POST',
  })

  const response = await Pool.route(request, {
    acquire: async (input) => {
      const got = Pool.acquire(state, {
        candidates,
        creditEligible: false,
        exclude: new Set(input.exclude),
        flights,
        leaseId: 'lease-' + ++seq,
        now,
        policy,
      })
      state = got.state
      return got.acquired
    },
    now: () => now,
    policy,
    sendCredit: async () => new Response('unexpected credit', { status: 500 }),
    sendPlan: async (input) => {
      if (input.provider === 'codex') {
        return new Response('rate limited', { headers: { 'retry-after': '90' }, status: 429 })
      }
      sentToClaude = {
        body: JSON.parse(new TextDecoder().decode(input.body)) as Record<string, unknown>,
        endpoint: input.endpoint,
        headers: input.headers,
      }
      const stream = encodeSse([
        [
          'message_start',
          {
            message: {
              content: [],
              id: 'msg_1',
              model: 'claude-opus-5-5',
              role: 'assistant',
              type: 'message',
              usage: { input_tokens: 300, output_tokens: 1 },
            },
            type: 'message_start',
          },
        ],
        [
          'content_block_start',
          { content_block: { text: '', type: 'text' }, index: 0, type: 'content_block_start' },
        ],
        [
          'content_block_delta',
          {
            delta: { text: 'Opening file.', type: 'text_delta' },
            index: 0,
            type: 'content_block_delta',
          },
        ],
        ['content_block_stop', { index: 0, type: 'content_block_stop' }],
        [
          'content_block_start',
          {
            content_block: { id: 'toolu_1', input: {}, name: 'read_file', type: 'tool_use' },
            index: 1,
            type: 'content_block_start',
          },
        ],
        [
          'content_block_delta',
          {
            delta: { partial_json: '{"path":"README.md"}', type: 'input_json_delta' },
            index: 1,
            type: 'content_block_delta',
          },
        ],
        ['content_block_stop', { index: 1, type: 'content_block_stop' }],
        [
          'message_delta',
          {
            delta: { stop_reason: 'tool_use' },
            type: 'message_delta',
            usage: { output_tokens: 80 },
          },
        ],
        ['message_stop', { type: 'message_stop' }],
      ])
      return new Response(stream, {
        headers: { 'content-type': 'text/event-stream' },
        status: 200,
      })
    },
    settle: async (leaseId, outcome) => {
      state = Pool.settle(state, { flights, leaseId, outcome, policy }).state
    },
  })

  assert.equal(response.status, 200)
  const sseText = await response.text()
  assert.ok(sentToClaude)
  const dispatched = sentToClaude as {
    body: Record<string, unknown>
    endpoint: string
    headers: readonly (readonly [string, string])[]
  }
  assert.equal(dispatched.endpoint, 'https://api.anthropic.com/v1/messages?beta=true')
  assert.ok(dispatched.headers.some((entry) => entry[0].toLowerCase() === 'anthropic-version'))
  assert.equal(dispatched.body['model'], 'claude-opus-5-5')
  assert.equal(dispatched.body['system'], 'Be concise.')
  assert.equal(dispatched.body['max_tokens'], 2048)

  assert.ok(sseText.includes('event: response.created'))
  assert.ok(sseText.includes('event: response.output_text.delta'))
  assert.ok(sseText.includes('Opening file.'))
  assert.ok(sseText.includes('event: response.function_call_arguments.delta'))
  assert.ok(sseText.includes('event: response.completed'))

  assert.equal(flights.size, 0)
  assert.ok(Pool.restingUntil(state, { key: Pool.planKey('rider:dual', 'codex'), now }) !== null)
  assert.equal(Pool.restingUntil(state, { key: Pool.planKey('rider:dual', 'claude'), now }), null)
  const claudeEntry = state.entries[Pool.planKey('rider:dual', 'claude')]
  assert.ok(claudeEntry && claudeEntry.calls === 1)
  assert.equal(
    claudeEntry.costMicro,
    Pool.estimateCostMicro({ input_tokens: 300, output_tokens: 80 }, { policy }),
  )
})

test('meterResponse invokes onDone and settles lease when upstream SSE stream errors mid-flight', async () => {
  const flights = new Map<string, Pool.Lease>()
  let state = Pool.emptyState()
  const now = 3_000_000
  const acquired = Pool.acquire(state, {
    candidates: [{ plan: 'claude', subject: 'rider:stream-err' }],
    creditEligible: false,
    flights,
    leaseId: 'lease-err',
    now,
    policy,
  })
  state = acquired.state
  assert.equal(flights.size, 1)

  const encoder = new TextEncoder()
  let reads = 0
  const failingBody = new ReadableStream<Uint8Array>({
    pull(controller) {
      reads += 1
      if (reads === 1) {
        controller.enqueue(
          encoder.encode(
            'event: message_start\ndata: {"type":"message_start","message":{"usage":{"input_tokens":1000,"output_tokens":50}}}\n\n',
          ),
        )
        return
      }
      controller.error(new Error('upstream connection reset'))
    },
  })

  let doneCalls = 0
  let recordedCost = 0
  const metered = Pool.meterResponse(
    new Response(failingBody, {
      headers: { 'content-type': 'text/event-stream' },
      status: 200,
    }),
    {
      onDone: async (costMicro) => {
        doneCalls += 1
        recordedCost = costMicro
        state = Pool.settle(state, {
          flights,
          leaseId: 'lease-err',
          outcome: { costMicro, now, ok: true },
          policy,
        }).state
      },
      policy,
    },
  )

  await assert.rejects(metered.text(), /upstream connection reset/)
  assert.equal(doneCalls, 1)
  assert.equal(flights.size, 0)
  assert.ok(recordedCost > 0)
  assert.equal(state.entries[Pool.planKey('rider:stream-err', 'claude')]?.calls, 1)
})
