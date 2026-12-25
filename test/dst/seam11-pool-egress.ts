import * as assert from 'node:assert/strict'
import * as Mpp from '../../src/plans/Mpp.ts'
import * as Pool from '../../src/plans/Pool.ts'
import * as Translate from '../../src/plans/Translate.ts'
import * as PlanVaultMod from '../../src/plans/cloudflare/PlanVault.ts'
import { Rng, SimDurableObjectState } from './sim.ts'
import type { SeamResult } from './seam1-lease.ts'

const policy: Pool.Policy = {
  callTimeoutMs: 30_000,
  creditConcurrency: 32,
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

function modelRequest(
  accountId: string,
  model: string,
  dispatchHeaders: [string, string][] = [['anthropic-beta', 'prompt-caching-2024-07-31']],
): Request {
  return new Request('https://egress.internal/model', {
    body: JSON.stringify({
      max_tokens: 4_096,
      messages: [{ content: 'solve the task', role: 'user' }],
      model,
      stream: true,
    }),
    headers: {
      'content-type': 'application/json',
      'x-nanocode-model': JSON.stringify({
        authority: { account_id: accountId },
        headers: dispatchHeaders,
        model,
        provider: 'claude',
      }),
    },
    method: 'POST',
  })
}

function sseAnthropicStream(
  inputTokens: number,
  outputTokens: number,
  gate: Promise<void>,
): ReadableStream<Uint8Array> {
  const enc = new TextEncoder()
  return new ReadableStream<Uint8Array>({
    async start(controller) {
      controller.enqueue(
        enc.encode(
          'event: message_start\ndata: {"type":"message_start","message":{"usage":{"input_tokens":' +
            inputTokens +
            '}}}\n\n',
        ),
      )
      await gate
      controller.enqueue(
        enc.encode(
          'event: message_delta\ndata: {"type":"message_delta","usage":{"output_tokens":' +
            outputTokens +
            '}}\n\n',
        ),
      )
      controller.close()
    },
  })
}

export async function runSeam11(seed: number): Promise<SeamResult> {
  const rng = new Rng(seed)
  let ops = 0
  let now = Date.now()
  let seq = 0
  const nextLeaseId = () => 'lease-' + seed + '-' + ++seq

  const k = rng.int(3, 6)
  const candidates: Pool.Candidate[] = Array.from({ length: k }, (_, i) => ({
    plan: 'claude',
    subject: 'rider:0x' + String(i + 1).padStart(40, '0'),
  }))

  let state = Pool.emptyState()
  const flights = new Map<string, Pool.Lease>()
  const gates: (() => void)[] = []
  const concurrentSubjects = new Set<string>()
  const seenModels: string[] = []
  const seenHeaders: (readonly (readonly [string, string])[])[] = []

  const parallelResponses = await Promise.all(
    candidates.map(() =>
      Pool.route(modelRequest('swarm-1', 'boundless/anthropic/claude-fable-5.2'), {
        acquire: async (input) => {
          const got = Pool.acquire(state, {
            candidates,
            creditEligible: false,
            exclude: new Set(input.exclude),
            flights,
            leaseId: nextLeaseId(),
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
          const parsed = JSON.parse(new TextDecoder().decode(input.body)) as { model?: string }
          if (parsed.model) seenModels.push(parsed.model)
          seenHeaders.push(input.headers)
          concurrentSubjects.add(input.subject)
          const gate = new Promise<void>((resolve) => {
            gates.push(resolve)
          })
          return new Response(sseAnthropicStream(500, 250, gate), {
            headers: { 'content-type': 'text/event-stream' },
            status: 200,
          })
        },
        settle: async (leaseId, outcome) => {
          state = Pool.settle(state, { flights, leaseId, outcome, policy }).state
        },
      }),
    ),
  )
  ops += k
  assert.equal(
    concurrentSubjects.size,
    k,
    'all K ready contributors must run simultaneously in parallel',
  )
  assert.equal(flights.size, k, 'all K streaming leases must stay in flight until streams complete')
  for (const model of seenModels) assert.equal(model, 'claude-fable-5-2')
  for (const hdrs of seenHeaders) {
    assert.ok(
      hdrs.some((entry) => entry[0].toLowerCase() === 'anthropic-version'),
      'anthropic-version must be normalized onto Claude plan dispatches',
    )
    assert.ok(
      hdrs.some((entry) => entry[0].toLowerCase() === 'anthropic-beta'),
      'dispatch headers must be preserved',
    )
  }
  for (const release of gates.splice(0)) release()
  await Promise.all(parallelResponses.map((r) => r.text()))
  assert.equal(flights.size, 0, 'all streaming leases must settle once streams close')

  const burstCandidates: Pool.Candidate[] = [
    { plan: 'claude', subject: 'rider:burst-a' },
    { plan: 'claude', subject: 'rider:burst-b' },
  ]
  let burstState = Pool.emptyState()
  const burstFlights = new Map<string, Pool.Lease>()
  let burstCredit = 0
  const burstGates: (() => void)[] = []
  const extra = rng.int(2, 5)
  const totalBurst = burstCandidates.length * policy.planConcurrency + extra
  const burstResponses = await Promise.all(
    Array.from({ length: totalBurst }, () =>
      Pool.route(modelRequest('swarm-burst', 'boundless/anthropic/claude-fable-5.2'), {
        acquire: async (input) => {
          const got = Pool.acquire(burstState, {
            candidates: burstCandidates,
            creditEligible: true,
            exclude: new Set(input.exclude),
            flights: burstFlights,
            leaseId: nextLeaseId(),
            now,
            policy,
          })
          burstState = got.state
          return got.acquired
        },
        now: () => now,
        policy,
        sendCredit: async () => {
          burstCredit += 1
          const gate = new Promise<void>((resolve) => {
            burstGates.push(resolve)
          })
          return new Response(sseAnthropicStream(200, 100, gate), {
            headers: { 'content-type': 'text/event-stream' },
            status: 200,
          })
        },
        sendPlan: async () => {
          const gate = new Promise<void>((resolve) => {
            burstGates.push(resolve)
          })
          return new Response(sseAnthropicStream(200, 100, gate), {
            headers: { 'content-type': 'text/event-stream' },
            status: 200,
          })
        },
        settle: async (leaseId, outcome) => {
          burstState = Pool.settle(burstState, {
            flights: burstFlights,
            leaseId,
            outcome,
            policy,
          }).state
        },
      }),
    ),
  )
  ops += totalBurst
  assert.equal(
    burstCredit,
    extra,
    'overflow beyond planConcurrency must burst seamlessly onto MPP credit',
  )
  for (const release of burstGates.splice(0)) release()
  await Promise.all(burstResponses.map((r) => r.text()))

  let fairState = Pool.emptyState()
  const fairFlights = new Map<string, Pool.Lease>()
  const baseSubjects = ['rider:fair-1', 'rider:fair-2', 'rider:fair-3']
  const lateSubject = 'rider:fair-late'
  const heavyMicro = Pool.estimateCostMicro(
    { input_tokens: 20_000, output_tokens: 10_000 },
    { policy },
  )
  const lightMicro = Pool.estimateCostMicro({ input_tokens: 500, output_tokens: 200 }, { policy })
  for (let round = 0; round < 28; round++) {
    now += 1_000
    const activeSubjects = round >= 14 ? [...baseSubjects, lateSubject] : baseSubjects
    const got = Pool.acquire(fairState, {
      candidates: activeSubjects.map((subject) => ({ plan: 'claude', subject })),
      creditEligible: false,
      flights: fairFlights,
      leaseId: nextLeaseId(),
      now,
      policy,
    })
    fairState = got.state
    assert.ok(got.acquired && got.acquired.resource.kind === 'plan')
    const costMicro =
      got.acquired.resource.subject === baseSubjects[0] && round % 2 === 0 ? heavyMicro : lightMicro
    fairState = Pool.settle(fairState, {
      flights: fairFlights,
      leaseId: got.acquired.lease.id,
      outcome: { costMicro, now, ok: true },
      policy,
    }).state
    ops += 1
  }
  const baseCosts = baseSubjects.map(
    (s) => fairState.entries[Pool.planKey(s, 'claude')]?.costMicro ?? 0,
  )
  assert.ok(
    Math.max(...baseCosts) - Math.min(...baseCosts) <= heavyMicro * 2,
    'cumulative cost disparity must stay bounded: ' + JSON.stringify(baseCosts),
  )
  const lateEntry = fairState.entries[Pool.planKey(lateSubject, 'claude')]
  assert.ok(lateEntry && lateEntry.calls >= 2, 'late joiner must receive fair share immediately')

  let failState = Pool.emptyState()
  const failFlights = new Map<string, Pool.Lease>()
  const failCandidates: Pool.Candidate[] = [
    { plan: 'claude', subject: 'rider:fail-429' },
    { plan: 'claude', subject: 'rider:fail-401' },
    { plan: 'codex', subject: 'rider:fail-codex-ok' },
  ]
  let crossBody: Record<string, unknown> | null = null
  const failoverResp = await Pool.route(
    modelRequest('swarm-fail', 'boundless/anthropic/claude-fable-5.2'),
    {
      acquire: async (input) => {
        const got = Pool.acquire(failState, {
          candidates: failCandidates,
          creditEligible: true,
          exclude: new Set(input.exclude),
          flights: failFlights,
          leaseId: nextLeaseId(),
          now,
          policy,
        })
        failState = got.state
        return got.acquired
      },
      now: () => now,
      policy,
      sendCredit: async () => Response.json({ ok: true }),
      sendPlan: async (input) => {
        if (input.subject === 'rider:fail-429') {
          return new Response('rate limit', { headers: { 'retry-after': '120' }, status: 429 })
        }
        if (input.subject === 'rider:fail-401') {
          return new Response('revoked', { status: 401 })
        }
        crossBody = JSON.parse(new TextDecoder().decode(input.body)) as Record<string, unknown>
        const enc = new TextEncoder()
        const stream = new ReadableStream<Uint8Array>({
          start(c) {
            c.enqueue(
              enc.encode('data: {"type":"response.output_text.delta","delta":"cross-ok"}\n\n'),
            )
            c.enqueue(
              enc.encode(
                'data: ' +
                  JSON.stringify({
                    item: {
                      arguments: JSON.stringify({ cmd: 'ls' }),
                      call_id: 'c1',
                      name: 'bash',
                      type: 'function_call',
                    },
                    type: 'response.output_item.done',
                  }) +
                  '\n\n',
              ),
            )
            c.enqueue(
              enc.encode(
                'data: {"type":"response.completed","response":{"usage":{"input_tokens":120,"output_tokens":45}}}\n\n',
              ),
            )
            c.close()
          },
        })
        return new Response(stream, {
          headers: { 'content-type': 'text/event-stream' },
          status: 200,
        })
      },
      settle: async (leaseId, outcome) => {
        failState = Pool.settle(failState, { flights: failFlights, leaseId, outcome, policy }).state
      },
    },
  )
  ops += 3
  assert.equal(
    failoverResp.status,
    200,
    'mid-call failover across 429 and 401 onto codex must succeed',
  )
  const translatedText = await failoverResp.text()
  assert.ok(crossBody && Array.isArray((crossBody as Record<string, unknown>)['input']))
  assert.ok(translatedText.includes('cross-ok'), 'translated stream must carry text_delta')
  assert.ok(translatedText.includes('tool_use'), 'translated stream must carry tool_use blocks')
  assert.ok(
    Pool.restingUntil(failState, { key: Pool.planKey('rider:fail-429', 'claude'), now }) !== null,
  )
  assert.ok(
    Pool.restingUntil(failState, { key: Pool.planKey('rider:fail-401', 'claude'), now }) !== null,
  )

  let cum = 0n
  let dep = 0n
  let chRaw: string | null = null
  for (let i = 0; i < 12; i++) {
    const nextCum = BigInt(rng.int(1, 1_000_000))
    const nextDep = BigInt(rng.int(1, 2_000_000))
    if (nextCum > cum) cum = nextCum
    if (nextDep > dep) dep = nextDep
    chRaw = Mpp.mergeChannel(
      chRaw,
      JSON.stringify({
        channelId: 'ch-dst',
        cumulativeAmount: String(nextCum),
        deposit: String(nextDep),
      }),
    )
    const parsed = JSON.parse(chRaw) as { cumulativeAmount: string; deposit: string }
    assert.equal(BigInt(parsed.cumulativeAmount), cum)
    assert.equal(BigInt(parsed.deposit), dep)
    ops += 1
  }

  const lowTokens = Mpp.adaptiveMaxTokens({
    availableMicro: BigInt(rng.int(1, 1_400_000)),
    defaultMaxTokens: 4_096,
    lowBalanceMicro: 1_500_000n,
    minMaxTokens: 1_024,
    requested: 16_384,
  })
  assert.ok(lowTokens >= 1_024 && lowTokens < 4_096)
  assert.equal(
    Mpp.isPaymentError('Requested deposit 2650000 exceeds local maxDeposit 230000'),
    true,
  )
  assert.equal(
    Translate.planModel('boundless/openai/gpt-6.2-sol', { provider: 'codex' }),
    'gpt-6.2-sol',
  )
  ops += 3

  const doState = new SimDurableObjectState()
  const badVault = new PlanVaultMod.PlanVault(doState as never, { PLAN_SECRET: undefined as never })
  await assert.rejects(badVault.status(), /PLAN_SECRET/)
  ops += 1

  const digest = JSON.stringify({ baseCosts, burstCredit, lowTokens, k })
  return {
    digest,
    invariants: [
      'parallel spread utilizes all K ready contributors simultaneously',
      'overflow bursts beyond planConcurrency onto MPP credit in parallel',
      'virtual-time fairness bounds cost disparity across contributors including late joiners',
      'mid-call failover recovers across 429/401/cross-plan codex with full header and SSE normalization',
      'MPP channel merges are strictly monotonic and adaptiveMaxTokens scales low balances',
      'PlanVault surfaces explicit PLAN_SECRET configuration errors',
    ],
    ops,
  }
}
