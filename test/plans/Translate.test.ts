import * as assert from 'node:assert/strict'
import { test } from 'node:test'
import * as Translate from '../../src/plans/Translate.ts'

function parseSse(raw: string): { data: Record<string, unknown>; event: string }[] {
  const results: { data: Record<string, unknown>; event: string }[] = []
  for (const frame of raw.split('\n\n')) {
    const trimmed = frame.trim()
    if (!trimmed) continue
    let event = ''
    let dataStr = ''
    for (const line of trimmed.split('\n')) {
      if (line.startsWith('event:')) event = line.slice('event:'.length).trim()
      else if (line.startsWith('data:')) dataStr = line.slice('data:'.length).trim()
    }
    if (!dataStr || dataStr === '[DONE]') continue
    results.push({ data: JSON.parse(dataStr) as Record<string, unknown>, event })
  }
  return results
}

function makeSseResponse(lines: readonly string[]): Response {
  const encoder = new TextEncoder()
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const line of lines) controller.enqueue(encoder.encode(line))
      controller.close()
    },
  })
  return new Response(stream, {
    headers: { 'content-type': 'text/event-stream' },
    status: 200,
  })
}

test('anthropicToResponses flushes pending text parts before tool_use and tool_result items', () => {
  const translated = Translate.anthropicToResponses(
    {
      messages: [
        { content: 'Check package.json', role: 'user' },
        {
          content: [
            { text: 'Let me read that file first.', type: 'text' },
            { id: 'toolu_1', input: { path: 'package.json' }, name: 'read_file', type: 'tool_use' },
            { text: 'Also checking lockfile.', type: 'text' },
            {
              id: 'toolu_2',
              input: { path: 'package-lock.json' },
              name: 'read_file',
              type: 'tool_use',
            },
          ],
          role: 'assistant',
        },
        {
          content: [
            { text: 'Tool outputs follow:', type: 'text' },
            { content: '{"name":"nanocode-ts"}', tool_use_id: 'toolu_1', type: 'tool_result' },
            { text: 'Thanks!', type: 'text' },
          ],
          role: 'user',
        },
      ],
      system: [
        { text: 'System line 1', type: 'text' },
        { text: 'System line 2', type: 'text' },
      ],
      tools: [
        {
          description: 'Read a file',
          input_schema: { properties: { path: { type: 'string' } }, type: 'object' },
          name: 'read_file',
        },
      ],
    },
    { model: 'gpt-6.2-sol' },
  )

  assert.equal(translated['model'], 'gpt-6.2-sol')
  assert.equal(translated['instructions'], 'System line 1\nSystem line 2')
  const input = translated['input'] as Record<string, unknown>[]
  assert.equal(input.length, 8)
  assert.equal(input[0]?.['type'], 'message')
  assert.equal(input[0]?.['role'], 'user')

  assert.deepEqual(input[1], {
    content: [{ text: 'Let me read that file first.', type: 'output_text' }],
    role: 'assistant',
    type: 'message',
  })
  assert.deepEqual(input[2], {
    arguments: '{"path":"package.json"}',
    call_id: 'toolu_1',
    name: 'read_file',
    type: 'function_call',
  })
  assert.deepEqual(input[3], {
    content: [{ text: 'Also checking lockfile.', type: 'output_text' }],
    role: 'assistant',
    type: 'message',
  })
  assert.deepEqual(input[4], {
    arguments: '{"path":"package-lock.json"}',
    call_id: 'toolu_2',
    name: 'read_file',
    type: 'function_call',
  })

  assert.deepEqual(input[5], {
    content: [{ text: 'Tool outputs follow:', type: 'input_text' }],
    role: 'user',
    type: 'message',
  })
  assert.deepEqual(input[6], {
    call_id: 'toolu_1',
    output: '{"name":"nanocode-ts"}',
    type: 'function_call_output',
  })
  assert.deepEqual(input[7], {
    content: [{ text: 'Thanks!', type: 'input_text' }],
    role: 'user',
    type: 'message',
  })
})

test('responsesToAnthropic translates instructions, messages, tool calls, tool outputs, and tools', () => {
  const translated = Translate.responsesToAnthropic(
    {
      input: [
        { content: 'Extra developer note', role: 'developer', type: 'message' },
        {
          content: [{ text: 'Inspect src/index.ts', type: 'input_text' }],
          role: 'user',
          type: 'message',
        },
        {
          content: [{ text: 'Reading it now.', type: 'output_text' }],
          role: 'assistant',
          type: 'message',
        },
        {
          arguments: '{"path":"src/index.ts"}',
          call_id: 'call_1',
          name: 'read_file',
          type: 'function_call',
        },
        {
          arguments: 'not-valid-json',
          call_id: 'call_2',
          name: 'list_dir',
          type: 'function_call',
        },
        {
          call_id: 'call_1',
          output: 'export {}',
          type: 'function_call_output',
        },
        {
          content: 'Continue please.',
          role: 'user',
        },
      ],
      instructions: 'Primary instructions',
      max_output_tokens: 4096,
      temperature: 0.2,
      tool_choice: { name: 'read_file', type: 'function' },
      tools: [
        {
          description: 'Read a file',
          name: 'read_file',
          parameters: { properties: { path: { type: 'string' } }, type: 'object' },
          type: 'function',
        },
        {
          type: 'web_search_preview',
        },
      ],
    },
    { model: 'claude-opus-5-5' },
  )

  assert.equal(translated['model'], 'claude-opus-5-5')
  assert.equal(translated['max_tokens'], 4096)
  assert.equal(translated['stream'], true)
  assert.equal(translated['temperature'], 0.2)
  assert.equal(translated['system'], 'Primary instructions\nExtra developer note')
  assert.deepEqual(translated['tool_choice'], { name: 'read_file', type: 'tool' })
  assert.deepEqual(translated['tools'], [
    {
      description: 'Read a file',
      input_schema: { properties: { path: { type: 'string' } }, type: 'object' },
      name: 'read_file',
    },
  ])

  const messages = translated['messages'] as { content: Record<string, unknown>[]; role: string }[]
  assert.equal(messages.length, 3)
  assert.deepEqual(messages[0], {
    content: [{ text: 'Inspect src/index.ts', type: 'text' }],
    role: 'user',
  })
  assert.deepEqual(messages[1], {
    content: [
      { text: 'Reading it now.', type: 'text' },
      { id: 'call_1', input: { path: 'src/index.ts' }, name: 'read_file', type: 'tool_use' },
      { id: 'call_2', input: {}, name: 'list_dir', type: 'tool_use' },
    ],
    role: 'assistant',
  })
  assert.deepEqual(messages[2], {
    content: [
      { content: 'export {}', tool_use_id: 'call_1', type: 'tool_result' },
      { text: 'Continue please.', type: 'text' },
    ],
    role: 'user',
  })
})

test('responsesToAnthropicStream maps response.incomplete to stop_reason max_tokens', async () => {
  const upstream = makeSseResponse([
    'data: {"type":"response.output_text.delta","delta":"partial answer"}\n\n',
    'data: {"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"input_tokens":55,"output_tokens":4096}}}\n\n',
  ])

  const translated = Translate.responsesToAnthropicStream(upstream, {
    messageId: 'msg_test',
    model: 'gpt-6.2-sol',
  })
  const events = parseSse(await translated.text())
  const delta = events.find((entry) => entry.event === 'message_delta')
  assert.ok(delta)
  assert.deepEqual(delta.data['delta'], { stop_reason: 'max_tokens', stop_sequence: null })
  assert.deepEqual(delta.data['usage'], { input_tokens: 55, output_tokens: 4096 })
  assert.equal(events[events.length - 1]?.event, 'message_stop')
})

test('responsesToAnthropicStream maps response.failed to an error event instead of silent end_turn', async () => {
  const upstream = makeSseResponse([
    'data: {"type":"response.output_text.delta","delta":"before crash"}\n\n',
    'data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"backend overloaded"}}}\n\n',
  ])

  const translated = Translate.responsesToAnthropicStream(upstream, {
    messageId: 'msg_fail',
    model: 'gpt-6.2-sol',
  })
  const events = parseSse(await translated.text())
  const errEvent = events.find((entry) => entry.event === 'error')
  assert.ok(errEvent)
  assert.deepEqual(errEvent.data, {
    error: { message: 'backend overloaded', type: 'api_error' },
    type: 'error',
  })
  assert.equal(
    events.some((entry) => entry.event === 'message_delta'),
    false,
  )
  assert.equal(
    events.some((entry) => entry.event === 'message_stop'),
    false,
  )
})

test('anthropicToResponsesStream translates text, ignored thinking, tool_use, and usage', async () => {
  const upstream = makeSseResponse([
    'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_1","model":"claude-opus-5-5","usage":{"input_tokens":120,"output_tokens":1}}}\n\n',
    'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}\n\n',
    'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hidden thoughts"}}\n\n',
    'event: content_block_stop\ndata: {"type":"content_block_stop","index":0}\n\n',
    'event: content_block_start\ndata: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}\n\n',
    'event: content_block_delta\ndata: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hello "}}\n\n',
    'event: content_block_delta\ndata: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"world"}}\n\n',
    'event: content_block_stop\ndata: {"type":"content_block_stop","index":1}\n\n',
    'event: content_block_start\ndata: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_9","name":"bash","input":{}}}\n\n',
    'event: content_block_delta\ndata: ' +
      JSON.stringify({
        delta: { partial_json: JSON.stringify({ cmd: 'ls' }), type: 'input_json_delta' },
        index: 2,
        type: 'content_block_delta',
      }) +
      '\n\n',
    'event: content_block_stop\ndata: {"type":"content_block_stop","index":2}\n\n',
    'event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":35}}\n\n',
    'event: message_stop\ndata: {"type":"message_stop"}\n\n',
  ])

  const translated = Translate.anthropicToResponsesStream(upstream, {
    model: 'claude-opus-5-5',
    responseId: 'resp_fixed',
  })
  const raw = await translated.text()
  assert.equal(raw.includes('hidden thoughts'), false)

  const events = parseSse(raw)
  assert.equal(events[0]?.event, 'response.created')
  assert.deepEqual(
    events
      .filter((entry) => entry.event === 'response.output_text.delta')
      .map((entry) => entry.data['delta']),
    ['Hello ', 'world'],
  )
  const doneItems = events
    .filter((entry) => entry.event === 'response.output_item.done')
    .map((entry) => entry.data['item'] as Record<string, unknown>)
  assert.equal(doneItems.length, 2)
  assert.equal(doneItems[0]?.['type'], 'message')
  assert.equal(doneItems[1]?.['type'], 'function_call')
  assert.equal(doneItems[1]?.['call_id'], 'toolu_9')
  assert.equal(doneItems[1]?.['name'], 'bash')
  assert.equal(doneItems[1]?.['arguments'], '{"cmd":"ls"}')

  const completed = events[events.length - 1]
  assert.equal(completed?.event, 'response.completed')
  const resp = completed?.data['response'] as Record<string, unknown>
  assert.equal(resp['id'], 'resp_fixed')
  assert.equal(resp['status'], 'completed')
  assert.deepEqual(resp['usage'], { input_tokens: 120, output_tokens: 35, total_tokens: 155 })
})

test('anthropicToResponsesStream emits response.incomplete on max_tokens and response.failed on error', async () => {
  const incompleteUpstream = makeSseResponse([
    'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_2","usage":{"input_tokens":40,"output_tokens":1}}}\n\n',
    'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}\n\n',
    'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"cut off"}}\n\n',
    'event: content_block_stop\ndata: {"type":"content_block_stop","index":0}\n\n',
    'event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"max_tokens"},"usage":{"output_tokens":100}}\n\n',
    'event: message_stop\ndata: {"type":"message_stop"}\n\n',
  ])
  const incompleteEvents = parseSse(
    await Translate.anthropicToResponsesStream(incompleteUpstream, {
      model: 'claude-opus-5-5',
      responseId: 'resp_inc',
    }).text(),
  )
  const lastIncomplete = incompleteEvents[incompleteEvents.length - 1]
  assert.equal(lastIncomplete?.event, 'response.incomplete')
  const incResp = lastIncomplete?.data['response'] as Record<string, unknown>
  assert.equal(incResp['status'], 'incomplete')
  assert.deepEqual(incResp['incomplete_details'], { reason: 'max_output_tokens' })

  const failedUpstream = makeSseResponse([
    'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_3","usage":{"input_tokens":10,"output_tokens":0}}}\n\n',
    'event: error\ndata: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}\n\n',
  ])
  const failedEvents = parseSse(
    await Translate.anthropicToResponsesStream(failedUpstream, {
      model: 'claude-opus-5-5',
      responseId: 'resp_err',
    }).text(),
  )
  const failedEvent = failedEvents.find((entry) => entry.event === 'response.failed')
  assert.ok(failedEvent)
  const failResp = failedEvent.data['response'] as Record<string, unknown>
  assert.equal(failResp['status'], 'failed')
  assert.deepEqual(failResp['error'], { code: 'overloaded_error', message: 'Overloaded' })
  assert.equal(
    failedEvents.some((entry) => entry.event === 'response.completed'),
    false,
  )

  const truncatedUpstream = makeSseResponse([
    'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_4","usage":{"input_tokens":15,"output_tokens":1}}}\n\n',
    'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}\n\n',
    'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"half"}}\n\n',
  ])
  const truncatedEvents = parseSse(
    await Translate.anthropicToResponsesStream(truncatedUpstream, {
      model: 'claude-opus-5-5',
      responseId: 'resp_trunc',
    }).text(),
  )
  const truncFailed = truncatedEvents.find((entry) => entry.event === 'response.failed')
  assert.ok(truncFailed)
  assert.deepEqual((truncFailed.data['response'] as Record<string, unknown>)['error'], {
    code: 'stream_truncated',
    message: 'Upstream Anthropic stream ended before message_stop',
  })
  assert.equal(
    truncatedEvents.some((entry) => entry.event === 'response.completed'),
    false,
  )
})
