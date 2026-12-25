import type * as Plans from './Plans.ts'

type ActiveBlock =
  | { readonly kind: 'ignored' }
  | {
      readonly itemId: string
      readonly kind: 'text'
      readonly outputIndex: number
      text: string
    }
  | {
      arguments: string
      readonly callId: string
      readonly itemId: string
      readonly kind: 'tool_use'
      readonly name: string
      readonly outputIndex: number
    }

export function anthropicToResponses(
  body: Record<string, unknown>,
  options: anthropicToResponses.Options,
): Record<string, unknown> {
  const sys = body['system']
  const instructions = (() => {
    if (typeof sys === 'string') return sys
    if (Array.isArray(sys)) {
      const joined = sys
        .map((part) =>
          part && typeof part === 'object' && 'text' in part
            ? String((part as { text?: unknown }).text ?? '')
            : '',
        )
        .filter(Boolean)
        .join('\n')
      if (joined) return joined
    }
    return options.defaultInstructions ?? 'You are a helpful coding assistant.'
  })()

  const messages = Array.isArray(body['messages'])
    ? (body['messages'] as Record<string, unknown>[])
    : []
  const input: unknown[] = []

  for (const msg of messages) {
    const role = msg['role'] === 'assistant' ? 'assistant' : 'user'
    const content = msg['content']
    if (typeof content === 'string') {
      input.push({
        content: [{ text: content, type: role === 'assistant' ? 'output_text' : 'input_text' }],
        role,
        type: 'message',
      })
      continue
    }
    if (!Array.isArray(content)) continue

    const parts: unknown[] = []
    const flushParts = () => {
      if (parts.length === 0) return
      input.push({ content: parts.splice(0), role, type: 'message' })
    }

    for (const block of content as Record<string, unknown>[]) {
      if (block['type'] === 'text' && typeof block['text'] === 'string') {
        parts.push({
          text: block['text'],
          type: role === 'assistant' ? 'output_text' : 'input_text',
        })
      } else if (block['type'] === 'tool_use') {
        flushParts()
        input.push({
          arguments: JSON.stringify(block['input'] ?? {}),
          call_id: String(block['id'] ?? ''),
          name: String(block['name'] ?? ''),
          type: 'function_call',
        })
      } else if (block['type'] === 'tool_result') {
        flushParts()
        const out =
          typeof block['content'] === 'string'
            ? block['content']
            : JSON.stringify(block['content'] ?? '')
        input.push({
          call_id: String(block['tool_use_id'] ?? ''),
          output: out,
          type: 'function_call_output',
        })
      }
    }
    flushParts()
  }

  const tools = Array.isArray(body['tools'])
    ? (body['tools'] as Record<string, unknown>[]).map((tool) => ({
        description: typeof tool['description'] === 'string' ? tool['description'] : '',
        name: String(tool['name'] ?? ''),
        parameters: (tool['input_schema'] as Record<string, unknown>) ?? {
          properties: {},
          type: 'object',
        },
        type: 'function',
      }))
    : undefined

  return {
    input,
    instructions,
    model: options.model,
    store: false,
    stream: true,
    ...(tools && tools.length > 0 ? { tools } : {}),
  }
}

export declare namespace anthropicToResponses {
  type Options = {
    readonly defaultInstructions?: string | undefined
    readonly model: string
  }
}

export function anthropicToResponsesStream(
  upstream: Response,
  options: anthropicToResponsesStream.Options,
): Response {
  const body = upstream.body
  if (!body) return upstream

  const encoder = new TextEncoder()
  const decoder = new TextDecoder()
  const responseId = options.responseId ?? 'resp_' + crypto.randomUUID().replace(/-/g, '')
  const blocks = new Map<number, ActiveBlock>()
  const outputItems: Record<string, unknown>[] = []
  let buffer = ''
  let created = false
  let failed = false
  let finished = false
  let seenMessageStop = false
  let inputTokens = 0
  let nextOutputIndex = 0
  let outputTokens = 0
  let stopReason = 'end_turn'

  const emit = (
    controller: TransformStreamDefaultController<Uint8Array>,
    event: string,
    data: unknown,
  ) => {
    controller.enqueue(
      encoder.encode('event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n'),
    )
  }

  const ensureCreated = (controller: TransformStreamDefaultController<Uint8Array>) => {
    if (created) return
    created = true
    emit(controller, 'response.created', {
      response: {
        id: responseId,
        model: options.model,
        object: 'response',
        output: [],
        status: 'in_progress',
      },
      type: 'response.created',
    })
  }

  const openTextBlock = (
    controller: TransformStreamDefaultController<Uint8Array>,
    index: number,
  ) => {
    ensureCreated(controller)
    const outputIndex = nextOutputIndex++
    const itemId = 'msg_' + outputIndex
    const block: Extract<ActiveBlock, { readonly kind: 'text' }> = {
      itemId,
      kind: 'text',
      outputIndex,
      text: '',
    }
    blocks.set(index, block)
    emit(controller, 'response.output_item.added', {
      item: {
        content: [],
        id: itemId,
        role: 'assistant',
        status: 'in_progress',
        type: 'message',
      },
      output_index: outputIndex,
      type: 'response.output_item.added',
    })
    emit(controller, 'response.content_part.added', {
      content_index: 0,
      item_id: itemId,
      output_index: outputIndex,
      part: { annotations: [], text: '', type: 'output_text' },
      type: 'response.content_part.added',
    })
    return block
  }

  const closeBlock = (controller: TransformStreamDefaultController<Uint8Array>, index: number) => {
    const block = blocks.get(index)
    if (!block) return
    blocks.delete(index)
    if (block.kind === 'ignored') return

    if (block.kind === 'text') {
      emit(controller, 'response.output_text.done', {
        content_index: 0,
        item_id: block.itemId,
        output_index: block.outputIndex,
        text: block.text,
        type: 'response.output_text.done',
      })
      emit(controller, 'response.content_part.done', {
        content_index: 0,
        item_id: block.itemId,
        output_index: block.outputIndex,
        part: { annotations: [], text: block.text, type: 'output_text' },
        type: 'response.content_part.done',
      })
      const item = {
        content: [{ annotations: [], text: block.text, type: 'output_text' }],
        id: block.itemId,
        role: 'assistant',
        status: 'completed',
        type: 'message',
      }
      outputItems.push(item)
      emit(controller, 'response.output_item.done', {
        item,
        output_index: block.outputIndex,
        type: 'response.output_item.done',
      })
      return
    }

    const args = block.arguments.length > 0 ? block.arguments : '{}'
    emit(controller, 'response.function_call_arguments.done', {
      arguments: args,
      item_id: block.itemId,
      output_index: block.outputIndex,
      type: 'response.function_call_arguments.done',
    })
    const item = {
      arguments: args,
      call_id: block.callId,
      id: block.itemId,
      name: block.name,
      status: 'completed',
      type: 'function_call',
    }
    outputItems.push(item)
    emit(controller, 'response.output_item.done', {
      item,
      output_index: block.outputIndex,
      type: 'response.output_item.done',
    })
  }

  const closeAllBlocks = (controller: TransformStreamDefaultController<Uint8Array>) => {
    for (const index of blocks.keys()) closeBlock(controller, index)
  }

  const finishResponse = (controller: TransformStreamDefaultController<Uint8Array>) => {
    if (finished || failed) return
    finished = true
    ensureCreated(controller)
    closeAllBlocks(controller)
    const usage = {
      input_tokens: inputTokens,
      output_tokens: outputTokens,
      total_tokens: inputTokens + outputTokens,
    }
    if (stopReason === 'max_tokens') {
      emit(controller, 'response.incomplete', {
        response: {
          id: responseId,
          incomplete_details: { reason: 'max_output_tokens' },
          model: options.model,
          object: 'response',
          output: outputItems,
          status: 'incomplete',
          usage,
        },
        type: 'response.incomplete',
      })
      return
    }
    emit(controller, 'response.completed', {
      response: {
        id: responseId,
        model: options.model,
        object: 'response',
        output: outputItems,
        status: 'completed',
        usage,
      },
      type: 'response.completed',
    })
  }

  const handleEvent = (controller: TransformStreamDefaultController<Uint8Array>, raw: string) => {
    if (failed) return
    let event: Record<string, unknown>
    try {
      event = JSON.parse(raw) as Record<string, unknown>
    } catch {
      return
    }

    const kind = String(event['type'] ?? '')
    if (kind === 'message_start') {
      const msg = event['message'] as
        | { usage?: { input_tokens?: unknown; output_tokens?: unknown } }
        | undefined
      if (typeof msg?.usage?.input_tokens === 'number' && msg.usage.input_tokens > 0) {
        inputTokens = msg.usage.input_tokens
      }
      if (typeof msg?.usage?.output_tokens === 'number' && msg.usage.output_tokens > 0) {
        outputTokens = msg.usage.output_tokens
      }
      ensureCreated(controller)
      return
    }

    if (kind === 'content_block_start') {
      const index = typeof event['index'] === 'number' ? event['index'] : blocks.size
      const contentBlock = event['content_block'] as Record<string, unknown> | undefined
      if (contentBlock?.['type'] === 'text') {
        const block = openTextBlock(controller, index)
        if (typeof contentBlock['text'] === 'string' && contentBlock['text'].length > 0) {
          block.text += contentBlock['text']
          emit(controller, 'response.output_text.delta', {
            content_index: 0,
            delta: contentBlock['text'],
            item_id: block.itemId,
            output_index: block.outputIndex,
            type: 'response.output_text.delta',
          })
        }
        return
      }
      if (contentBlock?.['type'] === 'tool_use') {
        ensureCreated(controller)
        const outputIndex = nextOutputIndex++
        const callId = String(contentBlock['id'] ?? 'call_' + outputIndex)
        const itemId = 'fc_' + outputIndex
        const name = String(contentBlock['name'] ?? '')
        blocks.set(index, {
          arguments: '',
          callId,
          itemId,
          kind: 'tool_use',
          name,
          outputIndex,
        })
        emit(controller, 'response.output_item.added', {
          item: {
            arguments: '',
            call_id: callId,
            id: itemId,
            name,
            status: 'in_progress',
            type: 'function_call',
          },
          output_index: outputIndex,
          type: 'response.output_item.added',
        })
        return
      }
      blocks.set(index, { kind: 'ignored' })
      return
    }

    if (kind === 'content_block_delta') {
      const index = typeof event['index'] === 'number' ? event['index'] : 0
      const delta = event['delta'] as Record<string, unknown> | undefined
      if (delta?.['type'] === 'text_delta' && typeof delta['text'] === 'string') {
        const existing = blocks.get(index)
        const block = existing ?? openTextBlock(controller, index)
        if (block.kind !== 'text') return
        block.text += delta['text']
        emit(controller, 'response.output_text.delta', {
          content_index: 0,
          delta: delta['text'],
          item_id: block.itemId,
          output_index: block.outputIndex,
          type: 'response.output_text.delta',
        })
        return
      }
      if (delta?.['type'] === 'input_json_delta' && typeof delta['partial_json'] === 'string') {
        const block = blocks.get(index)
        if (!block || block.kind !== 'tool_use') return
        block.arguments += delta['partial_json']
        emit(controller, 'response.function_call_arguments.delta', {
          delta: delta['partial_json'],
          item_id: block.itemId,
          output_index: block.outputIndex,
          type: 'response.function_call_arguments.delta',
        })
        return
      }
      return
    }

    if (kind === 'content_block_stop') {
      const index = typeof event['index'] === 'number' ? event['index'] : 0
      closeBlock(controller, index)
      return
    }

    if (kind === 'message_delta') {
      const delta = event['delta'] as { stop_reason?: unknown } | undefined
      if (typeof delta?.stop_reason === 'string') stopReason = delta.stop_reason
      const usage = event['usage'] as
        | { input_tokens?: unknown; output_tokens?: unknown }
        | undefined
      if (typeof usage?.input_tokens === 'number' && usage.input_tokens > 0) {
        inputTokens = usage.input_tokens
      }
      if (typeof usage?.output_tokens === 'number' && usage.output_tokens > 0) {
        outputTokens = usage.output_tokens
      }
      return
    }

    if (kind === 'message_stop') {
      seenMessageStop = true
      finishResponse(controller)
      return
    }

    if (kind === 'error') {
      failed = true
      ensureCreated(controller)
      closeAllBlocks(controller)
      const errObj = event['error'] as { message?: unknown; type?: unknown } | undefined
      const code = typeof errObj?.type === 'string' ? errObj.type : 'api_error'
      const message =
        typeof errObj?.message === 'string' ? errObj.message : 'Upstream response failed'
      emit(controller, 'response.failed', {
        response: {
          error: { code, message },
          id: responseId,
          model: options.model,
          object: 'response',
          output: outputItems,
          status: 'failed',
          usage: {
            input_tokens: inputTokens,
            output_tokens: outputTokens,
            total_tokens: inputTokens + outputTokens,
          },
        },
        type: 'response.failed',
      })
    }
  }

  const transform = new TransformStream<Uint8Array, Uint8Array>({
    flush(controller) {
      const trailing = (buffer + decoder.decode()).trim()
      buffer = ''
      if (trailing.startsWith('data:')) {
        const data = trailing.slice('data:'.length).trim()
        if (data && data !== '[DONE]') handleEvent(controller, data)
      }
      if (!seenMessageStop && !failed) {
        failed = true
        ensureCreated(controller)
        closeAllBlocks(controller)
        emit(controller, 'response.failed', {
          response: {
            error: {
              code: 'stream_truncated',
              message: 'Upstream Anthropic stream ended before message_stop',
            },
            id: responseId,
            model: options.model,
            object: 'response',
            output: outputItems,
            status: 'failed',
            usage: {
              input_tokens: inputTokens,
              output_tokens: outputTokens,
              total_tokens: inputTokens + outputTokens,
            },
          },
          type: 'response.failed',
        })
        return
      }
      finishResponse(controller)
    },
    transform(chunk, controller) {
      buffer += decoder.decode(chunk, { stream: true })
      const lines = buffer.split('\n')
      buffer = lines.pop() ?? ''
      for (const line of lines) {
        const trimmed = line.trim()
        if (!trimmed.startsWith('data:')) continue
        const data = trimmed.slice('data:'.length).trim()
        if (data && data !== '[DONE]') handleEvent(controller, data)
      }
    },
  })

  return new Response(body.pipeThrough(transform), {
    headers: { 'content-type': 'text/event-stream; charset=utf-8' },
    status: 200,
  })
}

export declare namespace anthropicToResponsesStream {
  type Options = {
    readonly model: string
    readonly responseId?: string | undefined
  }
}

export function normalizeHeaders(
  dispatch: normalizeHeaders.Dispatch,
  options: normalizeHeaders.Options,
): [string, string][] {
  const entries: [string, string][] = Array.isArray(dispatch.headers)
    ? dispatch.headers.map((entry) => [entry[0], entry[1]])
    : []
  const has = (name: string) => entries.some((entry) => entry[0].toLowerCase() === name)

  if (!has('content-type')) entries.push(['content-type', 'application/json'])
  if (options.provider === 'claude' && !has('anthropic-version')) {
    entries.push(['anthropic-version', options.anthropicVersion ?? '2023-06-01'])
  }

  return entries
}

export declare namespace normalizeHeaders {
  type Dispatch = {
    readonly headers?: readonly (readonly [string, string])[] | undefined
  }
  type Options = {
    readonly anthropicVersion?: string | undefined
    readonly provider: Plans.Provider
  }
}

export function planModel(model: string, options: planModel.Options): string {
  const slash = model.lastIndexOf('/')
  const leaf = slash >= 0 ? model.slice(slash + 1) : model

  if (options.provider === 'claude') {
    const dashed = leaf.replace(/(\d)\.(\d)/g, '$1-$2')
    return dashed.startsWith('claude-') ? dashed : (options.fallback ?? 'claude-opus-5-5')
  }
  if (options.provider === 'codex') {
    return leaf.startsWith('gpt-') ? leaf : (options.fallback ?? 'gpt-6.2-sol')
  }
  return leaf.startsWith('gemini-') ? leaf : (options.fallback ?? leaf)
}

export declare namespace planModel {
  type Options = {
    readonly fallback?: string | undefined
    readonly provider: Plans.Provider
  }
}

export function responsesToAnthropic(
  body: Record<string, unknown>,
  options: responsesToAnthropic.Options,
): Record<string, unknown> {
  const systemParts: string[] = []
  if (typeof body['instructions'] === 'string' && body['instructions'].length > 0) {
    systemParts.push(body['instructions'])
  }

  const messages: { content: Record<string, unknown>[]; role: 'assistant' | 'user' }[] = []
  const pushBlock = (role: 'assistant' | 'user', block: Record<string, unknown>) => {
    const last = messages[messages.length - 1]
    if (last && last.role === role) {
      last.content.push(block)
      return
    }
    messages.push({ content: [block], role })
  }

  const rawInput = body['input']
  if (typeof rawInput === 'string') {
    pushBlock('user', { text: rawInput, type: 'text' })
  } else if (Array.isArray(rawInput)) {
    for (const rawItem of rawInput) {
      if (!rawItem || typeof rawItem !== 'object') continue
      const item = rawItem as Record<string, unknown>
      const itemType = item['type']

      if (itemType === 'function_call') {
        pushBlock('assistant', {
          id: String(item['call_id'] ?? item['id'] ?? ''),
          input: parseJsonObject(item['arguments']),
          name: String(item['name'] ?? ''),
          type: 'tool_use',
        })
        continue
      }

      if (itemType === 'function_call_output') {
        const output = item['output']
        const content = typeof output === 'string' ? output : JSON.stringify(output ?? '')
        pushBlock('user', {
          content,
          tool_use_id: String(item['call_id'] ?? ''),
          type: 'tool_result',
        })
        continue
      }

      if (itemType !== 'message' && (itemType !== undefined || typeof item['role'] !== 'string')) {
        continue
      }

      const role = item['role']
      const content = item['content']
      if (role === 'system' || role === 'developer') {
        if (typeof content === 'string') {
          if (content.length > 0) systemParts.push(content)
        } else if (Array.isArray(content)) {
          for (const rawPart of content) {
            if (!rawPart || typeof rawPart !== 'object') continue
            const part = rawPart as Record<string, unknown>
            if (typeof part['text'] === 'string' && part['text'].length > 0) {
              systemParts.push(part['text'])
            }
          }
        }
        continue
      }

      const targetRole: 'assistant' | 'user' = role === 'assistant' ? 'assistant' : 'user'
      if (typeof content === 'string') {
        pushBlock(targetRole, { text: content, type: 'text' })
        continue
      }
      if (!Array.isArray(content)) continue

      for (const rawPart of content) {
        if (!rawPart || typeof rawPart !== 'object') continue
        const part = rawPart as Record<string, unknown>
        const partType = part['type']
        if (
          (partType === 'input_text' || partType === 'output_text' || partType === 'text') &&
          typeof part['text'] === 'string'
        ) {
          pushBlock(targetRole, { text: part['text'], type: 'text' })
        } else if (partType === 'refusal' && typeof part['refusal'] === 'string') {
          pushBlock(targetRole, { text: part['refusal'], type: 'text' })
        }
      }
    }
  }

  const tools = Array.isArray(body['tools'])
    ? (body['tools'] as Record<string, unknown>[])
        .filter((tool) => tool && typeof tool === 'object' && tool['type'] === 'function')
        .map((tool) => {
          const nested =
            tool['function'] && typeof tool['function'] === 'object'
              ? (tool['function'] as Record<string, unknown>)
              : undefined
          const rawParams = tool['parameters'] ?? nested?.['parameters']
          const description = tool['description'] ?? nested?.['description']
          const name = tool['name'] ?? nested?.['name']
          return {
            description: typeof description === 'string' ? description : '',
            input_schema:
              rawParams && typeof rawParams === 'object' && !Array.isArray(rawParams)
                ? (rawParams as Record<string, unknown>)
                : { properties: {}, type: 'object' },
            name: String(name ?? ''),
          }
        })
    : undefined

  const toolChoice = (() => {
    if (!tools || tools.length === 0) return undefined
    const choice = body['tool_choice']
    if (choice === 'auto') return { type: 'auto' }
    if (choice === 'required') return { type: 'any' }
    if (choice === 'none') return { type: 'none' }
    if (choice && typeof choice === 'object') {
      const obj = choice as Record<string, unknown>
      if (obj['type'] === 'function' && typeof obj['name'] === 'string') {
        return { name: obj['name'], type: 'tool' }
      }
    }
    return undefined
  })()

  const maxTokens = (() => {
    if (typeof body['max_output_tokens'] === 'number' && body['max_output_tokens'] > 0) {
      return body['max_output_tokens']
    }
    if (typeof body['max_tokens'] === 'number' && body['max_tokens'] > 0) {
      return body['max_tokens']
    }
    return options.defaultMaxTokens ?? 16_384
  })()

  const system = systemParts.filter(Boolean).join('\n')

  return {
    max_tokens: maxTokens,
    messages,
    model: options.model,
    stream: true,
    ...(system ? { system } : {}),
    ...(typeof body['temperature'] === 'number' ? { temperature: body['temperature'] } : {}),
    ...(toolChoice ? { tool_choice: toolChoice } : {}),
    ...(tools && tools.length > 0 ? { tools } : {}),
    ...(typeof body['top_p'] === 'number' ? { top_p: body['top_p'] } : {}),
  }
}

export declare namespace responsesToAnthropic {
  type Options = {
    readonly defaultMaxTokens?: number | undefined
    readonly model: string
  }
}

export function responsesToAnthropicStream(
  upstream: Response,
  options: responsesToAnthropicStream.Options,
): Response {
  const body = upstream.body
  if (!body) return upstream

  const encoder = new TextEncoder()
  const decoder = new TextDecoder()
  const messageId = options.messageId ?? 'msg_' + crypto.randomUUID().replace(/-/g, '')
  let buffer = ''
  let failed = false
  let started = false
  let textOpen = false
  let blockIndex = 0
  let inputTokens = 0
  let outputTokens = 0
  let stopReason = 'end_turn'

  const emit = (
    controller: TransformStreamDefaultController<Uint8Array>,
    event: string,
    data: unknown,
  ) => {
    controller.enqueue(
      encoder.encode('event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n'),
    )
  }

  const ensureStart = (controller: TransformStreamDefaultController<Uint8Array>) => {
    if (started) return
    started = true
    emit(controller, 'message_start', {
      message: {
        content: [],
        id: messageId,
        model: options.model,
        role: 'assistant',
        stop_reason: null,
        stop_sequence: null,
        type: 'message',
        usage: { input_tokens: 0, output_tokens: 0 },
      },
      type: 'message_start',
    })
  }

  const closeText = (controller: TransformStreamDefaultController<Uint8Array>) => {
    if (!textOpen) return
    textOpen = false
    emit(controller, 'content_block_stop', { index: blockIndex, type: 'content_block_stop' })
    blockIndex += 1
  }

  const handleEvent = (controller: TransformStreamDefaultController<Uint8Array>, raw: string) => {
    if (failed) return
    let event: Record<string, unknown>
    try {
      event = JSON.parse(raw) as Record<string, unknown>
    } catch {
      return
    }

    const kind = String(event['type'] ?? '')
    if (kind === 'response.output_text.delta' && typeof event['delta'] === 'string') {
      ensureStart(controller)
      if (!textOpen) {
        textOpen = true
        emit(controller, 'content_block_start', {
          content_block: { text: '', type: 'text' },
          index: blockIndex,
          type: 'content_block_start',
        })
      }
      emit(controller, 'content_block_delta', {
        delta: { text: event['delta'], type: 'text_delta' },
        index: blockIndex,
        type: 'content_block_delta',
      })
      return
    }

    if (kind === 'response.output_item.done') {
      const item = event['item'] as Record<string, unknown> | undefined
      if (!item || item['type'] !== 'function_call') return
      ensureStart(controller)
      closeText(controller)
      stopReason = 'tool_use'
      const idx = blockIndex
      blockIndex += 1
      emit(controller, 'content_block_start', {
        content_block: {
          id: String(item['call_id'] ?? 'call_' + idx),
          input: {},
          name: String(item['name'] ?? ''),
          type: 'tool_use',
        },
        index: idx,
        type: 'content_block_start',
      })
      emit(controller, 'content_block_delta', {
        delta: { partial_json: String(item['arguments'] ?? '{}'), type: 'input_json_delta' },
        index: idx,
        type: 'content_block_delta',
      })
      emit(controller, 'content_block_stop', { index: idx, type: 'content_block_stop' })
      return
    }

    if (kind === 'response.completed' || kind === 'response.incomplete') {
      const resp = event['response'] as
        | { usage?: { input_tokens?: number; output_tokens?: number } }
        | undefined
      if (resp?.usage?.input_tokens) inputTokens = resp.usage.input_tokens
      if (resp?.usage?.output_tokens) outputTokens = resp.usage.output_tokens
      if (kind === 'response.incomplete') stopReason = 'max_tokens'
      return
    }

    if (kind === 'response.failed' || kind === 'error') {
      failed = true
      const resp = event['response'] as
        | {
            error?: { message?: unknown }
            usage?: { input_tokens?: number; output_tokens?: number }
          }
        | undefined
      const errObj = event['error'] as { message?: unknown } | undefined
      if (resp?.usage?.input_tokens) inputTokens = resp.usage.input_tokens
      if (resp?.usage?.output_tokens) outputTokens = resp.usage.output_tokens
      const message = (() => {
        if (typeof resp?.error?.message === 'string') return resp.error.message
        if (typeof errObj?.message === 'string') return errObj.message
        if (typeof event['message'] === 'string') return event['message']
        return 'Upstream response failed'
      })()
      closeText(controller)
      emit(controller, 'error', {
        error: { message, type: 'api_error' },
        type: 'error',
      })
    }
  }

  const transform = new TransformStream<Uint8Array, Uint8Array>({
    flush(controller) {
      const trailing = (buffer + decoder.decode()).trim()
      buffer = ''
      if (trailing.startsWith('data:')) {
        const data = trailing.slice('data:'.length).trim()
        if (data && data !== '[DONE]') handleEvent(controller, data)
      }
      if (failed) return
      ensureStart(controller)
      closeText(controller)
      emit(controller, 'message_delta', {
        delta: { stop_reason: stopReason, stop_sequence: null },
        type: 'message_delta',
        usage: { input_tokens: inputTokens, output_tokens: outputTokens },
      })
      emit(controller, 'message_stop', { type: 'message_stop' })
    },
    transform(chunk, controller) {
      buffer += decoder.decode(chunk, { stream: true })
      const lines = buffer.split('\n')
      buffer = lines.pop() ?? ''
      for (const line of lines) {
        const trimmed = line.trim()
        if (!trimmed.startsWith('data:')) continue
        const data = trimmed.slice('data:'.length).trim()
        if (data && data !== '[DONE]') handleEvent(controller, data)
      }
    },
  })

  return new Response(body.pipeThrough(transform), {
    headers: { 'content-type': 'text/event-stream; charset=utf-8' },
    status: 200,
  })
}

export declare namespace responsesToAnthropicStream {
  type Options = {
    readonly messageId?: string | undefined
    readonly model: string
  }
}

function parseJsonObject(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>
  }
  if (typeof value !== 'string') return {}
  try {
    const parsed: unknown = JSON.parse(value)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>
    }
    return {}
  } catch {
    return {}
  }
}
