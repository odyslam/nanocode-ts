import * as Base64 from './internal/Base64.ts'
import * as Contracts from './Contracts.ts'
import * as Mcp from './Mcp.ts'
import * as InstructionsCache from './internal/InstructionsCache.ts'
import * as Remote from './Remote.ts'
import * as Published from './internal/Published.ts'
import * as Resume from './internal/Resume.ts'
import * as Usage from './internal/Usage.ts'
import * as Utf8 from './internal/Utf8.ts'
import * as WasmModule from './internal/WasmModule.ts'
import * as Timing from './Timing.ts'

type Cold = {
  config: Record<string, unknown>
  endpoint: string
  pendingInstructions?: {
    host: string | undefined
    root: string
    workspace: Contracts.WorkspaceHost
  }
  session_id: string
  tools: readonly Contracts.HostTool[]
  used: boolean
}

type Pending = { resolve(value: unknown): void; reject(reason: unknown): void }

type Speculative = {
  body: Uint8Array
  controller: AbortController
  endpoint: string
  headerPairs: [string, string][]
  headers: string
  response: Promise<Response>
}

type Upload = { length: number; writer: WritableStreamDefaultWriter<Uint8Array>; written: number }

const NULL_CELL = 0xffffffff

const maxTimerMs = 2 ** 31 - 1

const noop = () => {}

const HEX: readonly string[] = Array.from({ length: 256 }, (_, index) =>
  index.toString(16).padStart(2, '0'),
)

const endpointOrigins = new Map<string, string | undefined>()

function endpointOrigin(endpoint: string): string | undefined {
  const cached = endpointOrigins.get(endpoint)
  if (cached !== undefined || endpointOrigins.has(endpoint)) return cached
  const origin = URL.parse(endpoint)?.origin
  if (endpointOrigins.size >= 64) endpointOrigins.clear()
  endpointOrigins.set(endpoint, origin)
  return origin
}

function readU32(bytes: Uint8Array, offset: number): number {
  return (
    (bytes[offset]! |
      (bytes[offset + 1]! << 8) |
      (bytes[offset + 2]! << 16) |
      (bytes[offset + 3]! << 24)) >>>
    0
  )
}

function writeU32(bytes: Uint8Array, offset: number, value: number): void {
  bytes[offset] = value & 0xff
  bytes[offset + 1] = (value >>> 8) & 0xff
  bytes[offset + 2] = (value >>> 16) & 0xff
  bytes[offset + 3] = (value >>> 24) & 0xff
}

function bytesEqualAt(
  left: Uint8Array,
  leftOffset: number,
  right: Uint8Array,
  rightOffset: number,
  length: number,
): boolean {
  if (length >= 256) {
    const leftByte = left.byteOffset + leftOffset
    const rightByte = right.byteOffset + rightOffset
    if ((leftByte & 3) === (rightByte & 3)) {
      const lead = (4 - (leftByte & 3)) & 3
      for (let index = 0; index < lead; index++)
        if (left[leftOffset + index] !== right[rightOffset + index]) return false
      const words = (length - lead) >>> 2
      const a = new Uint32Array(left.buffer, leftByte + lead, words)
      const b = new Uint32Array(right.buffer, rightByte + lead, words)
      for (let index = 0; index < words; index++) if (a[index] !== b[index]) return false
      for (let index = lead + (words << 2); index < length; index++)
        if (left[leftOffset + index] !== right[rightOffset + index]) return false
      return true
    }
  }
  let index = 0
  const limit = length - 3
  for (; index < limit; index += 4) {
    if (
      left[leftOffset + index] !== right[rightOffset + index] ||
      left[leftOffset + index + 1] !== right[rightOffset + index + 1] ||
      left[leftOffset + index + 2] !== right[rightOffset + index + 2] ||
      left[leftOffset + index + 3] !== right[rightOffset + index + 3]
    )
      return false
  }
  for (; index < length; index++)
    if (left[leftOffset + index] !== right[rightOffset + index]) return false
  return true
}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  const length = left.byteLength
  if (length !== right.byteLength) return false
  if (left === right) return true
  return bytesEqualAt(left, 0, right, 0, length)
}

function headersEqual(
  left: readonly [string, string][],
  right: readonly [string, string][],
): boolean {
  if (left.length !== right.length) return false
  for (let index = 0; index < left.length; index++) {
    if (left[index]![0] !== right[index]![0] || left[index]![1] !== right[index]![1]) return false
  }
  return true
}

const emptyBytes = new Uint8Array(0)

const binaryOpNames: Record<number, string> = {
  0: 'wake',
  1: 'http_read',
  2: 'http_close',
  3: 'tool_call',
  10: 'sleep',
  20: 'http_start',
  21: 'turn_finished',
  30: 'gate_append',
  31: 'gate_chunks',
  32: 'gate_claim',
  33: 'gate_live',
  34: 'gate_live_after',
  35: 'gate_template',
  36: 'gate_tip',
  37: 'gate_put_template',
}

const liveFrameTag = 2

const sqlTag = 5

const okReply: { ok: unknown } = { ok: null }
const errorReply: { error: unknown } = { error: null }

type ResponseBody = {
  controller: AbortController | null
  done: boolean
  failure: { error: unknown } | undefined
  idle: number
  pending: boolean
  queue: Uint8Array[]
  reader: ReadableStreamDefaultReader<Uint8Array>
  streamAbort: AbortController
  timing: Contracts.ModelTiming
  upload: number | undefined
  waiter: (() => void) | undefined
}

type Socket = {
  socket: Contracts.MessageSocket
  spare: Contracts.SpareSocket
  idle: number
  frames: (string | null)[]
  state:
    | { phase: 'closed'; reason: string }
    | { phase: 'idle' }
    | { phase: 'waiting'; waiter: { id: number; resolve(value: unknown): void } }
  watchers: (() => void)[]
  timing: Contracts.ModelTiming
}

export type Metrics = {
  wasm_memory_bytes: number
  timing: {
    runtime_id: string
    started_at: number
    elapsed_ms: number
    spans: Timing.Snapshot
    checkpoints: Timing.Snapshot
    models: Contracts.ModelTiming[]
  }
  initializations: number
  runs: number
  completed: number
  failed: number
  cancelled: number
  retries: number
  waits: number
  resumes: number
  rejected_runs: number
  cancellations: number
  host_calls: number
  store_calls: number
  log_calls: number
  resumes_adopted: number
  resumes_declined: number
  resumes_missed: number
  model_requests: number
  model_sockets: number
  socket_sends: number
  socket_frames: number
  tool_calls: number
  body_reads: number
  event_batches: number
  events: number
  host_cancellations: number
  dropped_replies: number
  disposals: number
  bridge_request_bytes: number
  bridge_reply_bytes: number
}

type RowRef = {
  readonly digest: Uint8Array
  readonly kind: 'row'
  readonly length: number
  readonly offset: number
}

type ManifestPart = Uint8Array | RowRef

type RowResolver = {
  readAsync?(digests: readonly Uint8Array[]): Promise<(Uint8Array | null)[]>
  readSync?(digest: Uint8Array, length?: number): Uint8Array | null
}

type TemplateSqlHost = Contracts.SqlHost & {
  readTemplateRows?(digests: readonly Uint8Array[]): Promise<(Uint8Array | null)[]>
  readTemplateSync?(digest: Uint8Array, length?: number): Uint8Array | null
}

type BodyPusher = {
  begin(slot: number, length: number): void
  drop(slot: number): void
  push(slot: number, pointer: number, length: number): void
  pushCache(slot: number, lo: number, hi: number, pointer: number, length: number): void
  pushCached(slot: number, lo: number, hi: number): number
  pushRow(slot: number, digest: Uint8Array, offset: number, length: number): void
  take(slot: number): Uint8Array | ReadableStream<Uint8Array>
  chunkPut(lo: number, hi: number, pointer: number, length: number): number
  chunkLength(lo: number, hi: number): number
  chunkGet(lo: number, hi: number, pointer: number, length: number): number
  chunkRead(lo: number, hi: number, at: number, pointer: number, length: number): number
  chunkDrop(lo: number, hi: number): void
  externalMemoryBytes(): number
  clear(): void
}

const bodyHexTable = Array.from({ length: 256 }, (_, value) => value.toString(16).padStart(2, '0'))

function digestHex(bytes: Uint8Array): string {
  let out = ''
  for (let i = 0; i < bytes.byteLength; i++) out += bodyHexTable[bytes[i]!]!
  return out
}

function wrapFixedLengthStream(
  source: ReadableStream<Uint8Array>,
  length: number,
  highWaterMark: number,
): ReadableStream<Uint8Array> {
  const FixedLength = (
    globalThis as {
      FixedLengthStream?: new (
        expectedLength: number,
        queuingStrategy?: { highWaterMark?: number },
      ) => TransformStream<Uint8Array, Uint8Array>
    }
  ).FixedLengthStream
  if (typeof FixedLength !== 'function' || !Number.isSafeInteger(length) || length < 0)
    return source
  const fixed = new FixedLength(length, { highWaterMark })
  void source.pipeTo(fixed.writable).catch(() => undefined)
  return fixed.readable
}

function createBodyPusher(
  getMem: () => Uint8Array<ArrayBuffer>,
  maxChunkBytes?: number,
  rows?: RowResolver,
): BodyPusher {
  const pinned = new Map<number, Uint8Array>()
  const cache = new Map<number, Uint8Array>()
  let pinnedBytes = 0
  let cacheBytes = 0
  let activeSlotsBytes = 0
  let streamingBytes = 0
  const maxPooledBytes = 64 * 1024
  let pool: Uint8Array | undefined
  const poolCached = new Map<number, { length: number; offset: number }>()
  let prefixEnd = 0
  type Slot = {
    bytes: Uint8Array | undefined
    hasRows: boolean
    limit: number
    offset: number
    ownedBytes: number
    partOwned: number[]
    parts: ManifestPart[]
    pooled: boolean
    tail: Uint8Array | undefined
    tailLen: number
    total: number
  }
  const pushed = new Map<number, Slot>()
  const tailBlockBytes = 16384
  const streamThresholdBytes = 64 * 1024
  const streamBlockBytes = 256 * 1024
  const streamCoalesceBytes = 64 * 1024

  const key = (lo: number, hi: number) => (hi >>> 0) * 4294967296 + (lo >>> 0)

  const evictCacheToFit = (neededBytes: number) => {
    if (maxChunkBytes === undefined) return
    while (cache.size > 0 && pinnedBytes + cacheBytes + neededBytes > maxChunkBytes) {
      const oldest = cache.entries().next()
      if (oldest.done) break
      const [oldestKey, oldestBytes] = oldest.value
      cache.delete(oldestKey)
      cacheBytes -= oldestBytes.byteLength
    }
  }

  const touchCache = (k: number): Uint8Array | undefined => {
    const entry = cache.get(k)
    if (!entry) return undefined
    cache.delete(k)
    cache.set(k, entry)
    return entry
  }

  const dropSlot = (slot: number) => {
    const existing = pushed.get(slot)
    if (!existing) return
    activeSlotsBytes -= existing.ownedBytes
    pushed.delete(slot)
  }

  const invalidatePoolFrom = (offset: number) => {
    if (offset >= prefixEnd) return
    for (const [id, entry] of poolCached) {
      if (entry.offset + entry.length > offset) poolCached.delete(id)
    }
    prefixEnd = offset
  }

  const ensurePool = (length: number) => {
    if (pool && pool.byteLength >= length) return pool
    const current = pool ? pool.byteLength : 0
    const grown =
      current === 0
        ? Math.max(length, 16384)
        : Math.min(maxPooledBytes, Math.max(length, current * 2))
    const next = new Uint8Array(grown)
    if (pool && prefixEnd > 0) next.set(pool.subarray(0, prefixEnd))
    pool = next
    return pool
  }

  const flushTail = (slot: Slot) => {
    if (slot.tail) {
      if (slot.tailLen > 0) {
        slot.parts.push(slot.tail.subarray(0, slot.tailLen))
        slot.partOwned.push(slot.tail.byteLength)
      } else {
        slot.ownedBytes -= slot.tail.byteLength
        activeSlotsBytes -= slot.tail.byteLength
      }
      slot.tail = undefined
      slot.tailLen = 0
    }
  }

  const spillPooled = (slot: Slot) => {
    if (!slot.pooled) return
    slot.pooled = false
    if (slot.bytes && slot.offset > 0) {
      const copy = slot.bytes.slice(0, slot.offset)
      slot.parts.push(copy)
      slot.partOwned.push(copy.byteLength)
      slot.ownedBytes += copy.byteLength
      activeSlotsBytes += copy.byteLength
      slot.total = slot.offset
    }
    slot.bytes = undefined
    slot.offset = 0
    pool = undefined
    poolCached.clear()
    prefixEnd = 0
  }

  return {
    begin: (slot: number, length: number) => {
      dropSlot(slot)
      if (pushed.size === 0 && length > 0 && length <= maxPooledBytes) {
        const backing = ensurePool(length)
        pushed.set(slot, {
          bytes: backing,
          hasRows: false,
          limit: length,
          offset: 0,
          ownedBytes: 0,
          partOwned: [],
          parts: [],
          pooled: true,
          tail: undefined,
          tailLen: 0,
          total: 0,
        })
        return
      }
      if (length > maxPooledBytes) {
        pool = undefined
        poolCached.clear()
        prefixEnd = 0
      }
      pushed.set(slot, {
        bytes: undefined,
        hasRows: false,
        limit: 0,
        offset: 0,
        ownedBytes: 0,
        partOwned: [],
        parts: [],
        pooled: false,
        tail: undefined,
        tailLen: 0,
        total: 0,
      })
    },
    drop: (slot: number) => {
      dropSlot(slot)
    },
    push: (slot: number, pointer: number, length: number) => {
      const target = pushed.get(slot)
      if (!target || length === 0) return
      const mem = getMem()
      if (target.pooled && target.bytes) {
        const end = target.offset + length
        if (end <= target.limit) {
          if (end <= prefixEnd && bytesEqualAt(target.bytes, target.offset, mem, pointer, length)) {
            target.offset = end
            return
          }
          invalidatePoolFrom(target.offset)
          if (length <= 32) {
            const dst = target.bytes
            const off = target.offset
            for (let i = 0; i < length; i++) dst[off + i] = mem[pointer + i]!
          } else {
            target.bytes.set(mem.subarray(pointer, pointer + length), target.offset)
          }
          target.offset = end
          if (end > prefixEnd) prefixEnd = end
          return
        }
        spillPooled(target)
      }
      target.total += length
      if (length >= tailBlockBytes) {
        flushTail(target)
        const copy = mem.subarray(pointer, pointer + length).slice()
        target.parts.push(copy)
        target.partOwned.push(copy.byteLength)
        target.ownedBytes += copy.byteLength
        activeSlotsBytes += copy.byteLength
        return
      }
      if (!target.tail || target.tail.byteLength - target.tailLen < length) {
        flushTail(target)
        target.tail = new Uint8Array(tailBlockBytes)
        target.tailLen = 0
        target.ownedBytes += tailBlockBytes
        activeSlotsBytes += tailBlockBytes
      }
      if (length <= 32) {
        const dst = target.tail
        const off = target.tailLen
        for (let i = 0; i < length; i++) dst[off + i] = mem[pointer + i]!
      } else {
        target.tail.set(mem.subarray(pointer, pointer + length), target.tailLen)
      }
      target.tailLen += length
    },
    pushCache: (slot: number, lo: number, hi: number, pointer: number, length: number) => {
      const target = pushed.get(slot)
      if (!target || length === 0) return
      const mem = getMem()
      if (target.pooled && target.bytes) {
        const end = target.offset + length
        if (end <= target.limit) {
          invalidatePoolFrom(target.offset)
          target.bytes.set(mem.subarray(pointer, pointer + length), target.offset)
          poolCached.set(key(lo, hi), { length, offset: target.offset })
          target.offset = end
          if (end > prefixEnd) prefixEnd = end
          return
        }
        spillPooled(target)
      }
      flushTail(target)
      const k = key(lo, hi)
      const copy = mem.subarray(pointer, pointer + length).slice()
      if (!pinned.has(k)) {
        const prev = cache.get(k)
        if (prev) {
          cache.delete(k)
          cacheBytes -= prev.byteLength
        }
        evictCacheToFit(copy.byteLength)
        if (
          maxChunkBytes === undefined ||
          pinnedBytes + cacheBytes + copy.byteLength <= maxChunkBytes
        ) {
          cache.set(k, copy)
          cacheBytes += copy.byteLength
          target.parts.push(copy)
          target.partOwned.push(0)
          target.total += length
          return
        }
      }
      target.parts.push(copy)
      target.partOwned.push(copy.byteLength)
      target.ownedBytes += copy.byteLength
      activeSlotsBytes += copy.byteLength
      target.total += length
    },
    pushCached: (slot: number, lo: number, hi: number) => {
      const target = pushed.get(slot)
      if (!target) return 0
      if (target.pooled && target.bytes) {
        const entry = poolCached.get(key(lo, hi))
        if (
          entry &&
          entry.offset === target.offset &&
          target.offset + entry.length <= target.limit
        ) {
          target.offset += entry.length
          return entry.length
        }
        return 0
      }
      const k = key(lo, hi)
      const chunk = pinned.get(k) ?? touchCache(k)
      if (!chunk) return 0
      flushTail(target)
      target.parts.push(chunk)
      target.partOwned.push(0)
      target.total += chunk.byteLength
      return chunk.byteLength
    },
    pushRow: (slot: number, digest: Uint8Array, offset: number, length: number) => {
      const target = pushed.get(slot)
      if (!target || length === 0) return
      if (offset < 0 || length < 0) throw new RangeError('invalid manifest row slice')
      if (target.pooled) spillPooled(target)
      flushTail(target)
      target.hasRows = true
      target.parts.push({ digest, kind: 'row', length, offset })
      target.partOwned.push(0)
      target.total += length
    },
    take: (slot: number) => {
      const target = pushed.get(slot)
      if (!target) return new Uint8Array(0)
      flushTail(target)
      activeSlotsBytes -= target.ownedBytes
      pushed.delete(slot)
      if (!target.hasRows && target.pooled && target.bytes) {
        return target.bytes.slice(0, target.offset)
      }
      if (target.total === 0) return new Uint8Array(0)
      if (!target.hasRows) {
        if (target.parts.length === 1) return target.parts[0] as Uint8Array
        if (target.total <= streamThresholdBytes) {
          const merged = new Uint8Array(target.total)
          let offset = 0
          for (const part of target.parts) {
            const bytes = part as Uint8Array
            merged.set(bytes, offset)
            offset += bytes.byteLength
          }
          return merged
        }
      }
      const parts = target.parts
      const partOwned = target.partOwned
      let remainingOwned = target.ownedBytes
      let pending: Uint8Array[] = []
      let pendingIndex = 0
      let pendingBytes = 0
      streamingBytes += remainingOwned
      let index = 0
      const releaseRemaining = () => {
        if (remainingOwned > 0) {
          streamingBytes -= remainingOwned
          remainingOwned = 0
        }
        if (pendingBytes > 0) {
          streamingBytes -= pendingBytes
          pendingBytes = 0
        }
        pending = []
        pendingIndex = 0
        while (index < parts.length) {
          parts[index] = emptyBytes
          partOwned[index] = 0
          index++
        }
      }
      const consumeBytes = (i: number): Uint8Array => {
        const part = parts[i] as Uint8Array
        const owned = partOwned[i]!
        parts[i] = emptyBytes
        partOwned[i] = 0
        if (owned > 0) {
          remainingOwned -= owned
          streamingBytes -= owned
        }
        return part
      }
      const enqueueSliced = (
        controller: ReadableStreamDefaultController<Uint8Array>,
        slices: Uint8Array[],
      ) => {
        const firstSlice = slices[0]
        if (!firstSlice) return
        if (slices.length > 1) {
          pending = slices
          pendingIndex = 1
          for (let i = 1; i < slices.length; i++) pendingBytes += slices[i]!.byteLength
          streamingBytes += pendingBytes
        }
        controller.enqueue(firstSlice)
      }
      const source = new ReadableStream<Uint8Array>({
        async pull(controller) {
          if (pendingIndex < pending.length) {
            const nextSlice = pending[pendingIndex]!
            pending[pendingIndex] = emptyBytes
            pendingIndex++
            pendingBytes -= nextSlice.byteLength
            streamingBytes -= nextSlice.byteLength
            if (pendingIndex >= pending.length) {
              pending = []
              pendingIndex = 0
            }
            controller.enqueue(nextSlice)
            return
          }
          if (index >= parts.length) {
            releaseRemaining()
            controller.close()
            return
          }
          const first = parts[index]!
          if (first instanceof Uint8Array) {
            if (first.byteLength > streamBlockBytes) {
              const whole = consumeBytes(index++)
              const slices: Uint8Array[] = []
              for (let off = 0; off < whole.byteLength; off += streamBlockBytes) {
                slices.push(whole.subarray(off, Math.min(off + streamBlockBytes, whole.byteLength)))
              }
              enqueueSliced(controller, slices)
              return
            }
            if (
              first.byteLength >= streamCoalesceBytes ||
              index + 1 >= parts.length ||
              !(parts[index + 1] instanceof Uint8Array)
            ) {
              controller.enqueue(consumeBytes(index++))
              return
            }
            let end = index
            let size = 0
            while (end < parts.length) {
              const next = parts[end]!
              if (!(next instanceof Uint8Array)) break
              if (size > 0 && next.byteLength >= streamCoalesceBytes) break
              if (size > 0 && size + next.byteLength > streamBlockBytes) break
              size += next.byteLength
              end++
              if (size >= streamBlockBytes) break
            }
            if (end - index === 1) {
              controller.enqueue(consumeBytes(index++))
              return
            }
            const merged = new Uint8Array(size)
            let offset = 0
            while (index < end) {
              const part = consumeBytes(index++)
              merged.set(part, offset)
              offset += part.byteLength
            }
            controller.enqueue(merged)
            return
          }
          const batch: RowRef[] = []
          let batchBytes = 0
          while (index < parts.length) {
            const candidate = parts[index]!
            if (candidate instanceof Uint8Array) break
            if (batch.length > 0 && batchBytes + candidate.length > streamBlockBytes) break
            parts[index] = emptyBytes
            partOwned[index] = 0
            index++
            batch.push(candidate)
            batchBytes += candidate.length
            if (batchBytes >= streamBlockBytes) break
          }
          const resolved = new Map<string, Uint8Array>()
          const missDigests: Uint8Array[] = []
          const missKeys: string[] = []
          const seenMisses = new Set<string>()
          for (const ref of batch) {
            const k = digestHex(ref.digest)
            if (resolved.has(k) || seenMisses.has(k)) continue
            const syncHit = rows?.readSync?.(ref.digest)
            if (syncHit) {
              resolved.set(k, syncHit)
              continue
            }
            seenMisses.add(k)
            missDigests.push(ref.digest)
            missKeys.push(k)
          }
          if (missDigests.length > 0) {
            if (!rows?.readAsync) {
              releaseRemaining()
              throw new Error('manifest row streaming requires an async template row reader')
            }
            const fetched = await rows.readAsync(missDigests)
            for (let i = 0; i < missKeys.length; i++) {
              const body = fetched[i]
              if (body) resolved.set(missKeys[i]!, body)
            }
          }
          const slices: Uint8Array[] = []
          for (const ref of batch) {
            const body = resolved.get(digestHex(ref.digest))
            if (!body || ref.offset + ref.length > body.byteLength) {
              releaseRemaining()
              throw new Error('manifest template row missing or truncated')
            }
            const view = body.subarray(ref.offset, ref.offset + ref.length)
            for (let off = 0; off < view.byteLength; off += streamBlockBytes) {
              slices.push(view.subarray(off, Math.min(off + streamBlockBytes, view.byteLength)))
            }
          }
          enqueueSliced(controller, slices)
        },
        cancel() {
          releaseRemaining()
        },
      })
      return wrapFixedLengthStream(source, target.total, streamThresholdBytes)
    },
    chunkPut: (lo: number, hi: number, pointer: number, length: number) => {
      const k = key(lo, hi)
      const prevPinned = pinned.get(k)
      const prevCache = cache.get(k)
      const prevBytes = prevPinned ? prevPinned.byteLength : 0
      if (prevCache) {
        cache.delete(k)
        cacheBytes -= prevCache.byteLength
      }
      const delta = length - prevBytes
      if (delta > 0) evictCacheToFit(delta)
      if (maxChunkBytes !== undefined && pinnedBytes + delta > maxChunkBytes) {
        return 0
      }
      const copy = getMem()
        .subarray(pointer, pointer + length)
        .slice()
      pinned.set(k, copy)
      pinnedBytes += delta
      return 1
    },
    chunkLength: (lo: number, hi: number) => {
      const k = key(lo, hi)
      const chunk = pinned.get(k) ?? touchCache(k)
      return chunk ? chunk.byteLength : -1
    },
    chunkGet: (lo: number, hi: number, pointer: number, length: number) => {
      const k = key(lo, hi)
      const chunk = pinned.get(k) ?? touchCache(k)
      if (!chunk || chunk.byteLength !== length) return 0
      getMem().set(chunk, pointer)
      return chunk.byteLength
    },
    chunkRead: (lo: number, hi: number, at: number, pointer: number, length: number) => {
      const k = key(lo, hi)
      const chunk = pinned.get(k) ?? touchCache(k)
      if (!chunk || at + length > chunk.byteLength) return 0
      getMem().set(
        at === 0 && length === chunk.byteLength ? chunk : chunk.subarray(at, at + length),
        pointer,
      )
      return 1
    },
    chunkDrop: (lo: number, hi: number) => {
      const k = key(lo, hi)
      const p = pinned.get(k)
      if (p) {
        pinned.delete(k)
        pinnedBytes -= p.byteLength
      }
      const c = cache.get(k)
      if (c) {
        cache.delete(k)
        cacheBytes -= c.byteLength
      }
    },
    externalMemoryBytes: () =>
      pinnedBytes + cacheBytes + activeSlotsBytes + streamingBytes + (pool ? pool.byteLength : 0),
    clear: () => {
      pinned.clear()
      cache.clear()
      pushed.clear()
      pinnedBytes = 0
      cacheBytes = 0
      activeSlotsBytes = 0
      streamingBytes = 0
      pool = undefined
      poolCached.clear()
      prefixEnd = 0
    },
  }
}

const snapshots = new WeakMap<WebAssembly.Module, Map<bigint, Uint8Array>>()

const sharedEncoder = new TextEncoder()

const sharedDecoder = new TextDecoder()

const fatalDecoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false })

function instantiateModule(
  module: WebAssembly.Module,
  imports: WebAssembly.Imports,
): WebAssembly.Instance | Promise<WebAssembly.Instance> {
  try {
    return new WebAssembly.Instance(module, imports)
  } catch {
    return WebAssembly.instantiate(module, imports)
  }
}

async function localResumeEngine(module: WebAssembly.Module): Promise<Contracts.Engine> {
  type ResumeExports = {
    memory: WebAssembly.Memory
    allocate(length: number): number
    output_length(): number
    resume(pointer: number, length: number): number
  }
  let exports: ResumeExports | undefined
  let cachedMem: Uint8Array<ArrayBuffer> = new Uint8Array(0)
  let sql: ((statements: Uint8Array) => Uint8Array) | undefined
  let reply: Uint8Array = new Uint8Array(0)
  const mem = (): Uint8Array<ArrayBuffer> => {
    const buffer = exports!.memory.buffer
    if (cachedMem.buffer !== buffer) cachedMem = new Uint8Array(buffer)
    return cachedMem
  }
  const resume = {
    sql: (pointer: number, length: number) => {
      if (!sql) throw new Error('the resume path reads SQL only while it renders')
      reply = sql(
        mem()
          .subarray(pointer, pointer + length)
          .slice(),
      )
      return reply.byteLength
    },
    sql_read: (pointer: number) => {
      mem().set(reply, pointer)
    },
  }
  const instance = await instantiateModule(module, { resume })
  const wasm = instance.exports as unknown as ResumeExports
  exports = wasm
  cachedMem = new Uint8Array(wasm.memory.buffer)
  return {
    close() {
      exports = undefined
      cachedMem = new Uint8Array(0)
      sql = undefined
      reply = new Uint8Array(0)
    },
    get memoryBytes() {
      return wasm.memory.buffer.byteLength
    },
    enter() {
      throw new Error('the resume module only renders speculative resumes')
    },
    resume(input, read) {
      sql = read
      try {
        const pointer = wasm.allocate(input.byteLength)
        mem().set(input, pointer)
        const at = wasm.resume(pointer, input.byteLength)
        const length = wasm.output_length()
        return mem()
          .subarray(at, at + length)
          .slice()
      } finally {
        sql = undefined
        reply = new Uint8Array(0)
      }
    },
  }
}

function fillRandom(target: Uint8Array<ArrayBuffer>): void {
  for (let offset = 0; offset < target.byteLength; offset += 65_536)
    crypto.getRandomValues(target.subarray(offset, Math.min(offset + 65_536, target.byteLength)))
}

function moduleSnapshots(module: WebAssembly.Module): Map<bigint, Uint8Array> {
  let stored = snapshots.get(module)
  if (!stored) {
    stored = new Map<bigint, Uint8Array>()
    snapshots.set(module, stored)
  }
  return stored
}

function engineHostImports(
  getMem: () => Uint8Array<ArrayBuffer>,
  pusherOf: () => BodyPusher,
  storedOf: () => Map<bigint, Uint8Array>,
  hostOf: () => Contracts.EngineHost,
) {
  let httpReply: Uint8Array = emptyBytes
  let sqlReply: Uint8Array = emptyBytes
  return {
    body_begin: (slot: number, length: number) => pusherOf().begin(slot, length),
    body_drop: (slot: number) => pusherOf().drop(slot),
    body_push: (slot: number, pointer: number, length: number) =>
      pusherOf().push(slot, pointer, length),
    body_push_cache: (slot: number, lo: number, hi: number, pointer: number, length: number) =>
      pusherOf().pushCache(slot, lo, hi, pointer, length),
    body_push_cached: (slot: number, lo: number, hi: number) => pusherOf().pushCached(slot, lo, hi),
    body_push_row: (
      slot: number,
      key: number,
      keyLength: number,
      offset: number,
      length: number,
    ) => {
      if (length === 0) return
      pusherOf().pushRow(
        slot,
        getMem()
          .subarray(key, key + keyLength)
          .slice(),
        offset,
        length,
      )
    },
    chunk_put: (lo: number, hi: number, pointer: number, length: number) =>
      pusherOf().chunkPut(lo, hi, pointer, length),
    chunk_length: (lo: number, hi: number) => pusherOf().chunkLength(lo, hi),
    chunk_get: (lo: number, hi: number, pointer: number, length: number) =>
      pusherOf().chunkGet(lo, hi, pointer, length),
    chunk_read: (lo: number, hi: number, at: number, pointer: number, length: number) =>
      pusherOf().chunkRead(lo, hi, at, pointer, length),
    chunk_drop: (lo: number, hi: number) => pusherOf().chunkDrop(lo, hi),
    row_read: (key: number, keyLength: number, pointer: number, length: number) => {
      const body = hostOf().rowRead?.(
        getMem()
          .subarray(key, key + keyLength)
          .slice(),
        length,
      )
      if (!body || body.byteLength !== length) return 0
      getMem().set(body, pointer)
      return 1
    },
    sql_sync: (pointer: number, length: number, body: number, bodyLength: number) => {
      const fn = hostOf().sqlSync
      if (!fn) return -1
      const mem = getMem()
      try {
        const encoded = fn(
          mem.subarray(pointer, pointer + length),
          mem.subarray(body, body + bodyLength),
        )
        if (encoded === null) return -1
        sqlReply = encoded
        return encoded.byteLength
      } catch (error) {
        const msg = sharedEncoder.encode(error instanceof Error ? error.message : String(error))
        sqlReply = msg
        return -(msg.byteLength + 2)
      }
    },
    sql_read: (pointer: number) => {
      getMem().set(sqlReply, pointer)
      sqlReply = emptyBytes
    },
    wake_sync: () => {
      hostOf().wakeSync?.()
    },
    http_close_sync: (bodyId: number) => {
      hostOf().httpCloseSync?.(bodyId)
    },
    http_read_sync: (bodyId: number) => {
      const chunk = hostOf().httpReadSync?.(bodyId)
      if (chunk === undefined) return -1
      if (chunk === null) return -2
      httpReply = chunk
      return chunk.byteLength
    },
    http_read_take: (pointer: number) => {
      getMem().set(httpReply, pointer)
      httpReply = emptyBytes
    },
    dispatch: (id: number, pointer: number, length: number) =>
      hostOf().dispatch(id, getMem().subarray(pointer, pointer + length)),
    dispatch_body: (
      id: number,
      pointer: number,
      length: number,
      body: number,
      bodyLength: number,
    ) => {
      const mem = getMem()
      hostOf().dispatch(
        id,
        mem.subarray(pointer, pointer + length),
        mem.subarray(body, body + bodyLength).slice(),
      )
    },
    dispatch_pushed: (id: number, pointer: number, length: number, slot: number) =>
      hostOf().dispatch(id, getMem().subarray(pointer, pointer + length), pusherOf().take(slot)),
    cancel: (id: number) => hostOf().cancel(id),
    clock: (monotonic: number) => (monotonic ? performance.now() : Date.now()),
    calendar_date: (pointer: number, length: number) =>
      calendarDate(sharedDecoder.decode(getMem().subarray(pointer, pointer + length))),
    random: (pointer: number, length: number) => {
      fillRandom(getMem().subarray(pointer, pointer + length))
    },
    reply: (id: number, pointer: number, length: number) =>
      hostOf().reply(id, getMem().subarray(pointer, pointer + length)),
    panicked: (pointer: number, length: number) =>
      hostOf().panicked(getMem().subarray(pointer, pointer + length)),
    snapshot_length: (setup: bigint) => storedOf().get(setup)?.length ?? 0,
    snapshot_read: (setup: bigint, pointer: number, _length: number) => {
      getMem().set(storedOf().get(setup)!, pointer)
    },
    snapshot_write: (setup: bigint, pointer: number, length: number) => {
      storedOf().set(
        setup,
        getMem()
          .subarray(pointer, pointer + length)
          .slice(),
      )
    },
  }
}

export async function localEngine(
  module: WebAssembly.Module,
  host: Contracts.EngineHost,
  options?: { maxChunkBytes?: number | undefined; rows?: RowResolver | undefined },
): Promise<Contracts.Engine & { readonly externalMemoryBytes: number }> {
  type Exports = {
    memory: WebAssembly.Memory
    allocate(length: number): number
    output_length(): number
    poll(): void
    complete_and_poll?(id: number, pointer: number, length: number): void
    complete_bytes_and_poll?(id: number, pointer: number, length: number): void
    resume(pointer: number, length: number): number
    wire_decoder_decode?(handle: number, pointer: number, length: number): number
    wire_decoder_free?(handle: number): void
    wire_decoder_new?(maxFrameBytes: number): number
    wire_encoder_encode?(handle: number, pointer: number, length: number): number
    wire_encoder_free?(handle: number): void
    wire_encoder_new?(): number
    wire_output_len?(): number
    wire_output_ptr?(): number
  } & Record<Contracts.EngineCall, (id: number, pointer: number, length: number) => void>
  let exports: Exports | undefined
  let cachedMem: Uint8Array<ArrayBuffer> = new Uint8Array(0)
  let sql: ((statements: Uint8Array) => Uint8Array) | undefined
  let reply: Uint8Array = new Uint8Array(0)
  const stored = moduleSnapshots(module)
  const mem = (): Uint8Array<ArrayBuffer> => {
    const buffer = exports!.memory.buffer
    if (cachedMem.buffer !== buffer) cachedMem = new Uint8Array(buffer)
    return cachedMem
  }
  const pusher = createBodyPusher(mem, options?.maxChunkBytes, options?.rows)
  const imports = engineHostImports(
    mem,
    () => pusher,
    () => stored,
    () => host,
  )
  const resume = {
    sql: (pointer: number, length: number) => {
      if (!sql) throw new Error('the resume path reads SQL only while it renders')
      reply = sql(
        mem()
          .subarray(pointer, pointer + length)
          .slice(),
      )
      return reply.byteLength
    },
    sql_read: (pointer: number) => {
      mem().set(reply, pointer)
    },
  }
  const instance = await instantiateModule(module, { host: imports, resume })
  const wasm = instance.exports as unknown as Exports
  exports = wasm
  cachedMem = new Uint8Array(wasm.memory.buffer)
  const completeAndPoll =
    typeof wasm.complete_and_poll === 'function' ? wasm.complete_and_poll : undefined
  const completeBytesAndPoll =
    typeof wasm.complete_bytes_and_poll === 'function' ? wasm.complete_bytes_and_poll : undefined
  const wire =
    typeof wasm.wire_encoder_new === 'function' &&
    typeof wasm.wire_encoder_encode === 'function' &&
    typeof wasm.wire_encoder_free === 'function' &&
    typeof wasm.wire_decoder_new === 'function' &&
    typeof wasm.wire_decoder_decode === 'function' &&
    typeof wasm.wire_decoder_free === 'function' &&
    typeof wasm.wire_output_ptr === 'function' &&
    typeof wasm.wire_output_len === 'function'
      ? {
          createEncoder() {
            let handle = wasm.wire_encoder_new!()
            const encodeBatch = (frames: readonly string[]): Uint8Array<ArrayBuffer> => {
              if (handle === 0) throw new Error('wire encoder disposed')
              const parts = frames.map((frame) => sharedEncoder.encode(frame))
              let total = 0
              for (const part of parts) total += 4 + part.length
              const packed = new Uint8Array(total)
              let offset = 0
              for (const part of parts) {
                writeU32(packed, offset, part.length)
                offset += 4
                packed.set(part, offset)
                offset += part.length
              }
              const ptr = wasm.allocate(packed.length)
              mem().set(packed, ptr)
              const written = wasm.wire_encoder_encode!(handle, ptr, packed.length)
              const outPtr = wasm.wire_output_ptr!()
              const outLen = wasm.wire_output_len!()
              const out = mem()
                .subarray(outPtr, outPtr + outLen)
                .slice()
              if (written < 0) throw new Error(fatalDecoder.decode(out))
              return out
            }
            return {
              encodeBatch,
              encodeOne: (frame: string) => encodeBatch([frame]),
              dispose() {
                if (handle === 0) return
                const current = handle
                handle = 0
                if (exports) wasm.wire_encoder_free!(current)
              },
            }
          },
          createDecoder(maxFrameBytes: number) {
            let handle = wasm.wire_decoder_new!(maxFrameBytes)
            return {
              decode(input: Uint8Array): string[] {
                if (handle === 0) throw new Error('wire decoder disposed')
                const ptr = wasm.allocate(input.length)
                mem().set(input, ptr)
                const written = wasm.wire_decoder_decode!(handle, ptr, input.length)
                const outPtr = wasm.wire_output_ptr!()
                const outLen = wasm.wire_output_len!()
                const out = mem().subarray(outPtr, outPtr + outLen)
                if (written < 0) throw new Error(fatalDecoder.decode(out))
                const decoded: string[] = []
                let offset = 0
                while (offset < out.length) {
                  const len = readU32(out, offset)
                  offset += 4
                  decoded.push(fatalDecoder.decode(out.subarray(offset, offset + len)))
                  offset += len
                }
                return decoded
              },
              dispose() {
                if (handle === 0) return
                const current = handle
                handle = 0
                if (exports) wasm.wire_decoder_free!(current)
              },
            }
          },
        }
      : undefined
  return {
    ...(wire ? { wire } : {}),
    close() {
      exports = undefined
      cachedMem = new Uint8Array(0)
      sql = undefined
      reply = new Uint8Array(0)
      pusher.clear()
    },
    get externalMemoryBytes() {
      return pusher.externalMemoryBytes()
    },
    get memoryBytes() {
      return wasm.memory.buffer.byteLength
    },
    enter(call, id, length, fill) {
      if (call && fill) {
        const pointer = wasm.allocate(length)
        fill(mem().subarray(pointer, pointer + length))
        if (call === 'complete' && completeAndPoll) {
          completeAndPoll(id, pointer, length)
          return
        }
        if (call === 'complete_bytes' && completeBytesAndPoll) {
          completeBytesAndPoll(id, pointer, length)
          return
        }
        wasm[call](id, pointer, length)
      }
      wasm.poll()
    },
    resume(input, read) {
      sql = read
      try {
        const pointer = wasm.allocate(input.byteLength)
        mem().set(input, pointer)
        const at = wasm.resume(pointer, input.byteLength)
        const length = wasm.output_length()
        return mem()
          .subarray(at, at + length)
          .slice()
      } finally {
        sql = undefined
        reply = new Uint8Array(0)
      }
    },
  }
}

// A gate log session needs a resend window and refuses to open without one. A host that
// names none gets the window the turn log keeps without one: Policy::default's 16
// finished turns.
const gateLogRetainedTurns = 16

async function create(
  module: WasmModule.Source,
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
) {
  const resumeSqlCache = (() => {
    type TxResult = Awaited<ReturnType<Contracts.SqlHost['transaction']>>
    type StmtRows = TxResult[number]
    let entries: Map<string, StmtRows> | undefined
    const stmtKey = (s: Contracts.Statement) => {
      let out = 's:' + String(s[0])
      for (let p = 1; p < s.length; p++) {
        const part = s[p]
        if (part instanceof ArrayBuffer || ArrayBuffer.isView(part)) {
          const view =
            part instanceof Uint8Array
              ? part
              : part instanceof ArrayBuffer
                ? new Uint8Array(part)
                : new Uint8Array(part.buffer, part.byteOffset, part.byteLength)
          out += 'b:'
          for (let i = 0; i < view.byteLength; i++) out += HEX[view[i]!]!
        } else {
          out += 's:' + String(part)
        }
      }
      return out
    }
    return {
      enable() {
        entries = new Map()
      },
      clear() {
        entries = undefined
      },
      wrap(inner: Contracts.SqlHost): Contracts.SqlHost {
        const innerTemplate = inner as TemplateSqlHost
        return {
          ...(innerTemplate.readTemplateRows
            ? {
                readTemplateRows: (digests: readonly Uint8Array[]) =>
                  innerTemplate.readTemplateRows!(digests),
              }
            : {}),
          ...(innerTemplate.readTemplateSync
            ? {
                readTemplateSync: (digest: Uint8Array, length?: number) =>
                  innerTemplate.readTemplateSync!(digest, length),
              }
            : {}),
          dialect: inner.dialect,
          sole_writer: inner.sole_writer,
          sync_reads: inner.sync_reads,
          value_limit: inner.value_limit,
          transaction(domain, operation, statements, access) {
            if (access === 'write') {
              entries = undefined
              return inner.transaction(domain, operation, statements, access)
            }
            if (access !== 'read' || entries === undefined)
              return inner.transaction(domain, operation, statements, access)
            const keys = statements.map(stmtKey)
            const cached: (StmtRows | undefined)[] = keys.map((k) => entries!.get(k))
            const missIdx: number[] = []
            const missStmts: Contracts.Statement[] = []
            for (let i = 0; i < statements.length; i++) {
              if (cached[i] === undefined) {
                missIdx.push(i)
                missStmts.push(statements[i]!)
              }
            }
            if (missStmts.length === 0) return cached as TxResult
            const res = inner.transaction(domain, operation, missStmts, access)
            const merge = (got: TxResult) => {
              for (let j = 0; j < missIdx.length; j++) {
                const idx = missIdx[j]!
                const rows = got[j]!
                cached[idx] = rows
                entries?.set(keys[idx]!, rows)
                const sqlText = missStmts[j]![0]
                if (entries && sqlText.startsWith('SELECT digest, body FROM mws_template WHERE ')) {
                  for (const row of rows) {
                    if (row.length === 2 && row[0] !== null) {
                      entries.set(
                        stmtKey(['SELECT body FROM mws_template WHERE digest = ?1', row[0]]),
                        [[row[1]!]],
                      )
                    }
                  }
                }
              }
              return cached as TxResult
            }
            return res instanceof Promise ? res.then(merge) : merge(res)
          },
        }
      },
    }
  })()

  const state: {
    runtimeId: string
    startedAt: number
    started: number
    timings: { record(name: string, milliseconds: number): void; snapshot(): Timing.Snapshot }
    checkpointTimings: {
      record(name: string, milliseconds: number): void
      snapshot(): Timing.Snapshot
    }
    models: Contracts.RuntimeTiming[]
    modelCursor: number
    modelCount: number
    engine: Contracts.Engine
    resumeEngine: Contracts.Engine | undefined
    encoder: TextEncoder
    decoder: TextDecoder
    delivered: Map<string, Contracts.ToolDelivery>
    deliveries: Map<
      string,
      { reject(error: Error): void; resolve(delivery: Contracts.ToolDelivery): void }
    >
    inflight: Map<number, () => void>
    sleeps: Set<number>
    bodies: Map<number, ResponseBody>
    sockets: Map<number, Socket>
    commands: Map<number, Pending>
    uploads: Map<number, Upload>
    uploadFailures: Map<number, Error>
    watchers: Set<() => void>
    counters: Omit<Metrics, 'timing' | 'wasm_memory_bytes'>
    nextBody: number
    nextSocket: number
    nextCommand: number
    depth: number
    stopped: boolean
    failure: Error | undefined
    disposal: Promise<void> | undefined
    attached: Set<string>
    options: Partial<Contracts.RuntimeOptions> &
      Contracts.HostOptions & {
        handSend?(text: string, connection: number): void
        handFailed?(reason: string, connection: number): void
        handCapabilities?: Contracts.HandCapability[]
      }
    sql: Contracts.SqlHost
    hands: boolean
    mcpUnavailable: readonly string[]
    remote: boolean
    subscription: boolean
    opened: boolean
    queries: Map<number, string>
    cold: Cold | undefined
    speculative: Speculative | undefined
    warming: Promise<void> | undefined
    reads: readonly string[] | 'all'
    lastInit: Record<string, unknown> | undefined
    recycling: boolean
    recycleFloor: number
    opNames: Map<string, { queue: string; host: string }>
  } = {
    runtimeId: Contracts.sessionUuid(),
    startedAt: Date.now(),
    started: performance.now(),
    timings: Timing.create(),
    checkpointTimings: Timing.create(),
    models: Array.from(
      { length: Contracts.recentModelLimit },
      (): Contracts.RuntimeTiming => ({
        runtime_id: '',
        dispatch_id: 0,
        started_ms: 0,
        body_read_wait_ms: 0,
        body_reads: 0,
        bytes: 0,
        max_chunk_gap_ms: 0,
      }),
    ),
    modelCursor: 0,
    modelCount: 0,
    engine: undefined as unknown as Contracts.Engine,
    resumeEngine: undefined as Contracts.Engine | undefined,
    encoder: sharedEncoder,
    decoder: sharedDecoder,
    delivered: new Map<string, Contracts.ToolDelivery>(),
    deliveries: new Map(),
    inflight: new Map<number, () => void>(),
    sleeps: new Set<number>(),
    bodies: new Map<number, ResponseBody>(),
    sockets: new Map<number, Socket>(),
    commands: new Map<number, Pending>(),
    uploads: new Map<number, Upload>(),
    uploadFailures: new Map<number, Error>(),
    watchers: new Set<() => void>(),
    counters: {
      initializations: 0,
      runs: 0,
      completed: 0,
      failed: 0,
      cancelled: 0,
      retries: 0,
      waits: 0,
      resumes: 0,
      rejected_runs: 0,
      cancellations: 0,
      host_calls: 0,
      store_calls: 0,
      log_calls: 0,
      resumes_adopted: 0,
      resumes_declined: 0,
      resumes_missed: 0,
      model_requests: 0,
      model_sockets: 0,
      socket_sends: 0,
      socket_frames: 0,
      tool_calls: 0,
      body_reads: 0,
      event_batches: 0,
      events: 0,
      host_cancellations: 0,
      dropped_replies: 0,
      disposals: 0,
      bridge_request_bytes: 0,
      bridge_reply_bytes: 0,
    },
    nextBody: 0,
    nextSocket: 0,
    nextCommand: 0,
    depth: 0,
    stopped: false,
    failure: undefined as unknown as Error | undefined,
    disposal: undefined as unknown as Promise<void> | undefined,
    attached: new Set<string>(),
    options: undefined as unknown as Partial<Contracts.RuntimeOptions> &
      Contracts.HostOptions & {
        handSend?(text: string, connection: number): void
        handFailed?(reason: string, connection: number): void
        handCapabilities?: Contracts.HandCapability[]
      },
    sql: undefined as unknown as Contracts.SqlHost,
    hands: false,
    mcpUnavailable: [],
    remote: false,
    subscription: false,
    opened: false,
    queries: new Map<number, string>(),
    cold: undefined,
    speculative: undefined,
    warming: undefined,
    reads: options.reads ?? [],
    lastInit: undefined,
    recycling: false,
    recycleFloor: 0,
    opNames: new Map<string, { queue: string; host: string }>(),
  }
  state.sql =
    options.resume && options.resume_module && !options.engine && soleWriter(sql)
      ? resumeSqlCache.wrap(sql)
      : sql
  state.options = options
  const hostOptions =
    options.log_retained_turns === undefined
      ? { ...options, log_retained_turns: gateLogRetainedTurns }
      : options
  const recycleBytes = hostOptions.recycle_wasm_bytes ?? 0
  const compactRecycleBytes =
    hostOptions.recycle_wasm_bytes ??
    ((hostOptions.gate_shard !== undefined || soleWriter(sql)) && hostOptions.engine === undefined
      ? 12 * 1024 * 1024
      : 0)
  const internal = {
    async shutdown(): Promise<void> {
      state.counters.disposals++
      let failure: unknown
      if (!state.stopped) internal.releaseSpares()
      if (!state.stopped && state.opened && state.cold === undefined) {
        try {
          await internal.command('dispose', {})
        } catch (error) {
          failure = error
        }
      }
      internal.terminate(new Error('agent runtime disposed'))
      await state.options.remote?.dispose()
      if (failure !== undefined) throw failure
    },

    accept(id: number, bytes: Uint8Array, body?: Uint8Array | ReadableStream<Uint8Array>) {
      const received = performance.now()
      state.counters.bridge_request_bytes +=
        bytes.byteLength + (body instanceof Uint8Array ? body.byteLength : 0)
      state.counters.host_calls++
      if (id === 0) {
        if (bytes[0] === Published.frameTag) {
          if (!state.options.published) {
            state.counters.event_batches++
            state.counters.events += readU32(bytes, 1)
            internal.notify()
            return
          }
          const published = Published.decode(bytes)
          state.timings.record('bridge.decode', performance.now() - received)
          state.counters.event_batches++
          state.counters.events += published.events.length
          state.options.published(published.events, published.bytes)
          internal.notify()
          return
        }
        if (bytes[0] === liveFrameTag) {
          if (!state.options.live) return
          const events = decodeLive(bytes, state.decoder)
          state.timings.record('bridge.decode', performance.now() - received)
          state.options.live(events)
          return
        }
        internal.fail(new Error('unknown host notification frame ' + bytes[0]))
        return
      }
      state.inflight.set(id, noop)
      const tag = bytes.byteLength >= 2 ? bytes[0]! | (bytes[1]! << 8) : 0xffff
      if (tag <= 0x7f) {
        state.timings.record('bridge.decode', performance.now() - received)
        void internal.dispatchBinary(id, tag, bytes, received, body)
        return
      }
      const request = JSON.parse(state.decoder.decode(bytes))
      if (body) request.body = body
      state.timings.record('bridge.decode', performance.now() - received)
      void internal.dispatch(id, request, received)
    },

    dispatch(id: number, request: { op: string; [key: string]: any }, received: number): void {
      const op = request.op
      const names = state.opNames.get(op) ?? internal.cacheOp(op)
      const started = performance.now()
      state.timings.record(names.queue, started - received)
      internal.execute(id, request).then(
        (result) => {
          internal.completeOk(id, result)
          state.timings.record(names.host, performance.now() - started)
        },
        (error) => {
          internal.completeError(id, error)
          state.timings.record(names.host, performance.now() - started)
        },
      )
    },

    dispatchBinary(
      id: number,
      tag: number,
      raw: Uint8Array,
      received: number,
      body: Uint8Array | ReadableStream<Uint8Array> | undefined,
    ): void {
      if (tag === 4) {
        internal.dispatch(id, internal.decodeHttpStart(raw, body), received)
        return
      }
      if (tag === sqlTag) {
        internal.dispatchSql(id, raw, body instanceof Uint8Array ? body : emptyBytes, received)
        return
      }
      const op = binaryOpNames[tag]
      if (!op) {
        const request = JSON.parse(state.decoder.decode(raw.subarray(2)))
        internal.dispatch(id, request, received)
        return
      }
      const names = state.opNames.get(op) ?? internal.cacheOp(op)
      const started = performance.now()
      state.timings.record(names.queue, started - received)
      if (tag === 1) {
        internal.awaitBody(id, readU32(raw, 2)).then(
          (chunk) => {
            internal.completeOk(id, chunk)
            state.timings.record(names.host, performance.now() - started)
          },
          (error) => {
            internal.completeError(id, error)
            state.timings.record(names.host, performance.now() - started)
          },
        )
        return
      }
      if (tag === 3) {
        if (!state.options.tools) {
          const err = new Error('host tools are not configured')
          state.timings.record(names.host, performance.now() - started)
          if (state.depth > 0) queueMicrotask(() => internal.completeError(id, err))
          else internal.completeError(id, err)
          return
        }
        let pos = 2
        const nameLen = raw[pos]! | (raw[pos + 1]! << 8)
        pos += 2
        const name = state.decoder.decode(raw.subarray(pos, pos + nameLen))
        pos += nameLen
        const inputLen = readU32(raw, pos)
        pos += 4
        const input = JSON.parse(state.decoder.decode(raw.subarray(pos, pos + inputLen)))
        pos += inputLen
        const ctxLen = readU32(raw, pos)
        pos += 4
        const context = JSON.parse(state.decoder.decode(raw.subarray(pos, pos + ctxLen)))
        state.counters.tool_calls++
        const controller = new AbortController()
        internal.onCancel(id, () => controller.abort())
        const finishTool = (value: unknown) => {
          let replyVal: unknown
          if (typeof value === 'string') {
            const encoded = state.encoder.encode(value)
            replyVal = encodedReply(encoded.byteLength, (target) => {
              target.set(encoded)
            })
          } else {
            replyVal = value ?? null
          }
          state.timings.record(names.host, performance.now() - started)
          if (state.depth > 0) queueMicrotask(() => internal.completeOk(id, replyVal))
          else internal.completeOk(id, replyVal)
        }
        const failTool = (error: unknown) => {
          internal.completeError(id, error)
          state.timings.record(names.host, performance.now() - started)
        }
        const settleTool = (called: unknown) => {
          if (called !== Contracts.running) {
            finishTool(called)
            return
          }
          internal.awaitDelivery(context.call_id, controller.signal).then((delivery) => {
            if (delivery.is_error) failTool(new Error(String(delivery.content)))
            else finishTool(delivery.content)
          }, failTool)
        }
        try {
          const pending = state.options.tools.call(name, input, controller.signal, context)
          if (pending instanceof Promise) {
            pending.then(settleTool, failTool)
          } else {
            settleTool(pending)
          }
        } catch (error) {
          state.timings.record(names.host, performance.now() - started)
          if (state.depth > 0) queueMicrotask(() => internal.completeError(id, error))
          else internal.completeError(id, error)
        }
        return
      }
      if (tag === 0 || tag === 2) {
        try {
          if (tag === 0) {
            internal.notify()
            state.options.wake?.()
          } else {
            const bodyId = raw[2]! | (raw[3]! << 8) | (raw[4]! << 16) | (raw[5]! << 24)
            const body = state.bodies.get(bodyId)
            if (body) {
              state.bodies.delete(bodyId)
              internal.finishModel(body.timing, 'closed')
              void body.reader.cancel().catch(() => undefined)
              body.controller?.abort()
            }
          }
          state.timings.record(names.host, performance.now() - started)
          if (state.depth > 0) queueMicrotask(() => internal.completeOk(id, null))
          else internal.completeOk(id, null)
        } catch (error) {
          state.timings.record(names.host, performance.now() - started)
          if (state.depth > 0) queueMicrotask(() => internal.completeError(id, error))
          else internal.completeError(id, error)
        }
        return
      }
      void internal.dispatchBinaryAsync(
        id,
        tag,
        op,
        names,
        raw,
        body instanceof Uint8Array ? body : emptyBytes,
        started,
      )
    },

    dispatchSql(id: number, raw: Uint8Array, body: Uint8Array, received: number): void {
      const started = performance.now()
      const fail = (error: unknown) => {
        if (state.depth > 0) queueMicrotask(() => internal.completeError(id, error))
        else internal.completeError(id, error)
      }
      let request: SqlRequest
      try {
        request = internal.decodeSql(raw, 2, body)
      } catch (error) {
        fail(error)
        return
      }
      const kind = request.kind
      const names = state.opNames.get(kind) ?? internal.cacheOp(kind)
      state.timings.record(names.queue, started - received)
      if (!internal.live(id)) {
        state.timings.record(names.host, performance.now() - started)
        if (state.depth > 0) queueMicrotask(() => internal.completeOk(id, null))
        else internal.completeOk(id, null)
        return
      }
      if (kind === 'log') state.counters.log_calls++
      else state.counters.store_calls++
      const operation = request.operation
      const sqlStarted = kind === 'store' ? performance.now() : 0
      try {
        const result = state.sql.transaction(kind, operation, request.statements, request.access)
        if (result instanceof Promise) {
          result.then(
            (rows) => {
              if (kind === 'store')
                state.checkpointTimings.record(operation, performance.now() - sqlStarted)
              try {
                internal.completeOk(id, internal.rows(rows))
              } catch (error) {
                internal.completeError(id, error)
              } finally {
                state.timings.record(names.host, performance.now() - started)
              }
            },
            (error) => {
              if (kind === 'store')
                state.checkpointTimings.record(operation, performance.now() - sqlStarted)
              internal.completeError(id, error)
              state.timings.record(names.host, performance.now() - started)
            },
          )
          return
        }
        if (kind === 'store')
          state.checkpointTimings.record(operation, performance.now() - sqlStarted)
        const encoded = internal.rows(result)
        state.timings.record(names.host, performance.now() - started)
        if (state.depth > 0) queueMicrotask(() => internal.completeOk(id, encoded))
        else internal.completeOk(id, encoded)
      } catch (error) {
        if (kind === 'store')
          state.checkpointTimings.record(operation, performance.now() - sqlStarted)
        state.timings.record(names.host, performance.now() - started)
        fail(error)
      }
    },

    decodeSql(req: Uint8Array, start: number, body: Uint8Array): SqlRequest {
      const kind: Contracts.SqlKind = req[start] === 0 ? 'log' : 'store'
      const accessByte = req[start + 1]!
      const access: Contracts.SqlAccess =
        accessByte === 0 ? 'read' : accessByte === 1 ? 'write' : 'schema'
      let pos = start + 2
      const opLen = req[pos]! | (req[pos + 1]! << 8)
      pos += 2
      const operation = state.decoder.decode(req.subarray(pos, pos + opLen))
      pos += opLen
      const stmtCount = req[pos]! | (req[pos + 1]! << 8)
      pos += 2
      const owned =
        body.byteOffset === 0 &&
        body.byteLength === body.buffer.byteLength &&
        body.buffer instanceof ArrayBuffer
      const statements: Contracts.Statement[] = new Array(stmtCount)
      for (let s = 0; s < stmtCount; s++) {
        const isNew = req[pos++]!
        const sqlId = readU32(req, pos)
        pos += 4
        let query: string
        if (isNew === 1) {
          const sqlLen = readU32(req, pos)
          pos += 4
          query = state.decoder.decode(req.subarray(pos, pos + sqlLen))
          pos += sqlLen
          state.queries.set(sqlId, query)
        } else {
          const found = state.queries.get(sqlId)
          if (found === undefined) throw new Error('unknown interned SQL statement ' + sqlId)
          query = found
        }
        const paramCount = req[pos]! | (req[pos + 1]! << 8)
        pos += 2
        const stmt = new Array(1 + paramCount)
        stmt[0] = query
        for (let p = 0; p < paramCount; p++) {
          const tag = req[pos++]!
          if (tag === 0) {
            const len = readU32(req, pos)
            pos += 4
            stmt[1 + p] = state.decoder.decode(req.subarray(pos, pos + len))
            pos += len
          } else if (tag === 1) {
            const lo = readU32(req, pos)
            const hi =
              req[pos + 4]! | (req[pos + 5]! << 8) | (req[pos + 6]! << 16) | (req[pos + 7]! << 24)
            pos += 8
            const value = hi * 4294967296 + lo
            stmt[1 + p] = Number.isSafeInteger(value)
              ? String(value)
              : String((BigInt(hi) << 32n) + BigInt(lo))
          } else if (tag === 2) {
            const off = readU32(req, pos)
            const len = readU32(req, pos + 4)
            pos += 8
            stmt[1 + p] =
              owned && off === 0 && len !== 0 && len === body.byteLength
                ? body.buffer
                : body.slice(off, off + len).buffer
          } else {
            throw new Error('unknown SQL parameter tag ' + tag)
          }
        }
        statements[s] = stmt as Contracts.Statement
      }
      if (pos !== req.byteLength) throw new Error('SQL request has trailing bytes')
      return { access, kind, operation, statements }
    },

    async dispatchBinaryAsync(
      id: number,
      tag: number,
      op: string,
      names: { queue: string; host: string },
      raw: Uint8Array,
      body: Uint8Array,
      started: number,
    ): Promise<void> {
      try {
        let result: unknown
        switch (tag) {
          case 1: {
            result = await internal.awaitBody(id, readU32(raw, 2))
            break
          }
          case 10: {
            state.sleeps.add(id)
            const view = new DataView(raw.buffer, raw.byteOffset + 2, 8)
            const milliseconds = view.getFloat64(0, true)
            const sleep = state.options.sleep
            if (sleep) {
              const controller = new AbortController()
              internal.onCancel(id, () => controller.abort())
              await sleep(milliseconds, controller.signal)
              result = null
              break
            }
            result = await new Promise((resolve) => {
              let timer: ReturnType<typeof setTimeout>
              const arm = (ms: number) => {
                timer =
                  ms > maxTimerMs
                    ? setTimeout(() => arm(ms - maxTimerMs), maxTimerMs)
                    : setTimeout(() => resolve(null), ms)
              }
              arm(milliseconds)
              internal.onCancel(id, () => {
                clearTimeout(timer)
              })
            })
            break
          }
          case 21: {
            const requestId = state.decoder.decode(raw.subarray(2))
            result = internal.live(id) ? ((await state.options.finishing?.(requestId)) ?? {}) : null
            break
          }
          case 30:
          case 31:
          case 32:
          case 33:
          case 34:
          case 35:
          case 36:
          case 37: {
            result = internal.live(id) ? await internal.gate(tag, raw, body) : null
            break
          }
          default: {
            const request = JSON.parse(state.decoder.decode(raw.subarray(2)))
            request.op = op
            result = await internal.execute(id, request)
          }
        }
        internal.completeOk(id, result)
      } catch (error) {
        internal.completeError(id, error)
      } finally {
        state.timings.record(names.host, performance.now() - started)
      }
    },

    awaitBody(id: number, bodyId: number): Promise<Uint8Array | null> {
      const entry = state.bodies.get(bodyId)
      if (!entry) return Promise.reject(new Error('provider response body is closed'))
      state.counters.body_reads++
      let timer: ReturnType<typeof setTimeout> | undefined
      internal.onCancel(id, () => {
        if (timer !== undefined) clearTimeout(timer)
        entry.waiter = undefined
        state.bodies.delete(bodyId)
        internal.finishModel(entry.timing, 'cancelled')
        void entry.reader.cancel().catch(() => undefined)
        entry.controller?.abort()
      })
      try {
        const ready = internal.takeBody(bodyId, entry)
        if (ready !== undefined) return Promise.resolve(ready)
      } catch (error) {
        return Promise.reject(error)
      }
      const readStarted = performance.now()
      return new Promise((resolve, reject) => {
        if (entry.idle > 0)
          timer = setTimeout(() => {
            entry.waiter = undefined
            entry.timing.body_read_wait_ms += performance.now() - readStarted
            entry.timing.body_reads++
            state.bodies.delete(bodyId)
            void entry.reader.cancel().catch(() => undefined)
            entry.streamAbort.abort()
            internal.finishModel(entry.timing, 'failed')
            reject(
              new Error(
                'provider response stream timed out after the stream idle deadline elapsed',
              ),
            )
          }, entry.idle)
        entry.waiter = () => {
          if (timer !== undefined) clearTimeout(timer)
          entry.timing.body_read_wait_ms += performance.now() - readStarted
          if (state.bodies.get(bodyId) !== entry) {
            reject(new Error('provider response body is closed'))
            return
          }
          try {
            const chunk = internal.takeBody(bodyId, entry)
            if (chunk === undefined) reject(new Error('provider response body is closed'))
            else resolve(chunk)
          } catch (error) {
            reject(error)
          }
        }
      })
    },

    cacheOp(op: string): { queue: string; host: string } {
      const names = { queue: 'queue.' + op, host: 'host.' + op }
      state.opNames.set(op, names)
      return names
    },

    engineHost(): Contracts.EngineHost {
      return {
        dispatch: (id, request, body) => internal.accept(id, request, body),
        cancel: (id) => {
          const cancel = state.inflight.get(id)
          if (!cancel) return
          state.inflight.delete(id)
          state.sleeps.delete(id)
          state.counters.host_cancellations++
          cancel()
        },
        reply: (id, bytes) => {
          const reply = JSON.parse(state.decoder.decode(bytes))
          const pending = state.commands.get(id)
          if (!pending) return
          state.commands.delete(id)
          if ('error' in reply) pending.reject(new Error(String(reply.error)))
          else pending.resolve(reply.ok)
          internal.notify()
        },
        panicked: (bytes) => {
          internal.fail(new Error(state.decoder.decode(bytes)))
        },
        rowRead: (key, length) => {
          const cached = (state.sql as TemplateSqlHost).readTemplateSync?.(key, length)
          if (cached && cached.byteLength === length) return cached
          if (state.sql.sync_reads !== true) return null
          const rows = state.sql.transaction(
            'log',
            'gate_row_read',
            [['SELECT body FROM mws_template WHERE digest = ?', key.buffer as ArrayBuffer]],
            'read',
          )
          if (rows instanceof Promise) return null
          const body = rows[0]?.[0]?.[0]
          if (!(body instanceof ArrayBuffer) || body.byteLength !== length) return null
          return new Uint8Array(body)
        },
        sqlSync: (req, body) => internal.sqlSync(req, body),
        wakeSync: () => {
          state.counters.host_calls++
          internal.notify()
          state.options.wake?.()
        },
        httpCloseSync: (bodyId) => {
          state.counters.host_calls++
          const body = state.bodies.get(bodyId)
          if (body) {
            state.bodies.delete(bodyId)
            internal.finishModel(body.timing, 'closed')
            void body.reader.cancel().catch(() => undefined)
            body.controller?.abort()
          }
        },
        httpReadSync: (bodyId) => {
          const entry = state.bodies.get(bodyId)
          if (!entry || entry.waiter !== undefined) return undefined
          if (entry.queue.length === 0 && !entry.done) return undefined
          state.counters.host_calls++
          state.counters.body_reads++
          const chunk = internal.takeBody(bodyId, entry)
          if (chunk) state.counters.bridge_reply_bytes += chunk.byteLength
          return chunk
        },
      }
    },

    decodeHttpStart(
      raw: Uint8Array,
      body: Uint8Array | ReadableStream<Uint8Array> | undefined,
    ): { op: string; [key: string]: any } {
      const flags = raw[2]!
      let at = 3
      const text = (length: number) => {
        const value = state.decoder.decode(raw.subarray(at, at + length))
        at += length
        return value
      }
      const short = () => {
        const length = raw[at]! | (raw[at + 1]! << 8)
        at += 2
        return text(length)
      }
      const long = () => {
        const length = readU32(raw, at)
        at += 4
        return text(length)
      }
      const provider = flags & 1 ? short() : null
      const method = short()
      const endpoint = long()
      const count = readU32(raw, at)
      at += 4
      const headers: [string, string][] = []
      for (let index = 0; index < count; index++) headers.push([short(), long()])
      const origin = flags & 2 ? long() : null
      const subagent = flags & 4 ? JSON.parse(long()) : null
      const upload = flags & 8 ? readU32(raw, at) : undefined
      if (flags & 8) at += 4
      const length =
        flags & 16
          ? Number(new DataView(raw.buffer, raw.byteOffset + at, 8).getBigUint64(0, true))
          : undefined
      return {
        body,
        endpoint,
        headers,
        length,
        method,
        op: 'http_start',
        origin,
        provider,
        subagent,
        upload,
      }
    },

    pump(entry: ResponseBody): void {
      if (entry.pending || entry.done || entry.failure !== undefined || entry.queue.length > 1)
        return
      entry.pending = true
      entry.reader.read().then(
        (chunk) => {
          entry.pending = false
          if (chunk.done) entry.done = true
          else {
            const timing = entry.timing
            const at = internal.elapsed() - timing.started_ms
            if (chunk.value.byteLength) timing.first_byte_ms ??= at
            if (timing.last_byte_ms !== undefined)
              timing.max_chunk_gap_ms = Math.max(timing.max_chunk_gap_ms, at - timing.last_byte_ms)
            timing.last_byte_ms = at
            timing.bytes += chunk.value.byteLength
            entry.queue.push(chunk.value)
            internal.pump(entry)
          }
          internal.wakeBody(entry)
        },
        (error) => {
          entry.pending = false
          entry.failure = { error }
          internal.wakeBody(entry)
        },
      )
    },

    takeBody(bodyId: number, entry: ResponseBody): Uint8Array | null | undefined {
      const chunk = entry.queue.shift()
      if (chunk !== undefined) {
        entry.timing.body_reads++
        internal.pump(entry)
        return chunk
      }
      if (entry.failure !== undefined) {
        entry.timing.body_reads++
        internal.finishModel(entry.timing, 'failed')
        throw entry.failure.error
      }
      if (!entry.done) return undefined
      entry.timing.body_reads++
      state.bodies.delete(bodyId)
      entry.reader.releaseLock()
      internal.finishModel(entry.timing, 'eof')
      return null
    },

    wakeBody(entry: ResponseBody): void {
      const waiter = entry.waiter
      if (waiter === undefined) return
      entry.waiter = undefined
      queueMicrotask(waiter)
    },

    sqlSync(req: Uint8Array, body: Uint8Array): Uint8Array | null {
      if (state.sql.sync_reads !== true || state.stopped) return null
      const decoded = internal.decodeSql(req, 0, body)
      const kind = decoded.kind
      const operation = decoded.operation
      const statements = decoded.statements
      const access = decoded.access
      state.counters.host_calls++
      state.counters.bridge_request_bytes += req.byteLength + body.byteLength
      if (kind === 'log') state.counters.log_calls++
      else state.counters.store_calls++
      const started = performance.now()
      const result = state.sql.transaction(kind, operation, statements, access)
      if (result instanceof Promise) throw new Error('sync_reads SQL host returned a Promise')
      if (kind === 'store') state.checkpointTimings.record(operation, performance.now() - started)
      const encoded = internal.encodeRowsToScratch(result)
      state.counters.bridge_reply_bytes += encoded.byteLength
      const names = state.opNames.get(kind) ?? internal.cacheOp(kind)
      state.timings.record(names.host, performance.now() - started)
      return encoded
    },

    sqlScratch: new Uint8Array(4096),

    encodeRowsToScratch(statements: Contracts.SqlValue[][][]): Uint8Array {
      let length = 4
      const cells: (string | Uint8Array | null)[] = []
      for (let s = 0; s < statements.length; s++) {
        const rows = statements[s]!
        length += 4
        for (let r = 0; r < rows.length; r++) {
          const row = rows[r]!
          length += 4 + 4 * row.length
          for (let c = 0; c < row.length; c++) {
            const cell = row[c]
            let prepared: string | Uint8Array | null
            if (cell === null) {
              prepared = null
            } else if (cell instanceof Uint8Array) {
              prepared = cell
            } else if (cell instanceof ArrayBuffer) {
              prepared = new Uint8Array(cell)
            } else if (ArrayBuffer.isView(cell)) {
              prepared = new Uint8Array(cell.buffer, cell.byteOffset, cell.byteLength)
            } else if (typeof cell === 'string') {
              prepared = Utf8.ascii(cell) ? cell : state.encoder.encode(cell)
            } else if (typeof cell === 'number') {
              prepared = String(cell)
            } else {
              throw new Error(
                'SQL host returned a value that is neither text, number, bytes nor null',
              )
            }
            cells.push(prepared)
            if (prepared !== null) length += prepared.length
          }
        }
      }
      if (length > internal.sqlScratch.byteLength) {
        internal.sqlScratch = new Uint8Array(Math.max(length, internal.sqlScratch.byteLength * 2))
      } else if (internal.sqlScratch.byteLength > 262_144 && length <= 65_536) {
        internal.sqlScratch = new Uint8Array(65_536)
      }
      const bytes = internal.sqlScratch
      let offset = 0
      let next = 0
      writeU32(bytes, offset, statements.length)
      offset += 4
      for (let s = 0; s < statements.length; s++) {
        const rows = statements[s]!
        writeU32(bytes, offset, rows.length)
        offset += 4
        for (let r = 0; r < rows.length; r++) {
          const row = rows[r]!
          const columns = row.length
          writeU32(bytes, offset, columns)
          offset += 4
          for (let column = 0; column < columns; column++) {
            const cell = cells[next++] as string | Uint8Array | null
            if (cell === null) {
              writeU32(bytes, offset, NULL_CELL)
              offset += 4
              continue
            }
            const cellLength = cell.length
            writeU32(bytes, offset, cellLength)
            offset += 4
            if (typeof cell === 'string') {
              if (cellLength <= 256) {
                for (let i = 0; i < cellLength; i++) bytes[offset + i] = cell.charCodeAt(i)
              } else {
                state.encoder.encodeInto(cell, bytes.subarray(offset, offset + cellLength))
              }
            } else {
              bytes.set(cell, offset)
            }
            offset += cellLength
          }
        }
      }
      return bytes.subarray(0, length)
    },

    children(): Contracts.ChildHost {
      if (!state.options.children) throw new Error('remote children are not configured')
      return state.options.children
    },

    onCancel(id: number, cancel: () => void) {
      if (state.inflight.has(id)) state.inflight.set(id, cancel)
      else cancel()
    },

    live(id: number) {
      return !state.stopped && state.inflight.has(id)
    },

    awaitDelivery(callId: string, signal: AbortSignal): Promise<Contracts.ToolDelivery> {
      const early = state.delivered.get(callId)
      if (early) {
        state.delivered.delete(callId)
        return Promise.resolve(early)
      }

      return new Promise((resolve, reject) => {
        const abort = () => {
          state.deliveries.delete(callId)
          reject(new Error(Contracts.stoppedToolCall))
        }

        if (signal.aborted) return abort()
        signal.addEventListener('abort', abort, { once: true })
        state.deliveries.set(callId, {
          reject: (error) => {
            signal.removeEventListener('abort', abort)
            reject(error)
          },
          resolve: (delivery) => {
            signal.removeEventListener('abort', abort)
            resolve(delivery)
          },
        })
      })
    },

    async recoverTool(id: number, request: any): Promise<unknown> {
      const controller = new AbortController()
      internal.onCancel(id, () => controller.abort())

      const delivery = await (async (): Promise<Contracts.ToolDelivery | undefined> => {
        const early = state.delivered.get(request.context.call_id)
        if (early) {
          state.delivered.delete(request.context.call_id)
          return early
        }

        const recover = state.options.tools?.recover
        if (!recover) return undefined
        const value = await recover(request.name, controller.signal, request.context)
        if (value === undefined) return undefined
        if (value !== Contracts.running) return { call_id: request.context.call_id, content: value }
        return internal.awaitDelivery(request.context.call_id, controller.signal)
      })().catch(
        (error): Contracts.ToolDelivery => ({
          call_id: request.context.call_id,
          content: error instanceof Error ? error.message : String(error),
          is_error: true,
        }),
      )

      if (!delivery) return { outcome: 'unknown' }
      if (delivery.is_error) return { message: String(delivery.content), outcome: 'error' }
      return { outcome: 'output', output: delivery.content ?? null }
    },

    async execute(id: number, request: any): Promise<unknown> {
      if (
        !internal.live(id) &&
        (state.stopped || (request.op !== 'tool_call' && request.op !== 'tool_recover'))
      )
        return null
      if (request.op.startsWith('remote_')) {
        if (!state.options.remote) throw new Error('remote executor is not configured')
        internal.onCancel(id, () => state.options.remote!.cancel(id))
        return state.options.remote.execute(request, id)
      }
      if (request.op.startsWith('host_cell_')) {
        if (!state.options.cells) throw new Error('host cells are not configured')
        internal.onCancel(id, () => state.options.cells!.cancel(id))
        return state.options.cells.execute(request, id)
      }
      switch (request.op) {
        case 'loop_guard': {
          const guard = state.options.loopGuard
          if (!guard) throw new Error('loop guard is not configured')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const result = await guard(request.invocation, controller.signal)
          controller.signal.throwIfAborted()
          return result
        }
        case 'claude_lifecycle': {
          const hook = state.options.claudeHooks?.lifecycle
          if (!hook || !hook.events.includes(request.invocation.hook_event_name))
            throw new Error('Claude lifecycle hook is not configured')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const result = await hook.call(
            { invocation: request.invocation, root_session_id: request.root_session_id },
            controller.signal,
          )
          controller.signal.throwIfAborted()
          return result
        }
        case 'claude_before_tool': {
          const hook = state.options.claudeHooks?.before
          if (!hook) throw new Error('Claude before-tool hook is not configured')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const result = await hook(
            {
              context: request.context,
              input: request.input,
              name: request.name,
              root_session_id: request.root_session_id,
            },
            controller.signal,
          )
          controller.signal.throwIfAborted()
          return result
        }
        case 'hand_send': {
          state.options.handSend?.(request.text, request.connection)
          return null
        }
        case 'hand_failed': {
          state.options.handFailed?.(request.reason, request.connection)
          return null
        }
        case 'hand_capabilities':
          return Promise.all(
            (state.options.handCapabilities ?? []).map(async (capability) => ({
              name: capability.name,
              description: capability.description,
              tools: capability.tools ?? [],
              permission: await capability.permission(),
            })),
          )
        case 'hand_request_capability': {
          const capability = state.options.handCapabilities?.find(
            (candidate) => candidate.name === request.name,
          )
          if (!capability)
            throw new Error(`this hand offers no capability named \`${request.name}\``)
          return capability.request
            ? await capability.request(request.reason)
            : await capability.permission()
        }
        case 'wake':
          internal.notify()
          state.options.wake?.()
          return null
        case 'sleep': {
          state.sleeps.add(id)
          const sleep = state.options.sleep
          if (sleep) {
            const controller = new AbortController()
            internal.onCancel(id, () => controller.abort())
            return sleep(request.milliseconds, controller.signal).then(() => null)
          }
          return new Promise((resolve) => {
            let timer: ReturnType<typeof setTimeout>
            const arm = (milliseconds: number) => {
              timer =
                milliseconds > maxTimerMs
                  ? setTimeout(() => arm(milliseconds - maxTimerMs), maxTimerMs)
                  : setTimeout(() => resolve(null), milliseconds)
            }
            arm(request.milliseconds)
            internal.onCancel(id, () => {
              clearTimeout(timer)
              resolve(null)
            })
          })
        }
        case 'http_start': {
          if (!state.options.dispatch) throw new Error('agent runtime is not open')
          state.counters.model_requests++
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const timing = internal.allocateModel({
            runtime_id: state.runtimeId,
            dispatch_id: id,
            origin: endpointOrigin(request.endpoint),
            provider: request.provider ?? null,
            started_ms: internal.elapsed(),
          })
          const upload: number | undefined = request.upload
          const body: Uint8Array | ReadableStream<Uint8Array> =
            upload === undefined ? request.body : internal.openUpload(upload, request.length)
          if (upload !== undefined)
            controller.signal.addEventListener(
              'abort',
              () => internal.closeUpload(upload, new Error('request cancelled')),
              { once: true },
            )
          let response: Response
          const speculative = state.speculative
          state.speculative = undefined
          try {
            const adopted =
              speculative === undefined
                ? { body }
                : await internal.adopt(speculative, request, body, controller.signal)
            const sent = adopted.body
            response =
              adopted.response ??
              (await state.options.dispatch(
                {
                  provider: request.provider,
                  endpoint: request.endpoint,
                  method: request.method ?? 'POST',
                  headers: request.headers,
                  body: sent,
                  length: sent instanceof Uint8Array ? sent.byteLength : request.length,
                  origin: request.origin ?? null,
                  subagent: request.subagent ?? null,
                },
                controller.signal,
                timing,
              ))
          } catch (error) {
            const failure = upload === undefined ? undefined : state.uploadFailures.get(upload)
            if (upload !== undefined) {
              state.uploadFailures.delete(upload)
              internal.closeUpload(upload, error)
            }
            internal.finishModel(timing, controller.signal.aborted ? 'cancelled' : 'failed')
            throw failure ?? error
          }
          if (upload !== undefined) state.uploadFailures.delete(upload)
          timing.headers_ms = internal.elapsed() - timing.started_ms
          timing.status = response.status
          const source = response.headers.get('x-nanocode-mcp-source')
          if (source) timing.diagnostic = source
          if (!internal.live(id)) {
            void response.body?.cancel().catch(() => undefined)
            internal.finishModel(timing, 'cancelled')
            return null
          }
          if (response.status >= 300 && response.status < 400) {
            void response.body?.cancel().catch(() => undefined)
            internal.finishModel(timing, 'failed')
            throw new Error('provider redirect rejected')
          }
          const responseBody = ++state.nextBody
          const reader = (
            response.body ??
            new ReadableStream<Uint8Array>({ start: (controller) => controller.close() })
          ).getReader()
          const held = request.provider == null ? controller : null
          const headerIdle = Number(response.headers.get('x-nanocode-stream-idle-ms'))
          const configuredIdle = request.provider != null ? (options.http_stream_idle_ms ?? 0) : 0
          const idle =
            Number.isFinite(headerIdle) && headerIdle > 0
              ? configuredIdle > 0
                ? Math.min(headerIdle, configuredIdle)
                : headerIdle
              : configuredIdle
          const entry: ResponseBody = {
            controller: held,
            done: false,
            failure: undefined,
            idle,
            pending: false,
            queue: [],
            reader,
            streamAbort: controller,
            timing,
            upload,
            waiter: undefined,
          }
          state.bodies.set(responseBody, entry)
          internal.pump(entry)
          internal.onCancel(id, () => {
            if (!state.bodies.delete(responseBody)) return
            internal.finishModel(timing, 'cancelled')
            if (upload !== undefined) internal.closeUpload(upload, new Error('request cancelled'))
            void reader.cancel().catch(() => undefined)
            held?.abort()
          })
          const hdrPairs: [Uint8Array, Uint8Array][] = []
          let hdrBytes = 8
          response.headers.forEach((value, name) => {
            const kb = state.encoder.encode(name)
            const vb = state.encoder.encode(value)
            hdrPairs.push([kb, vb])
            hdrBytes += 4 + kb.byteLength + vb.byteLength
          })
          const status = response.status
          return encodedReply(hdrBytes, (out) => {
            writeU32(out, 0, responseBody)
            out[4] = status & 0xff
            out[5] = (status >>> 8) & 0xff
            const count = hdrPairs.length
            out[6] = count & 0xff
            out[7] = (count >>> 8) & 0xff
            let at = 8
            for (let i = 0; i < count; i++) {
              const pair = hdrPairs[i]!
              const kb = pair[0]
              const vb = pair[1]
              const kl = kb.byteLength
              const vl = vb.byteLength
              out[at] = kl & 0xff
              out[at + 1] = (kl >>> 8) & 0xff
              out.set(kb, at + 2)
              at += 2 + kl
              out[at] = vl & 0xff
              out[at + 1] = (vl >>> 8) & 0xff
              out.set(vb, at + 2)
              at += 2 + vl
            }
          })
        }
        case 'http_read':
          return internal.awaitBody(id, request.id)
        case 'http_write': {
          const upload = state.uploads.get(request.upload)
          if (!upload) throw new Error('request body is closed')
          const chunk: Uint8Array = request.body
          upload.written += chunk.byteLength
          if (upload.written > upload.length) {
            const error = new Error(`request body exceeds its ${upload.length}-byte length`)
            internal.closeUpload(request.upload, error)
            throw error
          }
          await upload.writer.ready
          await upload.writer.write(chunk)
          return null
        }
        case 'http_finish': {
          const upload = state.uploads.get(request.upload)
          if (!upload) throw new Error('request body is closed')
          state.uploads.delete(request.upload)
          if (upload.written !== upload.length) {
            const error = new Error(
              `request body ended at ${upload.written} of ${upload.length} bytes`,
            )
            void upload.writer.abort(error).catch(() => undefined)
            throw error
          }
          await upload.writer.close()
          return null
        }
        case 'http_abort': {
          const failure = new Error(request.message)
          if (state.uploads.has(request.upload)) state.uploadFailures.set(request.upload, failure)
          internal.closeUpload(request.upload, failure)
          return null
        }
        case 'http_close': {
          const body = state.bodies.get(request.id)
          if (body) {
            state.bodies.delete(request.id)
            if (body.upload !== undefined)
              internal.closeUpload(body.upload, new Error('response body closed'))
            internal.finishModel(body.timing, 'closed')
            body.controller?.abort()
            await body.reader.cancel().catch(() => undefined)
          }
          return null
        }
        case 'child_open': {
          await internal.children().open(request)
          return null
        }
        case 'child_pending':
          return await internal.children().pending(request.session_id)
        case 'child_run':
          return await internal
            .children()
            .run(
              request.session_id,
              request.request_id,
              request.prompt,
              request.instruction_revision ?? null,
            )
        case 'child_wait':
          return await internal.children().wait(request.session_id, request.request_id)
        case 'child_steer':
          return {
            steered: await internal
              .children()
              .steer(
                request.session_id,
                request.request_id,
                request.id ?? null,
                request.prompt,
                request.instruction_revision ?? null,
              ),
          }
        case 'child_cancel': {
          await internal.children().cancel(request.session_id, request.request_id ?? null)
          return null
        }
        case 'child_close': {
          await internal.children().close(request.session_id)
          return null
        }
        case 'child_subagent': {
          if (!state.options.childSubagent) throw new Error('child subagents are not configured')
          return await state.options.childSubagent(request.session_id)
        }
        case 'child_tool': {
          if (!state.options.childTool) throw new Error('child tools are not configured')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          return await state.options.childTool(
            request.name,
            request.input,
            request.context,
            controller.signal,
          )
        }
        case 'tool_call': {
          if (!state.options.tools) throw new Error('host tools are not configured')
          state.counters.tool_calls++
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const called = await state.options.tools.call(
            request.name,
            request.input,
            controller.signal,
            request.context,
          )
          const value = await (async () => {
            if (called !== Contracts.running) return called
            const delivery = await internal.awaitDelivery(
              request.context.call_id,
              controller.signal,
            )
            if (delivery.is_error) throw new Error(String(delivery.content))
            return delivery.content
          })()
          if (typeof value === 'string') {
            const encoded = state.encoder.encode(value)
            return encodedReply(encoded.byteLength, (target) => {
              target.set(encoded)
            })
          }
          return value ?? null
        }
        case 'tool_recover':
          return internal.recoverTool(id, request)
        case 'file_read':
          return await internal.workspace().read(request.path)
        case 'file_exists':
          return await internal
            .workspace()
            .read(request.path)
            .then(
              (found) => found !== null,
              () => true,
            )
        case 'file_write': {
          const workspace = internal.workspace()
          const result = (await workspace.write(request.path, request.contents)) ?? null
          if (InstructionsCache.isInstructionFile(request.path))
            InstructionsCache.invalidate(workspace, request.path)
          return result
        }
        case 'file_remove': {
          const workspace = internal.workspace()
          const result = (await workspace.remove(request.path)) ?? null
          InstructionsCache.invalidate(workspace, request.path)
          return result
        }
        case 'shell_run': {
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          return await internal.workspace().run(
            {
              command: request.command,
              cwd: request.cwd,
              timeout_ms: request.timeout_ms ?? null,
              ...(typeof request.stdin === 'string' ? { stdin: request.stdin } : {}),
            },
            controller.signal,
          )
        }
        case 'cell_wasm': {
          const workspace = internal.workspace()
          if (!workspace.wasm) throw new Error('self workspace does not run WebAssembly')
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          return await workspace.wasm(
            request.body instanceof Uint8Array
              ? { ...request.request, module_bytes: request.body }
              : request.request,
            controller.signal,
          )
        }
        case 'cell_fetch': {
          const input = request.request as {
            url: string
            method?: string
            headers?: Record<string, string>
            body?: string
          }
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const body: Uint8Array | string | undefined =
            request.body instanceof Uint8Array ? request.body : input.body
          const init: RequestInit = {
            method: input.method ?? 'GET',
            ...(input.headers ? { headers: input.headers } : {}),
            ...(body !== undefined ? { body: body as BodyInit } : {}),
            signal: controller.signal,
          }
          const response = state.options.fetch
            ? await state.options.fetch(input.url, init, request.subagent ?? null)
            : await globalThis.fetch(input.url, init)
          return framed(
            {
              status: response.status,
              status_text: response.statusText,
              url: response.url,
              headers: [...response.headers],
            },
            new Uint8Array(await response.arrayBuffer()),
          )
        }
        case 'cell_read':
          return await readBytes(internal.workspace(), cellPath(request.cwd, request.path))
        case 'cell_write': {
          const workspace = internal.workspace()
          const target = cellPath(request.cwd, request.path)
          await writeBytes(workspace, target, request.body, request.append === true)
          if (InstructionsCache.isInstructionFile(target))
            InstructionsCache.invalidate(workspace, target)
          return null
        }
        case 'socket_open': {
          if (!state.options.socket) throw new Error('model sockets are not configured')
          state.counters.model_sockets++
          const controller = new AbortController()
          internal.onCancel(id, () => controller.abort())
          const timing = internal.allocateModel({
            runtime_id: state.runtimeId,
            dispatch_id: id,
            transport: 'websocket' as const,
            started_ms: internal.elapsed(),
            sends: 0,
          })
          let handshake
          try {
            handshake = await state.options.socket.open(
              {
                provider: request.provider,
                headers: request.headers,
                origin: request.origin ?? null,
                subagent: request.subagent ?? null,
              },
              controller.signal,
              timing,
            )
          } catch (error) {
            internal.finishModel(timing, controller.signal.aborted ? 'cancelled' : 'failed')
            throw error
          }
          timing.headers_ms = internal.elapsed() - timing.started_ms
          timing.status = handshake.status
          const socket = handshake.socket
          if (handshake.status !== 101 || !socket) {
            internal.finishModel(timing, 'failed')
            return {
              status: handshake.status,
              headers: [...handshake.headers],
              body: await handshake.text(),
            }
          }
          if (!internal.live(id)) {
            socket.close(1000, 'handshake cancelled')
            internal.finishModel(timing, 'cancelled')
            return null
          }
          const handle = ++state.nextSocket
          const idle = handshake.idle_ms ?? 0
          const headers = [...handshake.headers]
          const entry: Socket = {
            socket,
            spare: {
              request: {
                provider: request.provider,
                headers: request.headers,
                origin: request.origin ?? null,
                subagent: request.subagent ?? null,
              },
              socket,
              status: handshake.status,
              headers,
              ...(handshake.idle_ms === undefined ? {} : { idle_ms: handshake.idle_ms }),
            },
            idle: Number.isSafeInteger(idle) && idle > 0 ? idle : 0,
            frames: [],
            state: { phase: 'idle' },
            watchers: [],
            timing,
          }
          state.sockets.set(handle, entry)
          socket.addEventListener('message', (event) => internal.receive(entry, event.data))
          socket.addEventListener('close', (event) =>
            internal.closeSocket(handle, `with code ${event.code}: ${event.reason}`, 'eof'),
          )
          socket.addEventListener('error', () =>
            internal.closeSocket(handle, 'after a transport error', 'failed'),
          )
          internal.onCancel(id, () => {
            internal.closeSocket(handle, 'handshake cancelled', 'cancelled')
            state.sockets.delete(handle)
          })
          return { id: handle, status: handshake.status, headers }
        }
        case 'socket_send': {
          const entry = state.sockets.get(request.id)
          const before = entry?.state
          if (before?.phase === 'closed') return { closed: before.reason }
          if (!entry) return { closed: 'after the client released it' }
          await state.options.socket!.admit(request.origin ?? null, request.subagent ?? null)
          const after = entry.state
          if (after.phase === 'closed') return { closed: after.reason }
          try {
            entry.socket.send(state.decoder.decode(request.body))
          } catch {
            internal.closeSocket(request.id, 'before request dispatch', 'failed')
            return { closed: entry.state.phase === 'closed' ? entry.state.reason : undefined }
          }
          entry.timing.sends = (entry.timing.sends ?? 0) + 1
          state.counters.socket_sends++
          return null
        }
        case 'socket_next': {
          const entry = state.sockets.get(request.id)
          if (!entry) return { closed: 'after the client released it' }
          if (entry.frames.length) return internal.frame(entry)
          if (entry.state.phase === 'closed') return { closed: entry.state.reason }
          if (entry.state.phase === 'waiting') throw new Error('socket_next is already pending')
          const readStarted = performance.now()
          try {
            return await new Promise((resolve) => {
              const timer = entry.idle
                ? setTimeout(
                    () =>
                      internal.closeSocket(
                        request.id,
                        'after the stream idle deadline elapsed',
                        'failed',
                      ),
                    entry.idle,
                  )
                : undefined
              const clear = () => {
                if (timer !== undefined) clearTimeout(timer)
              }
              entry.state = {
                phase: 'waiting',
                waiter: {
                  id,
                  resolve: (value) => {
                    clear()
                    resolve(value)
                  },
                },
              }
              internal.onCancel(id, () => {
                clear()
                if (entry.state.phase === 'waiting' && entry.state.waiter.id === id)
                  entry.state = { phase: 'idle' }
                resolve(null)
              })
            })
          } finally {
            entry.timing.body_read_wait_ms += performance.now() - readStarted
          }
        }
        case 'socket_wait': {
          const entry = state.sockets.get(request.id)
          if (!entry || entry.state.phase === 'closed') return null
          return new Promise((resolve) => {
            entry.watchers.push(() => resolve(null))
            internal.onCancel(id, () => resolve(null))
          })
        }
        case 'socket_close': {
          internal.closeSocket(request.id, 'by the client', 'closed')
          state.sockets.delete(request.id)
          return null
        }
        case 'blob_put': {
          await internal.blobs().put(request.key, request.body)
          return null
        }
        case 'blob_get':
          return await internal.blobs().get(request.key)
        case 'gate_put_snapshot_rows': {
          const shard = internal.shard(request.session.key)
          if (!shard.putSnapshotRows) return false
          const body: Uint8Array = request.body
          let offset = 0
          const readSlice = (): Uint8Array => {
            const len = readU32(body, offset)
            offset += 4
            const slice = body.subarray(offset, offset + len)
            offset += len
            return slice
          }
          const head = readSlice()
          const rowCount = readU32(body, offset)
          offset += 4
          const rows: Contracts.GateSnapshotRow[] = []
          for (let i = 0; i < rowCount; i++) {
            const key = readSlice()
            const value = readSlice()
            rows.push({ body: value, key })
          }
          const droppedCount = readU32(body, offset)
          offset += 4
          const dropped: Uint8Array[] = []
          for (let i = 0; i < droppedCount; i++) dropped.push(readSlice())
          return await shard.putSnapshotRows({
            cleared: Boolean(request.cleared),
            dropped,
            ...(request.epoch === null || request.epoch === undefined
              ? {}
              : { epoch: request.epoch }),
            head,
            rows,
            session: internal.gateSession(request.session),
          })
        }
        case 'gate_stage_snapshot_rows': {
          const shard = internal.shard(request.session.key)
          if (!shard.stageSnapshotRows) return false
          const body: Uint8Array = request.body
          let offset = 0
          const readSlice = (): Uint8Array => {
            const len = readU32(body, offset)
            offset += 4
            const slice = body.subarray(offset, offset + len)
            offset += len
            return slice
          }
          const rowCount = readU32(body, offset)
          offset += 4
          const rows: Contracts.GateSnapshotRow[] = []
          for (let i = 0; i < rowCount; i++) {
            const key = readSlice()
            const value = readSlice()
            rows.push({ body: value, key })
          }
          return await shard.stageSnapshotRows({
            cleared: Boolean(request.cleared),
            rows,
            session: internal.gateSession(request.session),
          })
        }
        case 'gate_snapshot_rows': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const rows = shard.snapshotRows
            ? await shard.snapshotRows(session)
            : await fallbackSnapshotRows(shard, session.id)
          return framed(null, prefixedSnapshotRows(rows))
        }
        case 'gate_snapshot_rows_page': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const after: Uint8Array | undefined =
            request.has_after && request.body ? request.body : undefined
          if (shard.snapshotRowsPage) {
            const page = await shard.snapshotRowsPage({
              after,
              maxBytes: request.max_bytes ?? 12 * 1024 * 1024,
              session,
            })
            const tip = request.with_tip ? await shard.tip(session) : null
            return framed(
              {
                done: page.done,
                tip: tip && {
                  check: tip.check === null ? null : String(tip.check),
                  head: tip.head,
                },
              },
              prefixedSnapshotRows(page.rows),
            )
          }
          const rows =
            after === undefined
              ? shard.snapshotRows
                ? await shard.snapshotRows(session)
                : await fallbackSnapshotRows(shard, session.id)
              : []
          const tip = request.with_tip ? await shard.tip(session) : null
          return framed(
            {
              done: true,
              tip: tip && { check: tip.check === null ? null : String(tip.check), head: tip.head },
            },
            prefixedSnapshotRows(rows),
          )
        }
        case 'gate_snapshot_rows_and_tip': {
          const shard = internal.shard(request.session.key)
          const session = internal.gateSession(request.session)
          const rows = shard.snapshotRows
            ? await shard.snapshotRows(session)
            : await fallbackSnapshotRows(shard, session.id)
          const tip = await shard.tip(session)
          return framed(
            tip && { check: tip.check === null ? null : String(tip.check), head: tip.head },
            prefixedSnapshotRows(rows),
          )
        }
        default:
          throw new Error('unsupported host operation')
      }
    },

    gate(tag: number, raw: Uint8Array, body: Uint8Array): Promise<unknown> {
      const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength)
      const key = view.getBigUint64(2, true)
      const shard = internal.shardOf(key)
      if (tag === 35) return Promise.resolve(shard.template(body))
      if (tag === 37) {
        const digest = readU32(raw, 10)
        return Promise.resolve(
          shard.putTemplate({ body: body.subarray(digest), digest: body.subarray(0, digest) }),
        ).then(() => null)
      }
      const idLength = readU32(raw, 10)
      const session: Contracts.GateSession = {
        id: state.decoder.decode(raw.subarray(14, 14 + idLength)),
        key,
      }
      const at = 14 + idLength
      switch (tag) {
        case 30: {
          const gate = readU32(raw, at + 9)
          const noChunks = gate === body.byteLength
          return shard
            .append({
              chunks: noChunks ? emptyBytes : body.subarray(gate),
              compaction: raw[at] === 1,
              epoch: readU64(raw, at + 1),
              gate: noChunks ? body : body.subarray(0, gate),
              head: readHead(raw, at + 21),
              seq: readU64(raw, at + 13),
              session,
            })
            .then(appendedBytes)
        }
        case 31: {
          const count = readU32(raw, at)
          const size = body.byteLength / count
          const keys: Contracts.GateChunkKey[] = new Array(count)
          for (let index = 0; index < count; index++) {
            const offset = at + 4 + index * 12
            keys[index] = {
              hash: body.subarray(index * size, (index + 1) * size),
              ord: readU32(raw, offset + 8),
              seq: readU64(raw, offset),
            }
          }
          return Promise.resolve(shard.chunks({ keys, session })).then(prefixed)
        }
        case 32:
          return Promise.resolve(shard.claim(session)).then(headBytes)
        case 33:
          return Promise.resolve(shard.live(session)).then(liveBytes)
        case 34: {
          const after = readU64(raw, at)
          const until = raw[at + 8] === 1 ? readU64(raw, at + 9) : undefined
          return (async () =>
            liveBytes(
              liveUntil(
                shard.liveAfter
                  ? await shard.liveAfter({ after, session, until })
                  : liveFrom(await shard.live(session), after),
                { after, until },
              ),
            ))()
        }
        case 36:
          return Promise.resolve(shard.tip(session)).then(tipBytes)
        default:
          return Promise.reject(new Error('unsupported gate operation ' + tag))
      }
    },

    blobs() {
      if (!state.options.blobs) throw new Error('the host blob store is not configured')
      return state.options.blobs
    },

    gateSession(session: { id: string; key: string }): Contracts.GateSession {
      return { id: session.id, key: BigInt(session.key) }
    },

    shard(key: string): Contracts.GateShard {
      return internal.shardOf(BigInt(key))
    },

    shardOf(key: bigint): Contracts.GateShard {
      const host = state.options.gate_shard
      if (!host) throw new Error('the gate shard is not configured')
      return host.namespace.getByName(String(key % BigInt(host.shards)))
    },

    workspace(): Contracts.WorkspaceHost {
      if (!state.options.workspace) throw new Error('the host workspace is not configured')
      return state.options.workspace
    },

    notify() {
      if (state.watchers.size === 0) return
      for (const watcher of [...state.watchers]) watcher()
    },

    rows(statements: Contracts.SqlValue[][][]): Encoded {
      let length = 4
      const cells: (string | Uint8Array | null)[] = []
      for (let s = 0; s < statements.length; s++) {
        const rows = statements[s]!
        length += 4
        for (let r = 0; r < rows.length; r++) {
          const row = rows[r]!
          length += 4 + 4 * row.length
          for (let c = 0; c < row.length; c++) {
            const cell = row[c]
            let prepared: string | Uint8Array | null
            if (cell === null) {
              prepared = null
            } else if (cell instanceof Uint8Array) {
              prepared = cell
            } else if (cell instanceof ArrayBuffer) {
              prepared = new Uint8Array(cell)
            } else if (ArrayBuffer.isView(cell)) {
              prepared = new Uint8Array(cell.buffer, cell.byteOffset, cell.byteLength)
            } else if (typeof cell === 'string') {
              prepared = Utf8.ascii(cell) ? cell : state.encoder.encode(cell)
            } else if (typeof cell === 'number') {
              prepared = String(cell)
            } else {
              throw new Error(
                'SQL host returned a value that is neither text, number, bytes nor null',
              )
            }
            cells.push(prepared)
            if (prepared !== null) length += prepared.length
          }
        }
      }
      return encodedReply(length, (bytes) => {
        let offset = 0
        let next = 0
        writeU32(bytes, offset, statements.length)
        offset += 4
        for (let s = 0; s < statements.length; s++) {
          const rows = statements[s]!
          writeU32(bytes, offset, rows.length)
          offset += 4
          for (let r = 0; r < rows.length; r++) {
            const row = rows[r]!
            const columns = row.length
            writeU32(bytes, offset, columns)
            offset += 4
            for (let column = 0; column < columns; column++) {
              const cell = cells[next++] as string | Uint8Array | null
              if (cell === null) {
                writeU32(bytes, offset, NULL_CELL)
                offset += 4
                continue
              }
              const cellLength = cell.length
              writeU32(bytes, offset, cellLength)
              offset += 4
              if (typeof cell === 'string') {
                if (cellLength <= 256) {
                  for (let i = 0; i < cellLength; i++) bytes[offset + i] = cell.charCodeAt(i)
                } else {
                  state.encoder.encodeInto(cell, bytes.subarray(offset, offset + cellLength))
                }
              } else {
                bytes.set(cell, offset)
              }
              offset += cellLength
            }
          }
        }
        if (offset !== length) throw new Error('SQL rows encoded to an unexpected length')
      })
    },

    receive(entry: Socket, data: unknown) {
      if (entry.state.phase === 'closed') return
      const at = internal.elapsed() - entry.timing.started_ms
      entry.timing.first_byte_ms ??= at
      entry.timing.last_byte_ms = at
      entry.timing.body_reads++
      state.counters.socket_frames++
      entry.frames.push(typeof data === 'string' ? data : null)
      if (entry.state.phase !== 'waiting') return
      const waiter = entry.state.waiter
      entry.state = { phase: 'idle' }
      waiter.resolve(internal.frame(entry))
    },

    frame(entry: Socket): unknown {
      const frame = entry.frames.shift()
      if (frame === null || frame === undefined) return { binary: true }
      const bytes = state.encoder.encode(frame)
      entry.timing.bytes += bytes.byteLength
      return bytes
    },

    closeSocket(handle: number, detail: string, outcome: Contracts.ModelTiming['outcome']) {
      const entry = state.sockets.get(handle)
      if (!entry || entry.state.phase === 'closed') return
      const waiter = entry.state.phase === 'waiting' ? entry.state.waiter : undefined
      entry.state = { phase: 'closed', reason: detail }
      internal.finishModel(entry.timing, outcome)
      try {
        entry.socket.close(1000, 'closed')
      } catch {}
      waiter?.resolve({ closed: detail })
      for (const watcher of entry.watchers.splice(0)) watcher()
    },

    releaseSpares() {
      const release = state.options.socket?.release
      if (!release) return
      for (const [handle, entry] of state.sockets) {
        if (
          entry.state.phase !== 'idle' ||
          entry.frames.length ||
          (entry.timing.sends ?? 0) > 0 ||
          entry.timing.body_reads > 0
        )
          continue
        entry.state = { phase: 'closed', reason: 'released to the host' }
        state.sockets.delete(handle)
        internal.finishModel(entry.timing, 'closed')
        for (const watcher of entry.watchers.splice(0)) watcher()
        try {
          release(entry.spare)
        } catch {
          try {
            entry.socket.close(1000, 'closed')
          } catch {}
        }
      }
    },

    openUpload(id: number, length: number): ReadableStream<Uint8Array> {
      if (state.uploads.has(id)) throw new Error('request body ' + id + ' is already open')
      const highWaterMark = 64 * 1024
      const FixedLength = (
        globalThis as {
          FixedLengthStream?: new (
            expectedLength: number,
            queuingStrategy?: { highWaterMark?: number },
          ) => TransformStream<Uint8Array, Uint8Array>
        }
      ).FixedLengthStream
      const stream =
        typeof FixedLength === 'function' && Number.isSafeInteger(length) && length >= 0
          ? new FixedLength(length, { highWaterMark })
          : new TransformStream<Uint8Array, Uint8Array>(
              undefined,
              new ByteLengthQueuingStrategy({ highWaterMark }),
              new ByteLengthQueuingStrategy({ highWaterMark }),
            )
      state.uploads.set(id, { length, writer: stream.writable.getWriter(), written: 0 })
      return stream.readable
    },

    closeUpload(id: number, reason: unknown) {
      const upload = state.uploads.get(id)
      if (!upload) return
      state.uploads.delete(id)
      void upload.writer.abort(reason).catch(() => undefined)
    },

    closeSockets(detail: string, outcome: Contracts.ModelTiming['outcome']) {
      for (const handle of [...state.sockets.keys()]) internal.closeSocket(handle, detail, outcome)
    },

    completeOk(id: number, result: unknown) {
      if (!internal.live(id)) {
        state.counters.dropped_replies++
        return
      }
      state.inflight.delete(id)
      state.sleeps.delete(id)
      if (isFramed(result)) internal.enter('complete_bytes', id, ...internal.writeFramed(result))
      else if (isEncoded(result))
        internal.enter('complete_bytes', id, ...internal.writeEncoded(result))
      else if (result instanceof Uint8Array)
        internal.enter('complete_bytes', id, ...internal.writeBytes(result))
      else {
        okReply.ok = result
        internal.enter('complete', id, ...internal.write(okReply))
        okReply.ok = null
      }
    },

    completeError(id: number, error: unknown) {
      if (!internal.live(id)) {
        state.counters.dropped_replies++
        return
      }
      state.inflight.delete(id)
      state.sleeps.delete(id)
      errorReply.error = encodeError(error)
      internal.enter('complete', id, ...internal.write(errorReply))
      errorReply.error = null
    },

    async command(op: string, fields: object): Promise<unknown> {
      if (state.cold || !state.engine) await internal.warm()
      return internal.send(op, fields)
    },

    async speculate(
      cold: Cold,
      input: {
        files?: Contracts.PromptFile[]
        images?: string[]
        instruction_revision?: number
        prompt: string
        request_id: string
      },
    ): Promise<void> {
      cold.used = true
      const dispatch = state.options.dispatch
      const engine = state.resumeEngine ?? state.engine
      const resend = hostOptions.log_retained_turns
      if (!dispatch || !engine.resume || resend === undefined) return
      if (input.images?.length || input.files?.length) return
      if (input.instruction_revision !== undefined) return
      const started = performance.now()
      const rendered = (() => {
        try {
          return Resume.render(engine, {
            request: {
              prompt: input.prompt,
              request_id: input.request_id,
              resend_turns: resend,
              session_id: cold.session_id,
              tools: cold.tools.map((tool) => ({ effect: tool.effect, name: tool.name })),
            },
            sql: state.sql,
          })
        } catch (error) {
          return { kind: 'declined' as const, reason: String(error) }
        }
      })()
      state.timings.record('resume.render', performance.now() - started)
      if (rendered.kind === 'declined') {
        state.counters.resumes_declined++
        return
      }

      const controller = new AbortController()
      const timing: Contracts.RuntimeTiming = {
        runtime_id: state.runtimeId,
        dispatch_id: 0,
        origin: endpointOrigin(cold.endpoint),
        provider: 'claude',
        started_ms: internal.elapsed(),
        body_read_wait_ms: 0,
        body_reads: 0,
        bytes: 0,
        max_chunk_gap_ms: 0,
      }
      const response = dispatch(
        {
          provider: 'claude',
          endpoint: cold.endpoint,
          method: 'POST',
          headers: rendered.headers,
          body: rendered.body,
          length: rendered.body.byteLength,
          origin: null,
          subagent: null,
        },
        controller.signal,
        timing,
      )
      response.catch(() => undefined)
      state.speculative = {
        body: rendered.body,
        controller,
        endpoint: cold.endpoint,
        headerPairs: rendered.headers,
        headers: rendered.headersJson,
        response,
      }
      void WasmModule.resolve(module).catch(() => undefined)
      for (let turn = 0; turn < 4; turn++) await new Promise((resolve) => setTimeout(resolve, 0))
    },

    async adopt(
      speculative: Speculative,
      request: {
        endpoint: string
        headers: [string, string][]
        length: number
        method?: string
        provider?: string | null
      },
      body: Uint8Array | ReadableStream<Uint8Array>,
      signal: AbortSignal,
    ): Promise<{ body: Uint8Array | ReadableStream<Uint8Array>; response?: Response }> {
      const expected = speculative.body
      const declaredLength = body instanceof Uint8Array ? body.byteLength : request.length
      const metaSame =
        request.provider === 'claude' &&
        (request.method ?? 'POST') === 'POST' &&
        request.endpoint === speculative.endpoint &&
        declaredLength === expected.byteLength &&
        headersEqual(request.headers, speculative.headerPairs)
      if (!metaSame) {
        speculative.controller.abort()
        state.counters.resumes_missed++
        return { body }
      }
      if (body instanceof Uint8Array) {
        if (!bytesEqual(body, expected)) {
          speculative.controller.abort()
          state.counters.resumes_missed++
          return { body }
        }
        signal.addEventListener('abort', () => speculative.controller.abort(), { once: true })
        state.counters.resumes_adopted++
        return { body, response: await speculative.response }
      }
      const reader = body.getReader()
      let offset = 0
      try {
        for (;;) {
          const next = await reader.read()
          if (next.done) {
            if (offset !== expected.byteLength) {
              speculative.controller.abort()
              state.counters.resumes_missed++
              throw new Error(`request body ended at ${offset} of ${request.length} bytes`)
            }
            signal.addEventListener('abort', () => speculative.controller.abort(), { once: true })
            state.counters.resumes_adopted++
            return { body, response: await speculative.response }
          }
          const chunk = next.value
          if (
            offset + chunk.byteLength > expected.byteLength ||
            !bytesEqualAt(expected, offset, chunk, 0, chunk.byteLength)
          ) {
            speculative.controller.abort()
            state.counters.resumes_missed++
            let prefix: Uint8Array | undefined =
              offset > 0 ? expected.subarray(0, offset) : undefined
            let pending: Uint8Array | undefined = chunk
            const replayed = new ReadableStream<Uint8Array>({
              async pull(controller) {
                if (prefix) {
                  controller.enqueue(prefix)
                  prefix = undefined
                  return
                }
                if (pending) {
                  controller.enqueue(pending)
                  pending = undefined
                  return
                }
                const rest = await reader.read()
                if (rest.done) controller.close()
                else controller.enqueue(rest.value)
              },
              cancel(reason) {
                prefix = undefined
                pending = undefined
                return reader.cancel(reason)
              },
            })
            return { body: replayed }
          }
          offset += chunk.byteLength
        }
      } catch (error) {
        speculative.controller.abort()
        throw error
      }
    },

    async instantiate(): Promise<void> {
      const started = performance.now()
      const compiled = await WasmModule.resolve(module)
      const maxChunkBytes =
        hostOptions.memory_budget !== undefined && hostOptions.memory_budget > 0
          ? Math.floor(hostOptions.memory_budget / 4)
          : undefined
      const rowResolver: RowResolver = {
        readAsync: async (digests) => {
          const templateSql = state.sql as TemplateSqlHost
          if (templateSql.readTemplateRows) return templateSql.readTemplateRows(digests)
          const statements: Contracts.Statement[] = digests.map((digest) => [
            'SELECT body FROM mws_template WHERE digest = ?1',
            digest.byteOffset === 0 &&
            digest.byteLength === digest.buffer.byteLength &&
            digest.buffer instanceof ArrayBuffer
              ? digest.buffer
              : digest.slice().buffer,
          ])
          const rows = await state.sql.transaction('log', 'mws_template_stream', statements, 'read')
          return statements.map((_, i) => {
            const cell = rows[i]?.[0]?.[0]
            if (cell instanceof ArrayBuffer) return new Uint8Array(cell)
            if (ArrayBuffer.isView(cell))
              return new Uint8Array(cell.buffer, cell.byteOffset, cell.byteLength)
            return null
          })
        },
        readSync: (digest, length) => {
          const templateSql = state.sql as TemplateSqlHost
          const cached = templateSql.readTemplateSync?.(digest, length)
          if (cached) return cached
          if (state.sql.sync_reads !== true) return null
          const buf =
            digest.byteOffset === 0 &&
            digest.byteLength === digest.buffer.byteLength &&
            digest.buffer instanceof ArrayBuffer
              ? digest.buffer
              : digest.slice().buffer
          const rows = state.sql.transaction(
            'log',
            'gate_row_read',
            [['SELECT body FROM mws_template WHERE digest = ?', buf]],
            'read',
          )
          if (rows instanceof Promise) return null
          const cell = rows[0]?.[0]?.[0]
          if (!(cell instanceof ArrayBuffer)) return null
          if (length !== undefined && cell.byteLength !== length) return null
          return new Uint8Array(cell)
        },
      }
      state.engine = hostOptions.engine
        ? await hostOptions.engine(compiled, internal.engineHost())
        : await localEngine(compiled, internal.engineHost(), {
            maxChunkBytes,
            rows: rowResolver,
          })
      state.timings.record('wasm.instantiate', performance.now() - started)
    },

    async recycleIfGrown(threshold = recycleBytes): Promise<void> {
      const limit = Math.max(threshold, state.recycleFloor)
      const externalBytes =
        (state.engine as { readonly externalMemoryBytes?: number } | undefined)
          ?.externalMemoryBytes ?? 0
      if (
        threshold <= 0 ||
        state.recycling ||
        state.stopped ||
        !state.opened ||
        state.lastInit === undefined ||
        !state.engine ||
        state.engine.memoryBytes + externalBytes <= limit ||
        state.sockets.size > 0 ||
        state.commands.size > 0 ||
        state.attached.size > 0 ||
        state.hands ||
        state.remote
      ) {
        return
      }
      state.recycling = true
      try {
        try {
          await internal.command('dispose', {})
        } catch {}
        for (const body of state.bodies.values()) {
          body.reader.cancel().catch(() => undefined)
          body.controller?.abort()
        }
        state.bodies.clear()
        for (const cancel of state.inflight.values()) cancel()
        state.inflight.clear()
        state.sleeps.clear()
        state.engine.close?.()
        state.cold = undefined
        state.speculative = undefined
        state.warming = undefined
        await internal.instantiate()
        state.warming = Promise.resolve()
        await internal.init(
          state.lastInit,
          configureFields(
            sql,
            { ...hostOptions, resume: true },
            state.reads,
            state.options.finishing !== undefined,
          ),
        )
        state.recycleFloor = Math.max(threshold, state.engine.memoryBytes + 4 * 1024 * 1024)
      } finally {
        state.recycling = false
      }
    },

    async init(config: Record<string, unknown>, host?: object): Promise<void> {
      try {
        const started = performance.now()
        const opened = (await internal.send('init', host ? { config, host } : { config })) as {
          attached_hands?: string[]
          mcp_unavailable?: string[]
          rejected?: { error: string; kind: string }
        }
        if (opened.rejected)
          throw new Contracts.HostFailureError(opened.rejected.error, opened.rejected.kind, true)
        for (const connection of opened.attached_hands ?? []) state.attached.add(connection)
        state.mcpUnavailable = opened.mcp_unavailable ?? []
        state.timings.record('sdk.open', performance.now() - started)
      } catch (error) {
        internal.terminate(error)
        throw error
      }
      state.counters.initializations++
    },

    warm(opening?: {
      code_mode: boolean
      scope: string
      session_id: string
      provider: Contracts.ModelProvider
      placement: boolean
      workspace: string | undefined
    }): Promise<void> {
      state.warming ??= (async () => {
        const cold = state.cold
        try {
          const [, project] = await Promise.all([
            !state.engine ? internal.instantiate() : Promise.resolve(),
            cold?.pendingInstructions
              ? InstructionsCache.read(
                  cold.pendingInstructions.workspace,
                  cold.pendingInstructions.root,
                  hostOptions.project_instructions_cache_ms,
                )
              : Promise.resolve(undefined),
          ])
          const fields = configureFields(
            sql,
            hostOptions,
            state.reads,
            state.options.finishing !== undefined,
          )
          if (cold) {
            if (cold.pendingInstructions) {
              const merged = mergeProjectInstructions(
                cold.config as Contracts.AgentConfiguration,
                project,
                cold.pendingInstructions.host,
              )
              cold.config = merged
              state.lastInit = merged
              cold.pendingInstructions = undefined
            }
            await internal.init(cold.config, fields)
          } else {
            await internal.send('configure', fields)
          }
          state.cold = undefined
          state.resumeEngine?.close?.()
          state.resumeEngine = undefined
          resumeSqlCache.clear()
        } catch (error) {
          state.speculative?.controller.abort()
          state.speculative = undefined
          internal.fail(error)
          throw error
        }
      })()
      return state.warming
    },

    send(op: string, fields: object): Promise<unknown> {
      if (state.stopped)
        return Promise.reject(state.failure ?? new Error('agent runtime is closed'))
      const id = ++state.nextCommand
      return new Promise((resolve, reject) => {
        state.commands.set(id, { resolve, reject })
        internal.enter('command', id, ...internal.write({ [op]: fields }))
      })
    },

    enter(
      call: Contracts.EngineCall,
      id: number,
      length: number,
      fill: (target: Uint8Array) => void,
    ) {
      if (state.depth > 0) {
        queueMicrotask(() => internal.enter(call, id, length, fill))
        return
      }
      if (state.stopped) return
      state.depth++
      const started = performance.now()
      try {
        state.engine.enter(call, id, length, fill)
      } catch (error) {
        internal.fail(error)
      } finally {
        state.timings.record('wasm.enter', performance.now() - started)
        state.depth--
      }
    },

    fail(error: unknown) {
      state.failure ??= error instanceof Error ? error : new Error(String(error))
      internal.terminate(state.failure)
    },

    terminate(reason: unknown) {
      if (state.stopped) return
      state.stopped = true
      state.engine?.close?.()
      state.resumeEngine?.close?.()
      state.resumeEngine = undefined
      resumeSqlCache.clear()
      state.speculative?.controller.abort()
      state.speculative = undefined
      const cancellations = [...state.inflight.values()]
      state.counters.host_cancellations += cancellations.length
      state.inflight.clear()
      for (const cancel of cancellations) cancel()
      for (const { reader, timing, controller } of state.bodies.values()) {
        internal.finishModel(timing, 'cancelled')
        void reader.cancel().catch(() => undefined)
        controller?.abort()
      }
      state.bodies.clear()
      for (const upload of [...state.uploads.keys()]) internal.closeUpload(upload, reason)
      internal.closeSockets('agent runtime disposed', 'cancelled')
      state.sockets.clear()
      const commands = [...state.commands.values()]
      state.commands.clear()
      for (const pending of commands) pending.reject(reason)
      internal.notify()
    },

    write(value: unknown) {
      const started = performance.now()
      try {
        return internal.writeBytes(state.encoder.encode(JSON.stringify(value)))
      } finally {
        state.timings.record('bridge.encode', performance.now() - started)
      }
    },

    writeBytes(bytes: Uint8Array) {
      state.counters.bridge_reply_bytes += bytes.byteLength
      return [
        bytes.length,
        (target: Uint8Array) => {
          const started = performance.now()
          target.set(bytes)
          state.timings.record('bridge.copy', performance.now() - started)
        },
      ] as const
    },

    writeEncoded(reply: Encoded) {
      state.counters.bridge_reply_bytes += reply.length
      return [
        reply.length,
        (target: Uint8Array) => {
          const started = performance.now()
          reply.fill(target)
          state.timings.record('bridge.copy', performance.now() - started)
        },
      ] as const
    },

    writeFramed(reply: Framed) {
      const head = state.encoder.encode(JSON.stringify(reply.head))
      const length = reply.body.byteLength + head.byteLength + 4
      state.counters.bridge_reply_bytes += length
      return [
        length,
        (target: Uint8Array) => {
          const started = performance.now()
          target.set(reply.body)
          target.set(head, reply.body.byteLength)
          writeU32(target, length - 4, head.byteLength)
          state.timings.record('bridge.copy', performance.now() - started)
        },
      ] as const
    },

    elapsed(): number {
      return performance.now() - state.started
    },

    allocateModel(
      fields: Pick<Contracts.RuntimeTiming, 'dispatch_id' | 'runtime_id' | 'started_ms'> &
        Partial<Contracts.RuntimeTiming>,
    ): Contracts.RuntimeTiming {
      const slot = state.models[state.modelCursor]!
      slot.runtime_id = fields.runtime_id
      slot.dispatch_id = fields.dispatch_id
      slot.origin = fields.origin
      slot.provider = fields.provider ?? null
      slot.transport = fields.transport
      slot.started_ms = fields.started_ms
      slot.headers_ms = undefined
      slot.first_byte_ms = undefined
      slot.last_byte_ms = undefined
      slot.body_read_wait_ms = 0
      slot.body_reads = 0
      slot.bytes = 0
      slot.max_chunk_gap_ms = 0
      slot.sends = fields.sends
      slot.duration_ms = undefined
      slot.status = undefined
      slot.outcome = undefined
      slot.diagnostic = undefined
      state.modelCursor = (state.modelCursor + 1) % Contracts.recentModelLimit
      if (state.modelCount < Contracts.recentModelLimit) state.modelCount++
      return slot
    },

    modelSnapshot(): Contracts.ModelTiming[] {
      const limit = Contracts.recentModelLimit
      const count = state.modelCount
      const start = (state.modelCursor - count + limit) % limit
      const result: Contracts.ModelTiming[] = []
      for (let index = 0; index < count; index++)
        result.push({ ...state.models[(start + index) % limit]! })
      return result
    },

    finishModel(timing: Contracts.ModelTiming, outcome: Contracts.ModelTiming['outcome']): void {
      if (timing.outcome) return
      timing.outcome = outcome
      timing.duration_ms = internal.elapsed() - timing.started_ms
    },
  }
  const self = {
    get hands() {
      return state.hands
    },
    set hands(value: boolean) {
      state.hands = value
    },

    get remote() {
      return state.remote
    },
    set remote(value: boolean) {
      state.remote = value
    },

    get subscription() {
      return state.subscription
    },
    set subscription(value: boolean) {
      state.subscription = value
    },

    get opened() {
      return state.opened
    },
    set opened(value: boolean) {
      state.opened = value
    },

    wireCodec(maxFrameBytes = 1_048_576): Remote.WirePair {
      const factory = state.engine.wire
      if (factory) {
        return {
          decoder: factory.createDecoder(maxFrameBytes),
          encoder: factory.createEncoder(),
        }
      }
      return {
        decoder: new Remote.WireDecoder(maxFrameBytes),
        encoder: new Remote.WireEncoder(),
      }
    },

    async serveHand(options: {
      workspace: Contracts.WorkspaceHost
      cwd: string
      fetch?: Contracts.RuntimeOptions['fetch']
      dispatch?: Contracts.RuntimeOptions['dispatch']
      tools?: {
        definitions: Contracts.HostTool[]
        call: NonNullable<Contracts.RuntimeOptions['tools']>['call']
      }
      mcp_servers?: Contracts.McpServer[]
      mcp?: Mcp.Policy
      environment?: Contracts.HandEnvironment
      capabilities?: Contracts.HandCapability[]
      tools_only?: boolean
      name?: string
      max_frame_bytes?: number
      runtime_id?: string
      send(text: string, connection: number): void
      failed?(reason: string, connection: number): void
    }): Promise<{
      catalog: string
      connect(): Promise<{ catalog: string; connection: number }>
      receive(text: string): Promise<void>
      closed(): Promise<void>
    }> {
      if (state.opened || self.closed) throw new Error('agent runtime cannot be opened again')
      state.opened = true
      state.options = {
        ...state.options,
        workspace: options.workspace,
        ...(options.fetch ? { fetch: options.fetch } : {}),
        ...(options.dispatch
          ? { dispatch: Mcp.defer(options.dispatch, options.mcp_servers, options.mcp) }
          : {}),
        ...(options.tools ? { tools: options.tools } : {}),
        handSend: options.send,
        ...(options.failed ? { handFailed: options.failed } : {}),
        ...(options.capabilities?.length ? { handCapabilities: options.capabilities } : {}),
      }
      const catalog = (await internal.command('hand_open', {
        name: options.name ?? null,
        workspace: options.cwd,
        max_frame_bytes: options.max_frame_bytes ?? null,
        runtime_id: options.runtime_id ?? null,
        tools: options.tools?.definitions ?? [],
        mcp_servers: options.mcp_servers ?? [],
        environment: options.environment ?? null,
        capabilities: (options.capabilities ?? []).map((capability) => ({
          name: capability.name,
          description: capability.description,
          tools: capability.tools ?? [],
        })),
        tools_only: options.tools_only ?? false,
      })) as string
      return {
        catalog,
        connect: async () =>
          (await internal.command('hand_connect', {})) as { catalog: string; connection: number },
        receive: async (text) => {
          await internal.command('hand_frame', { text })
        },
        closed: async () => {
          await internal.command('hand_closed', {})
        },
      }
    },

    async open(
      config: Contracts.AgentConfiguration,
      options: Contracts.RuntimeOptions,
    ): Promise<void> {
      if (state.opened || self.closed) throw new Error('agent runtime cannot be opened again')
      if (options.claudeHooks && (config.provider ?? 'claude') !== 'claude')
        throw new Error('Claude hooks require the Claude harness')
      if (config.loop_guard && !options.loopGuard)
        throw new Error('loop guard callback is not configured')
      state.opened = true
      if (options.loopGuard) {
        const catalog = await self.modelCatalog()
        if (catalog.loop_guard !== true)
          throw new Error('WASM module lacks native loop guard support')
      }
      state.options = {
        ...options,
        dispatch: Mcp.defer(options.dispatch, config.mcp_servers, options.mcp),
        published: state.options.published,
        live: state.options.live,
        wake: state.options.wake,
        blobs: state.options.blobs,
        gate_shard: state.options.gate_shard,
      }
      const host = options.instructions?.trim() ? options.instructions : undefined
      const needsProject = Boolean(
        config.workspace && options.workspace && !config.environment?.project_instructions,
      )
      state.hands = config.hands ?? false
      state.remote = config.remote ?? false
      state.subscription = config.subscription
      const provider = config.provider ?? 'claude'
      const resumable =
        options.claudeHooks === undefined &&
        options.loopGuard === undefined &&
        hostOptions.resume === true &&
        hostOptions.gate_shard === undefined &&
        provider === 'claude' &&
        !Contracts.isOpenAiModel(config.model) &&
        config.code_mode === false &&
        !config.subscription &&
        !state.hands &&
        !state.remote &&
        (config.gateway === undefined || config.gateway === 'vercel') &&
        !config.mcp_servers?.length
      const buildInit = (resolvedConfig: Contracts.AgentConfiguration) => ({
        ...resolvedConfig,
        loop_guard: options.loopGuard !== undefined,
        claude_hooks: options.claudeHooks
          ? {
              before: options.claudeHooks.before !== undefined,
              lifecycle: options.claudeHooks.lifecycle?.events ?? [],
            }
          : undefined,
        runtime_id: state.runtimeId,
        started_ms: state.started,
        provider,
        remote: state.remote,
        hands: state.hands,
        code_mode: resolvedConfig.code_mode,
        event_coalesce_ms: resolvedConfig.event_coalesce_ms ?? 0,
        tools: resolvedConfig.tools ?? [],
      })
      if (resumable && state.warming === undefined) {
        const peeked = needsProject
          ? InstructionsCache.peek(
              options.workspace!,
              config.workspace!,
              hostOptions.project_instructions_cache_ms,
            )
          : { hit: true as const, value: undefined }
        const resolvedConfig = peeked.hit
          ? mergeProjectInstructions(config, peeked.value, host)
          : mergeProjectInstructions(config, undefined, host)
        const init = buildInit(resolvedConfig)
        state.lastInit = init
        state.cold = {
          config: init,
          endpoint: config.endpoint,
          ...(peeked.hit
            ? {}
            : {
                pendingInstructions: {
                  host,
                  root: config.workspace!,
                  workspace: options.workspace!,
                },
              }),
          session_id: config.session_id,
          tools: init.tools,
          used: false,
        }
        return
      }
      const readProject = () =>
        needsProject
          ? InstructionsCache.read(
              options.workspace!,
              config.workspace!,
              hostOptions.project_instructions_cache_ms,
            )
          : Promise.resolve(undefined)
      if (state.warming === undefined) {
        const [project] = await Promise.all([
          readProject(),
          !state.engine ? internal.instantiate() : Promise.resolve(),
        ])
        const init = buildInit(mergeProjectInstructions(config, project, host))
        state.lastInit = init
        state.warming = Promise.resolve()
        await internal.init(
          init,
          configureFields(sql, hostOptions, state.reads, state.options.finishing !== undefined),
        )
        return
      }
      const [project] = await Promise.all([
        readProject(),
        internal.warm({
          code_mode: config.code_mode ?? !state.remote,
          scope: config.scope,
          session_id: config.session_id,
          provider,
          placement: state.hands || state.remote,
          workspace: config.workspace,
        }),
      ])
      const init = buildInit(mergeProjectInstructions(config, project, host))
      state.lastInit = init
      await internal.init(
        init,
        configureFields(sql, hostOptions, state.reads, state.options.finishing !== undefined),
      )
    },

    get metrics(): Readonly<Metrics> {
      return {
        ...state.counters,
        wasm_memory_bytes: state.engine?.memoryBytes ?? state.resumeEngine?.memoryBytes ?? 0,
        timing: {
          runtime_id: state.runtimeId,
          started_at: state.startedAt,
          elapsed_ms: internal.elapsed(),
          spans: state.timings.snapshot(),
          checkpoints: state.checkpointTimings.snapshot(),
          models: internal.modelSnapshot(),
        },
      }
    },

    get closed(): boolean {
      return state.stopped || state.disposal !== undefined
    },

    get reusable(): boolean {
      return !self.closed && !state.options.remote?.failed?.()
    },

    get mcpUnavailable(): readonly string[] {
      return state.mcpUnavailable
    },

    get memoryBytes(): number {
      return state.engine?.memoryBytes ?? state.resumeEngine?.memoryBytes ?? 0
    },

    get externalMemoryBytes(): number {
      const engine = state.engine as { readonly externalMemoryBytes?: number } | undefined
      return (engine?.externalMemoryBytes ?? 0) + (state.speculative?.body.byteLength ?? 0)
    },

    get connected(): boolean {
      for (const entry of state.sockets.values()) if (entry.state.phase !== 'closed') return true
      return false
    },

    async submit(
      scope: string,
      input: {
        buffered?: boolean | undefined
        request_id: string
        prompt: string
        images?: string[]
        files?: Contracts.PromptFile[]
        hand?: string
        instruction_revision?: number
        metadata: unknown
      },
    ): Promise<Contracts.Submitted> {
      if (state.cold && !state.cold.used) await internal.speculate(state.cold, input)
      return (await internal.command('submit', { scope, ...input })) as Contracts.Submitted
    },

    async append(
      scope: string,
      events: { request_id?: string; event: Contracts.HostEvent }[],
    ): Promise<Contracts.LoggedEvent[]> {
      return (
        (await internal.command('append', { scope, events })) as {
          appended: Contracts.LoggedEvent[]
        }
      ).appended
    },

    async admit(
      request_id: string,
      recorded: string | null,
      requested: string,
    ): Promise<'reserved_request_id' | 'provider_changed' | undefined> {
      return (
        (await internal.command('admit', { request_id, recorded, requested })) as {
          rejected?: 'reserved_request_id' | 'provider_changed'
        } | null
      )?.rejected
    },

    board(request: object): Promise<unknown> {
      return internal.command('board', request)
    },

    async catalog(frame: string, max_frame_bytes: number): Promise<string | null> {
      return (await self.identity(frame, max_frame_bytes)).name
    },

    async identity(
      frame: string,
      max_frame_bytes: number,
      definitions = false,
    ): Promise<{
      catalog_hash: string
      definitions?: string
      name: string | null
      runtime_id: string | null
    }> {
      return (await internal.command('catalog', { frame, max_frame_bytes, definitions })) as {
        catalog_hash: string
        definitions?: string
        name: string | null
        runtime_id: string | null
      }
    },

    async turn(scope: string, request_id: string): Promise<Contracts.TurnView | null> {
      return (
        (await internal.command('turn', { scope, request_id })) as {
          turn: Contracts.TurnView | null
        }
      ).turn
    },

    async pending(scope: string): Promise<Contracts.TurnView[]> {
      return ((await internal.command('pending', { scope })) as { turns: Contracts.TurnView[] })
        .turns
    },

    reads(types: readonly string[] | 'all'): void {
      const current = state.reads
      if (
        current === types ||
        (current !== 'all' &&
          types !== 'all' &&
          current.length === types.length &&
          current.every((type, index) => type === types[index]))
      )
        return
      state.reads = types
      const warming = state.warming
      if (warming === undefined) return
      void warming
        .then(() =>
          state.stopped || state.reads !== types
            ? undefined
            : internal.send('reads', { types: types === 'all' ? null : types }),
        )
        .catch(() => undefined)
    },

    async page(
      scope: string,
      after: number,
      limit: number,
      pageOptions?: string | Contracts.LogPageOptions,
    ): Promise<Contracts.LogPage> {
      const page = typeof pageOptions === 'string' ? { request_id: pageOptions } : pageOptions
      if (!state.engine && hostOptions.read_module && !hostOptions.engine && state.lastInit) {
        const reader = await create(hostOptions.read_module, sql, {
          reads: 'all',
          resume: true,
        })
        try {
          await reader.open(state.lastInit as Contracts.AgentConfiguration, {
            dispatch: () => Promise.reject(new Error('read-only runtime')),
          })
          return await reader.page(scope, after, limit, page)
        } finally {
          await reader.dispose()
        }
      }
      return (await internal.command('page', { scope, after, limit, ...page })) as Contracts.LogPage
    },

    async interrupted(scope: string, request_id: string, note: string): Promise<void> {
      await internal.command('interrupted', { scope, request_id, note })
    },

    async retry(
      scope: string,
      request_id: string,
      error: string,
      kind: string,
      retry_at: number,
    ): Promise<Contracts.TurnView | null> {
      return (
        (await internal.command('retry', { scope, request_id, error, kind, retry_at })) as {
          turn: Contracts.TurnView | null
        }
      ).turn
    },

    async finish(
      scope: string,
      request_id: string,
      status: 'failed' | 'cancelled',
      fields: Record<string, unknown>,
    ): Promise<void> {
      await internal.command('finish', { scope, request_id, status, fields })
    },

    async import(scope: string, turns: unknown[]): Promise<number> {
      return (await internal.command('import', { scope, turns })) as number
    },

    async exportBranch(
      session_id: string,
      at: Contracts.BranchPoint,
    ): Promise<Contracts.BranchExport> {
      return (await internal.command('export_branch', { session_id, at })) as Contracts.BranchExport
    },

    async exportPage(
      session_id: string,
      exported: Contracts.BranchExport,
      cursor: Contracts.BranchCursor,
      max_bytes: number,
    ): Promise<Contracts.BranchPage> {
      return (await internal.command('export_page', {
        session_id,
        export: exported,
        cursor,
        max_bytes,
      })) as Contracts.BranchPage
    },

    async importBranch(
      session_id: string,
      exported: Contracts.BranchExport,
    ): Promise<Contracts.BranchCursor | null> {
      return (
        (await internal.command('import_branch', { session_id, export: exported })) as {
          next: Contracts.BranchCursor | null
        }
      ).next
    },

    async importPage(
      session_id: string,
      exported: Contracts.BranchExport,
      page: Contracts.BranchPage,
    ): Promise<Contracts.BranchCursor | null> {
      return (
        (await internal.command('import_page', { session_id, export: exported, page })) as {
          next: Contracts.BranchCursor | null
        }
      ).next
    },

    async publishBranch(
      session_id: string,
      exported: Contracts.BranchExport,
    ): Promise<Contracts.BranchSummary> {
      return (await internal.command('publish_branch', {
        session_id,
        export: exported,
      })) as Contracts.BranchSummary
    },

    async importEvents(
      scope: string,
      after: number,
      events: Contracts.LoggedEvent[],
    ): Promise<number> {
      return (await internal.command('import_events', { scope, after, events })) as number
    },

    cancelToolCalls(): number {
      const waiting = [...state.deliveries.values()]
      state.deliveries.clear()
      for (const entry of waiting) entry.reject(new Error(Contracts.stoppedToolCall))
      return waiting.length
    },

    deliverToolResult(delivery: Contracts.ToolDelivery): boolean {
      const waiting = state.deliveries.get(delivery.call_id)
      if (!waiting) {
        state.delivered.set(delivery.call_id, delivery)
        return false
      }

      state.deliveries.delete(delivery.call_id)
      waiting.resolve(delivery)
      return true
    },

    async cancel(
      scope: string,
      request_id: string,
      fields: Record<string, unknown>,
    ): Promise<{ turn: Contracts.TurnView | null; dequeued?: boolean }> {
      state.counters.cancellations++
      return (await internal.command('cancel', { scope, request_id, fields })) as {
        turn: Contracts.TurnView | null
        dequeued?: boolean
      }
    },

    async drive(next?: string): Promise<Contracts.Driven> {
      if (self.closed) throw state.failure ?? new Error('agent runtime is closed')
      state.counters.runs++
      let result: Contracts.Driven
      try {
        result = (await internal.command('drive', { next })) as Contracts.Driven
      } catch (error) {
        await self.dispose().catch(() => undefined)
        throw error
      }
      const status = result.finished?.report.status
      if (status === 'completed') state.counters.completed++
      else if (status === 'cancelled') state.counters.cancelled++
      else if (status === 'failed') state.counters.failed++
      else if (result.retry) state.counters.retries++
      else if (result.busy) state.counters.rejected_runs++
      else if (result.waiting) state.counters.waits++
      else if (result.resumed !== undefined) state.counters.resumes++
      if (result.retry) await self.dispose().catch(() => undefined)
      else if (result.finished) await internal.recycleIfGrown()
      return result
    },

    async attach(hand: string, connection: string): Promise<void> {
      if (self.closed || state.attached.has(connection)) return
      state.attached.add(connection)
      try {
        await internal.command('attach', { hand, connection })
      } catch (error) {
        state.attached.delete(connection)
        throw error
      }
    },

    async detach(connection: string): Promise<void> {
      if (self.closed || !state.attached.delete(connection)) return
      await internal.command('detach', { connection })
    },

    async modelCatalog(): Promise<Contracts.ModelCatalog> {
      return (await internal.command('models', {})) as Contracts.ModelCatalog
    },

    async settle(): Promise<boolean> {
      return (await internal.command('settle', {})) === true
    },

    async snapshot(
      options: { gates?: number | undefined; bytes?: number | undefined } = {},
    ): Promise<Contracts.Snapshotted> {
      return (await internal.command('snapshot', {
        gates: options.gates ?? 0,
        bytes: options.bytes ?? 0,
      })) as Contracts.Snapshotted
    },

    async compact(): Promise<Contracts.Compacted> {
      const compacted = (await internal.command('compact', {})) as Contracts.Compacted
      await internal.recycleIfGrown(compactRecycleBytes)
      return compacted
    },

    async sideQuestion(options: { question: string }): Promise<Contracts.SideAnswer> {
      return (await internal.command('side_question', {
        question: options.question,
      })) as Contracts.SideAnswer
    },

    async steer(
      requestId: string,
      prompt: string,
      into?: string,
      instructionRevision?: number,
    ): Promise<boolean> {
      return (
        (await internal.command('steer', {
          request_id: requestId,
          prompt,
          into,
          instruction_revision: instructionRevision,
        })) === true
      )
    },

    // Whether the session's log already holds the steer with this id and prompt.
    async steered(requestId: string, prompt: string): Promise<boolean> {
      return (await internal.command('steered', { request_id: requestId, prompt })) === true
    },

    async replaceQueued(
      scope: string,
      request_id: string,
      edit_id: string,
      text: string,
    ): Promise<Contracts.Replaced> {
      return (await internal.command('replace', {
        scope,
        request_id,
        edit_id,
        text,
      })) as Contracts.Replaced
    },

    subagents: {
      async agents(): Promise<Contracts.AgentDirectoryEntry[]> {
        return ((await internal.command('agents', {})) as Usage.AgentDirectoryEntry[]).map(
          Usage.agent,
        )
      },

      async agentsPage(options: {
        after?: number | undefined
        limit: number
      }): Promise<Contracts.AgentDirectoryPage> {
        const page = (await internal.command('agents_page', {
          after_agent_id: options.after,
          limit: options.limit,
        })) as Omit<Contracts.AgentDirectoryPage, 'agents'> & {
          agents: Usage.AgentDirectoryEntry[]
        }

        return { ...page, agents: page.agents.map(Usage.agent) }
      },

      async close(agent_id: number): Promise<Contracts.AgentSummary[]> {
        return ((await internal.command('close', { agent_id })) as Usage.AgentSummary[]).map(
          Usage.agent,
        )
      },

      async interrupt(agent_id: number): Promise<Contracts.AgentSummary[]> {
        return ((await internal.command('interrupt', { agent_id })) as Usage.AgentSummary[]).map(
          Usage.agent,
        )
      },

      async sendUserMessage(
        agent_id: number,
        options: { message: string; priority?: Contracts.MessagePriority | undefined },
      ): Promise<Contracts.MessageReceipt> {
        return (await internal.command('send_user_message', {
          agent_id,
          message: options.message,
          priority: options.priority ?? 'deferred',
        })) as Contracts.MessageReceipt
      },

      async sideQuestion(
        agent_id: number,
        options: { question: string },
      ): Promise<Contracts.SideAnswer> {
        return (await internal.command('side_question', {
          agent_id,
          question: options.question,
        })) as Contracts.SideAnswer
      },

      async setBudget(
        agent_id: number,
        budget_usd: number | null,
      ): Promise<Contracts.AgentSummary> {
        return Usage.agent(
          (await internal.command('set_budget', {
            agent_id,
            budget_usd,
          })) as Usage.AgentSummary,
        )
      },
    },

    children: {
      async tool(
        session_id: string,
        name: string,
        input: unknown,
        context: unknown,
      ): Promise<unknown> {
        return await internal.command('child_tool', { session_id, name, input, context })
      },

      async events(session_id: string, events: unknown[]): Promise<number> {
        return (await internal.command('child_events', { session_id, events })) as number
      },

      async subagent(session_id: string): Promise<Contracts.Subagent | null> {
        return (await internal.command('child_subagent', {
          session_id,
        })) as Contracts.Subagent | null
      },
    },

    async completionOrigin(requestId: string): Promise<string | null> {
      return (await internal.command('completion_origin', { request_id: requestId })) as
        | string
        | null
    },

    async checkThinking(thinking: Contracts.Thinking): Promise<void> {
      await internal.command('settings', { thinking, apply: false })
    },

    async setThinking(thinking: Contracts.Thinking): Promise<void> {
      await self.settings({ thinking })
    },

    async settings(settings: Contracts.RuntimeSettings): Promise<void> {
      await internal.command('settings', { ...settings, apply: true })
    },

    async preconnect(): Promise<void> {
      await internal.command('preconnect', {})
    },

    changed(signal?: AbortSignal): Promise<void> {
      if (state.stopped || signal?.aborted) return Promise.resolve()
      return new Promise((resolve) => {
        const done = () => {
          state.watchers.delete(done)
          signal?.removeEventListener('abort', done)
          resolve()
        }
        state.watchers.add(done)
        signal?.addEventListener('abort', done, { once: true })
      })
    },

    dispose(): Promise<void> {
      state.disposal ??= internal.shutdown()
      return state.disposal
    },

    releaseConnections(): void {
      internal.closeSockets('released while the session is idle', 'closed')
    },
  }

  const shards = options.gate_shard?.shards
  if (shards !== undefined && (!Number.isSafeInteger(shards) || shards <= 0))
    throw new Error('gate_shard.shards must be a positive integer')

  if (options.resume && options.resume_module && !options.engine && soleWriter(sql)) {
    resumeSqlCache.enable()
    const started = performance.now()
    state.resumeEngine = await localResumeEngine(await WasmModule.resolve(options.resume_module))
    state.timings.record('wasm.resume_instantiate', performance.now() - started)
  } else {
    await internal.instantiate()
    if (!options.resume && !soleWriter(sql)) await internal.warm()
  }

  return self
}

function configureFields(
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
  reads: readonly string[] | 'all',
  finishing = false,
) {
  return {
    at_risk: options.log_at_risk,
    blob_threshold: options.blobs
      ? (options.blobs.threshold ?? sql.value_limit ?? Number.MAX_SAFE_INTEGER)
      : undefined,
    finishing,
    gate_shard: options.gate_shard !== undefined,
    live: options.live !== undefined,
    memory_budget: options.memory_budget,
    model_boundaries: options.log_model_boundaries,
    published: options.published !== undefined,
    reads: reads === 'all' ? null : reads,
    restarts: options.log_restarts,
    retain_finished: options.log_retained_turns,
    row_reads: soleWriter(sql) && sql.sync_reads === true && options.engine === undefined,
    sole_writer: soleWriter(sql),
    value_limit: sql.value_limit,
  }
}

export async function instantiate(
  module: WasmModule.Source,
  sql: Contracts.SqlHost,
  options: Contracts.HostOptions,
): Promise<AgentRuntime> {
  return create(module, sql, options)
}

export function encodeError(error: unknown) {
  return {
    detail: error instanceof Error ? error.message : String(error),
    ...(error instanceof Contracts.RemoteRefusalError ? { unsent: true } : {}),
  }
}

export type AgentRuntime = Awaited<ReturnType<typeof create>>

const ENCODED = Symbol('encoded')

const FRAMED = Symbol('framed')

type Encoded = { [ENCODED]: true; fill(target: Uint8Array): void; length: number }

function encodedReply(length: number, fill: (target: Uint8Array) => void): Encoded {
  return { [ENCODED]: true, fill, length }
}

function isEncoded(value: unknown): value is Encoded {
  return typeof value === 'object' && value !== null && ENCODED in value
}

type Framed = { [FRAMED]: true; head: unknown; body: Uint8Array }

function soleWriter(sql: Contracts.SqlHost): boolean {
  return sql.sole_writer === true || sql.dialect === 'sqlite'
}

function liveFrom(live: Contracts.GateLive, after: number): Contracts.GateLive {
  const first = live.head.root === 0 ? 1 : live.head.root
  return { gates: live.gates.slice(Math.max(0, after + 1 - first)), head: live.head }
}

function liveUntil(live: Contracts.GateLive, options: liveUntil.Options): Contracts.GateLive {
  if (options.until === undefined) return live

  const first = Math.max(live.head.root === 0 ? 1 : live.head.root, options.after + 1)
  return { gates: live.gates.slice(0, Math.max(0, options.until + 1 - first)), head: live.head }
}

declare namespace liveUntil {
  type Options = { after: number; until: number | undefined }
}

function framed(head: unknown, body: Uint8Array): Framed {
  return { [FRAMED]: true, head, body }
}

function isFramed(value: unknown): value is Framed {
  return typeof value === 'object' && value !== null && FRAMED in value
}

function prefixed(parts: readonly Uint8Array[]): Uint8Array {
  return prefixedAt(parts, 0)
}

function prefixedAt(parts: readonly Uint8Array[], start: number): Uint8Array {
  let total = start
  for (let i = 0; i < parts.length; i++) total += 4 + parts[i]!.byteLength
  const out = new Uint8Array(total)
  let offset = start
  for (let i = 0; i < parts.length; i++) {
    const part = parts[i]!
    writeU32(out, offset, part.byteLength)
    out.set(part, offset + 4)
    offset += 4 + part.byteLength
  }
  return out
}

type SqlRequest = {
  access: Contracts.SqlAccess
  kind: Contracts.SqlKind
  operation: string
  statements: Contracts.Statement[]
}

const headBytesLength = 24

function readU64(bytes: Uint8Array, offset: number): number {
  return readU32(bytes, offset) + readU32(bytes, offset + 4) * 4294967296
}

function writeU64(bytes: Uint8Array, offset: number, value: number): void {
  if (!Number.isInteger(value) || value < 0 || value >= 18446744073709551616)
    throw new Error(
      'a gate shard returned a value that is not an unsigned 64-bit integer: ' + value,
    )
  const lo = value % 4294967296
  writeU32(bytes, offset, lo)
  writeU32(bytes, offset + 4, (value - lo) / 4294967296)
}

function readHead(bytes: Uint8Array, offset: number): Contracts.GateHead {
  return {
    epoch: readU64(bytes, offset),
    last: readU64(bytes, offset + 8),
    root: readU64(bytes, offset + 16),
  }
}

function writeHead(bytes: Uint8Array, offset: number, head: Contracts.GateHead): void {
  writeU64(bytes, offset, head.epoch)
  writeU64(bytes, offset + 8, head.last)
  writeU64(bytes, offset + 16, head.root)
}

function headBytes(head: Contracts.GateHead): Uint8Array {
  const out = new Uint8Array(headBytesLength)
  writeHead(out, 0, head)
  return out
}

function appendedBytes(appended: Contracts.GateAppended): Uint8Array {
  if (appended.status === 'uncertain') return Uint8Array.of(2)
  const out = new Uint8Array(1 + headBytesLength)
  out[0] = appended.status === 'committed' ? 0 : 1
  writeHead(out, 1, appended.head)
  return out
}

function liveBytes(live: Contracts.GateLive): Uint8Array {
  const out = prefixedAt(live.gates, headBytesLength)
  writeHead(out, 0, live.head)
  return out
}

function tipBytes(tip: Contracts.GateTip | null): Uint8Array {
  if (tip === null) return Uint8Array.of(0)
  const out = new Uint8Array(2 + headBytesLength + 8)
  out[0] = 1
  writeHead(out, 1, tip.head)
  if (tip.check !== null) {
    const check = BigInt(tip.check)
    if (check < 0n || check > 0xffffffffffffffffn)
      throw new Error('a gate shard returned a check that is not an unsigned 64-bit integer')
    out[1 + headBytesLength] = 1
    new DataView(out.buffer).setBigUint64(2 + headBytesLength, check, true)
  }
  return out
}

function decodeLive(frame: Uint8Array, decoder: TextDecoder): Contracts.LoggedEvent[] {
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength)
  const count = readU32(frame, 1)
  const events: Contracts.LoggedEvent[] = new Array(count)
  let at = 5
  for (let index = 0; index < count; index++) {
    const seq = view.getFloat64(at, true)
    const created_at = view.getFloat64(at + 8, true)
    const idLength = readU32(frame, at + 16)
    at += 20
    let request_id: string | null = null
    if (idLength !== 0xffffffff) {
      request_id = decoder.decode(frame.subarray(at, at + idLength))
      at += idLength
    }
    const length = readU32(frame, at)
    at += 4
    const event: unknown = JSON.parse(decoder.decode(frame.subarray(at, at + length)))
    at += length
    events[index] = { seq, request_id, created_at, event }
  }
  if (at !== frame.byteLength) throw new Error('a live event frame has trailing bytes')
  return events
}

const snapshotPrefixBytes = sharedEncoder.encode('\0nanocode-snapshot\0')

async function fallbackSnapshotRows(
  shard: Contracts.GateShard,
  sessionId: string,
): Promise<readonly Contracts.GateSnapshotRow[]> {
  const encoded = sharedEncoder.encode(sessionId)
  const digest = new Uint8Array(snapshotPrefixBytes.length + encoded.length)
  digest.set(snapshotPrefixBytes, 0)
  digest.set(encoded, snapshotPrefixBytes.length)
  const found = await shard.template(digest)
  return found === null ? [] : [{ body: found, key: new Uint8Array(0) }]
}

function prefixedSnapshotRows(rows: readonly Contracts.GateSnapshotRow[]): Uint8Array {
  const parts: Uint8Array[] = []
  for (const row of rows) {
    parts.push(row.key, row.body)
  }
  return prefixed(parts)
}

function cellPath(cwd: string, path: string): string {
  return path.startsWith('/') ? path : cwd.replace(/\/+$/, '') + '/' + path
}

const universal = new Set([
  'UTC',
  'Etc/UTC',
  'UCT',
  'Etc/UCT',
  'GMT',
  'Etc/GMT',
  'GMT0',
  'Etc/GMT0',
  'GMT+0',
  'Etc/GMT+0',
  'GMT-0',
  'Etc/GMT-0',
  'Greenwich',
  'Etc/Greenwich',
  'Universal',
  'Etc/Universal',
  'Zulu',
  'Etc/Zulu',
])
const calendars = new Map<string, Intl.DateTimeFormat>()

function calendarDate(timeZone: string): number {
  if (universal.has(timeZone)) {
    const now = new Date()
    return now.getUTCFullYear() * 10_000 + (now.getUTCMonth() + 1) * 100 + now.getUTCDate()
  }
  try {
    let format = calendars.get(timeZone)
    if (!format) {
      format = new Intl.DateTimeFormat('en-US', {
        timeZone,
        year: 'numeric',
        month: 'numeric',
        day: 'numeric',
      })
      calendars.set(timeZone, format)
    }
    const parts = Object.fromEntries(
      format.formatToParts(Date.now()).map((part) => [part.type, Number(part.value)]),
    )
    return parts.year * 10_000 + parts.month * 100 + parts.day
  } catch {
    return 0
  }
}

function shellQuote(text: string): string {
  return "'" + text.replace(/'/g, "'\\''") + "'"
}

const FILE_CHUNK = 600_000

async function shellBytes(
  workspace: Contracts.WorkspaceHost,
  command: string,
): Promise<{ bytes: Uint8Array; truncated: boolean }> {
  const result = await workspace.run(
    { command, cwd: '/', timeout_ms: null },
    new AbortController().signal,
  )
  if (result.exit_code !== 0)
    throw new Error(
      result.stderr.trim() || command.split(' ')[0] + ' exited with ' + result.exit_code,
    )
  return {
    bytes: Base64.decode(result.stdout.trim()),
    truncated: result.truncated,
  }
}

export async function readBytes(
  workspace: Contracts.WorkspaceHost,
  path: string,
): Promise<Uint8Array> {
  if (workspace.readBytes) return workspace.readBytes(path)
  const whole = await workspace.run(
    { command: 'base64 -w0 -- ' + shellQuote(path), cwd: '/', timeout_ms: null },
    new AbortController().signal,
  )
  if (whole.exit_code !== 0)
    throw new Error(whole.stderr.trim() || 'base64 exited with ' + whole.exit_code)
  if (!whole.truncated) return Base64.decode(whole.stdout.trim())
  const size = await workspace.run(
    { command: 'wc -c < ' + shellQuote(path), cwd: '/', timeout_ms: null },
    new AbortController().signal,
  )
  const total = parseInt(size.stdout, 10)
  const out = new Uint8Array(total)
  for (let offset = 0; offset < total; offset += FILE_CHUNK) {
    const chunk = await shellBytes(
      workspace,
      'tail -c +' +
        (offset + 1) +
        ' -- ' +
        shellQuote(path) +
        ' | head -c ' +
        FILE_CHUNK +
        ' | base64 -w0',
    )
    if (chunk.truncated) throw new Error('reading ' + path + ' was truncated')
    out.set(chunk.bytes, offset)
  }
  return out
}

export async function writeBytes(
  workspace: Contracts.WorkspaceHost,
  path: string,
  data: Uint8Array,
  append: boolean,
): Promise<void> {
  if (workspace.writeBytes) return workspace.writeBytes(path, data, append)
  const result = await workspace.run(
    {
      command:
        'mkdir -p -- "$(dirname -- ' +
        shellQuote(path) +
        ')" && base64 -d ' +
        (append ? '>>' : '>') +
        ' ' +
        shellQuote(path),
      cwd: '/',
      timeout_ms: null,
      stdin: Base64.encode(data),
    },
    new AbortController().signal,
  )
  if (result.exit_code !== 0)
    throw new Error(result.stderr.trim() || 'write exited with ' + result.exit_code)
}

function mergeProjectInstructions(
  config: Contracts.AgentConfiguration,
  project: string | undefined,
  host: string | undefined,
): Contracts.AgentConfiguration {
  const combined = [config.environment?.project_instructions ?? project, host]
    .filter((text): text is string => !!text?.trim())
    .join('\n\n')
  if (!combined || combined === config.environment?.project_instructions) return config
  return {
    ...config,
    environment: {
      ...(config.environment ?? { cwd: config.workspace }),
      project_instructions: combined,
    },
  }
}

export function sharedEngineFactory(module: WasmModule.Source): Contracts.EngineFactory {
  type Exports = {
    memory: WebAssembly.Memory
    allocate(length: number): number
    output_length(): number
    poll(): void
    complete_and_poll?(id: number, pointer: number, length: number): void
    complete_bytes_and_poll?(id: number, pointer: number, length: number): void
    resume(pointer: number, length: number): number
    activate(pointer: number, length: number): void
    deactivate(): void
  } & Record<Contracts.EngineCall, (id: number, pointer: number, length: number) => void>

  let active: {
    host: Contracts.EngineHost
    pusher: BodyPusher
    sql: ((statements: Uint8Array) => Uint8Array) | undefined
    reply: Uint8Array
  }

  let nextId = 0
  let stored = new Map<bigint, Uint8Array>()
  let cachedMem: Uint8Array<ArrayBuffer> = new Uint8Array(0)

  const mem = (): Uint8Array<ArrayBuffer> => {
    const buffer = wasm.memory.buffer
    if (cachedMem.buffer !== buffer) cachedMem = new Uint8Array(buffer)
    return cachedMem
  }

  function setObject(id: string) {
    const encoded = sharedEncoder.encode(id)
    const pointer = wasm.allocate(encoded.byteLength)
    mem().set(encoded, pointer)
    wasm.activate(pointer, encoded.byteLength)
  }

  const imports = engineHostImports(
    mem,
    () => active.pusher,
    () => stored,
    () => active.host,
  )
  const resumeImports = {
    sql: (pointer: number, length: number) => {
      if (!active.sql) throw new Error('the resume path reads SQL only while it renders')
      active.reply = active.sql(
        mem()
          .subarray(pointer, pointer + length)
          .slice(),
      )
      return active.reply.byteLength
    },
    sql_read: (pointer: number) => {
      mem().set(active.reply, pointer)
    },
  }

  let loading: Promise<WebAssembly.Instance> | WebAssembly.Instance | undefined
  let wasm: Exports
  let completeAndPoll: ((id: number, pointer: number, length: number) => void) | undefined
  let completeBytesAndPoll: ((id: number, pointer: number, length: number) => void) | undefined

  return async (
    _module: WebAssembly.Module,
    host: Contracts.EngineHost,
  ): Promise<Contracts.Engine> => {
    if (!wasm) {
      if (!loading) {
        const direct = WasmModule.peek(module)
        if (direct) {
          stored = moduleSnapshots(direct)
          const created = instantiateModule(direct, { host: imports, resume: resumeImports })
          loading =
            created instanceof Promise
              ? created.catch((error) => {
                  loading = undefined
                  throw error
                })
              : created
        } else {
          loading = WasmModule.resolve(module)
            .then((compiled) => {
              stored = moduleSnapshots(compiled)
              return instantiateModule(compiled, { host: imports, resume: resumeImports })
            })
            .catch((error) => {
              loading = undefined
              throw error
            })
        }
      }
      wasm = (await loading).exports as unknown as Exports
      cachedMem = new Uint8Array(wasm.memory.buffer)
      completeAndPoll =
        typeof wasm.complete_and_poll === 'function' ? wasm.complete_and_poll : undefined
      completeBytesAndPoll =
        typeof wasm.complete_bytes_and_poll === 'function'
          ? wasm.complete_bytes_and_poll
          : undefined
    }
    const pusher = createBodyPusher(mem)
    const objectId = String(nextId++)
    const engine: Contracts.Engine & { readonly externalMemoryBytes: number } = {
      close() {
        pusher.clear()
      },
      get externalMemoryBytes() {
        return pusher.externalMemoryBytes()
      },
      get memoryBytes() {
        return wasm.memory.buffer.byteLength
      },
      enter(call, id, length, fill) {
        active = { host, pusher, sql: undefined, reply: new Uint8Array(0) }
        setObject(objectId)
        if (call && fill) {
          const pointer = wasm.allocate(length)
          fill(mem().subarray(pointer, pointer + length))
          if (call === 'complete' && completeAndPoll) {
            completeAndPoll(id, pointer, length)
            return
          }
          if (call === 'complete_bytes' && completeBytesAndPoll) {
            completeBytesAndPoll(id, pointer, length)
            return
          }
          wasm[call](id, pointer, length)
        }
        wasm.poll()
      },
      resume(input, read) {
        active = { host, pusher, sql: read, reply: new Uint8Array(0) }
        setObject(objectId)
        try {
          const pointer = wasm.allocate(input.byteLength)
          mem().set(input, pointer)
          const at = wasm.resume(pointer, input.byteLength)
          const length = wasm.output_length()
          return mem()
            .subarray(at, at + length)
            .slice()
        } finally {
          active.sql = undefined
          active.reply = new Uint8Array(0)
        }
      },
    }
    return engine
  }
}
