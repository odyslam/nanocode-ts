export type ModelProvider = 'antigravity' | 'claude' | 'codex' | 'pi'

export type ToolProvider = 'claude' | 'codex'

export type WireProvider = 'antigravity' | 'claude' | 'codex'

export function isAnthropicModel(model: string | undefined): boolean {
  if (!model) return false
  const normalized = model.trim().toLowerCase()
  const base = normalized.slice(normalized.lastIndexOf('/') + 1)
  return (
    base.startsWith('claude') ||
    base.startsWith('opus') ||
    base.startsWith('sonnet') ||
    base.startsWith('haiku') ||
    base.startsWith('fable') ||
    base.startsWith('mythos')
  )
}

export function isOpenAiModel(model: string | undefined): boolean {
  if (!model) return false
  const normalized = model.trim().toLowerCase()
  const base = normalized.slice(normalized.lastIndexOf('/') + 1)
  return (
    base.startsWith('gpt-') ||
    base.startsWith('o1') ||
    base.startsWith('o3') ||
    base.startsWith('o4') ||
    base.startsWith('codex')
  )
}

export function wireProvider(provider: ModelProvider, model?: string | undefined): WireProvider {
  if (provider === 'antigravity') return 'antigravity'
  if (provider === 'claude') return isOpenAiModel(model) ? 'codex' : 'claude'
  if (provider === 'codex') return isAnthropicModel(model) ? 'claude' : 'codex'
  return !model || isAnthropicModel(model) ? 'claude' : 'codex'
}

export type GoogleAuth = 'antigravity' | 'api_key' | 'vertex' | 'vertex_express' | 'gateway'

export type GoogleOptions = { auth?: GoogleAuth; project?: string; location?: string }

export type Payer = 'deployment' | 'wallet' | 'plan'

export const payers: readonly Payer[] = ['deployment', 'wallet', 'plan']

export function sessionUuid(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16))
  let time = BigInt(Date.now())
  for (let index = 5; index >= 0; index--) {
    bytes[index] = Number(time & 255n)
    time >>= 8n
  }
  bytes[6] = (bytes[6] & 15) | 112
  bytes[8] = (bytes[8] & 63) | 128
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

export type HostTool = {
  name: string
  description: string
  parameters: Record<string, unknown>
  content?: boolean
  effect?: 'external' | 'idempotent' | 'none' | undefined
}

export type HandEnvironment = {
  platform?: string
  os_version?: string
  shell?: string
  git_repository?: boolean
  git_status?: string
}

export type HandPermission = 'granted' | 'prompt' | 'denied'

export type HandCapability = {
  name: string
  description: string
  tools?: string[]
  permission(): HandPermission | Promise<HandPermission>
  request?(reason: string): HandPermission | Promise<HandPermission>
}

export type Thinking = 'none' | 'low' | 'medium' | 'high' | 'xhigh' | 'max'

export type ServiceTier = 'standard' | 'priority' | 'fast' | 'ultrafast'

export type ClaudeOrchestration = 'code_mode' | 'direct'

export type CodexOrchestration = 'code_mode' | 'direct' | 'jobs'

export type Deadline = { at_ms: number; limit_ms: number }

export type Effort = 'low' | 'medium' | 'high' | 'xhigh' | 'max'

export type Escalate = {
  context_tokens?: number | undefined
  model: string
  tool_errors?: number | undefined
}

export type RefusalFallback = 'return_once' | 'session'

export type ReasoningMode = 'standard' | 'pro'

export type RuntimeSettings = { thinking?: Thinking; service_tier?: ServiceTier }

export type ProviderEndpoint = {
  endpoint: string
  subscription?: boolean
  gateway?: 'vercel' | 'workers_ai'
  cloudflare_account_id?: string
  max_tokens?: number
  instructions?: string
}

export type HandToolSelection = { include?: string[]; exclude?: string[] }

export type AgentEnvironment = {
  cwd?: string
  date?: string
  shell?: string
  timezone?: string
  project_instructions?: string
  git_status?: string
}

export type CyberAccessProgram = 'daybreak_blue' | 'daybreak_red' | 'standard'

export type CodexOptions = {
  compact_instructions?: boolean
  cyber_access_program?: CyberAccessProgram
  lean_tool_arguments?: boolean
  lenient_patches?: boolean
  max_output_tokens?: number
  min_wait_ms?: number
  single_verification?: boolean
  subscription_https?: boolean
  verification_requested?: boolean
}

export type AgentConfiguration = {
  scope: string
  provider?: ModelProvider
  google?: GoogleOptions
  model?: string
  thinking?: Thinking
  instructions?: string
  session_id: string
  subscription: boolean
  endpoint: string
  gateway?: 'vercel' | 'workers_ai'
  cloudflare_account_id?: string
  max_tokens?: number
  max_resident_subagents?: number
  max_concurrent_subagents?: number
  subagent_budgets?: boolean
  subagent_models?: readonly SubagentModel[]
  cell_interrupt_checks?: number
  cell_memory_bytes?: number
  cell_yield_ms?: number
  loop_guard?: boolean
  claude_hooks?: { before: boolean; lifecycle: readonly ClaudeLifecycleEvent['hook_event_name'][] }
  claude_orchestration?: ClaudeOrchestration
  codex_orchestration?: CodexOrchestration
  deadline?: Deadline
  refusal_fallback?: RefusalFallback
  async_tool_yield_ms?: number
  async_tools?: boolean
  brief_final?: boolean
  brief_finish?: boolean
  codesign?: boolean
  escalate?: Escalate
  fold_finish?: boolean
  finish_ambiguity?: boolean
  finish_check?: boolean
  finish_check_min_requests?: number
  finish_retries?: number
  headless?: boolean
  late_finish_check_ms?: number
  lean_cells?: boolean
  low_effort_rounds?: boolean
  persist_finish?: boolean
  omit_media_on_empty_cut?: boolean
  result_effort?: Effort
  service_tier?: ServiceTier
  skip_finish_check?: boolean
  stop_at_target?: boolean
  subagents?: boolean
  tool_result_tokens?: number
  yield_floor_ms?: number
  stall_nudge_ms?: number
  yield_share?: number
  remote_children?: boolean
  subagent_facts?: 'resume' | 'list'
  child_lineage?: unknown
  hedge?: { cap_percent?: number; floor_ms?: number; window?: number }
  providers?: Partial<Record<ToolProvider, ProviderEndpoint>>
  remote?: boolean
  code_mode?: boolean
  host_cells?: boolean
  executor?: string
  hands?: boolean
  attached_hands?: readonly { connection: string; hand: string }[]
  prompt_hand?: string
  event_coalesce_ms?: number
  live_deltas?: boolean
  stream_tool_input?: boolean
  log_query?: boolean
  auto_compact_window_tokens?: number
  codex_options?: CodexOptions
  environment?: AgentEnvironment
  tools?: HostTool[]
  web_search?: boolean | Partial<Record<ToolProvider, boolean>>
  workspace?: string
  workspace_tools?: WorkspaceTools | Partial<Record<ToolProvider, WorkspaceTools>>
  mcp_servers?: McpServer[]
  hand_tools?: Partial<Record<ToolProvider, HandToolSelection>>
}

export type SubagentModel = { harness: ModelProvider; model: string }

export type WorkspaceTools = 'all' | 'files' | 'none'

export type McpServer = {
  name: string
  url: string
  headers?: Record<string, string>
  bearer_token?: string
  tool_timeout_ms?: number
}

export type McpStore = {
  get(key: string): Promise<string | null | undefined>
  put(key: string, value: string, ttlMs: number): Promise<void>
}

export type ModelGateway = 'direct' | 'vercel' | 'workers_ai'

export type ModelEntry = {
  id: string
  name: string
  efforts: Thinking[]
  effort: Thinking
  priority: boolean
  service_tiers: ServiceTier[]
  reasoning_modes: ReasoningMode[]
  gateways: ModelGateway[]
  context_window_tokens: number
  auto_compact_token_limit: number | null
}

export type ModelCatalog = {
  loop_guard?: boolean
  harnesses: { id: ModelProvider; models: ModelEntry[] }[]
}

export const running: unique symbol = Symbol.for('nanocode.tool.running')

export const stoppedToolCall =
  'This tool call was stopped before it finished. Its outcome is unknown.'

export type ToolDelivery = {
  call_id: string
  content: unknown
  is_error?: boolean | undefined
}

export type ToolCallContext = {
  session_id: string
  call_id: string
  turn_id: string | null
  model: string
  instruction_revision: number | null
  origin: string | null
  subagent: Subagent | null
}

export type ClaudeLifecycleEvent =
  | { hook_event_name: 'PostCompact'; trigger: string; compact_summary: string }
  | { hook_event_name: 'PreCompact'; trigger: string; custom_instructions: string }
  | { hook_event_name: 'SessionEnd'; reason: string }
  | { hook_event_name: 'SessionStart'; source: string }
  | { hook_event_name: 'Stop'; stop_hook_active: boolean; last_assistant_message: string }
  | { hook_event_name: 'StopFailure'; error: string; error_details: string }
  | { hook_event_name: 'SubagentStart'; agent_id: string; agent_type: string }
  | {
      hook_event_name: 'SubagentStop'
      agent_id: string
      agent_type: string
      stop_hook_active: boolean
      last_assistant_message: string
    }
  | { hook_event_name: 'UserPromptSubmit'; prompt: string }

export type ClaudeLifecycleInvocation = ClaudeLifecycleEvent & {
  event_id: string
  instruction_revision: number | null
  model: string
  session_id: string
  turn_id: string
}

export type ClaudeLifecycleCall = {
  invocation: ClaudeLifecycleInvocation
  root_session_id: string
}

export type ClaudeLifecycleOutcome = {
  additional_context: readonly string[]
  decision: 'Continue' | { Block: string } | { Stop: string }
  diagnostics: readonly string[]
}

export type ClaudeBeforeTool = {
  context: ToolCallContext
  input: unknown
  name: string
  root_session_id: string
}

export type ClaudeToolDecision =
  | { decision: 'allow' }
  | { decision: 'deny'; reason: string }
  | { decision: 'update_input'; input: unknown }

export type ClaudeHooks = {
  before?(call: ClaudeBeforeTool, signal: AbortSignal): Promise<ClaudeToolDecision>
  lifecycle?: {
    call(call: ClaudeLifecycleCall, signal: AbortSignal): Promise<ClaudeLifecycleOutcome>
    events: readonly ClaudeLifecycleEvent['hook_event_name'][]
  }
}

export type Subagent = {
  id: number
  parent: number | null
  tree: number
  lineage: number[]
  budgets: { id: number; usd: number }[]
}

export type AgentStatus =
  | { state: 'pending' | 'running' | 'interrupted' | 'closing' | 'closed' }
  | { state: 'completed'; output: unknown }
  | { state: 'failed'; error: string }

export type AgentSummary = {
  agent_id: number
  role: string
  task: string
  parent_agent_id: number | null
  status: AgentStatus
  model?: string | { backend: string; model: string }
  thinking?: Thinking
  reasoning_mode: 'standard' | 'pro'
  budget_usd?: number
  last_output?: unknown
  completion_revision?: number
  usage?: AgentUsage
}

export type AgentDirectoryEntry = AgentSummary & {
  can_manage: boolean
  can_message: boolean
  resuming?: boolean
}

export type AgentDirectoryPage = {
  agents: AgentDirectoryEntry[]
  next_after_agent_id: number | null
}

export type MessagePriority = 'deferred' | 'urgent'

export type MessageReceipt = {
  disposition: 'queued' | 'started' | 'steered'
  from: { kind: 'user' }
  message_id: number
  thread_id: number
  to_agent_id: number
}

export type AgentUsage = {
  cache_write_input_tokens: number
  cached_input_tokens: number
  completed_turns: number
  cost_usd?: number
  estimated_cost_turns?: number
  hedge_input_tokens?: number
  input_tokens: number
  output_tokens: number
  reasoning_output_tokens: number
  unpriced_turns?: number
}

export type CostStatus =
  | 'estimated_from_usage'
  | 'other'
  | 'reported_by_provider'
  | 'unpriced'
  | 'usage_not_reported'

export type EstimatedUsdCost = {
  cache_write_input_usd: string
  cached_input_usd: string
  input_usd: string
  output_usd: string
  service_tier: ServiceTier
  usd: string
}

export type SideAnswer = { text: string; usage: TurnUsage | null }

export type TurnReport = Record<string, unknown> & {
  cost_usd?: number | null
  ok?:
    | false
    | {
        message?: string
        model?: string
        session_id?: string
        usage?: TurnReportUsage | null
      }
  request_id: string
  status: string
}

export type TurnReportUsage = Omit<TurnUsage, 'cost_status' | 'estimated_cost'> &
  Partial<Pick<TurnUsage, 'cost_status' | 'estimated_cost'>>

export type TurnUsage = {
  cache_write_input_tokens: number
  cached_input_tokens: number
  cost_status: CostStatus
  estimated_cost: EstimatedUsdCost | null
  hedge_input_tokens?: number
  input_tokens: number
  output_tokens: number
  reasoning_output_tokens: number
  total_tokens: number
}

export class HostFailureError extends Error {
  readonly kind: string
  readonly permanent: boolean

  override name = 'Contracts.HostFailureError'

  constructor(message: string, kind: string, permanent: boolean) {
    super(message)
    this.kind = kind
    this.permanent = permanent
  }
}

export class RemoteRefusalError extends Error {
  override name = 'Contracts.RemoteRefusalError'
}

export type TurnView = {
  report: TurnReport
  first_seq: number
  last_seq: number | null
  cancel_requested: boolean
  metadata: unknown
}

export type PromptFile = { file_data: string; filename?: string }

export type Submitted =
  | { submitted: 'accepted' | 'existing' | 'conflict'; turn: TurnView }
  | { submitted: 'too_large'; bytes: number; limit: number }

export type Replaced =
  | { replaced: 'applied' | 'already_applied' | 'not_queued' | 'conflict' }
  | { replaced: 'too_large'; bytes: number; limit: number }

export type LoggedEvent = {
  seq: number
  request_id: string | null
  created_at: number
  event: unknown
}

export type LogPage = { events: LoggedEvent[]; next_cursor: number; has_more: boolean }

export type HostEvent = { source: string; [field: string]: unknown }

export type Driven = {
  idle?: boolean
  busy?: boolean
  waiting?: boolean
  retry?: boolean
  request_id?: string
  resumed?: string
  finished?: TurnView
}

export type Compacted = { compacted: true } | { busy: true }

export type Snapshotted = { snapshot: boolean } | { busy: true }

export type BranchPoint = 'latest' | { through: string } | { before: string }

export type BranchBoundary = { source_session_id: string; through_turn?: string }

export type SessionRecord = Record<string, unknown> & {
  session_id: string
  branch?: BranchBoundary
}

export type BranchExport = {
  record: SessionRecord
  boundary: BranchBoundary
  checkpoint: string | null
  inherited: string
  turns: number
  preview: string | null
}

export type BranchCursor = { entry: number; offset: number }

export type BranchPage = {
  cursor: BranchCursor
  next: BranchCursor | null
  records: { key: string; value: string }[]
}

export type BranchSummary = { record: SessionRecord; preview: string | null }

export const recentModelLimit = 64

export type ModelTiming = {
  dispatch_id: number
  origin?: string
  provider?: string | null
  transport?: 'websocket'
  started_ms: number
  headers_ms?: number
  first_byte_ms?: number
  last_byte_ms?: number
  body_read_wait_ms: number
  body_reads: number
  bytes: number
  max_chunk_gap_ms: number
  sends?: number
  duration_ms?: number
  status?: number
  outcome?: 'eof' | 'closed' | 'cancelled' | 'failed'
  diagnostic?: unknown
}

export type RuntimeTiming = ModelTiming & { runtime_id: string }

export type SqlValue = string | number | null | ArrayBuffer

export type Statement = [string, ...SqlValue[]]

export type SqlKind = 'store' | 'log'

export type SqlAccess = 'read' | 'write' | 'schema'

/**
 * Which Board.pool wakes a write reaches: none, or every pool but from (the writing pool's own
 * wake). Boards pass it to transaction for calls a pool makes through its wake's own.
 */
export type SqlReach = { readonly reach: 'none' | 'others'; readonly from?: unknown }

export type SqlHost = {
  readonly dialect?: 'sqlite' | 'postgres'
  readonly sole_writer?: boolean
  readonly sync_reads?: boolean
  readonly value_limit?: number
  transaction(
    kind: SqlKind,
    operation: string,
    statements: Statement[],
    access?: SqlAccess,
    reach?: SqlReach,
  ): SqlValue[][][] | Promise<SqlValue[][][]>
}

export type MessageSocket = {
  binaryType?: string
  send(message: string | Uint8Array<ArrayBuffer> | ArrayBuffer): void
  close(code?: number, reason?: string): void
  addEventListener(type: 'message' | 'close' | 'error', listener: (event: any) => void): void
}

export type SocketHandshake = {
  status: number
  headers: Iterable<[string, string]>
  socket?: MessageSocket
  idle_ms?: number
  text(): Promise<string>
}

export type SpareSocket = {
  request: {
    provider: ToolProvider
    headers: [string, string][]
    origin: string | null
    subagent: Subagent | null
  }
  socket: MessageSocket
  status: number
  headers: [string, string][]
  idle_ms?: number
}

export type RemoteRequest = {
  op: string
  connection?: string | null
  frames?: string[]
  durable?: boolean
  dispatches?: boolean
  origins?: { index: number; origin: string | null; subagent?: Subagent | null }[]
  refused?: number[]
  reason?: string
}

export type ShellRun = { command: string; cwd: string; timeout_ms: number | null; stdin?: string }

export type ShellOutput = { stdout: string; stderr: string; exit_code: number; truncated: boolean }

export type WorkspaceHost = {
  instructions?: string
  read(path: string): Promise<string | null>
  write(path: string, contents: string): Promise<void>
  readBytes?(path: string): Promise<Uint8Array>
  writeBytes?(path: string, data: Uint8Array, append: boolean): Promise<void>
  remove(path: string): Promise<void>
  run(request: ShellRun, signal: AbortSignal): Promise<ShellOutput>
  wasm?(request: unknown, signal: AbortSignal): Promise<unknown>
}

export type LogPageOptions = { request_id?: string; max_bytes?: number }

export type BlobHost = {
  threshold?: number
  put(key: string, bytes: Uint8Array): void | Promise<void>
  get(key: string): Uint8Array | null | Promise<Uint8Array | null>
}

export type EngineHost = {
  dispatch(id: number, request: Uint8Array, body?: Uint8Array | ReadableStream<Uint8Array>): void
  cancel(id: number): void
  reply(id: number, bytes: Uint8Array): void
  panicked(bytes: Uint8Array): void
  rowRead?(key: Uint8Array, length: number): Uint8Array | null
  sqlSync?(request: Uint8Array, body: Uint8Array): Uint8Array | null
  wakeSync?(): void
  httpCloseSync?(bodyId: number): void
  httpReadSync?(bodyId: number): Uint8Array | null | undefined
}

export type EngineCall = 'command' | 'complete' | 'complete_bytes'

export type Engine = {
  readonly memoryBytes: number
  enter(
    call: EngineCall | null,
    id: number,
    length: number,
    fill: ((target: Uint8Array) => void) | null,
  ): void
  close?(): void
  resume?(input: Uint8Array, sql: (statements: Uint8Array) => Uint8Array): Uint8Array
  wire?: {
    createDecoder(maxFrameBytes: number): { decode(bytes: Uint8Array): string[]; dispose?(): void }
    createEncoder(): {
      encodeBatch(frames: readonly string[]): Uint8Array<ArrayBuffer>
      encodeOne(frame: string): Uint8Array<ArrayBuffer>
      dispose?(): void
    }
  }
}

export type EngineFactory = (module: WebAssembly.Module, host: EngineHost) => Promise<Engine>

export type GateAppend = {
  chunks: Uint8Array
  compaction: boolean
  epoch: number
  gate: Uint8Array
  head: GateHead
  seq: number
  session: GateSession
}

export type GateAppended =
  | { head: GateHead; status: 'committed' | 'fenced' }
  | { error: string; status: 'uncertain' }

export type GateChunkKey = { hash: Uint8Array; ord: number; seq: number }

export type GateChunks = { keys: readonly GateChunkKey[]; session: GateSession }

export type GateFlushed = {
  bytes: number
  frames: number
  rows: number
  spilled: number
  tips: number
}

export type GateHead = { epoch: number; last: number; root: number }

export type GateLive = { gates: readonly Uint8Array[]; head: GateHead }

export type GateLiveAfter = { after: number; session: GateSession; until?: number | undefined }

export type GateSession = { id: string; key: bigint }

export type GateShard = {
  append(request: GateAppend): Promise<GateAppended>
  chunks(request: GateChunks): readonly Uint8Array[] | Promise<readonly Uint8Array[]>
  claim(session: GateSession): GateHead | Promise<GateHead>
  live(session: GateSession): GateLive | Promise<GateLive>
  liveAfter?(request: GateLiveAfter): GateLive | Promise<GateLive>
  putSnapshotRows?(request: GatePutSnapshotRows): boolean | Promise<boolean>
  putTemplate(request: GateTemplate): void | Promise<void>
  snapshotRows?(
    session: GateSession,
  ): readonly GateSnapshotRow[] | Promise<readonly GateSnapshotRow[]>
  snapshotRowsPage?(
    request: GateSnapshotRowsPage,
  ): GateSnapshotRowsPageResult | Promise<GateSnapshotRowsPageResult>
  stageSnapshotRows?(request: GateStageSnapshotRows): boolean | Promise<boolean>
  template(digest: Uint8Array): Uint8Array | null | Promise<Uint8Array | null>
  tip(session: GateSession): GateTip | null | Promise<GateTip | null>
}

export type GateSnapshotRow = { body: Uint8Array; key: Uint8Array }

export type GateSnapshotRowsPage = {
  after?: Uint8Array | undefined
  maxBytes?: number | undefined
  session: GateSession
}

export type GateSnapshotRowsPageResult = {
  done: boolean
  rows: readonly GateSnapshotRow[]
}

export type GateStageSnapshotRows = {
  cleared?: boolean | undefined
  epoch?: number | undefined
  rows: readonly GateSnapshotRow[]
  session: GateSession
}

export type GatePutSnapshotRows = {
  cleared: boolean
  dropped: readonly Uint8Array[]
  epoch?: number | undefined
  head: Uint8Array
  rows: readonly GateSnapshotRow[]
  session: GateSession
}

export type GateShardHost = {
  namespace: { getByName(name: string): GateShard }
  shards: number
}

export type GateTemplate = { body: Uint8Array; digest: Uint8Array }

export type GateTip = { check: bigint | null; head: GateHead }

export type QueuedTurn = { hand: string | null; prompt: string; request_id: string }

export type HostOptions = {
  blobs?: BlobHost
  engine?: EngineFactory
  gate_shard?: GateShardHost
  http_stream_idle_ms?: number
  log_at_risk?: number
  log_model_boundaries?: boolean
  log_restarts?: number
  log_retained_turns?: number
  memory_budget?: number
  project_instructions_cache_ms?: number
  recycle_wasm_bytes?: number
  live?(events: LoggedEvent[]): void
  published?(events: LoggedEvent[], bytes: number[]): void
  reads?: readonly string[] | 'all'
  resume?: boolean
  read_module?:
    | WebAssembly.Module
    | Promise<WebAssembly.Module>
    | (() => Promise<WebAssembly.Module>)
  resume_module?:
    | WebAssembly.Module
    | Promise<WebAssembly.Module>
    | (() => Promise<WebAssembly.Module>)
  wake?(): void
}

export type ChildOpen = {
  session_id: string
  lineage: unknown
  model: string
  thinking: Thinking
  restored: boolean
  origin: string | null
  tools: HostTool[]
}

export type ChildTurn = {
  status: 'completed' | 'cancelled' | 'failed'
  final_message?: string
  turn_id?: string | null
  detail?: string
  usage?: unknown
}

export type ChildStart = ChildTurn | { status: 'running' }

export type ChildHost = {
  cancel(session_id: string, request_id: string | null): Promise<void>
  close(session_id: string): Promise<void>
  open(child: ChildOpen): Promise<void>
  pending(
    session_id: string,
  ): Promise<{ request_id: string; prompt: string; instruction_revision: number | null } | null>
  run(
    session_id: string,
    request_id: string,
    prompt: string,
    instruction_revision: number | null,
  ): Promise<ChildStart>
  steer(
    session_id: string,
    request_id: string,
    id: string | null,
    prompt: string,
    instruction_revision: number | null,
  ): Promise<boolean>
  wait(session_id: string, request_id: string): Promise<ChildTurn>
}

export type GuardEvent =
  | { event: 'turn_start' }
  | { event: 'resume' }
  | { event: 'before_tool'; call_id: string; name: string; input: string }
  | { event: 'turn_stop'; message: string }

export type GuardInvocation = {
  session_id: string
  root_session_id: string
  turn_id: string
  event: GuardEvent
}

export type GuardDecision =
  | { decision: 'continue'; context: readonly string[] }
  | { decision: 'block'; reason: string }

export type LoopGuard = (invocation: GuardInvocation, signal: AbortSignal) => Promise<GuardDecision>

export type RuntimeOptions = {
  loopGuard?: LoopGuard
  claudeHooks?: ClaudeHooks
  instructions?: string
  children?: ChildHost
  childSubagent?(session_id: string): Promise<Subagent | null>
  childTool?(name: string, input: unknown, context: unknown, signal: AbortSignal): Promise<unknown>
  dispatch(
    request: {
      provider: ModelProvider | null
      endpoint: string
      method: string
      headers: [string, string][]
      body: Uint8Array | ReadableStream<Uint8Array>
      length: number
      origin: string | null
      subagent: Subagent | null
    },
    signal: AbortSignal,
    timing: RuntimeTiming,
  ): Promise<Response>
  finishing?(request_id: string): Record<string, unknown> | Promise<Record<string, unknown>>
  sleep?(milliseconds: number, signal: AbortSignal): Promise<void>
  socket?: {
    open(
      request: {
        provider: ToolProvider
        headers: [string, string][]
        origin: string | null
        subagent: Subagent | null
      },
      signal: AbortSignal,
      timing: RuntimeTiming,
    ): Promise<SocketHandshake>
    admit(origin: string | null, subagent: Subagent | null): Promise<void>
    release?(spare: SpareSocket): void
  }
  tools?: {
    call(
      name: string,
      input: unknown,
      signal: AbortSignal,
      context: ToolCallContext,
    ): Promise<unknown>
    recover?(name: string, signal: AbortSignal, context: ToolCallContext): Promise<unknown>
  }
  workspace?: WorkspaceHost
  fetch?(input: string, init: RequestInit, subagent: Subagent | null): Promise<Response>
  cells?: {
    cancel(id: number): void
    execute(request: { op: string } & Record<string, unknown>, id: number): Promise<unknown>
  }
  mcp?: {
    cacheMs?: number
    failureMs?: number
    staleMs?: number
    store?: McpStore
    waitUntil?(promise: Promise<unknown>): void
  }
  remote?: {
    failed?(): boolean
    execute(request: RemoteRequest, id: number): Promise<unknown>
    cancel(id: number): void
    dispose(): Promise<void>
  }
}
