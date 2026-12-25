use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::Arc,
    time::Duration,
};

use nanocode::{Tool, tool_contract::ToolReceipt};
use nanocode_code_mode::{
    ToolContext, ToolDefinition, ToolOutput, ToolOutputBody, ToolOutputContent,
    code_mode::{
        CELL_JOURNAL_VERSION, CellJournalHeader, CellJournalSink, CellJournalUpdate, CellJournals,
        JournaledCall, JournaledCallState,
    },
    code_mode_description::normalize_identifier,
    code_mode_spec::{COMPLETED_STATUS, DEFAULT_YIELD, RUNNING_STATUS},
    embedded::{
        COPY_HOST_TOOL, CodeModeCell, CodeModeExecution, CodeModeHost, CodeModeHostError,
        CodeModeNotification, CodeModeObserver, CodeModeUpdate, EmbeddedToolMode, HandCalls,
        HostFuture, NestedToolCall, OwnedToolContext, declares_hand, host_owned_name,
        nested_tool_input, take_hand, tool_not_available,
    },
    remote::{HandDescription, parse_copy_request},
};
use nanocode_platform::Instant;
use nanocode_sync::{
    Atom,
    future::{Either, select},
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    oneshot,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::bridge::{call, spawn};

const UNKNOWN_OUTCOME: &str = "This nested call was running when its cell moved to another host; its outcome is unknown. Do not assume it did not run or automatically repeat it.";
const UNRECORDED_CODE: &str = "CELL_UNRECORDED";

thread_local! {
    static LIVE: RefCell<HashMap<u64, Live>> = RefCell::new(HashMap::new());
    static NEXT: Cell<u64> = const { Cell::new(0) };
}

type Hands = (Arc<str>, Arc<dyn HandCalls>);

#[derive(Default)]
pub struct HostCells {
    adopted: Atom<HashMap<String, Vec<Arc<dyn Tool>>>>,
    hands: Atom<Option<Hands>>,
    sink: Option<Arc<dyn CellJournalSink>>,
}

impl HostCells {
    fn with_sink(sink: Option<Arc<dyn CellJournalSink>>) -> Self {
        Self {
            adopted: Atom::new(HashMap::new()),
            hands: Atom::new(None),
            sink,
        }
    }

    async fn load_unfinished(
        &self,
        session_id: &str,
        call_id: &str,
    ) -> Result<Option<(u64, String, Vec<JournaledCall>)>, CodeModeHostError> {
        let Some(sink) = &self.sink else {
            return Ok(None);
        };
        let journals = sink
            .load(session_id)
            .await
            .map_err(CodeModeHostError::new)?;
        Ok(journals
            .into_iter()
            .find(|entry| {
                !entry.finished && !entry.calls.is_empty() && entry.origin_call_id == call_id
            })
            .map(|entry| (entry.cell_id, entry.script, entry.calls)))
    }
}

struct Live {
    journal: Option<Arc<JournalTracker>>,
    origin: String,
    receipts: Vec<Arc<dyn ToolReceipt>>,
    receiver: Option<UnboundedReceiver<Update>>,
    session: String,
    truncated: bool,
}

enum JournalOp {
    Finish {
        reply: oneshot::Sender<Result<(), String>>,
    },
    SaveCall {
        call: Arc<JournaledCall>,
        reply: oneshot::Sender<Result<(), String>>,
    },
}

struct JournalTracker {
    replay: RefCell<HashMap<u64, JournaledCall>>,
    sender: UnboundedSender<JournalOp>,
}

impl JournalTracker {
    fn start(
        sink: Arc<dyn CellJournalSink>,
        session_id: String,
        cell_id: u64,
        origin_call_id: String,
        script: String,
        tools: Arc<[Value]>,
        replay_calls: Vec<JournaledCall>,
    ) -> Arc<Self> {
        let mut replay = HashMap::new();
        let initial_calls: Vec<Arc<JournaledCall>> = replay_calls
            .into_iter()
            .map(|entry| {
                replay.insert(entry.id, entry.clone());
                Arc::new(entry)
            })
            .collect();
        let was_replayed = !initial_calls.is_empty();
        let (sender, mut receiver) = unbounded_channel::<JournalOp>();
        spawn(async move {
            let mut seq = 0u64;
            let mut header_saved = false;
            let mut initial = Some(initial_calls);
            let header_data = CellJournalHeader {
                max_output_tokens: None,
                origin_call_id,
                prelude: false,
                script,
                started_at_ms: None,
                stored: BTreeMap::new(),
                tools,
                version: CELL_JOURNAL_VERSION,
                yield_time_ms: millis(DEFAULT_YIELD),
            };
            while let Some(op) = receiver.recv().await {
                match op {
                    JournalOp::SaveCall { call, reply } => {
                        let header = (!header_saved).then(|| header_data.clone());
                        let mut calls = if header.is_some() {
                            initial.take().unwrap_or_default()
                        } else {
                            Vec::new()
                        };
                        calls.push(call);
                        let update = CellJournalUpdate {
                            calls,
                            cell_id,
                            content_returned: 0,
                            entries: Vec::new(),
                            entries_from: 0,
                            finished: false,
                            header,
                            observer_call_id: None,
                            observer_since_ms: None,
                            observer_yield_ms: None,
                            seq,
                            session_id: session_id.clone(),
                        };
                        let result = sink.save(update).await;
                        if result.is_ok() {
                            header_saved = true;
                            seq = seq.saturating_add(1);
                        }
                        let _ = reply.send(result);
                    }
                    JournalOp::Finish { reply } => {
                        if !header_saved && !was_replayed {
                            let _ = reply.send(Ok(()));
                            continue;
                        }
                        let header = (!header_saved).then(|| header_data.clone());
                        let calls = if header.is_some() {
                            initial.take().unwrap_or_default()
                        } else {
                            Vec::new()
                        };
                        let update = CellJournalUpdate {
                            calls,
                            cell_id,
                            content_returned: 0,
                            entries: Vec::new(),
                            entries_from: 0,
                            finished: true,
                            header,
                            observer_call_id: None,
                            observer_since_ms: None,
                            observer_yield_ms: None,
                            seq,
                            session_id: session_id.clone(),
                        };
                        let result = sink.save(update).await;
                        if result.is_ok() {
                            seq = seq.saturating_add(1);
                        }
                        let _ = reply.send(result);
                    }
                }
            }
        });
        Arc::new(Self {
            replay: RefCell::new(replay),
            sender,
        })
    }

    fn take_replay(&self, id: u64, name: &str, input: &Value) -> Option<JournaledCall> {
        let mut replay = self.replay.borrow_mut();
        let matches = replay
            .get(&id)
            .is_some_and(|saved| saved.name == name && &saved.input == input);
        matches.then(|| replay.remove(&id)).flatten()
    }

    async fn save_call(&self, call: JournaledCall) -> Result<(), String> {
        let (reply, waiter) = oneshot::channel();
        self.sender
            .send(JournalOp::SaveCall {
                call: Arc::new(call),
                reply,
            })
            .map_err(|_| "cell journal closed".to_owned())?;
        waiter
            .await
            .map_err(|_| "cell journal dropped".to_owned())?
    }

    async fn finish(&self) {
        let (reply, waiter) = oneshot::channel();
        if self.sender.send(JournalOp::Finish { reply }).is_ok() {
            let _ = waiter.await;
        }
    }
}

enum Update {
    Completed(NestedToolCall),
    Started {
        call_id: String,
        input: Value,
        name: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Completed,
    Failed,
    Running,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {
    content: Vec<ToolOutputContent>,
    notifications: Vec<String>,
    status: Status,
    truncated: bool,
    wall_ms: f64,
}

struct Toolset {
    hands: Option<Hands>,
    tools: Vec<(Arc<dyn Tool>, ToolDefinition)>,
}

struct Dispatch {
    cell: u64,
    context: Arc<OwnedToolContext>,
    host: bool,
    id: u64,
    input: Value,
    journal: Option<Arc<JournalTracker>>,
    name: String,
    started: Instant,
    tools: Arc<Toolset>,
    updates: UnboundedSender<Update>,
}

#[cfg(feature = "local-cells")]
pub fn select_host(
    workspace: Option<&str>,
    journals: Option<CellJournals>,
    sink: Option<Arc<dyn CellJournalSink>>,
    host: bool,
) -> Arc<dyn CodeModeHost> {
    match (host, journals) {
        (true, _) => Arc::new(HostCells::with_sink(sink)),
        (false, Some(journals)) => Arc::new(super::cells::host(workspace).journals(journals)),
        (false, None) => Arc::new(super::cells::host(workspace)),
    }
}

#[cfg(not(feature = "local-cells"))]
pub fn select_host(
    _workspace: Option<&str>,
    _journals: Option<CellJournals>,
    sink: Option<Arc<dyn CellJournalSink>>,
    _host: bool,
) -> Arc<dyn CodeModeHost> {
    Arc::new(HostCells::with_sink(sink))
}

pub fn globals(shell: bool, aliases: &[&str]) -> String {
    let mut text = String::from(
        "Cells on this host also have these globals, beyond the ones above: `fetch(url, init?)` makes an HTTP request from this host, which may pay for it, with `Request`, `Response` and `Headers`; `URL`, `URLSearchParams`, `TextEncoder`, `TextDecoder`, `Blob`, `File`, `FormData`, web streams, `Buffer`, `crypto`, `structuredClone`, `AbortController`, `AbortSignal`, `Event`, `CustomEvent`, `EventTarget`, `Intl`, `process`, `setInterval`, `clearInterval`, `setImmediate` and `clearImmediate`; `require` throws, since cells cannot load modules.",
    );
    if shell {
        text.push_str(" `bash` runs a script in this session's simulated shell over its files, as a tagged template such as ``bash`ls ${dir}` `` or `bash(command, { cwd, stdin, env, timeout })`, and resolves to `{ stdout, stderr, exitCode }`; `bash.readFile(path, encoding?)`, `bash.writeFile(path, content)` and `bash.appendFile(path, content)` reach the same files, and `WebAssembly` is the standard JavaScript API, whose exports return their results directly and whose `compile`, `instantiate` and `Module` also take WebAssembly text (WAT) or a `.wasm` path in place of bytes; the `wasm` object's `run(module, args)` runs a WASI command and `invoke(module, name, ...args)` calls one export.");
    }
    if !aliases.is_empty() {
        let quoted = aliases
            .iter()
            .map(|name| format!("`{name}`"))
            .collect::<Vec<_>>();
        let names = match quoted.split_last() {
            Some((last, rest)) if !rest.is_empty() => format!("{} and {last}", rest.join(", ")),
            _ => quoted.concat(),
        };
        let verb = match quoted.len() {
            1 => "is a global",
            _ => "are globals",
        };
        text.push_str(&format!(
            " {names} {verb} too, calling the nested tool of that name"
        ));
        if aliases.contains(&"exec_command") {
            text.push_str("; `exec_command` also takes a bare command string, with its other fields as a second argument, or `{ command }`");
        }
        if aliases.contains(&"apply_patch") {
            text.push_str("; `apply_patch` also takes the patch text or `{ patch }`");
        }
        text.push('.');
    }
    text
}

fn failure(error: &Value) -> String {
    error
        .get("detail")
        .and_then(Value::as_str)
        .map_or_else(|| error.to_string(), str::to_owned)
}

fn host_error(error: &Value) -> CodeModeHostError {
    CodeModeHostError::new(failure(error))
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn unknown_outcome_output() -> ToolOutput {
    ToolOutput::error(UNKNOWN_OUTCOME).with_structured_result(json!({
        "error": UNKNOWN_OUTCOME,
        "isError": true,
        "outcome": "unknown",
        "retryable": false,
    }))
}

impl Toolset {
    fn new(tools: Vec<Arc<dyn Tool>>, hands: Option<Hands>) -> Self {
        Self {
            hands,
            tools: tools
                .into_iter()
                .map(|tool| {
                    let definition = tool.definition();
                    (tool, definition)
                })
                .filter(|(_, definition)| !host_owned_name(definition.name()))
                .collect(),
        }
    }

    fn metadata(&self) -> Vec<Value> {
        self.tools
            .iter()
            .filter_map(|(_, definition)| {
                let kind = match definition {
                    ToolDefinition::Function { .. } | ToolDefinition::ToolSearch { .. } => {
                        "function"
                    }
                    ToolDefinition::Custom { .. } => "freeform",
                    ToolDefinition::Namespace { .. } | ToolDefinition::WebSearch { .. } => {
                        return None;
                    }
                };
                Some(json!({
                    "description": definition.description(),
                    "kind": kind,
                    "name": normalize_identifier(definition.name()),
                    "tool_name": definition.name(),
                }))
            })
            .collect()
    }

    fn find(&self, name: &str) -> Option<&(Arc<dyn Tool>, ToolDefinition)> {
        self.tools
            .iter()
            .find(|(_, definition)| definition.name() == name)
    }

    async fn nested(&self, name: &str, input: Value, context: ToolContext<'_>) -> ToolOutput {
        let found = self.find(name);
        let Some((here, hands)) = &self.hands else {
            return run(found, name, input, context).await;
        };
        let declared = found.is_some_and(|(_, definition)| declares_hand(definition));
        match take_hand(declared, hands.auto(name), input) {
            Err(_) if found.is_none() => tool_not_available(name),
            Err(output) => output,
            Ok((input, Some(hand))) if hand != here.as_ref() && !hands.here(&hand) => {
                hands.call(&hand, name, input, context).await
            }
            Ok((input, _)) => run(found, name, input, context).await,
        }
    }

    async fn recover_nested(
        &self,
        name: &str,
        input: Value,
        context: ToolContext<'_>,
    ) -> Option<ToolOutput> {
        let found = self.find(name);
        let Some((here, hands)) = &self.hands else {
            let (tool, definition) = found?;
            let parsed = nested_tool_input(definition, name, input).ok()?;
            return tool.recover(parsed, context)?.await;
        };
        let declared = found.is_some_and(|(_, definition)| declares_hand(definition));
        match take_hand(declared, hands.auto(name), input) {
            Ok((_, Some(hand))) if hand != here.as_ref() && !hands.here(&hand) => {
                hands.recover(&hand, context).await
            }
            Ok((input, _)) => {
                let (tool, definition) = found?;
                let parsed = nested_tool_input(definition, name, input).ok()?;
                tool.recover(parsed, context)?.await
            }
            Err(_) => None,
        }
    }

    async fn host(&self, name: &str, input: Value, context: ToolContext<'_>) -> ToolOutput {
        if name != COPY_HOST_TOOL {
            return self.nested(name, input, context).await;
        }
        let Some((here, hands)) = &self.hands else {
            return ToolOutput::error("cross-hand copy is not available in this host");
        };
        match parse_copy_request(input) {
            Err(error) => ToolOutput::error(error.to_string()),
            Ok(request) => {
                hands
                    .copy(
                        request.from_hand.as_deref().or(Some(here.as_ref())),
                        &request.from_path,
                        request.to_hand.as_deref().or(Some(here.as_ref())),
                        &request.to_path,
                        context,
                    )
                    .await
            }
        }
    }
}

async fn run(
    found: Option<&(Arc<dyn Tool>, ToolDefinition)>,
    name: &str,
    input: Value,
    context: ToolContext<'_>,
) -> ToolOutput {
    let Some((tool, definition)) = found else {
        return tool_not_available(name);
    };
    match nested_tool_input(definition, name, input) {
        Err(output) => output,
        Ok(input) => tool
            .execute(input, context)
            .await
            .unwrap_or_else(|error| ToolOutput::error(error.to_string())),
    }
}

async fn drive(
    cell: u64,
    tools: Arc<Toolset>,
    context: Arc<OwnedToolContext>,
    journal: Option<Arc<JournalTracker>>,
    updates: UnboundedSender<Update>,
) {
    let started = nanocode_platform::now();
    while let Ok(Value::Object(mut request)) =
        call(json!({"cell": cell, "op": "host_cell_next"})).await
    {
        let (Some(id), Some(Value::String(name))) = (
            request.get("id").and_then(Value::as_u64),
            request.remove("name"),
        ) else {
            break;
        };
        spawn(dispatch(Dispatch {
            cell,
            context: Arc::clone(&context),
            host: request.get("host") == Some(&Value::Bool(true)),
            id,
            input: request.remove("input").unwrap_or(Value::Null),
            journal: journal.clone(),
            name,
            started,
            tools: Arc::clone(&tools),
            updates: updates.clone(),
        }));
    }
}

fn nested_context<'a>(owned: &'a OwnedToolContext, call_id: &'a str) -> ToolContext<'a> {
    let context = owned.as_context();
    ToolContext::new(
        context.model(),
        context.session_id(),
        call_id,
        &[],
        context.output_token_budget(),
    )
    .with_shared_history(&owned.history)
    .with_root_session_id(Some(context.root_session_id()))
    .with_instruction_revision(context.instruction_revision())
    .with_host_context(context.host_context())
    .with_turn_id(context.turn_id())
    .with_deferred_output()
    .with_tool_settings(context.tool_settings())
}

async fn dispatch(work: Dispatch) {
    let call_id = format!("{}/code-{}", work.context.call_id, work.id);
    let started_after_ns = nanos(nanocode_platform::elapsed(work.started));
    let _ = work.updates.send(Update::Started {
        call_id: call_id.clone(),
        input: work.input.clone(),
        name: work.name.clone(),
    });

    let begun = nanocode_platform::now();
    let replayed = work
        .journal
        .as_ref()
        .and_then(|tracker| tracker.take_replay(work.id, &work.name, &work.input));

    let mut output = match replayed {
        Some(saved) => match saved.state {
            JournaledCallState::Completed { encoded, success } => {
                let value = serde_json::from_str::<Value>(&encoded)
                    .unwrap_or_else(|_| Value::String(encoded.clone()));
                let base = match success {
                    true => ToolOutput::text(encoded),
                    false => ToolOutput::error(encoded),
                };
                base.with_structured_result(value)
            }
            JournaledCallState::Running => {
                let context = nested_context(&work.context, &saved.call_id);
                let recovered = match work.host {
                    true => None,
                    false => {
                        work.tools
                            .recover_nested(&work.name, work.input.clone(), context)
                            .await
                    }
                };
                let result = recovered.unwrap_or_else(unknown_outcome_output);
                if let Some(tracker) = &work.journal {
                    let encoded = serde_json::to_string(&result.structured_result())
                        .unwrap_or_else(|_| "\"\"".to_owned());
                    let _ = tracker
                        .save_call(JournaledCall {
                            call_id: call_id.clone(),
                            host: work.host,
                            id: work.id,
                            input: work.input.clone(),
                            name: work.name.clone(),
                            state: JournaledCallState::Completed {
                                encoded,
                                success: result.success,
                            },
                        })
                        .await;
                }
                result
            }
            JournaledCallState::Queued => execute_and_journal(&work, &call_id).await,
        },
        None => execute_and_journal(&work, &call_id).await,
    };

    let duration_ns = nanos(nanocode_platform::elapsed(begun));
    let success = output.success;
    let receipts = output.take_receipts();
    if !receipts.is_empty() {
        for receipt in &receipts {
            receipt.carried_by(None);
        }
        LIVE.with_borrow_mut(|live| {
            if let Some(entry) = live.get_mut(&work.cell) {
                entry.receipts.extend(receipts);
            }
        });
    }
    let value = output.take_structured_result();
    let settle = json!({
        "cell": work.cell,
        "id": work.id,
        "ok": success,
        "op": "host_cell_settle",
        "value": value.clone(),
    });

    let _ = work.updates.send(Update::Completed(NestedToolCall {
        call_id,
        duration_ns,
        input: work.input,
        metadata: output.metadata,
        name: work.name,
        output: output.output,
        settled_after_script: false,
        started_after_ns,
        structured_result: value,
        success,
    }));
    let _ = call(settle).await;
}

async fn execute_and_journal(work: &Dispatch, call_id: &str) -> ToolOutput {
    if let Some(tracker) = &work.journal {
        if let Err(error) = tracker
            .save_call(JournaledCall {
                call_id: call_id.to_owned(),
                host: work.host,
                id: work.id,
                input: work.input.clone(),
                name: work.name.clone(),
                state: JournaledCallState::Running,
            })
            .await
        {
            let text = format!(
                "This call to {} didn't run because its cell could not be recorded durably first: {error}",
                work.name
            );
            return ToolOutput::error(text.clone()).with_structured_result(json!({
                "code": UNRECORDED_CODE,
                "error": text,
                "isError": true,
                "retryable": true,
            }));
        }
    }

    let context = nested_context(&work.context, call_id);
    let output = match work.host {
        true => work.tools.host(&work.name, work.input.clone(), context).await,
        false => work.tools.nested(&work.name, work.input.clone(), context).await,
    };

    if let Some(tracker) = &work.journal {
        let encoded = serde_json::to_string(&output.structured_result())
            .unwrap_or_else(|_| "\"\"".to_owned());
        let _ = tracker
            .save_call(JournaledCall {
                call_id: call_id.to_owned(),
                host: work.host,
                id: work.id,
                input: work.input.clone(),
                name: work.name.clone(),
                state: JournaledCallState::Completed {
                    encoded,
                    success: output.success,
                },
            })
            .await;
    }

    output
}

fn observe(
    update: Update,
    calls: &mut Vec<NestedToolCall>,
    observer: Option<&mut (dyn CodeModeObserver + '_)>,
) {
    match update {
        Update::Started {
            call_id,
            input,
            name,
        } => {
            if let Some(observer) = observer {
                observer.update(CodeModeUpdate::NestedCallStarted {
                    call_id: &call_id,
                    input: &input,
                    name: &name,
                });
            }
        }
        Update::Completed(call) => {
            if let Some(observer) = observer {
                observer.update(CodeModeUpdate::NestedCallCompleted(&call));
            }
            calls.push(call);
        }
    }
}

async fn settle(
    cell: u64,
    origin: String,
    carrier: ToolContext<'_>,
    reply: impl Future<Output = Result<Value, Value>>,
    mut receiver: UnboundedReceiver<Update>,
    mut observer: Option<&mut dyn CodeModeObserver>,
) -> Result<CodeModeExecution, CodeModeHostError> {
    let mut calls = Vec::new();
    let mut reply = std::pin::pin!(reply);
    let result = loop {
        let next = std::pin::pin!(receiver.recv());
        match select(reply.as_mut(), next).await {
            Either::Left((result, _)) => break result,
            Either::Right((Some(update), _)) => {
                observe(update, &mut calls, observer.as_deref_mut());
            }
            Either::Right((None, _)) => break reply.await,
        }
    };
    while let Ok(update) = receiver.try_recv() {
        observe(update, &mut calls, observer.as_deref_mut());
    }

    let report = result
        .map_err(|error| host_error(&error))
        .and_then(|value| {
            serde_json::from_value::<Report>(value)
                .map_err(|error| CodeModeHostError::new(error.to_string()))
        });
    let running = matches!(
        &report,
        Ok(Report {
            status: Status::Running,
            ..
        })
    );
    let finished_journal = LIVE.with_borrow_mut(|live| {
        let entry = live.get_mut(&cell)?;
        if let Ok(report) = &report {
            entry.truncated |= report.truncated;
            if matches!(report.status, Status::Completed) && !entry.truncated {
                for receipt in &entry.receipts {
                    receipt.carried_by_in_turn(carrier.call_id(), carrier.turn_id());
                }
            }
        }
        if running {
            entry.receiver = Some(receiver);
            return None;
        }
        live.remove(&cell)?.journal
    });
    if let Some(tracker) = finished_journal {
        tracker.finish().await;
    }
    let report = report?;

    let status = match report.status {
        Status::Completed => COMPLETED_STATUS.to_owned(),
        Status::Failed => "Script failed".to_owned(),
        Status::Running => format!("{RUNNING_STATUS}{cell}"),
    };
    let header = format!(
        "{status}\nWall time {:.1} seconds\nOutput:\n",
        report.wall_ms / 1000.0
    );
    let mut content = report.content;
    let output = match content.is_empty() {
        true => ToolOutputBody::Text(header),
        false => {
            content.insert(0, ToolOutputContent::InputText { text: header });
            ToolOutputBody::Content(content)
        }
    };
    Ok(CodeModeExecution {
        cell: running.then(|| CodeModeCell {
            origin_call_id: origin.clone(),
            running: true,
        }),
        nested_calls: calls,
        notifications: report
            .notifications
            .into_iter()
            .map(|text| CodeModeNotification {
                call_id: origin.clone(),
                text,
            })
            .collect(),
        output,
        success: !matches!(report.status, Status::Failed),
        truncated: report.truncated,
    })
}

fn wait_cell(arguments: &Value) -> Result<u64, CodeModeHostError> {
    match arguments.get("cell_id") {
        Some(Value::Number(number)) => number.as_u64(),
        Some(Value::String(text)) => text.trim().parse().ok(),
        _ => None,
    }
    .ok_or_else(|| {
        CodeModeHostError::new(format!(
            "invalid exec cell ID: {}",
            arguments.get("cell_id").unwrap_or(&Value::Null)
        ))
    })
}

impl HostCells {
    async fn run_cell(
        &self,
        source: String,
        context: Arc<OwnedToolContext>,
        tools: Vec<Arc<dyn Tool>>,
        observer: Option<&mut dyn CodeModeObserver>,
        replay: Option<(u64, Vec<JournaledCall>)>,
    ) -> Result<CodeModeExecution, CodeModeHostError> {
        let toolset = Arc::new(Toolset::new(tools, Option::clone(&self.hands.get())));
        let metadata = toolset.metadata();
        let (cell, replay_calls) = match replay {
            Some((cell_id, calls)) => {
                NEXT.with(|next| {
                    if next.get() < cell_id {
                        next.set(cell_id);
                    }
                });
                (cell_id, calls)
            }
            None => (
                NEXT.with(|next| {
                    let id = next.get() + 1;
                    next.set(id);
                    id
                }),
                Vec::new(),
            ),
        };
        let journal = self.sink.as_ref().map(|sink| {
            JournalTracker::start(
                Arc::clone(sink),
                context.session_id.clone(),
                cell,
                context.call_id.clone(),
                source.clone(),
                Arc::from(metadata.clone()),
                replay_calls,
            )
        });
        let subagent = super::subagent(&context.session_id).await;
        let request = json!({
            "call_id": context.call_id,
            "cell": cell,
            "op": "host_cell_exec",
            "session_id": context.session_id,
            "source": source,
            "subagent": subagent,
            "tools": metadata,
            "yield_ms": millis(DEFAULT_YIELD),
        });

        let (sender, receiver) = unbounded_channel();
        LIVE.with_borrow_mut(|live| {
            live.insert(
                cell,
                Live {
                    journal: journal.clone(),
                    origin: context.call_id.clone(),
                    receipts: Vec::new(),
                    receiver: None,
                    session: context.session_id.clone(),
                    truncated: false,
                },
            )
        });
        let origin = context.call_id.clone();
        spawn(drive(cell, toolset, Arc::clone(&context), journal, sender));
        settle(
            cell,
            origin,
            context.as_context(),
            call(request),
            receiver,
            observer,
        )
        .await
    }
}

impl CodeModeHost for HostCells {
    fn tool_mode(&self) -> EmbeddedToolMode {
        EmbeddedToolMode::CodeOnly
    }

    fn supports_cells(&self) -> bool {
        true
    }

    fn quiet(&self, session_id: &str) -> bool {
        LIVE.with_borrow(|live| live.values().all(|cell| cell.session != session_id))
    }

    fn tool_definitions(&self, _: &str) -> Result<Vec<ToolDefinition>, CodeModeHostError> {
        Ok(Vec::new())
    }

    fn describe(&self) -> Option<HandDescription> {
        Some(HandDescription::default())
    }

    fn begin_turn(&self, session_id: &str) {
        let Some(sink) = self.sink.clone() else {
            return;
        };
        let session_id = session_id.to_owned();
        spawn(async move {
            let Ok(journals) = sink.load(&session_id).await else {
                return;
            };
            for journal in journals {
                if journal.finished {
                    sink.forget(&session_id, journal.cell_id).await;
                }
            }
        });
    }

    fn execute<'a>(
        &'a self,
        source: &'a str,
        context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        self.execute_with_local_tools(source, context, Vec::new(), None)
    }

    fn execute_with_updates<'a>(
        &'a self,
        source: &'a str,
        context: ToolContext<'a>,
        observer: &'a mut dyn CodeModeObserver,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        self.execute_with_local_tools(source, context, Vec::new(), Some(observer))
    }

    fn adopt<'a>(
        &'a self,
        context: ToolContext<'a>,
        tools: Vec<Arc<dyn Tool>>,
    ) -> HostFuture<'a, ()> {
        let session_id = context.session_id().to_owned();
        self.adopted.update(|adopted| {
            adopted.insert(session_id.clone(), tools.clone());
        });
        Box::pin(async {})
    }

    fn execute_with_local_tools<'a>(
        &'a self,
        source: &'a str,
        context: ToolContext<'a>,
        tools: Vec<Arc<dyn Tool>>,
        observer: Option<&'a mut dyn CodeModeObserver>,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        let source = source.to_owned();
        let context = Arc::new(OwnedToolContext::from_context(context));
        Box::pin(async move {
            let replay = self
                .load_unfinished(&context.session_id, &context.call_id)
                .await?
                .map(|(cell_id, _, calls)| (cell_id, calls));
            self.run_cell(source, context, tools, observer, replay).await
        })
    }

    fn recover<'a>(
        &'a self,
        context: ToolContext<'a>,
    ) -> HostFuture<'a, Result<Option<CodeModeExecution>, CodeModeHostError>> {
        let tools = self
            .adopted
            .read(|adopted| adopted.get(context.session_id()).cloned())
            .unwrap_or_default();
        self.recover_with_local_tools(context, tools)
    }

    fn recover_with_local_tools<'a>(
        &'a self,
        context: ToolContext<'a>,
        tools: Vec<Arc<dyn Tool>>,
    ) -> HostFuture<'a, Result<Option<CodeModeExecution>, CodeModeHostError>> {
        let context = Arc::new(OwnedToolContext::from_context(context));
        Box::pin(async move {
            let Some((cell_id, script, calls)) = self
                .load_unfinished(&context.session_id, &context.call_id)
                .await?
            else {
                return Ok(None);
            };
            self.run_cell(script, context, tools, None, Some((cell_id, calls)))
                .await
                .map(Some)
        })
    }

    fn wait_with_updates<'a>(
        &'a self,
        input: &'a str,
        context: ToolContext<'a>,
        observer: &'a mut dyn CodeModeObserver,
    ) -> HostFuture<'a, Result<CodeModeExecution, CodeModeHostError>> {
        Box::pin(async move {
            let arguments = serde_json::from_str::<Value>(input).map_err(|error| {
                CodeModeHostError::new(format!("failed to parse wait arguments: {error}"))
            })?;
            let cell = wait_cell(&arguments)?;
            let (origin, receiver) = LIVE
                .with_borrow_mut(|live| {
                    live.get_mut(&cell)
                        .map(|entry| (entry.origin.clone(), entry.receiver.take()))
                })
                .ok_or_else(|| CodeModeHostError::new(format!("exec cell {cell} is not running")))?;
            let receiver = receiver.ok_or_else(|| {
                CodeModeHostError::new(format!("another wait already reads exec cell {cell}"))
            })?;
            let request = json!({
                "cell": cell,
                "max_tokens": arguments.get("max_tokens").and_then(Value::as_u64),
                "op": "host_cell_wait",
                "terminate": arguments.get("terminate") == Some(&Value::Bool(true)),
                "yield_ms": arguments
                    .get("yield_time_ms")
                    .and_then(Value::as_u64)
                    .unwrap_or(millis(DEFAULT_YIELD)),
            });
            settle(
                cell,
                origin,
                context,
                call(request),
                receiver,
                Some(observer),
            )
            .await
        })
    }

    fn route_hands(&self, name: &str, hands: Arc<dyn HandCalls>) {
        self.hands.set(Some((Arc::from(name), hands)));
    }

    fn cancel<'a>(&'a self, session_id: &'a str) -> HostFuture<'a, Result<(), CodeModeHostError>> {
        Box::pin(async move {
            LIVE.with_borrow_mut(|live| live.retain(|_, cell| cell.session != session_id));
            call(json!({"op": "host_cell_cancel", "session_id": session_id}))
                .await
                .map(drop)
                .map_err(|error| host_error(&error))
        })
    }
}
