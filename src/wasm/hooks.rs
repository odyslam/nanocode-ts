use nanocode::claude::{
    ClaudeHookFuture, ClaudeLifecycleDecision, ClaudeLifecycleEvent, ClaudeLifecycleInvocation,
    ClaudeLifecycleOutcome, ClaudeToolDecision, ClaudeToolHooks, ClaudeToolInvocation,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;

use super::bridge::{request_with, settle};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Hooks {
    before: bool,
    lifecycle: Vec<Event>,
}

#[derive(Deserialize)]
enum Event {
    PostCompact,
    PreCompact,
    SessionEnd,
    SessionStart,
    Stop,
    StopFailure,
    SubagentStart,
    SubagentStop,
    UserPromptSubmit,
}

impl Event {
    fn matches(&self, event: &ClaudeLifecycleEvent) -> bool {
        matches!(
            (self, event),
            (Self::PostCompact, ClaudeLifecycleEvent::PostCompact { .. })
                | (Self::PreCompact, ClaudeLifecycleEvent::PreCompact { .. })
                | (Self::SessionEnd, ClaudeLifecycleEvent::SessionEnd { .. })
                | (
                    Self::SessionStart,
                    ClaudeLifecycleEvent::SessionStart { .. }
                )
                | (Self::Stop, ClaudeLifecycleEvent::Stop { .. })
                | (Self::StopFailure, ClaudeLifecycleEvent::StopFailure { .. })
                | (
                    Self::SubagentStart,
                    ClaudeLifecycleEvent::SubagentStart { .. }
                )
                | (
                    Self::SubagentStop,
                    ClaudeLifecycleEvent::SubagentStop { .. }
                )
                | (
                    Self::UserPromptSubmit,
                    ClaudeLifecycleEvent::UserPromptSubmit { .. }
                )
        )
    }
}

#[derive(Serialize)]
struct Lifecycle<'a> {
    op: &'static str,
    invocation: &'a ClaudeLifecycleInvocation,
    root_session_id: &'a str,
}

#[derive(Serialize)]
struct Context<'a> {
    call_id: &'a str,
    instruction_revision: Option<u64>,
    model: &'a str,
    origin: Option<&'a str>,
    session_id: &'a str,
    subagent: Option<Value>,
    turn_id: &'a str,
}

#[derive(Serialize)]
struct Before<'a> {
    op: &'static str,
    context: Context<'a>,
    input: &'a Value,
    name: &'a str,
    root_session_id: &'a str,
}

#[derive(Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case", deny_unknown_fields)]
enum Decision {
    Allow,
    Deny { reason: String },
    UpdateInput { input: Value },
}

async fn call<T: DeserializeOwned>(request: &impl Serialize) -> Result<T, String> {
    let reply = settle(request_with(request).await).map_err(|error| {
        error
            .get("detail")
            .and_then(Value::as_str)
            .map_or_else(|| error.to_string(), str::to_owned)
    })?;
    serde_json::from_value(reply).map_err(|error| format!("invalid Claude hook result: {error}"))
}

impl ClaudeToolHooks for Hooks {
    fn handles_lifecycle(&self, event: &ClaudeLifecycleEvent) -> bool {
        self.lifecycle
            .iter()
            .any(|selected| selected.matches(event))
    }

    fn lifecycle<'a>(
        &'a self,
        invocation: &'a ClaudeLifecycleInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeLifecycleOutcome, String>> {
        Box::pin(async move {
            let outcome = call(&Lifecycle {
                op: "claude_lifecycle",
                invocation,
                root_session_id: &invocation.root_session_id,
            })
            .await;
            match outcome {
                Err(error) if invocation.event.can_block() => Ok(ClaudeLifecycleOutcome {
                    decision: ClaudeLifecycleDecision::Block(error),
                    ..ClaudeLifecycleOutcome::default()
                }),
                result => result,
            }
        })
    }

    fn before<'a>(
        &'a self,
        name: &'a str,
        input: &'a Value,
        invocation: &'a ClaudeToolInvocation,
    ) -> ClaudeHookFuture<'a, Result<ClaudeToolDecision, String>> {
        Box::pin(async move {
            if !self.before {
                return Ok(ClaudeToolDecision::Allow);
            }
            let decision = call(&Before {
                op: "claude_before_tool",
                context: Context {
                    call_id: &invocation.call_id,
                    instruction_revision: invocation.instruction_revision,
                    model: &invocation.model,
                    origin: invocation.host_context.as_deref(),
                    session_id: &invocation.session_id,
                    subagent: super::subagent(&invocation.session_id).await,
                    turn_id: &invocation.turn_id,
                },
                input,
                name,
                root_session_id: &invocation.root_session_id,
            })
            .await?;
            Ok(match decision {
                Decision::Allow => ClaudeToolDecision::Allow,
                Decision::Deny { reason } => ClaudeToolDecision::Deny(reason),
                Decision::UpdateInput { input } => ClaudeToolDecision::UpdateInput(input),
            })
        })
    }
}
