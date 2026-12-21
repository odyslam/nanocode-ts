use nanocode::NanocodeError;
use nanocode::loop_guard::{GuardFuture, GuardInvocation, LoopGuard};
use serde::Serialize;

pub(super) struct Guard;

#[derive(Serialize)]
struct Request<'a> {
    op: &'static str,
    invocation: &'a GuardInvocation,
}

impl LoopGuard for Guard {
    fn check<'a>(&'a self, invocation: &'a GuardInvocation) -> GuardFuture<'a> {
        Box::pin(async move {
            let reply = super::bridge::settle(
                super::bridge::request_with(&Request {
                    op: "loop_guard",
                    invocation,
                })
                .await,
            )
            .map_err(|error| NanocodeError::InvalidRequest(error.to_string()))?;
            serde_json::from_value(reply).map_err(|error| {
                NanocodeError::InvalidRequest(format!("invalid loop guard result: {error}"))
            })
        })
    }
}
