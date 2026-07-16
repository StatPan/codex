use super::*;
use crate::agent::status::is_final;
use crate::tools::handlers::multi_agents_spec::create_register_completion_callback_tool_v2;
use codex_tools::ToolSpec;

pub(crate) struct Handler;

impl ToolExecutor<ToolInvocation> for Handler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain("register_completion_callback")
    }

    fn spec(&self) -> ToolSpec {
        create_register_completion_callback_tool_v2()
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(self.handle_call(invocation))
    }
}

impl Handler {
    async fn handle_call(
        &self,
        invocation: ToolInvocation,
    ) -> Result<Box<dyn ToolOutput>, FunctionCallError> {
        let ToolInvocation {
            session,
            turn,
            payload,
            ..
        } = invocation;
        let arguments = function_arguments(payload)?;
        let args: Args = parse_arguments(&arguments)?;
        if args.targets.is_empty() {
            return Err(FunctionCallError::RespondToModel(
                "targets must not be empty".to_string(),
            ));
        }

        let mut target_thread_ids = Vec::with_capacity(args.targets.len());
        for target in args.targets {
            let target_thread_id = resolve_agent_target(&session, &turn, &target).await?;
            if target_thread_id == session.thread_id {
                return Err(FunctionCallError::RespondToModel(
                    "an agent cannot register a completion callback for itself".to_string(),
                ));
            }
            if !target_thread_ids.contains(&target_thread_id) {
                target_thread_ids.push(target_thread_id);
            }
        }
        session
            .services
            .agent_control
            .register_completion_callback(session.thread_id, &target_thread_ids)
            .map_err(|err| FunctionCallError::RespondToModel(err.to_string()))?;

        for target_thread_id in &target_thread_ids {
            let status = session
                .services
                .agent_control
                .get_status(*target_thread_id)
                .await;
            if is_final(&status)
                && session
                    .services
                    .agent_control
                    .deliver_completion_callback_if_registered(*target_thread_id, &status)
                    .await
                    .map_err(|err| collab_agent_error(*target_thread_id, err))?
            {
                break;
            }
        }

        Ok(boxed_tool_output(RegistrationResult {
            message: format!(
                "Completion callback registered for {} agent(s).",
                target_thread_ids.len()
            ),
        }))
    }
}

impl CoreToolRuntime for Handler {
    fn matches_kind(&self, payload: &ToolPayload) -> bool {
        matches!(payload, ToolPayload::Function { .. })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Args {
    targets: Vec<String>,
}

#[derive(Debug, Serialize)]
struct RegistrationResult {
    message: String,
}

impl ToolOutput for RegistrationResult {
    fn log_preview(&self) -> String {
        tool_output_json_text(self, "register_completion_callback")
    }

    fn success_for_logging(&self) -> bool {
        true
    }

    fn to_response_item(&self, call_id: &str, payload: &ToolPayload) -> ResponseInputItem {
        tool_output_response_item(
            call_id,
            payload,
            self,
            /*success*/ None,
            "register_completion_callback",
        )
    }

    fn code_mode_result(&self, _payload: &ToolPayload) -> JsonValue {
        tool_output_code_mode_result(self, "register_completion_callback")
    }
}
