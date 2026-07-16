use codex_protocol::protocol::AgentStatus;
use super::ContextualUserFragment;
use super::bounded_text::truncate_json_string;

const AGENT_REFERENCE_MAX_TOKENS: usize = 100;
const STATUS_PAYLOAD_MAX_TOKENS: usize = 800;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SubagentNotification {
    pub(crate) agent_reference: String,
    pub(crate) status: AgentStatus,
}

impl SubagentNotification {
    pub(crate) fn new(agent_reference: impl Into<String>, status: AgentStatus) -> Self {
        Self {
            agent_reference: agent_reference.into(),
            status,
        }
    }
}

impl ContextualUserFragment for SubagentNotification {
    fn role(&self) -> &'static str {
        "user"
    }

    fn markers(&self) -> (&'static str, &'static str) {
        Self::type_markers()
    }

    fn type_markers() -> (&'static str, &'static str) {
        ("<subagent_notification>", "</subagent_notification>")
    }

    fn body(&self) -> String {
        let agent_reference =
            truncate_json_string(&self.agent_reference, AGENT_REFERENCE_MAX_TOKENS);
        let status = match &self.status {
            AgentStatus::Completed(Some(message)) => AgentStatus::Completed(Some(
                truncate_json_string(message, STATUS_PAYLOAD_MAX_TOKENS),
            )),
            AgentStatus::Errored(error) => AgentStatus::Errored(truncate_json_string(
                error,
                STATUS_PAYLOAD_MAX_TOKENS,
            )),
            AgentStatus::Completed(None) => AgentStatus::Completed(None),
            AgentStatus::PendingInit => AgentStatus::PendingInit,
            AgentStatus::Running => AgentStatus::Running,
            AgentStatus::Interrupted => AgentStatus::Interrupted,
            AgentStatus::Shutdown => AgentStatus::Shutdown,
            AgentStatus::NotFound => AgentStatus::NotFound,
        };
        format!(
            "\n{}\n",
            serde_json::json!({
                "agent_path": agent_reference,
                "status": status,
            })
        )
    }
}

#[cfg(test)]
#[path = "subagent_notification_tests.rs"]
mod tests;
