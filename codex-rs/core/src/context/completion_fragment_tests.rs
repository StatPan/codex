use codex_protocol::AgentPath;
use codex_protocol::protocol::AgentStatus;
use codex_utils_output_truncation::approx_token_count;

use super::*;

#[test]
fn completion_fragments_stay_below_manual_review_threshold() {
    let long_path = format!("/root/{}", "worker".repeat(2_000));
    let fragments = [
        BackgroundExecCompletion::new(42, "\0".repeat(1_000), 0, "\0".repeat(2_000)).render(),
        SubagentNotification::new(
            long_path.clone(),
            AgentStatus::Completed(Some("completed output ".repeat(2_000))),
        )
        .render(),
        InterAgentCompletionMessage::new(
            AgentPath::try_from(long_path.as_str()).expect("valid agent path"),
            AgentPath::try_from(long_path.as_str()).expect("valid agent path"),
            "completed output ".repeat(2_000),
        )
        .render(),
    ];

    for fragment in fragments {
        assert!(approx_token_count(&fragment) < 1_000);
    }
}
