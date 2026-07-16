use codex_protocol::protocol::AgentStatus;
use codex_utils_output_truncation::approx_token_count;

use super::*;

#[test]
fn notifications_stay_below_manual_review_threshold() {
    let notifications = [
        SubagentNotification::new(
            format!("/root/{}", "worker".repeat(1_000)),
            AgentStatus::Completed(Some("completed output ".repeat(2_000))),
        ),
        SubagentNotification::new(
            "/root/worker",
            AgentStatus::Errored("stream disconnected ".repeat(2_000)),
        ),
        SubagentNotification::new(
            "\0".repeat(1_000),
            AgentStatus::Completed(Some("\0".repeat(2_000))),
        ),
    ];

    for notification in notifications {
        assert!(approx_token_count(&notification.render()) < 1_000);
    }
}
