use codex_utils_output_truncation::approx_token_count;

use super::*;

#[test]
fn completion_receipt_stays_below_manual_review_threshold() {
    let receipt =
        BackgroundExecCompletion::new(42, "command ".repeat(1_000), 0, "output ".repeat(2_000))
            .render();

    assert!(approx_token_count(&receipt) < 1_000);
}
