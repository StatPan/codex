use codex_utils_output_truncation::approx_token_count;

use super::*;

#[test]
fn completion_receipt_stays_below_manual_review_threshold() {
    let receipts = [
        BackgroundExecCompletion::new(
            42,
            "command ".repeat(1_000),
            0,
            "output ".repeat(2_000),
        ),
        BackgroundExecCompletion::new(42, "\0".repeat(1_000), 0, "\0".repeat(2_000)),
    ];

    for receipt in receipts {
        let receipt = receipt.render();
        assert!(approx_token_count(&receipt) < 1_000);
        let body = receipt
            .strip_prefix("<background_exec_completion>")
            .and_then(|receipt| receipt.strip_suffix("</background_exec_completion>"))
            .expect("completion receipt markers");
        assert!(serde_json::from_str::<serde_json::Value>(body.trim()).is_ok());
    }
}
