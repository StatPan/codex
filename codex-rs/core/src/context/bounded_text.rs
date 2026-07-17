use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_output_truncation::approx_token_count;
use codex_utils_output_truncation::truncate_text;

/// Truncates a string so its JSON-encoded representation stays within the token budget.
pub(super) fn truncate_json_string(value: &str, max_tokens: usize) -> String {
    let mut lower = 0;
    let mut upper = max_tokens;
    while lower < upper {
        let budget = lower + (upper - lower).div_ceil(2);
        let candidate = truncate_text(value, TruncationPolicy::Tokens(budget));
        if json_token_count(&candidate) <= max_tokens {
            lower = budget;
        } else {
            upper = budget - 1;
        }
    }
    truncate_text(value, TruncationPolicy::Tokens(lower))
}

fn json_token_count(value: &str) -> usize {
    let encoded = serde_json::Value::String(value.to_owned()).to_string();
    approx_token_count(&encoded)
}
