use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_output_truncation::approx_token_count;
use codex_utils_output_truncation::truncate_text;

/// Truncates a string so its JSON-encoded representation stays within the token budget.
pub(super) fn truncate_json_string(value: &str, max_tokens: usize) -> String {
    let candidate = truncate_text(value, TruncationPolicy::Tokens(max_tokens));
    if json_token_count(&candidate) <= max_tokens {
        return candidate;
    }

    let mut lower = 0;
    let mut upper = max_tokens;
    let mut best = String::new();
    while lower <= upper {
        let budget = lower + (upper - lower) / 2;
        let candidate = truncate_text(value, TruncationPolicy::Tokens(budget));
        if json_token_count(&candidate) <= max_tokens {
            best = candidate;
            lower = budget.saturating_add(1);
        } else {
            let Some(next_upper) = budget.checked_sub(1) else {
                break;
            };
            upper = next_upper;
        }
    }
    best
}

fn json_token_count(value: &str) -> usize {
    let encoded = serde_json::to_string(value).expect("serializing a string cannot fail");
    approx_token_count(&encoded)
}
