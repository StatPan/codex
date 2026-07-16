use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_output_truncation::truncate_text;

use super::ContextualUserFragment;

const COMMAND_MAX_TOKENS: usize = 100;
const OUTPUT_MAX_TOKENS: usize = 700;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BackgroundExecCompletion {
    process_id: i32,
    command: String,
    exit_code: i32,
    output: String,
}

impl BackgroundExecCompletion {
    pub(crate) fn new(
        process_id: i32,
        command: impl Into<String>,
        exit_code: i32,
        output: impl Into<String>,
    ) -> Self {
        Self {
            process_id,
            command: command.into(),
            exit_code,
            output: output.into(),
        }
    }
}

impl ContextualUserFragment for BackgroundExecCompletion {
    fn role(&self) -> &'static str {
        "user"
    }

    fn markers(&self) -> (&'static str, &'static str) {
        Self::type_markers()
    }

    fn type_markers() -> (&'static str, &'static str) {
        (
            "<background_exec_completion>",
            "</background_exec_completion>",
        )
    }

    fn body(&self) -> String {
        let command = truncate_text(&self.command, TruncationPolicy::Tokens(COMMAND_MAX_TOKENS));
        let output = truncate_text(&self.output, TruncationPolicy::Tokens(OUTPUT_MAX_TOKENS));
        format!(
            "\n{}\n",
            serde_json::json!({
                "process_id": self.process_id,
                "command": command,
                "exit_code": self.exit_code,
                "output": output,
            })
        )
    }
}

#[cfg(test)]
#[path = "background_exec_completion_tests.rs"]
mod tests;
