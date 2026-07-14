//! Opt-in coverage for the PostgreSQL-backed app-server thread store.
//!
//! A configured database is deliberately required because this test starts two
//! real app-server processes and verifies that the second one can resume and
//! mutate the thread persisted by the first.

use anyhow::Result;
use app_test_support::TestAppServer;
use app_test_support::create_mock_responses_server_repeating_assistant;
use app_test_support::to_response;
use codex_app_server_protocol::JSONRPCResponse;
use codex_app_server_protocol::RequestId;
use codex_app_server_protocol::ThreadDeleteParams;
use codex_app_server_protocol::ThreadDeleteResponse;
use codex_app_server_protocol::ThreadForkParams;
use codex_app_server_protocol::ThreadForkResponse;
use codex_app_server_protocol::ThreadItem;
use codex_app_server_protocol::ThreadItemsListParams;
use codex_app_server_protocol::ThreadItemsListResponse;
use codex_app_server_protocol::ThreadReadParams;
use codex_app_server_protocol::ThreadReadResponse;
use codex_app_server_protocol::ThreadResumeParams;
use codex_app_server_protocol::ThreadResumeResponse;
use codex_app_server_protocol::ThreadRollbackParams;
use codex_app_server_protocol::ThreadRollbackResponse;
use codex_app_server_protocol::ThreadStartParams;
use codex_app_server_protocol::ThreadStartResponse;
use codex_app_server_protocol::ThreadTurnsListParams;
use codex_app_server_protocol::ThreadTurnsListResponse;
use codex_app_server_protocol::TurnStartParams;
use codex_app_server_protocol::UserInput;
use pretty_assertions::assert_eq;
use tempfile::TempDir;
use tokio::time::timeout;

const DEFAULT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
const POSTGRES_URL_ENV: &str = "CODEX_POSTGRES_THREAD_STORE_URL";

#[tokio::test]
async fn postgres_thread_store_survives_process_restart_and_supports_fork_and_rollback()
-> Result<()> {
    let Ok(database_url) = std::env::var(POSTGRES_URL_ENV) else {
        eprintln!("skipping PostgreSQL app-server test: {POSTGRES_URL_ENV} is unset");
        return Ok(());
    };

    let responses = create_mock_responses_server_repeating_assistant("Done").await;
    let codex_home = TempDir::new()?;
    create_postgres_config(codex_home.path(), &responses.uri(), &database_url)?;

    let mut thread_ids_to_delete = Vec::new();
    let test_result = async {
        let thread_id = {
            let mut first = TestAppServer::builder()
                .with_codex_home(codex_home.path())
                .without_auto_env()
                .build()
                .await?;
            timeout(DEFAULT_READ_TIMEOUT, first.initialize()).await??;

            let start_id = first
                .send_thread_start_request(ThreadStartParams {
                    model: Some("mock-model".to_string()),
                    ..Default::default()
                })
                .await?;
            let start: JSONRPCResponse = timeout(
                DEFAULT_READ_TIMEOUT,
                first.read_stream_until_response_message(RequestId::Integer(start_id)),
            )
            .await??;
            let ThreadStartResponse { thread, .. } = to_response(start)?;
            let thread_id = thread.id;
            thread_ids_to_delete.push(thread_id.clone());

            complete_turn(&mut first, &thread_id, "first persisted turn").await?;
            complete_turn(&mut first, &thread_id, "second persisted turn").await?;
            thread_id
        };

        let mut second = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .without_auto_env()
            .build()
            .await?;
        timeout(DEFAULT_READ_TIMEOUT, second.initialize()).await??;

        let resume_id = second
            .send_thread_resume_request(ThreadResumeParams {
                thread_id: thread_id.clone(),
                ..Default::default()
            })
            .await?;
        let resume: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            second.read_stream_until_response_message(RequestId::Integer(resume_id)),
        )
        .await??;
        let ThreadResumeResponse { thread, .. } = to_response(resume)?;
        assert_eq!(thread.id, thread_id);
        assert_eq!(thread.turns.len(), 2, "both turns must survive restart");

        let read_id = second
            .send_thread_read_request(ThreadReadParams {
                thread_id: thread_id.clone(),
                include_turns: true,
            })
            .await?;
        let read: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            second.read_stream_until_response_message(RequestId::Integer(read_id)),
        )
        .await??;
        let ThreadReadResponse { thread } = to_response(read)?;
        assert_eq!(
            thread.turns.len(),
            2,
            "thread/read must replay PostgreSQL history"
        );

        let turns_list_id = second
            .send_thread_turns_list_request(ThreadTurnsListParams {
                thread_id: thread_id.clone(),
                cursor: None,
                limit: Some(10),
                sort_direction: None,
                items_view: None,
            })
            .await?;
        let turns_list: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            second.read_stream_until_response_message(RequestId::Integer(turns_list_id)),
        )
        .await??;
        let ThreadTurnsListResponse { data, .. } = to_response(turns_list)?;
        assert_eq!(data.len(), 2, "thread/turns/list must work after restart");

        let items_list_id = second
            .send_thread_items_list_request(ThreadItemsListParams {
                thread_id: thread_id.clone(),
                turn_id: None,
                cursor: None,
                limit: Some(10),
                sort_direction: None,
            })
            .await?;
        let items_list: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            second.read_stream_until_response_message(RequestId::Integer(items_list_id)),
        )
        .await??;
        let ThreadItemsListResponse { data, .. } = to_response(items_list)?;
        assert_eq!(
            materialized_user_texts(data.as_slice()),
            vec!["first persisted turn", "second persisted turn"],
            "thread/items/list must use the materialized PostgreSQL projection after restart"
        );

        complete_turn(&mut second, &thread_id, "turn after process restart").await?;

        let fork_id = second
            .send_thread_fork_request(ThreadForkParams {
                thread_id: thread_id.clone(),
                ..Default::default()
            })
            .await?;
        let fork: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            second.read_stream_until_response_message(RequestId::Integer(fork_id)),
        )
        .await??;
        let ThreadForkResponse {
            thread: forked_thread,
            ..
        } = to_response(fork)?;
        thread_ids_to_delete.push(forked_thread.id.clone());
        assert_eq!(
            forked_thread.forked_from_id.as_deref(),
            Some(thread_id.as_str())
        );
        assert_eq!(forked_thread.turns.len(), 3);

        let rollback_id = second
            .send_thread_rollback_request(ThreadRollbackParams {
                thread_id: thread_id.clone(),
                num_turns: 2,
            })
            .await?;
        let rollback: JSONRPCResponse = timeout(
            DEFAULT_READ_TIMEOUT,
            second.read_stream_until_response_message(RequestId::Integer(rollback_id)),
        )
        .await??;
        let ThreadRollbackResponse { thread } = to_response(rollback)?;
        assert_eq!(thread.id, thread_id);
        assert_eq!(
            thread.turns.len(),
            1,
            "rollback must persist the truncated history"
        );
        Ok(())
    }
    .await;

    if !thread_ids_to_delete.is_empty() {
        let mut cleanup = TestAppServer::builder()
            .with_codex_home(codex_home.path())
            .without_auto_env()
            .build()
            .await?;
        timeout(DEFAULT_READ_TIMEOUT, cleanup.initialize()).await??;
        for thread_id in thread_ids_to_delete.iter().rev() {
            if let Err(error) = delete_thread(&mut cleanup, thread_id).await
                && test_result.is_ok()
            {
                return Err(error);
            }
        }
    }
    test_result
}

fn materialized_user_texts(items: &[ThreadItem]) -> Vec<&str> {
    items
        .iter()
        .filter_map(|item| match item {
            ThreadItem::UserMessage { content, .. } => match content.first()? {
                UserInput::Text { text, .. } => Some(text.as_str()),
                UserInput::Image { .. }
                | UserInput::LocalImage { .. }
                | UserInput::Skill { .. }
                | UserInput::Mention { .. } => None,
            },
            _ => None,
        })
        .collect()
}

async fn complete_turn(mcp: &mut TestAppServer, thread_id: &str, text: &str) -> Result<()> {
    let turn_id = mcp
        .send_turn_start_request(TurnStartParams {
            thread_id: thread_id.to_string(),
            client_user_message_id: None,
            input: vec![UserInput::Text {
                text: text.to_string(),
                text_elements: Vec::new(),
            }],
            ..Default::default()
        })
        .await?;
    let turn: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(turn_id)),
    )
    .await??;
    let _: codex_app_server_protocol::TurnStartResponse = to_response(turn)?;
    timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_notification_message("turn/completed"),
    )
    .await??;
    Ok(())
}

async fn delete_thread(mcp: &mut TestAppServer, thread_id: &str) -> Result<()> {
    let delete_id = mcp
        .send_thread_delete_request(ThreadDeleteParams {
            thread_id: thread_id.to_string(),
        })
        .await?;
    let delete: JSONRPCResponse = timeout(
        DEFAULT_READ_TIMEOUT,
        mcp.read_stream_until_response_message(RequestId::Integer(delete_id)),
    )
    .await??;
    let _: ThreadDeleteResponse = to_response(delete)?;
    Ok(())
}

fn create_postgres_config(
    codex_home: &std::path::Path,
    responses_uri: &str,
    database_url: &str,
) -> std::io::Result<()> {
    let database_url = toml::Value::String(database_url.to_string());
    std::fs::write(
        codex_home.join("config.toml"),
        format!(
            r#"
model = "mock-model"
approval_policy = "never"
sandbox_mode = "read-only"
experimental_thread_store = {{ type = "postgres", database_url = {database_url} }}

model_provider = "mock_provider"

[model_providers.mock_provider]
name = "Mock provider for test"
base_url = "{responses_uri}/v1"
wire_api = "responses"
request_max_retries = 0
stream_max_retries = 0
"#
        ),
    )
}
