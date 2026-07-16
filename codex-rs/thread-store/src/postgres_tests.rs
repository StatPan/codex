use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use codex_protocol::ThreadId;
use codex_protocol::models::BaseInstructions;
use codex_protocol::protocol::AgentMessageEvent;
use codex_protocol::protocol::ErrorEvent;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::RolloutItem;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::TurnCompleteEvent;
use codex_protocol::protocol::TurnStartedEvent;
use codex_protocol::protocol::UserMessageEvent;
use pretty_assertions::assert_eq;
use uuid::Uuid;

use crate::AppendThreadItemsParams;
use crate::ArchiveThreadParams;
use crate::CreateThreadParams;
use crate::DeleteThreadParams;
use crate::ListItemsParams;
use crate::ListThreadsParams;
use crate::ListTurnsParams;
use crate::LoadThreadHistoryParams;
use crate::PostgresThreadStore;
use crate::PostgresThreadStoreConfig;
use crate::ReadThreadParams;
use crate::SortDirection;
use crate::StoredTurnItemsView;
use crate::StoredTurnStatus;
use crate::ThreadMetadataPatch;
use crate::ThreadPersistenceMetadata;
use crate::ThreadSortKey;
use crate::ThreadStore;
use crate::ThreadStoreError;
use crate::UpdateThreadMetadataParams;

#[tokio::test]
async fn postgres_round_trip_is_idempotent_when_configured() {
    let Ok(database_url) = std::env::var("CODEX_POSTGRES_THREAD_STORE_URL") else {
        eprintln!(
            "skipping PostgreSQL thread-store test: CODEX_POSTGRES_THREAD_STORE_URL is unset"
        );
        return;
    };
    let store = PostgresThreadStore::new(PostgresThreadStoreConfig {
        database_url,
        max_connections: 2,
    });
    let thread_id = ThreadId::default();
    store
        .create_thread(CreateThreadParams {
            session_id: thread_id.into(),
            thread_id,
            extra_config: None,
            forked_from_id: None,
            parent_thread_id: None,
            source: SessionSource::Exec,
            thread_source: None,
            originator: "postgres-thread-store-test".to_string(),
            base_instructions: BaseInstructions::default(),
            dynamic_tools: Vec::new(),
            selected_capability_roots: Vec::new(),
            multi_agent_version: None,
            history_mode: ThreadHistoryMode::Legacy,
            initial_window_id: Uuid::now_v7().to_string(),
            metadata: ThreadPersistenceMetadata {
                cwd: None,
                model_provider: "test-provider".to_string(),
                memory_mode: ThreadMemoryMode::Enabled,
            },
        })
        .await
        .expect("create PostgreSQL thread");

    let first_append = AppendThreadItemsParams {
        thread_id,
        append_id: Uuid::now_v7(),
        items: vec![turn_started("turn-1")],
    };
    store
        .append_items(first_append.clone())
        .await
        .expect("append first item");
    store
        .append_items(first_append)
        .await
        .expect("retry first item");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            append_id: Uuid::now_v7(),
            items: vec![turn_started("turn-2")],
        })
        .await
        .expect("append second item");

    let history = store
        .load_history(LoadThreadHistoryParams {
            thread_id,
            include_archived: false,
        })
        .await
        .expect("load ordered history");
    assert_eq!(
        serde_json::to_value(history.items).expect("serialize history"),
        serde_json::json!([
            serde_json::to_value(turn_started("turn-1")).expect("serialize first item"),
            serde_json::to_value(turn_started("turn-2")).expect("serialize second item"),
        ])
    );

    let read = store
        .read_thread(ReadThreadParams {
            thread_id,
            include_archived: false,
            include_history: true,
        })
        .await
        .expect("read thread with history");
    assert_eq!(
        serde_json::to_value(read.history.expect("history should be included").items)
            .expect("serialize read history"),
        serde_json::json!([
            serde_json::to_value(turn_started("turn-1")).expect("serialize first item"),
            serde_json::to_value(turn_started("turn-2")).expect("serialize second item"),
        ])
    );
    let page = store
        .list_threads(ListThreadsParams {
            page_size: 10,
            cursor: None,
            sort_key: ThreadSortKey::CreatedAt,
            sort_direction: SortDirection::Desc,
            allowed_sources: Vec::new(),
            model_providers: None,
            cwd_filters: None,
            archived: false,
            search_term: None,
            relation_filter: None,
            use_state_db_only: false,
        })
        .await
        .expect("list thread");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].thread_id, thread_id);

    store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id,
            include_archived: false,
            patch: ThreadMetadataPatch {
                name: Some(Some("PostgreSQL thread".to_string())),
                ..Default::default()
            },
        })
        .await
        .expect("set thread name");
    let cleared = store
        .update_thread_metadata(UpdateThreadMetadataParams {
            thread_id,
            include_archived: false,
            patch: ThreadMetadataPatch {
                name: Some(None),
                ..Default::default()
            },
        })
        .await
        .expect("clear thread name");
    assert_eq!(cleared.name, None);

    store
        .archive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("archive thread");
    assert!(
        store
            .read_thread(ReadThreadParams {
                thread_id,
                include_archived: false,
                include_history: false,
            })
            .await
            .is_err()
    );
    store
        .unarchive_thread(ArchiveThreadParams { thread_id })
        .await
        .expect("unarchive thread");
    store
        .delete_thread(DeleteThreadParams { thread_id })
        .await
        .expect("delete thread");
}

#[tokio::test]
async fn postgres_rejects_zero_max_connections_before_connecting() {
    let store = PostgresThreadStore::new(PostgresThreadStoreConfig {
        database_url: "postgres://invalid".to_string(),
        max_connections: 0,
    });
    let err = store
        .create_thread(create_params(ThreadId::default()))
        .await
        .expect_err("zero connections should fail before attempting to connect");
    assert!(matches!(err, ThreadStoreError::InvalidRequest { .. }));
    assert!(err.to_string().contains("max_connections"));
}

#[tokio::test]
async fn postgres_turn_cursor_survives_new_store_and_rejects_incompatible_requests() {
    let Ok(database_url) = std::env::var("CODEX_POSTGRES_THREAD_STORE_URL") else {
        eprintln!(
            "skipping PostgreSQL thread-store test: CODEX_POSTGRES_THREAD_STORE_URL is unset"
        );
        return;
    };
    let store = PostgresThreadStore::new(PostgresThreadStoreConfig {
        database_url: database_url.clone(),
        max_connections: 2,
    });
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id))
        .await
        .expect("create PostgreSQL thread");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            append_id: Uuid::now_v7(),
            items: vec![
                turn_started("turn-1"),
                user_message("first"),
                agent_message("first response"),
                turn_complete("turn-1"),
                turn_started("turn-2"),
                user_message("second"),
                agent_message("second response"),
                turn_complete("turn-2"),
            ],
        })
        .await
        .expect("append first two turns");

    let first_page = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("list first turn page");
    assert_eq!(first_page.turns.len(), 1);
    assert_eq!(first_page.turns[0].turn_id, "turn-1");
    let turns_cursor = first_page.next_cursor.expect("turn continuation cursor");
    let cursor_json = projection_cursor_payload(turns_cursor.as_str());
    assert_eq!(cursor_json["kind"], "turns");
    assert_eq!(cursor_json["source"], "raw");
    assert_eq!(cursor_json["threadId"], thread_id.to_string());
    assert_eq!(cursor_json["sortDirection"], "Asc");

    let inspection_pool = sqlx::PgPool::connect(database_url.as_str())
        .await
        .expect("connect to inspect cursor secret");
    let cursor_secret_before_restart = sqlx::query_scalar::<_, Uuid>(
        "SELECT projection_cursor_secret FROM codex_thread_store_threads WHERE thread_id = $1",
    )
    .bind(thread_id.to_string())
    .fetch_one(&inspection_pool)
    .await
    .expect("read projection cursor secret before restart");

    let first_item_page = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Asc,
        })
        .await
        .expect("list first item page");
    let items_cursor = first_item_page
        .next_cursor
        .expect("item continuation cursor");

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            append_id: Uuid::now_v7(),
            items: vec![
                turn_started("turn-after-snapshot"),
                user_message("later"),
                agent_message("later response"),
                turn_complete("turn-after-snapshot"),
            ],
        })
        .await
        .expect("append turn after cursor snapshot");

    let restarted_store = PostgresThreadStore::new(PostgresThreadStoreConfig {
        database_url,
        max_connections: 2,
    });
    let continued = restarted_store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: Some(turns_cursor.clone()),
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect("continue turn cursor with a fresh store instance");
    assert_eq!(continued.turns.len(), 1);
    assert_eq!(continued.turns[0].turn_id, "turn-2");
    assert_eq!(continued.next_cursor, None);

    let cursor_secret_after_restart = sqlx::query_scalar::<_, Uuid>(
        "SELECT projection_cursor_secret FROM codex_thread_store_threads WHERE thread_id = $1",
    )
    .bind(thread_id.to_string())
    .fetch_one(&inspection_pool)
    .await
    .expect("read projection cursor secret after restart");
    assert_eq!(
        cursor_secret_after_restart, cursor_secret_before_restart,
        "cursor signing material must remain stable across store restarts"
    );

    for (field, replacement) in [
        ("version", serde_json::json!(2)),
        ("kind", serde_json::json!("items")),
        (
            "threadId",
            serde_json::json!(ThreadId::default().to_string()),
        ),
        ("source", serde_json::json!("canonical_fallback")),
        ("highWatermark", serde_json::json!(9_999)),
        ("sortDirection", serde_json::json!("Desc")),
        ("turnId", serde_json::json!("turn-1")),
        ("position", serde_json::json!(9_999)),
    ] {
        let tampered_cursor = tamper_projection_cursor(&turns_cursor, field, replacement);
        let error = restarted_store
            .list_turns(ListTurnsParams {
                thread_id,
                include_archived: false,
                cursor: Some(tampered_cursor),
                page_size: 10,
                sort_direction: SortDirection::Asc,
                items_view: StoredTurnItemsView::Summary,
            })
            .await
            .expect_err("caller-tampered cursor payload must be rejected");
        assert!(matches!(error, ThreadStoreError::InvalidRequest { .. }));
        assert!(
            error.to_string().contains("authentication"),
            "field {field} was not rejected by cursor authentication: {error}"
        );
    }

    let continued_items = restarted_store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: Some(items_cursor.clone()),
            page_size: 10,
            sort_direction: SortDirection::Asc,
        })
        .await
        .expect("continue item cursor with a fresh store instance");
    assert_eq!(continued_items.items.len(), 3);
    assert_eq!(continued_items.next_cursor, None);

    let tampered_item_cursor = tamper_projection_cursor(
        items_cursor.as_str(),
        "highWatermark",
        serde_json::json!(9_999),
    );
    let tampered_item_error = restarted_store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: Some(tampered_item_cursor),
            page_size: 10,
            sort_direction: SortDirection::Asc,
        })
        .await
        .expect_err("caller-tampered item cursor must be rejected");
    assert!(matches!(
        tampered_item_error,
        ThreadStoreError::InvalidRequest { .. }
    ));
    assert!(tampered_item_error.to_string().contains("authentication"));

    let wrong_direction = restarted_store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: Some(turns_cursor.clone()),
            page_size: 10,
            sort_direction: SortDirection::Desc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect_err("turn cursor must reject a different sort direction");
    assert!(matches!(
        wrong_direction,
        ThreadStoreError::InvalidRequest { .. }
    ));

    let wrong_projection = restarted_store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: Some(items_cursor),
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Summary,
        })
        .await
        .expect_err("item cursor must not be accepted by the turn projection");
    assert!(matches!(
        wrong_projection,
        ThreadStoreError::InvalidRequest { .. }
    ));

    let current = restarted_store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("list current turns without the old cursor");
    assert_eq!(
        current
            .turns
            .iter()
            .map(|turn| turn.turn_id.as_str())
            .collect::<Vec<_>>(),
        vec!["turn-1", "turn-2", "turn-after-snapshot"]
    );

    restarted_store
        .delete_thread(DeleteThreadParams { thread_id })
        .await
        .expect("delete PostgreSQL thread");
}

#[tokio::test]
async fn postgres_projects_raw_history_for_list_apis_and_falls_back_when_incomplete() {
    let Ok(database_url) = std::env::var("CODEX_POSTGRES_THREAD_STORE_URL") else {
        eprintln!(
            "skipping PostgreSQL thread-store test: CODEX_POSTGRES_THREAD_STORE_URL is unset"
        );
        return;
    };
    let store = PostgresThreadStore::new(PostgresThreadStoreConfig {
        database_url: database_url.clone(),
        max_connections: 2,
    });
    let thread_id = ThreadId::default();
    store
        .create_thread(create_params(thread_id))
        .await
        .expect("create PostgreSQL thread");
    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            append_id: Uuid::now_v7(),
            items: vec![
                turn_started("turn-raw"),
                user_message("hello"),
                agent_message("hello back"),
                RolloutItem::EventMsg(EventMsg::Error(ErrorEvent {
                    message: "transient failure recorded in raw history".to_string(),
                    codex_error_info: None,
                })),
                turn_complete("turn-raw"),
            ],
        })
        .await
        .expect("append raw-history test events");

    let turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::Full,
        })
        .await
        .expect("list raw projected turns");
    assert_eq!(turns.turns.len(), 1);
    assert_eq!(turns.turns[0].turn_id, "turn-raw");
    assert_eq!(turns.turns[0].status, StoredTurnStatus::Failed);
    assert_eq!(turns.turns[0].items.len(), 5);

    let items = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: None,
            page_size: 1,
            sort_direction: SortDirection::Asc,
        })
        .await
        .expect("list first raw projected item page");
    assert_eq!(items.items.len(), 1);
    assert_eq!(items.items[0].turn_id.as_deref(), Some("turn-raw"));
    assert_eq!(items.backwards_cursor, None);
    let next_cursor = items.next_cursor.clone().expect("next cursor");
    let cursor = projection_cursor_payload(next_cursor.as_str());
    assert_eq!(cursor["source"], "raw");
    assert_eq!(cursor["highWatermark"], 4);
    assert_eq!(cursor["sortDirection"], "Asc");
    assert!(cursor["turnId"].is_null());

    store
        .append_items(AppendThreadItemsParams {
            thread_id,
            append_id: Uuid::now_v7(),
            items: vec![
                turn_started("turn-appended-after-cursor"),
                user_message("later user message"),
                agent_message("later agent message"),
                turn_complete("turn-appended-after-cursor"),
            ],
        })
        .await
        .expect("append items after the first page");

    let next_items = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: Some(next_cursor.clone()),
            page_size: 1,
            sort_direction: SortDirection::Asc,
        })
        .await
        .expect("list next raw projected item page");
    assert_eq!(next_items.items.len(), 1);
    assert_eq!(next_items.items[0].item_key, "item-2");
    assert_eq!(next_items.next_cursor, None);
    let backwards_cursor = next_items.backwards_cursor.expect("backwards cursor");

    let backwards_items = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: Some(backwards_cursor),
            page_size: 1,
            sort_direction: SortDirection::Desc,
        })
        .await
        .expect("backwards cursor must accept the opposite direction");
    assert_eq!(backwards_items.items.len(), 1);
    assert_eq!(backwards_items.items[0].item_key, "item-2");

    let incompatible_cursor = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: None,
            include_archived: false,
            cursor: Some(next_cursor),
            page_size: 1,
            sort_direction: SortDirection::Desc,
        })
        .await
        .expect_err("cursor must reject a different sort direction");
    assert!(matches!(
        incompatible_cursor,
        ThreadStoreError::InvalidRequest { .. }
    ));

    let pool = sqlx::PgPool::connect(database_url.as_str())
        .await
        .expect("connect to mark history incomplete");
    sqlx::query(
        "UPDATE codex_thread_store_threads SET raw_history_complete = FALSE WHERE thread_id = $1",
    )
    .bind(thread_id.to_string())
    .execute(&pool)
    .await
    .expect("mark raw history incomplete");

    let fallback_turns = store
        .list_turns(ListTurnsParams {
            thread_id,
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
            items_view: StoredTurnItemsView::NotLoaded,
        })
        .await
        .expect("list canonical fallback turns");
    assert_eq!(fallback_turns.turns.len(), 2);
    assert_eq!(fallback_turns.turns[0].status, StoredTurnStatus::Completed);

    let fallback_items = store
        .list_items(ListItemsParams {
            thread_id,
            turn_id: Some("turn-raw".to_string()),
            include_archived: false,
            cursor: None,
            page_size: 10,
            sort_direction: SortDirection::Asc,
        })
        .await
        .expect("list canonical fallback items");
    assert_eq!(fallback_items.items.len(), 2);

    store
        .delete_thread(DeleteThreadParams { thread_id })
        .await
        .expect("delete PostgreSQL thread");
}

fn create_params(thread_id: ThreadId) -> CreateThreadParams {
    CreateThreadParams {
        session_id: thread_id.into(),
        thread_id,
        extra_config: None,
        forked_from_id: None,
        parent_thread_id: None,
        source: SessionSource::Exec,
        thread_source: None,
        originator: "postgres-thread-store-test".to_string(),
        base_instructions: BaseInstructions::default(),
        dynamic_tools: Vec::new(),
        selected_capability_roots: Vec::new(),
        multi_agent_version: None,
        history_mode: ThreadHistoryMode::Legacy,
        initial_window_id: Uuid::now_v7().to_string(),
        metadata: ThreadPersistenceMetadata {
            cwd: None,
            model_provider: "test-provider".to_string(),
            memory_mode: ThreadMemoryMode::Enabled,
        },
    }
}

fn turn_started(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnStarted(TurnStartedEvent {
        turn_id: turn_id.to_string(),
        trace_id: None,
        started_at: None,
        model_context_window: None,
        collaboration_mode_kind: Default::default(),
    }))
}

fn turn_complete(turn_id: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::TurnComplete(TurnCompleteEvent {
        turn_id: turn_id.to_string(),
        last_agent_message: None,
        error: None,
        started_at: Some(1_700_000_000),
        completed_at: Some(1_700_000_001),
        duration_ms: Some(1_000),
        time_to_first_token_ms: None,
    }))
}

fn user_message(message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::UserMessage(UserMessageEvent {
        message: message.to_string(),
        ..Default::default()
    }))
}

fn agent_message(message: &str) -> RolloutItem {
    RolloutItem::EventMsg(EventMsg::AgentMessage(AgentMessageEvent {
        message: message.to_string(),
        phase: None,
        memory_citation: None,
    }))
}

fn projection_cursor_payload(cursor: &str) -> serde_json::Value {
    let (encoded_payload, _) = cursor.split_once('.').expect("signed projection cursor");
    let payload = URL_SAFE_NO_PAD
        .decode(encoded_payload)
        .expect("base64 cursor payload");
    serde_json::from_slice(payload.as_slice()).expect("projection cursor JSON payload")
}

fn tamper_projection_cursor(cursor: &str, field: &str, replacement: serde_json::Value) -> String {
    let (_, signature) = cursor.split_once('.').expect("signed projection cursor");
    let mut payload = projection_cursor_payload(cursor);
    payload[field] = replacement;
    let encoded_payload = URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&payload)
            .expect("serialize tampered projection cursor payload")
            .as_slice(),
    );
    format!("{encoded_payload}.{signature}")
}
