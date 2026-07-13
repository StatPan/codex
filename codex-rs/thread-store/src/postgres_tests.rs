use codex_protocol::ThreadId;
use codex_protocol::models::BaseInstructions;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::RolloutItem;
use codex_protocol::protocol::SessionSource;
use codex_protocol::protocol::ThreadHistoryMode;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_protocol::protocol::TurnStartedEvent;
use pretty_assertions::assert_eq;
use uuid::Uuid;

use crate::AppendThreadItemsParams;
use crate::ArchiveThreadParams;
use crate::CreateThreadParams;
use crate::DeleteThreadParams;
use crate::ListThreadsParams;
use crate::LoadThreadHistoryParams;
use crate::PostgresThreadStore;
use crate::PostgresThreadStoreConfig;
use crate::ReadThreadParams;
use crate::SortDirection;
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
