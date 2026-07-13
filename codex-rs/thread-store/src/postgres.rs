use chrono::Utc;
use codex_git_utils::GitSha;
use codex_protocol::ThreadId;
use codex_protocol::models::PermissionProfile;
use codex_protocol::protocol::AskForApproval;
use codex_protocol::protocol::GitInfo;
use codex_protocol::protocol::RolloutItem;
use codex_protocol::protocol::ThreadMemoryMode;
use codex_rollout::persisted_rollout_items;
use sqlx::PgPool;
use sqlx::Postgres;
use sqlx::QueryBuilder;
use sqlx::postgres::PgPoolOptions;
use sqlx::types::Json;
use tokio::sync::OnceCell;

use crate::AppendThreadItemsParams;
use crate::ArchiveThreadParams;
use crate::CreateThreadParams;
use crate::DeleteThreadParams;
use crate::ListThreadsParams;
use crate::LoadThreadHistoryParams;
use crate::ReadThreadByRolloutPathParams;
use crate::ReadThreadParams;
use crate::ResumeThreadParams;
use crate::SortDirection;
use crate::StoredThread;
use crate::StoredThreadHistory;
use crate::ThreadMetadataPatch;
use crate::ThreadPage;
use crate::ThreadRelationFilter;
use crate::ThreadSortKey;
use crate::ThreadStore;
use crate::ThreadStoreError;
use crate::ThreadStoreFuture;
use crate::ThreadStoreResult;
use crate::UpdateThreadMetadataParams;
use crate::error::reject_paginated_history_mode;
use crate::types::append_items_match;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./postgres_migrations");

/// Connection settings for [`PostgresThreadStore`].
///
/// The database URL can contain credentials. Its custom `Debug` implementation always redacts it.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresThreadStoreConfig {
    pub database_url: String,
    pub max_connections: u32,
}

impl std::fmt::Debug for PostgresThreadStoreConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresThreadStoreConfig")
            .field("database_url", &"<redacted>")
            .field("max_connections", &self.max_connections)
            .finish()
    }
}

/// PostgreSQL implementation of [`ThreadStore`].
///
/// Connections and migrations are initialized on first use so configuration loading remains
/// synchronous. The schema stores the canonical legacy replay sequence and a durable record of
/// each append request, allowing retries to remain idempotent across process restarts.
pub struct PostgresThreadStore {
    config: PostgresThreadStoreConfig,
    pool: OnceCell<PgPool>,
}

impl std::fmt::Debug for PostgresThreadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresThreadStore")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl PostgresThreadStore {
    pub fn new(config: PostgresThreadStoreConfig) -> Self {
        Self {
            config,
            pool: OnceCell::new(),
        }
    }

    async fn pool(&self) -> ThreadStoreResult<&PgPool> {
        if self.config.max_connections == 0 {
            return Err(ThreadStoreError::InvalidRequest {
                message: "PostgreSQL thread store max_connections must be greater than zero"
                    .to_string(),
            });
        }
        self.pool
            .get_or_try_init(|| async {
                let pool = PgPoolOptions::new()
                    .max_connections(self.config.max_connections)
                    .connect(self.config.database_url.as_str())
                    .await
                    .map_err(|_| postgres_error("connect"))?;
                MIGRATOR
                    .run(&pool)
                    .await
                    .map_err(|_| postgres_error("run migrations"))?;
                Ok(pool)
            })
            .await
    }

    async fn create_thread(&self, params: CreateThreadParams) -> ThreadStoreResult<()> {
        reject_paginated_history_mode(params.history_mode)?;
        let thread_id = params.thread_id;
        let memory_mode = memory_mode_as_str(params.metadata.memory_mode);
        let thread = stored_thread_from_create(params);
        let result = sqlx::query(
            "INSERT INTO codex_thread_store_threads (thread_id, thread, memory_mode) VALUES ($1, $2, $3)",
        )
        .bind(thread_id.to_string())
        .bind(Json(thread))
        .bind(memory_mode)
        .execute(self.pool().await?)
        .await;
        match result {
            Ok(_) => Ok(()),
            Err(err) if is_unique_violation(&err) => Err(ThreadStoreError::Conflict {
                message: format!("thread {thread_id} already exists"),
            }),
            Err(_) => Err(postgres_error("create thread")),
        }
    }

    async fn resume_thread(&self, params: ResumeThreadParams) -> ThreadStoreResult<()> {
        let thread = self
            .load_thread(params.thread_id, params.include_archived)
            .await?;
        reject_paginated_history_mode(thread.history_mode)
    }

    async fn append_items(&self, params: AppendThreadItemsParams) -> ThreadStoreResult<()> {
        let pool = self.pool().await?;
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| postgres_error("begin append"))?;
        let thread_id = params.thread_id;
        let thread = fetch_thread_for_update(&mut transaction, thread_id)
            .await?
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        if thread.archived_at.is_some() {
            return Err(archived_thread_error(thread_id));
        }
        reject_paginated_history_mode(thread.history_mode)?;

        let existing_items = sqlx::query_scalar::<_, Json<Vec<RolloutItem>>>(
            "SELECT items FROM codex_thread_store_appends WHERE thread_id = $1 AND append_id = $2",
        )
        .bind(thread_id.to_string())
        .bind(params.append_id)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|_| postgres_error("read append request"))?;
        if let Some(existing_items) = existing_items {
            return append_result(existing_items.0, params.items);
        }

        sqlx::query(
            "INSERT INTO codex_thread_store_appends (thread_id, append_id, items) VALUES ($1, $2, $3)",
        )
        .bind(thread_id.to_string())
        .bind(params.append_id)
        .bind(Json(params.items.clone()))
        .execute(&mut *transaction)
        .await
        .map_err(|_| postgres_error("record append request"))?;

        let persisted_items = persisted_rollout_items(params.items.as_slice(), thread.history_mode);
        if !persisted_items.is_empty() {
            let next_ordinal = sqlx::query_scalar::<_, i64>(
                "SELECT COALESCE(MAX(ordinal) + 1, 0) FROM codex_thread_store_items WHERE thread_id = $1",
            )
            .bind(thread_id.to_string())
            .fetch_one(&mut *transaction)
            .await
            .map_err(|_| postgres_error("allocate item ordinals"))?;
            let mut query = QueryBuilder::<Postgres>::new(
                "INSERT INTO codex_thread_store_items (thread_id, ordinal, item) ",
            );
            query.push_values(
                persisted_items.iter().enumerate(),
                |mut row, (index, item)| {
                    row.push_bind(thread_id.to_string())
                        .push_bind(next_ordinal + i64::try_from(index).unwrap_or(i64::MAX))
                        .push_bind(Json(item));
                },
            );
            query
                .build()
                .execute(&mut *transaction)
                .await
                .map_err(|_| postgres_error("append items"))?;
        }
        transaction
            .commit()
            .await
            .map_err(|_| postgres_error("commit append"))
    }

    async fn load_history(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreResult<StoredThreadHistory> {
        let thread = self
            .load_thread(params.thread_id, params.include_archived)
            .await?;
        reject_paginated_history_mode(thread.history_mode)?;
        let items = sqlx::query_scalar::<_, Json<RolloutItem>>(
            "SELECT item FROM codex_thread_store_items WHERE thread_id = $1 ORDER BY ordinal ASC",
        )
        .bind(params.thread_id.to_string())
        .fetch_all(self.pool().await?)
        .await
        .map_err(|_| postgres_error("load history"))?
        .into_iter()
        .map(|item| item.0)
        .collect();
        Ok(StoredThreadHistory {
            thread_id: params.thread_id,
            items,
        })
    }

    async fn read_thread(&self, params: ReadThreadParams) -> ThreadStoreResult<StoredThread> {
        let mut thread = self
            .load_thread(params.thread_id, params.include_archived)
            .await?;
        if params.include_history {
            thread.history = Some(
                self.load_history(LoadThreadHistoryParams {
                    thread_id: params.thread_id,
                    include_archived: params.include_archived,
                })
                .await?,
            );
        }
        Ok(thread)
    }

    async fn list_threads(&self, params: ListThreadsParams) -> ThreadStoreResult<ThreadPage> {
        if params.page_size == 0 {
            return Err(ThreadStoreError::InvalidRequest {
                message: "thread page size must be greater than zero".to_string(),
            });
        }
        let offset = parse_cursor(params.cursor.as_deref())?;
        let pool = self.pool().await?;
        let mut threads = sqlx::query_scalar::<_, Json<StoredThread>>(
            "SELECT thread FROM codex_thread_store_threads",
        )
        .fetch_all(pool)
        .await
        .map_err(|_| postgres_error("list threads"))?
        .into_iter()
        .map(|thread| thread.0)
        .filter(|thread| thread.archived_at.is_some() == params.archived)
        .filter(|thread| {
            params.allowed_sources.is_empty() || params.allowed_sources.contains(&thread.source)
        })
        .filter(|thread| {
            params
                .model_providers
                .as_ref()
                .is_none_or(|model_providers| {
                    model_providers.is_empty() || model_providers.contains(&thread.model_provider)
                })
        })
        .filter(|thread| {
            params
                .cwd_filters
                .as_ref()
                .is_none_or(|cwd_filters| cwd_filters.contains(&thread.cwd))
        })
        .filter(|thread| matches_search_term(thread, params.search_term.as_deref()))
        .collect::<Vec<_>>();
        apply_relation_filter(&mut threads, params.relation_filter);
        sort_threads(&mut threads, params.sort_key, params.sort_direction);

        let total = threads.len();
        let items = threads
            .into_iter()
            .skip(offset)
            .take(params.page_size)
            .collect::<Vec<_>>();
        let next_offset = offset.saturating_add(items.len());
        Ok(ThreadPage {
            items,
            next_cursor: (next_offset < total).then(|| next_offset.to_string()),
        })
    }

    async fn update_thread_metadata(
        &self,
        params: UpdateThreadMetadataParams,
    ) -> ThreadStoreResult<StoredThread> {
        let pool = self.pool().await?;
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| postgres_error("begin metadata update"))?;
        let thread_id = params.thread_id;
        let mut thread = fetch_thread_for_update(&mut transaction, thread_id)
            .await?
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        if thread.archived_at.is_some() && !params.include_archived {
            return Err(archived_thread_error(thread_id));
        }
        let memory_mode = params.patch.memory_mode.map(memory_mode_as_str);
        apply_metadata_patch(&mut thread, params.patch);
        store_thread(&mut transaction, &thread, memory_mode).await?;
        transaction
            .commit()
            .await
            .map_err(|_| postgres_error("commit metadata update"))?;
        Ok(thread)
    }

    async fn set_archived(
        &self,
        thread_id: ThreadId,
        archived: bool,
    ) -> ThreadStoreResult<StoredThread> {
        let pool = self.pool().await?;
        let mut transaction = pool
            .begin()
            .await
            .map_err(|_| postgres_error("begin archive update"))?;
        let mut thread = fetch_thread_for_update(&mut transaction, thread_id)
            .await?
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        if archived {
            if thread.archived_at.is_some() {
                return Err(archived_thread_error(thread_id));
            }
            thread.archived_at = Some(Utc::now());
        } else {
            if thread.archived_at.is_none() {
                return Err(ThreadStoreError::InvalidRequest {
                    message: format!("thread {thread_id} is not archived"),
                });
            }
            thread.archived_at = None;
            thread.updated_at = Utc::now();
        }
        store_thread(&mut transaction, &thread, None).await?;
        transaction
            .commit()
            .await
            .map_err(|_| postgres_error("commit archive update"))?;
        Ok(thread)
    }

    async fn delete_thread(&self, params: DeleteThreadParams) -> ThreadStoreResult<()> {
        let result = sqlx::query("DELETE FROM codex_thread_store_threads WHERE thread_id = $1")
            .bind(params.thread_id.to_string())
            .execute(self.pool().await?)
            .await
            .map_err(|_| postgres_error("delete thread"))?;
        if result.rows_affected() == 0 {
            return Err(ThreadStoreError::ThreadNotFound {
                thread_id: params.thread_id,
            });
        }
        Ok(())
    }

    async fn load_thread(
        &self,
        thread_id: ThreadId,
        include_archived: bool,
    ) -> ThreadStoreResult<StoredThread> {
        let thread = fetch_thread(self.pool().await?, thread_id)
            .await?
            .ok_or(ThreadStoreError::ThreadNotFound { thread_id })?;
        if thread.archived_at.is_some() && !include_archived {
            return Err(archived_thread_error(thread_id));
        }
        Ok(thread)
    }

    async fn require_thread(&self, thread_id: ThreadId) -> ThreadStoreResult<()> {
        self.load_thread(thread_id, /*include_archived*/ true)
            .await
            .map(|_| ())
    }
}

impl ThreadStore for PostgresThreadStore {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn create_thread(&self, params: CreateThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::create_thread(self, params))
    }

    fn resume_thread(&self, params: ResumeThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::resume_thread(self, params))
    }

    fn append_items(&self, params: AppendThreadItemsParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::append_items(self, params))
    }

    fn persist_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::require_thread(self, thread_id))
    }

    fn flush_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::require_thread(self, thread_id))
    }

    fn shutdown_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::require_thread(self, thread_id))
    }

    fn discard_thread(&self, thread_id: ThreadId) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::require_thread(self, thread_id))
    }

    fn load_history(
        &self,
        params: LoadThreadHistoryParams,
    ) -> ThreadStoreFuture<'_, StoredThreadHistory> {
        Box::pin(PostgresThreadStore::load_history(self, params))
    }

    fn read_thread(&self, params: ReadThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(PostgresThreadStore::read_thread(self, params))
    }

    fn read_thread_by_rollout_path(
        &self,
        _params: ReadThreadByRolloutPathParams,
    ) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(async {
            Err(ThreadStoreError::Unsupported {
                operation: "read_thread_by_rollout_path",
            })
        })
    }

    fn list_threads(&self, params: ListThreadsParams) -> ThreadStoreFuture<'_, ThreadPage> {
        Box::pin(PostgresThreadStore::list_threads(self, params))
    }

    fn update_thread_metadata(
        &self,
        params: UpdateThreadMetadataParams,
    ) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(PostgresThreadStore::update_thread_metadata(self, params))
    }

    fn archive_thread(&self, params: ArchiveThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(async move {
            self.set_archived(params.thread_id, /*archived*/ true)
                .await
                .map(|_| ())
        })
    }

    fn unarchive_thread(&self, params: ArchiveThreadParams) -> ThreadStoreFuture<'_, StoredThread> {
        Box::pin(PostgresThreadStore::set_archived(
            self,
            params.thread_id,
            /*archived*/ false,
        ))
    }

    fn delete_thread(&self, params: DeleteThreadParams) -> ThreadStoreFuture<'_, ()> {
        Box::pin(PostgresThreadStore::delete_thread(self, params))
    }
}

fn stored_thread_from_create(params: CreateThreadParams) -> StoredThread {
    let now = Utc::now();
    StoredThread {
        thread_id: params.thread_id,
        extra_config: params.extra_config,
        rollout_path: None,
        forked_from_id: params.forked_from_id,
        parent_thread_id: params.parent_thread_id,
        preview: String::new(),
        name: None,
        model_provider: params.metadata.model_provider,
        model: None,
        reasoning_effort: None,
        created_at: now,
        updated_at: now,
        recency_at: now,
        archived_at: None,
        cwd: params.metadata.cwd.unwrap_or_default(),
        cli_version: String::new(),
        source: params.source,
        history_mode: params.history_mode,
        thread_source: params.thread_source,
        agent_nickname: None,
        agent_role: None,
        agent_path: None,
        git_info: None,
        approval_mode: AskForApproval::Never,
        permission_profile: PermissionProfile::read_only(),
        token_usage: None,
        first_user_message: None,
        history: None,
    }
}

async fn fetch_thread(
    pool: &PgPool,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<StoredThread>> {
    sqlx::query_scalar::<_, Json<StoredThread>>(
        "SELECT thread FROM codex_thread_store_threads WHERE thread_id = $1",
    )
    .bind(thread_id.to_string())
    .fetch_optional(pool)
    .await
    .map(|thread| thread.map(|thread| thread.0))
    .map_err(|_| postgres_error("read thread"))
}

async fn fetch_thread_for_update(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    thread_id: ThreadId,
) -> ThreadStoreResult<Option<StoredThread>> {
    sqlx::query_scalar::<_, Json<StoredThread>>(
        "SELECT thread FROM codex_thread_store_threads WHERE thread_id = $1 FOR UPDATE",
    )
    .bind(thread_id.to_string())
    .fetch_optional(&mut **transaction)
    .await
    .map(|thread| thread.map(|thread| thread.0))
    .map_err(|_| postgres_error("lock thread"))
}

async fn store_thread(
    transaction: &mut sqlx::Transaction<'_, Postgres>,
    thread: &StoredThread,
    memory_mode: Option<&'static str>,
) -> ThreadStoreResult<()> {
    sqlx::query(
        "UPDATE codex_thread_store_threads \
         SET thread = $2, memory_mode = COALESCE($3, memory_mode) \
         WHERE thread_id = $1",
    )
    .bind(thread.thread_id.to_string())
    .bind(Json(thread))
    .bind(memory_mode)
    .execute(&mut **transaction)
    .await
    .map_err(|_| postgres_error("store thread metadata"))?;
    Ok(())
}

fn append_result(
    existing_items: Vec<RolloutItem>,
    requested_items: Vec<RolloutItem>,
) -> ThreadStoreResult<()> {
    if append_items_match(existing_items.as_slice(), requested_items.as_slice())? {
        Ok(())
    } else {
        Err(ThreadStoreError::Conflict {
            message: "append id was already used for different items".to_string(),
        })
    }
}

fn apply_metadata_patch(thread: &mut StoredThread, patch: ThreadMetadataPatch) {
    if let Some(name) = patch.name {
        thread.name = name;
    }
    if let Some(rollout_path) = patch.rollout_path {
        thread.rollout_path = Some(rollout_path);
    }
    if let Some(preview) = patch.preview {
        thread.preview = preview;
    }
    if let Some(title) = patch.title {
        thread.name = Some(title);
    }
    if let Some(model_provider) = patch.model_provider {
        thread.model_provider = model_provider;
    }
    if let Some(model) = patch.model {
        thread.model = Some(model);
    }
    if let Some(reasoning_effort) = patch.reasoning_effort {
        thread.reasoning_effort = Some(reasoning_effort);
    }
    if let Some(created_at) = patch.created_at {
        thread.created_at = created_at;
    }
    if let Some(updated_at) = patch.updated_at {
        thread.updated_at = updated_at;
    }
    if let Some(recency_at) = patch.advance_recency_at {
        thread.recency_at = thread.recency_at.max(recency_at);
    }
    if let Some(source) = patch.source {
        thread.source = source;
    }
    if let Some(thread_source) = patch.thread_source {
        thread.thread_source = thread_source;
    }
    if let Some(agent_nickname) = patch.agent_nickname {
        thread.agent_nickname = agent_nickname;
    }
    if let Some(agent_role) = patch.agent_role {
        thread.agent_role = agent_role;
    }
    if let Some(agent_path) = patch.agent_path {
        thread.agent_path = agent_path;
    }
    if let Some(cwd) = patch.cwd {
        thread.cwd = cwd;
    }
    if let Some(cli_version) = patch.cli_version {
        thread.cli_version = cli_version;
    }
    if let Some(approval_mode) = patch.approval_mode {
        thread.approval_mode = approval_mode;
    }
    if let Some(permission_profile) = patch.permission_profile {
        thread.permission_profile = permission_profile;
    }
    if let Some(token_usage) = patch.token_usage {
        thread.token_usage = Some(token_usage);
    }
    if let Some(first_user_message) = patch.first_user_message {
        thread.first_user_message = Some(first_user_message);
    }
    if let Some(git_info_patch) = patch.git_info {
        apply_git_info_patch(thread, git_info_patch);
    }
}

fn apply_git_info_patch(thread: &mut StoredThread, patch: crate::GitInfoPatch) {
    let (mut sha, mut branch, mut origin_url) = match thread.git_info.take() {
        Some(git_info) => (
            git_info.commit_hash.map(|sha| sha.0),
            git_info.branch,
            git_info.repository_url,
        ),
        None => (None, None, None),
    };
    if let Some(next_sha) = patch.sha {
        sha = next_sha;
    }
    if let Some(next_branch) = patch.branch {
        branch = next_branch;
    }
    if let Some(next_origin_url) = patch.origin_url {
        origin_url = next_origin_url;
    }
    thread.git_info =
        (sha.is_some() || branch.is_some() || origin_url.is_some()).then(|| GitInfo {
            commit_hash: sha.as_deref().map(GitSha::new),
            branch,
            repository_url: origin_url,
        });
}

fn parse_cursor(cursor: Option<&str>) -> ThreadStoreResult<usize> {
    match cursor {
        None => Ok(0),
        Some(cursor) => cursor
            .parse()
            .map_err(|_| ThreadStoreError::InvalidRequest {
                message: "invalid PostgreSQL thread cursor".to_string(),
            }),
    }
}

fn matches_search_term(thread: &StoredThread, search_term: Option<&str>) -> bool {
    let Some(search_term) = search_term.map(str::trim).filter(|term| !term.is_empty()) else {
        return true;
    };
    let search_term = search_term.to_lowercase();
    thread.preview.to_lowercase().contains(search_term.as_str())
        || thread
            .name
            .as_deref()
            .is_some_and(|name| name.to_lowercase().contains(search_term.as_str()))
}

fn apply_relation_filter(
    threads: &mut Vec<StoredThread>,
    relation_filter: Option<ThreadRelationFilter>,
) {
    let Some(relation_filter) = relation_filter else {
        return;
    };
    match relation_filter {
        ThreadRelationFilter::DirectChildrenOf(parent_thread_id) => {
            threads.retain(|thread| thread.parent_thread_id == Some(parent_thread_id));
        }
        ThreadRelationFilter::DescendantsOf(ancestor_thread_id) => {
            let mut descendants = std::collections::HashSet::from([ancestor_thread_id]);
            loop {
                let mut discovered = false;
                for thread in threads.iter() {
                    if thread
                        .parent_thread_id
                        .is_some_and(|parent_thread_id| descendants.contains(&parent_thread_id))
                    {
                        discovered |= descendants.insert(thread.thread_id);
                    }
                }
                if !discovered {
                    break;
                }
            }
            threads.retain(|thread| {
                thread.thread_id != ancestor_thread_id && descendants.contains(&thread.thread_id)
            });
        }
    }
}

fn sort_threads(
    threads: &mut [StoredThread],
    sort_key: ThreadSortKey,
    sort_direction: SortDirection,
) {
    threads.sort_by(|left, right| {
        let comparison = match sort_key {
            ThreadSortKey::CreatedAt => left.created_at.cmp(&right.created_at),
            ThreadSortKey::UpdatedAt => left.updated_at.cmp(&right.updated_at),
            ThreadSortKey::RecencyAt => left.recency_at.cmp(&right.recency_at),
        }
        .then_with(|| left.thread_id.to_string().cmp(&right.thread_id.to_string()));
        match sort_direction {
            SortDirection::Asc => comparison,
            SortDirection::Desc => comparison.reverse(),
        }
    });
}

fn archived_thread_error(thread_id: ThreadId) -> ThreadStoreError {
    ThreadStoreError::InvalidRequest {
        message: format!("thread {thread_id} is archived"),
    }
}

fn memory_mode_as_str(memory_mode: ThreadMemoryMode) -> &'static str {
    match memory_mode {
        ThreadMemoryMode::Enabled => "enabled",
        ThreadMemoryMode::Disabled => "disabled",
    }
}

fn postgres_error(operation: &'static str) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("PostgreSQL thread store failed to {operation}"),
    }
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .is_some_and(|code| code == "23505")
}
