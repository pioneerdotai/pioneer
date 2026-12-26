use crate::{
    CreateTaskResultReviewerContextParams, RecordTaskResultReviewEventParams,
    RecordUserTaskResultReviewEventParams, TaskCreateContext, TaskExecutionContext,
    TaskExecutionHandle, TaskExecutor, TaskExecutorRecoveryOutcome, TaskExecutorStartOutcome,
    TaskMutationContext, TaskResultReviewActor, TaskReviewRuntimeConfig, TaskRuntime,
    TaskRuntimeConfig, TaskRuntimeResult, TaskWaitContext, WriteLockDecision,
};
use async_trait::async_trait;
use pioneer_crud::{
    ArtifactBindingTargetRecord, CrudStore, IngestArtifactMetadataRecord, NewArtifactBlobRecord,
    TaskEventAppendStatus, TaskOccurrenceTerminalRepairOutcome,
};
use pioneer_protocol::{
    ArtifactBindingDirection, ArtifactBindingKind, ArtifactCreatedByKind, ArtifactKind,
    ArtifactRole, TaskAcceptParams, TaskAgentInput, TaskAgentInputVariable, TaskAgentPrompt,
    TaskAgentReviewMode, TaskAgentReviewPolicy, TaskAgentSecurityCap, TaskAgentSpecInput,
    TaskAgentToolPolicy, TaskAgentWriteMode, TaskArtifact, TaskAttachmentMode, TaskCancelParams,
    TaskConcurrencyConflictPolicy, TaskConcurrencyPolicy, TaskCreateParams, TaskDeliveriesParams,
    TaskDeliveryMode, TaskDeliveryPolicy, TaskDeliveryStatus, TaskDetachParams, TaskError,
    TaskErrorClass, TaskEventPayload, TaskEventsParams, TaskExecutorKind, TaskLifecyclePolicy,
    TaskOccurrenceContract, TaskOccurrenceStatus, TaskOwnerKind, TaskParentTerminalAction,
    TaskPauseParams, TaskRescheduleParams, TaskRescheduleReason, TaskResourceBudget, TaskResult,
    TaskResultCandidate, TaskResultCandidateStatus, TaskResultReviewDecision,
    TaskResultReviewEventKind, TaskResultReviewResolutionStrategy, TaskResultReviewerKind,
    TaskResultReviewerSpec, TaskResumeParams, TaskRetryBackoffKind, TaskRetryPolicy,
    TaskReviseParams, TaskRun, TaskRunExecutionStatus, TaskRunStatus, TaskRunThreadBinding,
    TaskRunThreadBindingKind, TaskRunTurn, TaskRunTurnKind, TaskRunTurnStatus, TaskStatus,
    TaskThreadLineage, TaskTriggerCatchUpPolicy, TaskTriggerInput, TaskTriggerSpec,
    TaskTriggerStatus, TaskUpdateParams, TaskValue, TaskWaitMode, TaskWaitParams,
    TaskWaitReviewAction, TaskWaitRevisionBlockedReason, ThreadLineage, TurnFilesystemAccess,
    TurnFilesystemSandboxEntry, TurnNetworkPolicySnapshot, TurnPermissionMode,
    TurnProcessPolicySnapshot, TurnSandboxMode,
};
use sea_orm::{
    ActiveValue::Set, ConnectionTrait, DatabaseBackend, EntityTrait, Statement, TransactionTrait,
};
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::{Barrier, Notify};
use tokio::time::{Duration, timeout};

const TEST_WORKSPACE_ID: &str = "ws_tasks";
const TEST_PRINCIPAL_ID: &str = "P00000000000000000001";
const TEST_PARENT_EXECUTION_ID: &str = "E12345678901234567890";
const TEST_PARENT_THREAD_ID: &str = "H12345678901234567890";
const TEST_PARENT_TURN_ID: &str = "T12345678901234567890";
const TEST_REVIEWER_EXECUTION_ID: &str = "E22345678901234567890";
const TEST_REVIEWER_THREAD_ID: &str = "H22345678901234567890";
const TEST_PRESENTATION_SNAPSHOT_ID: &str = "S12345678901234567890";

#[derive(Default)]
struct CompletingSystemExecutor;

#[async_trait]
impl TaskExecutor for CompletingSystemExecutor {
    fn kind(&self) -> TaskExecutorKind {
        TaskExecutorKind::System
    }

    async fn start_run(
        &self,
        _context: TaskExecutionContext,
        run: TaskRun,
        handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorStartOutcome> {
        handle.mark_started(run.created_at).await?;
        handle
            .complete_run(
                Some(TaskResult {
                    summary: Some(format!("completed run {}", run.run_number)),
                    data: Some(TaskValue::Integer(run.run_number)),
                    artifacts: Vec::new(),
                    completed_by_run_id: Some(run.id.clone()),
                }),
                run.created_at,
            )
            .await?;
        Ok(TaskExecutorStartOutcome::Started)
    }

    async fn cancel_run(
        &self,
        _context: TaskExecutionContext,
        _run_id: &str,
        _reason: &str,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<()> {
        Ok(())
    }

    async fn recover_run(
        &self,
        _context: TaskExecutionContext,
        _run: TaskRun,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorRecoveryOutcome> {
        Ok(TaskExecutorRecoveryOutcome::LeftUnchanged)
    }
}

#[derive(Default)]
struct FailingSystemExecutor;

#[async_trait]
impl TaskExecutor for FailingSystemExecutor {
    fn kind(&self) -> TaskExecutorKind {
        TaskExecutorKind::System
    }

    async fn start_run(
        &self,
        _context: TaskExecutionContext,
        run: TaskRun,
        handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorStartOutcome> {
        handle.mark_started(run.created_at).await?;
        handle
            .fail_run(
                Some(TaskError {
                    recovery_diagnostic: None,
                    code: "test_failure".to_owned(),
                    message: "test failure".to_owned(),
                    class: TaskErrorClass::Internal,
                    details: None,
                    failed_run_id: Some(run.id.clone()),
                }),
                run.created_at,
            )
            .await?;
        Ok(TaskExecutorStartOutcome::Started)
    }

    async fn cancel_run(
        &self,
        _context: TaskExecutionContext,
        _run_id: &str,
        _reason: &str,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<()> {
        Ok(())
    }

    async fn recover_run(
        &self,
        _context: TaskExecutionContext,
        _run: TaskRun,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorRecoveryOutcome> {
        Ok(TaskExecutorRecoveryOutcome::LeftUnchanged)
    }
}

#[derive(Clone)]
struct SlowAgentExecutor {
    store: Arc<CrudStore>,
    starts: Arc<AtomicUsize>,
    release: Arc<Notify>,
}

#[async_trait]
impl TaskExecutor for SlowAgentExecutor {
    fn kind(&self) -> TaskExecutorKind {
        TaskExecutorKind::Agent
    }

    async fn start_run(
        &self,
        _context: TaskExecutionContext,
        run: TaskRun,
        handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorStartOutcome> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.release.notified().await;
        persist_mock_agent_execution(self.store.clone(), &run).await;
        handle.mark_started(run.created_at).await?;
        handle
            .complete_run(
                Some(TaskResult {
                    summary: Some("agent complete".to_owned()),
                    data: None,
                    artifacts: Vec::new(),
                    completed_by_run_id: Some(run.id.clone()),
                }),
                run.created_at,
            )
            .await?;
        Ok(TaskExecutorStartOutcome::Started)
    }

    async fn cancel_run(
        &self,
        _context: TaskExecutionContext,
        _run_id: &str,
        _reason: &str,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<()> {
        Ok(())
    }
}

#[derive(Clone)]
struct LineageRecordingAgentExecutor {
    store: Arc<CrudStore>,
    starts: Arc<AtomicUsize>,
    recoveries: Arc<AtomicUsize>,
    release: Arc<Notify>,
}

#[async_trait]
impl TaskExecutor for LineageRecordingAgentExecutor {
    fn kind(&self) -> TaskExecutorKind {
        TaskExecutorKind::Agent
    }

    async fn start_run(
        &self,
        _context: TaskExecutionContext,
        run: TaskRun,
        handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorStartOutcome> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        let execution = handle
            .load_execution()
            .await?
            .expect("agent execution should be reserved before start");
        handle.mark_started(run.created_at).await?;
        let child_thread_id = pioneer_protocol::generate_id(21);
        let child_turn_id = pioneer_protocol::generate_id(21);
        seed_task_turn(&self.store, "parent_thread", "parent_turn", "completed").await;
        seed_task_turn(&self.store, &child_thread_id, &child_turn_id, "in_progress").await;
        let lineage = TaskThreadLineage {
            child_thread_id: child_thread_id.clone(),
            parent_thread_id: "parent_thread".to_owned(),
            root_thread_id: "parent_thread".to_owned(),
            depth: 1,
            origin_kind: Some("task_run".to_owned()),
            created_by_thread_id: Some("parent_thread".to_owned()),
            created_by_turn_id: Some("parent_turn".to_owned()),
            created_at: run.created_at,
        };
        let binding = TaskRunThreadBinding {
            id: format!("test_binding_{}", run.id),
            task_id: run.task_id.clone(),
            run_id: run.id.clone(),
            execution_id: Some(execution.id.clone()),
            thread_id: child_thread_id.clone(),
            binding_kind: TaskRunThreadBindingKind::PrimaryExecutor,
            created_at: run.created_at,
        };
        let task_run_turn = TaskRunTurn {
            id: format!("test_turn_{child_turn_id}"),
            task_id: run.task_id.clone(),
            run_id: run.id.clone(),
            execution_id: Some(execution.id),
            thread_id: child_thread_id,
            turn_id: child_turn_id,
            kind: TaskRunTurnKind::Initial,
            round: 0,
            sequence: 0,
            status: TaskRunTurnStatus::InProgress,
            reviews_candidate_id: None,
            requested_by_candidate_id: None,
            requested_by_review_event_id: None,
            created_at: run.created_at,
            started_at: Some(run.created_at),
            completed_at: None,
        };
        handle
            .link_child_thread_with_runtime(lineage, binding, task_run_turn, run.created_at)
            .await?;
        self.release.notified().await;
        persist_mock_agent_execution(self.store.clone(), &run).await;
        handle
            .complete_run(
                Some(TaskResult {
                    summary: Some("lineage executor complete".to_owned()),
                    data: None,
                    artifacts: Vec::new(),
                    completed_by_run_id: Some(run.id.clone()),
                }),
                run.created_at.saturating_add(1),
            )
            .await?;
        Ok(TaskExecutorStartOutcome::Started)
    }

    async fn cancel_run(
        &self,
        _context: TaskExecutionContext,
        _run_id: &str,
        _reason: &str,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<()> {
        Ok(())
    }

    async fn recover_run(
        &self,
        _context: TaskExecutionContext,
        _run: TaskRun,
        handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorRecoveryOutcome> {
        self.recoveries.fetch_add(1, Ordering::SeqCst);
        assert!(handle.load_execution().await?.is_some());
        Ok(TaskExecutorRecoveryOutcome::AlreadyRunning)
    }
}

#[derive(Default)]
struct CancellationFailingSystemExecutor;

#[async_trait]
impl TaskExecutor for CancellationFailingSystemExecutor {
    fn kind(&self) -> TaskExecutorKind {
        TaskExecutorKind::System
    }

    async fn start_run(
        &self,
        _context: TaskExecutionContext,
        run: TaskRun,
        handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorStartOutcome> {
        handle.mark_started(run.created_at).await?;
        handle
            .fail_run(
                Some(TaskError {
                    recovery_diagnostic: None,
                    code: "child_turn_cancelled".to_owned(),
                    message: "task cancelled".to_owned(),
                    class: TaskErrorClass::Cancelled,
                    details: None,
                    failed_run_id: Some(run.id.clone()),
                }),
                run.created_at,
            )
            .await?;
        Ok(TaskExecutorStartOutcome::Started)
    }

    async fn cancel_run(
        &self,
        _context: TaskExecutionContext,
        _run_id: &str,
        _reason: &str,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<()> {
        Ok(())
    }
}

pub(crate) async fn postgres_runtime(fixture: &pioneer_postgres_test::TestDatabase) -> TaskRuntime {
    TaskRuntime::new(postgres_task_store(fixture).await)
}

pub(crate) async fn postgres_runtime_with_review(
    fixture: &pioneer_postgres_test::TestDatabase,
) -> TaskRuntime {
    TaskRuntime::new_with_config(postgres_task_store(fixture).await, test_review_config())
}

async fn postgres_task_store(fixture: &pioneer_postgres_test::TestDatabase) -> Arc<CrudStore> {
    let writer = fixture.connection();
    seed_postgres_task_fixture(writer).await;
    let reader = fixture
        .connect_read_only()
        .await
        .expect("read-only PostgreSQL fixture");
    Arc::new(CrudStore::new(
        pioneer_postgres_pools::PostgresDatabase::new(reader, writer.clone()),
    ))
}

async fn seed_postgres_task_fixture(connection: &sea_orm::DatabaseConnection) {
    connection
        .execute_unprepared("UPDATE workspace SET is_current=false WHERE is_current")
        .await
        .expect("clear the seeded current workspace");
    seed_task_test_workspace(connection).await;
}

fn test_review_config() -> TaskRuntimeConfig {
    TaskRuntimeConfig {
        review: TaskReviewRuntimeConfig {
            enabled: true,
            allow_task_create_review_policy: true,
            default_max_revision_rounds: Some(2),
            auto_accept_after_seconds: 300,
        },
    }
}

async fn seed_task_test_workspace(connection: &sea_orm::DatabaseConnection) {
    let now = pioneer_crud::utc_now();
    pioneer_entity::workspace::Entity::insert(pioneer_entity::workspace::ActiveModel {
        id: Set(TEST_WORKSPACE_ID.to_owned()),
        name: Set("Tasks Test Workspace".to_owned()),
        is_active: Set(true),
        is_current: Set(true),
        created_at: Set(now.clone()),
        updated_at: Set(now),
        recent_window_hours: sea_orm::NotSet,
    })
    .exec(connection)
    .await
    .expect("Tasks test workspace should seed");
    pioneer_crud::ensure_pioneer_for_workspace(connection, TEST_WORKSPACE_ID, now)
        .await
        .expect("Tasks test workspace should seed its reserved Pioneer identity");
}

#[tokio::test]
async fn task_event_idempotency_rejects_conflicting_duplicate_key_for_task() {
    pioneer_postgres_test::with_database(async |fixture| {
        let store = postgres_task_store(fixture).await;
        fixture
            .connection()
            .execute_unprepared(
                "INSERT INTO task(id,workspace_id,owner_kind,executor_kind,status,title,goal)
         VALUES ('task_0000000000001','ws_tasks','workspace','system','running','Test','Test')",
            )
            .await?;
        let run = idempotency_test_run(TaskRunStatus::Queued, 1);

        let inserted = store
            .append_task_event(
                TaskEventPayload::RunCreated {
                    run: run.clone(),
                    agent_spec: None,
                },
                1_700_000_000,
            )
            .await
            .expect("first keyed event should insert");
        assert_eq!(inserted.append_status, TaskEventAppendStatus::Inserted);

        let replay = store
            .append_task_event(
                TaskEventPayload::RunCreated {
                    run: run.clone(),
                    agent_spec: None,
                },
                1_700_000_001,
            )
            .await
            .expect("identical keyed event should be idempotent");
        assert_eq!(replay.append_status, TaskEventAppendStatus::AlreadyExists);

        let duplicate = store
            .append_task_event(
                TaskEventPayload::RunCreated {
                    run: idempotency_test_run(TaskRunStatus::Queued, 2),
                    agent_spec: None,
                },
                1_700_000_002,
            )
            .await;

        assert!(
            duplicate.is_err(),
            "task event idempotency must reject a different payload for the same key"
        );
        Ok(())
    })
    .await
    .unwrap();
}

fn idempotency_test_run(status: TaskRunStatus, run_number: i64) -> TaskRun {
    TaskRun {
        trigger_input: None,
        id: "run_00000000000001".to_owned(),
        task_id: "task_0000000000001".to_owned(),
        trigger_id: None,
        parent_run_id: None,
        run_group_id: "run_group_00000001".to_owned(),
        attempt_number: 1,
        retry_of_run_id: None,
        ready_at: Some(1_700_000_000),
        run_number,
        status,
        executor_kind: TaskExecutorKind::System,
        started_at: None,
        completed_at: None,
        heartbeat_at: None,
        locked_by: None,
        lock_expires_at: None,
        result: None,
        error: None,
        created_at: 1_700_000_000,
        updated_at: 1_700_000_000,
    }
}

fn create_params(spec: TaskTriggerSpec) -> TaskCreateParams {
    TaskCreateParams {
        workspace_id: TEST_WORKSPACE_ID.to_owned(),
        owner_kind: TaskOwnerKind::Workspace,
        owner_id: Some(TEST_WORKSPACE_ID.to_owned()),
        created_by_thread_id: None,
        created_by_turn_id: None,
        parent_task_id: None,
        executor_kind: TaskExecutorKind::System,
        title: "Task".to_owned(),
        goal: "Do the task".to_owned(),
        priority: 0,
        trigger: TaskTriggerInput { spec },
        launch: None,
        agent_spec: None,
        lifecycle_policy: None,
        delivery_policy: None,
        retry_policy: None,
        timeout_policy: None,
        concurrency_policy: None,
        metadata: None,
    }
}

#[test]
fn oversized_task_title_is_a_definitive_admission_error() {
    let mut params = create_params(TaskTriggerSpec::Immediate);
    params.title = "я".repeat(crate::MAX_TASK_TITLE_BYTES / 2);
    let validator = crate::admission::TaskAdmissionNormalizer::new();
    validator.validate_create(&params).unwrap();
    params.title.push('!');
    assert!(
        validator
            .validate_create(&params)
            .unwrap_err()
            .is::<crate::TaskContractLimit>()
    );
}

#[test]
fn task_create_budget_counts_utf8_and_json_escaping_at_exact_boundary() {
    let validator = crate::admission::TaskAdmissionNormalizer::new();
    for sample in ["Ж", "\\", "\"", "\u{0001}", "Ж\\\"\u{0001}"] {
        let mut params = create_params(TaskTriggerSpec::Immediate);
        params.goal = sample.repeat(1_000);
        // Derive the padding from the complete serialized request, including
        // every field. An extra ASCII byte must cross the fixed public budget.
        let remaining = 524_288 - serde_json::to_vec(&params).unwrap().len();
        params.goal.push_str(&"x".repeat(remaining));
        assert_eq!(serde_json::to_vec(&params).unwrap().len(), 524_288);
        validator
            .validate_create(&params)
            .expect("exactly 512 KiB must fit");
        params.goal.push('x');
        assert_eq!(serde_json::to_vec(&params).unwrap().len(), 524_289);
        assert!(
            validator
                .validate_create(&params)
                .unwrap_err()
                .is::<crate::TaskContractLimit>()
        );
    }
}

fn test_agent_launch_facts() -> (
    pioneer_protocol::AgentLaunchSelection,
    pioneer_protocol::AgentIdentityProjection,
    pioneer_protocol::AgentExecutionProfileProjection,
    crate::TaskAgentAuthorizationGrantSeed,
) {
    let identity = pioneer_protocol::AgentIdentityProjection::new(
        pioneer_protocol::AgentIdentityId::new("A12345678901234567890".to_owned())
            .expect("valid test Agent identity id"),
        pioneer_protocol::AgentIdentitySourceKind::NativeAgent,
        "Tasks Test Agent",
        "tasks-test-agent",
        None,
        None,
        1,
        "tasks-test-agent-v1",
    )
    .expect("valid test Agent identity");
    let profile = pioneer_protocol::AgentExecutionProfileProjection {
        id: pioneer_protocol::AgentExecutionProfileId::new("P12345678901234567890".to_owned())
            .expect("valid test Agent execution profile id"),
        compatible_agent_identity_ids: vec![identity.id.clone()],
        backend: pioneer_protocol::AgentExecutionProfileBackend::ApiProvider,
        provider_id: "openai".to_owned(),
        model_id: "test-model".to_owned(),
        provider_display_name: "OpenAI".to_owned(),
        model_display_name: "Test Model".to_owned(),
        allowed_reasoning: Vec::new(),
        allowed_permission_profiles: vec![TurnPermissionMode::AutoAcceptEdits],
        catalog_generation: 1,
        policy_generation: 1,
        fingerprint: "tasks-test-profile-v1".to_owned(),
    };
    let launch = pioneer_protocol::AgentLaunchSelection {
        agent: pioneer_protocol::AgentIdentitySelection::Exact {
            agent_identity_id: identity.id.clone(),
        },
        execution: pioneer_protocol::AgentExecutionSelection {
            profile: pioneer_protocol::AgentExecutionProfileSelection::Exact {
                profile_id: profile.id.clone(),
            },
            reasoning: None,
            permission_profile: None,
            skill_ids: Vec::new(),
            mcp_server_ids: Vec::new(),
            selected_capabilities: Vec::new(),
        },
    };
    let child_launch_grant =
        pioneer_protocol::ChildAgentLaunchGrantSet::new(vec![identity.clone()])
            .expect("valid test child launch grant");
    let authorization = crate::TaskAgentAuthorizationGrantSeed {
        role_key: "tasks_test_role".to_owned(),
        policy_generation: 1,
        allowed_actions: vec!["task.execute".to_owned()],
        fingerprint: "a".repeat(64),
        child_launch_grant,
    };
    (launch, identity, profile, authorization)
}

fn version_one_test_agent_child_launch_grant() -> serde_json::Value {
    // Independent historical V1 wire fixture. Its fingerprint was computed
    // from the released V1 canonical tuple, not by the current implementation.
    serde_json::json!({
        "version": 1,
        "identities": [{
            "id": "A12345678901234567890",
            "source_kind": "native_agent",
            "display_name": "Tasks Test Agent",
            "nickname": "tasks-test-agent",
            "source_revision": 1,
            "source_fingerprint": "tasks-test-agent-v1"
        }],
        "allowInheritParentIdentity": false,
        "allowServerDerivedEphemeral": false,
        "profiles": [{
            "id": "P12345678901234567890",
            "compatibleAgentIdentityIds": ["A12345678901234567890"],
            "backend": "api_provider",
            "providerId": "openai",
            "modelId": "test-model",
            "providerDisplayName": "OpenAI",
            "modelDisplayName": "Test Model",
            "allowedReasoning": [],
            "allowedPermissionProfiles": ["auto_accept_edits"],
            "catalogGeneration": 1,
            "policyGeneration": 1,
            "fingerprint": "tasks-test-profile-v1"
        }],
        "allowInheritParentProfile": false,
        "skillIds": [],
        "mcpServerIds": [],
        "maxPermissionProfile": {
            "mode": "supervised",
            "effective_policy": {
                "default_behavior": "ask",
                "file_read": "allow",
                "file_write": "ask",
                "shell_command": "ask",
                "network": "ask",
                "mcp_read": "allow",
                "mcp_write_or_unknown": "ask",
                "dynamic_skill_tool": "ask",
                "computer_use": "ask",
                "task_subagent": "ask"
            }
        },
        "maxReasoning": { "allowed": [] },
        "fingerprint": "170a497c113905b69cc6d131124ac19c6a2d5de4125e1193862c308309993971"
    })
}

fn configure_agent_task(params: &mut TaskCreateParams) {
    params.executor_kind = TaskExecutorKind::Agent;
    params.launch = Some(test_agent_launch_facts().0);
}

fn test_agent_presentation_snapshot(
    execution_id: &str,
) -> pioneer_protocol::AgentPresentationSnapshot {
    let (_, identity, _, _) = test_agent_launch_facts();
    pioneer_protocol::AgentPresentationSnapshot {
        agent_identity_id: identity.id,
        agent_execution_id: pioneer_protocol::AgentExecutionId::new(execution_id.to_owned())
            .expect("valid test Agent execution id"),
        identity_source_kind: identity.source_kind,
        identity_source_revision: identity.source_revision,
        display_name: identity.display_name,
        nickname: identity.nickname,
        avatar_revision: identity.avatar_revision,
        role_label: identity.role_label,
    }
}

async fn seed_task_turn(store: &CrudStore, thread_id: &str, turn_id: &str, status: &str) {
    use pioneer_entity::{thread, turn};
    use sea_orm::sea_query::OnConflict;

    let database = store.database_connection();
    let tx = database.begin().await.expect("begin test conversation");
    thread::Entity::insert(thread::ActiveModel {
        id: Set(thread_id.into()),
        workspace_id: Set(TEST_WORKSPACE_ID.into()),
        preview: Set(String::new()),
        mode: Set("agent".into()),
        model: Set("test-model".into()),
        model_provider: Set("test-provider".into()),
        status: Set("active".into()),
        ..Default::default()
    })
    .on_conflict(
        OnConflict::column(thread::Column::Id)
            .do_nothing()
            .to_owned(),
    )
    .exec_without_returning(&tx)
    .await
    .expect("insert test thread");
    turn::Entity::insert(turn::ActiveModel {
        id: Set(turn_id.into()),
        thread_id: Set(thread_id.into()),
        status: Set(status.into()),
        ..Default::default()
    })
    .on_conflict(OnConflict::column(turn::Column::Id).do_nothing().to_owned())
    .exec_without_returning(&tx)
    .await
    .expect("insert test turn");
    tx.commit().await.expect("commit test conversation");
}

async fn persist_test_agent_turn(
    runtime: &TaskRuntime,
    execution_id: &str,
    thread_id: &str,
    turn_id: &str,
    parent_execution_id: Option<&str>,
) {
    let store = runtime.service().store();
    let database = store.database_connection();
    let tx = database.begin().await.expect("open test Agent transaction");
    let now = pioneer_crud::utc_now();
    let (launch, identity, profile, _) = test_agent_launch_facts();
    let snapshot = test_agent_presentation_snapshot(execution_id);

    pioneer_crud::ensure_agent_identity(
        &tx,
        &pioneer_crud::AgentIdentityInput {
            id: identity.id.as_str().to_owned(),
            workspace_id: TEST_WORKSPACE_ID.to_owned(),
            source_kind: pioneer_crud::SOURCE_NATIVE_AGENT.to_owned(),
            source_id: "tasks-test-agent".to_owned(),
            source_revision: i64::try_from(identity.source_revision)
                .expect("test identity revision should fit i64"),
            source_fingerprint: identity.source_fingerprint.clone(),
            now: now.clone(),
        },
    )
    .await
    .expect("test Agent identity should persist");
    pioneer_crud::insert_presentation_snapshot(
        &tx,
        &pioneer_crud::PresentationSnapshotInput {
            id: TEST_PRESENTATION_SNAPSHOT_ID.to_owned(),
            agent_identity_id: identity.id.as_str().to_owned(),
            source_revision: i64::try_from(identity.source_revision)
                .expect("test identity revision should fit i64"),
            source_fingerprint: identity.source_fingerprint.clone(),
            display_name: snapshot.display_name.clone(),
            nickname: snapshot.nickname.clone(),
            avatar_revision: snapshot.avatar_revision.clone(),
            role_label: snapshot.role_label.clone(),
            now: now.clone(),
        },
    )
    .await
    .expect("test Agent presentation should persist");
    pioneer_crud::insert_agent_execution(
        &tx,
        &pioneer_crud::AgentExecutionInput {
            id: execution_id.to_owned(),
            workspace_id: TEST_WORKSPACE_ID.to_owned(),
            agent_identity_id: identity.id.as_str().to_owned(),
            identity_source_revision: i64::try_from(identity.source_revision)
                .expect("test identity revision should fit i64"),
            identity_source_fingerprint: identity.source_fingerprint,
            parent_execution_id: parent_execution_id.map(str::to_owned),
            parent_task_id: None,
            parent_thread_id: parent_execution_id.map(|_| TEST_PARENT_THREAD_ID.to_owned()),
            home_root_thread_id: Some(TEST_PARENT_THREAD_ID.to_owned()),
            linked_task_id: None,
            work_graph_root_execution_id: parent_execution_id.unwrap_or(execution_id).to_owned(),
            requested_identity_selection_json: serde_json::to_string(&launch.agent)
                .expect("test identity selection should serialize"),
            requested_profile_selection_json: serde_json::to_string(&launch.execution.profile)
                .expect("test profile selection should serialize"),
            resolved_profile_id: Some(profile.id.as_str().to_owned()),
            resolved_profile_fingerprint: Some(profile.fingerprint),
            presentation_snapshot_id: Some(TEST_PRESENTATION_SNAPSHOT_ID.to_owned()),
            authorization_context_fingerprint: "b".repeat(64),
            execution_generation: 1,
            status: "running".to_owned(),
            now: now.clone(),
        },
    )
    .await
    .expect("test Agent execution should persist");
    tx.commit().await.expect("commit test Agent transaction");

    let actor =
        pioneer_protocol::PersistedActorRef::AgentExecution(snapshot.agent_execution_id.clone());
    let thread = pioneer_protocol::Thread {
        context_window: None,
        service_mode: None,
        context_authority: None,
        workspace_id: TEST_WORKSPACE_ID.to_owned(),
        id: thread_id.to_owned(),
        name: None,
        preview: String::new(),
        preview_author: None,
        mode: pioneer_protocol::ThreadMode::Agent,
        model: profile.model_id,
        model_provider: profile.provider_id,
        reasoning_effort: None,
        created_at: 1_700_000_000,
        updated_at: 1_700_000_000,
        status: pioneer_protocol::ThreadStatus::Active,
        origin_kind: pioneer_protocol::ThreadOriginKind::User,
        sidebar_visibility: pioneer_protocol::ThreadSidebarVisibility::Visible,
        agent_nickname: None,
        agent_role: None,
        visibility: None,
        turns: Vec::new(),
    };
    let turn = pioneer_protocol::Turn {
        work_owner: Default::default(),
        id: turn_id.to_owned(),
        status: pioneer_protocol::TurnStatus::InProgress,
        turn_kind: pioneer_protocol::TurnKind::Conversation,
        origin: pioneer_protocol::TurnOrigin::User,
        mode: pioneer_protocol::ThreadMode::Agent,
        author: Some(snapshot.to_turn_author_snapshot()),
        reply_to_turn_id: None,
        mentions: Vec::new(),
        message_revision: 0,
        message_deleted: false,
        error: None,
        prompt_manifest: None,
        permission_profile: pioneer_protocol::default_turn_permission_profile_snapshot(),
    };
    store
        .upsert_thread_model(&thread, actor.clone())
        .await
        .expect("test Agent thread should persist");
    store
        .materialize_turn_start(
            &thread,
            pioneer_protocol::SandboxMode::FullAccess,
            &turn,
            &[],
            actor,
        )
        .await
        .expect("test Agent turn should persist");
    pioneer_crud::insert_agent_turn_response(
        &database,
        &pioneer_crud::AgentTurnResponseInput {
            turn_id: turn_id.to_owned(),
            execution_id: execution_id.to_owned(),
            presentation_snapshot_id: TEST_PRESENTATION_SNAPSHOT_ID.to_owned(),
            now,
        },
    )
    .await
    .expect("test Agent turn response should persist");
}

async fn persist_test_child_agent_execution(runtime: &TaskRuntime, execution_id: &str) {
    let store = runtime.service().store();
    let database = store.database_connection();
    let tx = database.begin().await.expect("open test Agent transaction");
    let now = pioneer_crud::utc_now();
    let (launch, identity, profile, _) = test_agent_launch_facts();
    let snapshot = test_agent_presentation_snapshot(execution_id);

    pioneer_crud::ensure_agent_identity(
        &tx,
        &pioneer_crud::AgentIdentityInput {
            id: identity.id.as_str().to_owned(),
            workspace_id: TEST_WORKSPACE_ID.to_owned(),
            source_kind: pioneer_crud::SOURCE_NATIVE_AGENT.to_owned(),
            source_id: "tasks-test-agent".to_owned(),
            source_revision: i64::try_from(identity.source_revision)
                .expect("test identity revision should fit i64"),
            source_fingerprint: identity.source_fingerprint.clone(),
            now: now.clone(),
        },
    )
    .await
    .expect("test child Agent identity should persist");
    pioneer_crud::insert_presentation_snapshot(
        &tx,
        &pioneer_crud::PresentationSnapshotInput {
            id: TEST_PRESENTATION_SNAPSHOT_ID.to_owned(),
            agent_identity_id: identity.id.as_str().to_owned(),
            source_revision: i64::try_from(identity.source_revision)
                .expect("test identity revision should fit i64"),
            source_fingerprint: identity.source_fingerprint.clone(),
            display_name: snapshot.display_name,
            nickname: snapshot.nickname,
            avatar_revision: snapshot.avatar_revision,
            role_label: snapshot.role_label,
            now: now.clone(),
        },
    )
    .await
    .expect("test child Agent presentation should persist");
    pioneer_crud::insert_agent_execution(
        &tx,
        &pioneer_crud::AgentExecutionInput {
            id: execution_id.to_owned(),
            workspace_id: TEST_WORKSPACE_ID.to_owned(),
            agent_identity_id: identity.id.as_str().to_owned(),
            identity_source_revision: i64::try_from(identity.source_revision)
                .expect("test identity revision should fit i64"),
            identity_source_fingerprint: identity.source_fingerprint,
            parent_execution_id: Some(TEST_PARENT_EXECUTION_ID.to_owned()),
            parent_task_id: None,
            parent_thread_id: Some(TEST_PARENT_THREAD_ID.to_owned()),
            home_root_thread_id: Some(TEST_PARENT_THREAD_ID.to_owned()),
            linked_task_id: None,
            work_graph_root_execution_id: TEST_PARENT_EXECUTION_ID.to_owned(),
            requested_identity_selection_json: serde_json::to_string(&launch.agent)
                .expect("test identity selection should serialize"),
            requested_profile_selection_json: serde_json::to_string(&launch.execution.profile)
                .expect("test profile selection should serialize"),
            resolved_profile_id: Some(profile.id.as_str().to_owned()),
            resolved_profile_fingerprint: Some(profile.fingerprint),
            presentation_snapshot_id: Some(TEST_PRESENTATION_SNAPSHOT_ID.to_owned()),
            authorization_context_fingerprint: "b".repeat(64),
            execution_generation: 1,
            status: "running".to_owned(),
            now,
        },
    )
    .await
    .expect("test child Agent execution should persist");
    tx.commit().await.expect("commit test Agent transaction");
}

async fn persist_mock_agent_execution(store: Arc<CrudStore>, run: &TaskRun) {
    let fixture_runtime = TaskRuntime::new(store.clone());
    persist_test_agent_turn(
        &fixture_runtime,
        TEST_PARENT_EXECUTION_ID,
        TEST_PARENT_THREAD_ID,
        TEST_PARENT_TURN_ID,
        None,
    )
    .await;
    let execution = store
        .load_execution_for_run(&run.id)
        .await
        .unwrap()
        .unwrap();
    persist_test_child_agent_execution(&fixture_runtime, &execution.id).await;
    let db = store.database_connection();
    db.execute_raw(Statement::from_sql_and_values(
        DatabaseBackend::Postgres,
        "UPDATE agent_execution SET parent_task_id=$1 WHERE id=$2",
        [run.task_id.clone().into(), execution.id.clone().into()],
    ))
    .await
    .unwrap();
    let mut occurrence = store
        .get_task_occurrence_contract_by_run(&run.id)
        .await
        .unwrap()
        .unwrap();
    occurrence.agent_execution_id = Some(execution.id);
    occurrence.work_graph_root_execution_id = Some(TEST_PARENT_EXECUTION_ID.into());
    occurrence.root_resource_scope_id = Some(TEST_PARENT_EXECUTION_ID.into());
    store
        .upsert_task_occurrence_contract(&occurrence, run.created_at)
        .await
        .unwrap();
}

/// Produces the explicit positive authority seed required by Agent Tasks in
/// service-level tests. The Tasks crate deliberately treats the serialized
/// authorization context as opaque; Gateway integration tests exercise the
/// real context parser and revalidator. Keeping this helper keyed by the
/// requested executor prevents tests from normalizing a missing Agent
/// authority while leaving System Tasks free of an execution envelope.
fn task_create_context_for(params: &TaskCreateParams) -> TaskCreateContext {
    if params.executor_kind != TaskExecutorKind::Agent {
        return TaskCreateContext::default();
    }

    let generous = pioneer_crud::ExecutionQuotaCeilings {
        per_principal: 1_024,
        per_role: 1_024,
        per_workspace: 1_024,
        gateway: 1_024,
    };
    let (launch, identity, profile, authorization) = test_agent_launch_facts();
    assert_eq!(params.launch.as_ref(), Some(&launch));
    TaskCreateContext {
        linked_origin: None,
        native_context: None,
        codex_model_options: None,
        native_summary: None,
        webhook_secret_ref: None,
        conversation_frozen_hold: None,
        actor_id: Some(TEST_PRINCIPAL_ID.to_owned()),
        creator_presentation_snapshot: None,
        execution_destination_thread_id: None,
        execution_route_id: None,
        execution_route_receipt_json: None,
        execution_route_expires_at_millis: None,
        delivery_route_id: None,
        delivery_route_receipt_json: None,
        delivery_route_expires_at_millis: None,
        creator_work_graph_root_execution_id: None,
        work_graph_root_execution_id: None,
        launch_selection: Some(launch),
        resolved_launch_identity: Some(identity),
        resolved_launch_profile: Some(profile),
        agent_authorization_grant: Some(authorization),
        conversation_snapshot: None,
        execution_admission: Some(crate::TaskExecutionAdmissionSeed {
            workspace_id: params.workspace_id.clone(),
            root_thread_id: params
                .created_by_thread_id
                .clone()
                .or_else(|| params.owner_id.clone())
                .unwrap_or_else(|| "thr_tasks_test_root".to_owned()),
            initiating_principal_id: TEST_PRINCIPAL_ID.to_owned(),
            authorization_context_json: r#"{"test_authority":"tasks_unit"}"#.to_owned(),
            role_key: "tasks_test_role".to_owned(),
            policy_fingerprint: "0".repeat(64),
            execution_resources: pioneer_crud::ExecutionAdmissionQuotaPolicy {
                active: generous,
                queued: generous,
                scheduled: generous,
            },
            task_resources: TaskResourceBudget::default(),
        }),
        agent_action_commit: None,
    }
}

fn task_create_context_for_parent_agent(params: &TaskCreateParams) -> TaskCreateContext {
    let mut context = task_create_context_for(params);
    let snapshot = test_agent_presentation_snapshot(TEST_PARENT_EXECUTION_ID);
    context.actor_id = Some(TEST_PARENT_EXECUTION_ID.to_owned());
    context.creator_presentation_snapshot = Some(snapshot);
    context.creator_work_graph_root_execution_id = Some(TEST_PARENT_EXECUTION_ID.to_owned());
    context.work_graph_root_execution_id = Some(TEST_PARENT_EXECUTION_ID.to_owned());
    context
}

async fn record_active_task_execution_turn(
    runtime: &TaskRuntime,
    task_id: &str,
    run_id: &str,
) -> (String, String) {
    let thread_id = pioneer_protocol::generate_id(21);
    let turn_id = pioneer_protocol::generate_id(21);
    seed_task_turn(
        &runtime.service().store(),
        &thread_id,
        &turn_id,
        "in_progress",
    )
    .await;
    let appended = runtime
        .service()
        .append_event(
            TaskEventPayload::TaskRunTurnStarted {
                task_run_turn: TaskRunTurn {
                    id: pioneer_protocol::generate_id(21),
                    task_id: task_id.to_owned(),
                    run_id: run_id.to_owned(),
                    execution_id: None,
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    kind: TaskRunTurnKind::Initial,
                    round: 0,
                    sequence: 0,
                    status: TaskRunTurnStatus::InProgress,
                    reviews_candidate_id: None,
                    requested_by_candidate_id: None,
                    requested_by_review_event_id: None,
                    created_at: 1_700_000_000,
                    started_at: Some(1_700_000_000),
                    completed_at: None,
                },
            },
            1_700_000_000,
        )
        .await
        .expect("active task execution turn should append");
    runtime.service().publish_and_wake(vec![appended]).await;
    (thread_id, turn_id)
}

fn test_permission_cap() -> pioneer_protocol::TurnPermissionProfileCap {
    pioneer_protocol::task_permission_cap_from_snapshot(
        &pioneer_protocol::default_turn_permission_profile_snapshot(),
    )
}

fn test_security_cap() -> TaskAgentSecurityCap {
    TaskAgentSecurityCap {
        max_permission_profile: pioneer_protocol::task_permission_cap_for_mode(
            TurnPermissionMode::AutoAcceptEdits,
        ),
        max_filesystem_kind: Some(pioneer_protocol::TurnFilesystemSandboxKind::Restricted),
        max_filesystem_entries: vec![TurnFilesystemSandboxEntry::workspace_root(
            TurnFilesystemAccess::Write,
            "/workspace",
        )],
        max_network_policy: TurnNetworkPolicySnapshot::disabled(),
        max_sandbox_mode: TurnSandboxMode::WorkspaceWrite,
        max_process_policy: TurnProcessPolicySnapshot::restricted(),
    }
}

fn agent_spec(max_depth: i64) -> TaskAgentSpecInput {
    TaskAgentSpecInput {
        agent_role: None,
        agent_nickname: None,
        model: Some("test-model".to_owned()),
        model_provider: Some("openai".to_owned()),
        prompt: TaskAgentPrompt {
            goal: "Do agent work".to_owned(),
            instructions: Vec::new(),
            input: None,
            output_instructions: None,
        },
        context_policy: None,
        tool_policy: None,
        permission_cap: Some(test_permission_cap()),
        security_cap: Some(test_security_cap()),
        result_contract: None,
        review_policy: None,
        depth: 0,
        max_depth,
    }
}

pub(crate) async fn create_waiting_review_agent_task(
    runtime: &TaskRuntime,
    max_revision_rounds: u32,
    candidate_round: u32,
    candidate_status: TaskResultCandidateStatus,
) -> (String, String, String) {
    create_waiting_review_agent_task_with_policy(
        runtime,
        TaskAgentReviewPolicy::parent_agent_default(max_revision_rounds),
        candidate_round,
        candidate_status,
    )
    .await
}

async fn create_waiting_review_agent_task_with_policy(
    runtime: &TaskRuntime,
    review_policy: TaskAgentReviewPolicy,
    candidate_round: u32,
    candidate_status: TaskResultCandidateStatus,
) -> (String, String, String) {
    create_waiting_review_agent_task_with_delivery(
        runtime,
        review_policy,
        candidate_round,
        candidate_status,
        None,
    )
    .await
}

async fn create_waiting_review_agent_task_with_delivery(
    runtime: &TaskRuntime,
    review_policy: TaskAgentReviewPolicy,
    candidate_round: u32,
    candidate_status: TaskResultCandidateStatus,
    delivery_policy: Option<TaskDeliveryPolicy>,
) -> (String, String, String) {
    persist_test_agent_turn(
        runtime,
        TEST_PARENT_EXECUTION_ID,
        TEST_PARENT_THREAD_ID,
        TEST_PARENT_TURN_ID,
        None,
    )
    .await;
    let mut params = create_params(TaskTriggerSpec::Immediate);
    configure_agent_task(&mut params);
    params.created_by_thread_id = Some(TEST_PARENT_THREAD_ID.to_owned());
    params.created_by_turn_id = Some(TEST_PARENT_TURN_ID.to_owned());
    let mut spec = agent_spec(3);
    spec.review_policy = Some(review_policy);
    params.agent_spec = Some(spec);
    params.delivery_policy = delivery_policy;

    let response = runtime
        .service()
        .create_task(task_create_context_for_parent_agent(&params), params)
        .await
        .expect("review task should create");
    let run = response.run.expect("review task should have run");
    let candidate_id =
        submit_pending_review_for_run(runtime, &run, candidate_round, candidate_status).await;
    (response.task.id, run.id, candidate_id)
}

// Reuse the real candidate submission boundary for pre-existing scheduled/webhook runs.
async fn submit_pending_review_for_run(
    runtime: &TaskRuntime,
    run: &TaskRun,
    candidate_round: u32,
    candidate_status: TaskResultCandidateStatus,
) -> String {
    let execution = runtime
        .service()
        .store()
        .reserve_execution_for_run(run.id.as_str(), TaskExecutorKind::Agent, run.created_at)
        .await
        .expect("execution should reserve");
    persist_mock_agent_execution(runtime.service().store(), run).await;
    let handle = TaskExecutionHandle::new(
        runtime.service().store(),
        runtime.event_bus(),
        run.task_id.clone(),
        run.id.clone(),
    );
    let parent_thread_id = TEST_PARENT_THREAD_ID.to_owned();
    let parent_turn_id = TEST_PARENT_TURN_ID.to_owned();
    let child_thread_id = pioneer_protocol::generate_id(21);
    let child_turn_id = pioneer_protocol::generate_id(21);
    seed_task_turn(
        &runtime.service().store(),
        &child_thread_id,
        &child_turn_id,
        "completed",
    )
    .await;
    let turn_id = format!("review_turn_{}", run.id);
    let lineage = TaskThreadLineage {
        child_thread_id: child_thread_id.clone(),
        parent_thread_id: parent_thread_id.clone(),
        root_thread_id: parent_thread_id.clone(),
        depth: 1,
        origin_kind: Some("task_run".to_owned()),
        created_by_thread_id: Some(parent_thread_id),
        created_by_turn_id: Some(parent_turn_id),
        created_at: run.created_at,
    };
    let binding = TaskRunThreadBinding {
        id: format!("review_binding_{}", run.id),
        task_id: run.task_id.clone(),
        run_id: run.id.clone(),
        execution_id: Some(execution.id.clone()),
        thread_id: child_thread_id.clone(),
        binding_kind: TaskRunThreadBindingKind::PrimaryExecutor,
        created_at: run.created_at,
    };
    let mut task_run_turn = TaskRunTurn {
        id: turn_id,
        task_id: run.task_id.clone(),
        run_id: run.id.clone(),
        execution_id: Some(execution.id),
        thread_id: child_thread_id.clone(),
        turn_id: child_turn_id.clone(),
        kind: TaskRunTurnKind::Initial,
        round: candidate_round,
        sequence: candidate_round,
        status: TaskRunTurnStatus::InProgress,
        reviews_candidate_id: None,
        requested_by_candidate_id: None,
        requested_by_review_event_id: None,
        created_at: run.created_at,
        started_at: Some(run.created_at),
        completed_at: None,
    };
    handle
        .link_child_thread_with_runtime(lineage, binding, task_run_turn.clone(), run.created_at)
        .await
        .expect("child runtime should link");

    task_run_turn.status = TaskRunTurnStatus::CandidateCreated;
    task_run_turn.completed_at = Some(run.created_at.saturating_add(1));
    let candidate = TaskResultCandidate {
        id: format!("candidate_{}", run.id),
        task_id: run.task_id.clone(),
        run_id: run.id.clone(),
        task_run_turn_id: task_run_turn.id.clone(),
        thread_id: child_thread_id,
        turn_id: child_turn_id,
        round: candidate_round,
        status: candidate_status,
        result: (candidate_status == TaskResultCandidateStatus::PendingReview).then(|| {
            TaskResult {
                summary: Some("candidate summary".to_owned()),
                data: Some(TaskValue::String("candidate result".to_owned())),
                artifacts: Vec::new(),
                completed_by_run_id: Some(run.id.clone()),
            }
        }),
        extraction_error: (candidate_status == TaskResultCandidateStatus::ExtractionFailed).then(
            || TaskError {
                recovery_diagnostic: None,
                code: "extraction_failed".to_owned(),
                message: "candidate extraction failed".to_owned(),
                class: TaskErrorClass::Validation,
                details: None,
                failed_run_id: Some(run.id.clone()),
            },
        ),
        summary: Some("candidate summary".to_owned()),
        diagnostics: Vec::new(),
        final_review_event_id: None,
        created_at: run.created_at.saturating_add(1),
        updated_at: run.created_at.saturating_add(1),
        resolved_at: None,
    };
    let candidate_id = candidate.id.clone();
    handle
        .record_pending_review_result_candidate(
            task_run_turn,
            candidate,
            run.created_at.saturating_add(1),
        )
        .await
        .expect("pending review candidate should record");
    candidate_id
}

fn accept_params(task_id: String, run_id: String, candidate_id: String) -> TaskAcceptParams {
    TaskAcceptParams {
        task_id,
        run_id,
        candidate_id,
        reason: Some("accepted by test".to_owned()),
    }
}

fn revise_params(task_id: String, run_id: String, candidate_id: String) -> TaskReviseParams {
    TaskReviseParams {
        task_id,
        run_id,
        candidate_id,
        feedback: "Please fix the missing acceptance criteria and return an updated result."
            .to_owned(),
        additional_instructions: Vec::new(),
    }
}

async fn parent_accept_context_for_candidate(
    runtime: &TaskRuntime,
    task_id: &str,
    candidate_id: &str,
) -> TaskMutationContext {
    let response = runtime
        .service()
        .get_task(pioneer_protocol::TaskGetParams {
            task_id: task_id.to_owned(),
        })
        .await
        .expect("task should read");
    let candidate = response
        .result_candidates
        .iter()
        .find(|candidate| candidate.id == candidate_id)
        .expect("candidate should exist");
    let lineage = response
        .thread_lineage
        .iter()
        .find(|lineage| lineage.child_thread_id == candidate.thread_id)
        .expect("candidate source lineage should exist");
    let mut context = TaskMutationContext::parent_agent(
        lineage
            .created_by_thread_id
            .clone()
            .unwrap_or_else(|| lineage.parent_thread_id.clone()),
        lineage
            .created_by_turn_id
            .clone()
            .expect("parent turn id should exist"),
    );
    context.actor_id = Some(TEST_PARENT_EXECUTION_ID.to_owned());
    context
}

async fn parent_review_actor_for_candidate(
    runtime: &TaskRuntime,
    task_id: &str,
    candidate_id: &str,
) -> TaskResultReviewActor {
    let context = parent_accept_context_for_candidate(runtime, task_id, candidate_id).await;
    TaskResultReviewActor {
        reviewer_kind: TaskResultReviewerKind::ParentAgent,
        reviewer: pioneer_protocol::TaskResultReviewerRef::AgentExecution(
            pioneer_protocol::AgentExecutionId::new(TEST_PARENT_EXECUTION_ID.to_owned())
                .expect("valid test parent Agent execution id"),
        ),
        reviewer_thread_id: context.thread_id,
        reviewer_turn_id: context.turn_id,
        reviewer_user_id: None,
        reviewer_agent_spec_id: None,
    }
}

fn composer_work_create_params(
    trigger: TaskTriggerSpec,
    parent_thread_id: &str,
    payload_version: u32,
) -> TaskCreateParams {
    let mut params = create_params(trigger);
    params.owner_kind = TaskOwnerKind::Thread;
    params.owner_id = Some(parent_thread_id.to_owned());
    params.created_by_thread_id = Some(parent_thread_id.to_owned());
    params.created_by_turn_id = Some(format!("turn_{parent_thread_id}"));
    configure_agent_task(&mut params);
    params.agent_spec = Some(agent_spec(3));
    params.lifecycle_policy = Some(TaskLifecyclePolicy {
        attachment: TaskAttachmentMode::Detached,
        on_parent_cancel: TaskParentTerminalAction::KeepRunning,
        on_parent_failure: TaskParentTerminalAction::KeepRunning,
        completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
    });
    params.metadata = Some(pioneer_protocol::TaskMetadata {
        labels: vec!["composer-work".to_owned()],
        data: None,
        finish_request: None,
        composer_work: Some(pioneer_protocol::TaskComposerWork {
            version: payload_version,
            launch: pioneer_protocol::TurnStartParams {
                service_mode: None,
                context_authority: None,
                context_window: None,
                agent_delegation_routes: Vec::new(),
                thread_id: parent_thread_id.to_owned(),
                turn_id: format!("planned_{parent_thread_id}"),
                input: vec![pioneer_protocol::UserInput::Text {
                    text: "run the exact composer request".to_owned(),
                    text_elements: Vec::new(),
                }],
                capabilities: Vec::new(),
                model: Some("test-model".to_owned()),
                model_provider: Some("openai".to_owned()),
                sandbox_policy: None,
                mode: Some(pioneer_protocol::ThreadMode::Agent),
                agent_launch: None,
                reply_to_turn_id: None,
                mentioned_principal_ids: Vec::new(),
                execution_backend: Some(pioneer_protocol::AgentExecutionBackend::ApiProvider {
                    provider: "openai".to_owned(),
                }),
                reasoning: None,
                permission_profile: None,
                cli_runtime_options: None,
            },
        }),
    });
    params
}

#[tokio::test]
async fn composer_work_rejects_unsupported_payload_version_before_commit() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let parent_thread_id = "thr_composer_version";
        let params = composer_work_create_params(
            TaskTriggerSpec::Immediate,
            parent_thread_id,
            pioneer_protocol::TASK_COMPOSER_WORK_VERSION + 1,
        );

        let error = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect_err("unsupported composer payload must fail safely");
        assert!(
            format!("{error:#}").contains("unsupported composer work payload version"),
            "unexpected error: {error:#}"
        );
        assert!(
            runtime
                .service()
                .store()
                .list_tasks(pioneer_protocol::TaskListParams {
                    workspace_id: "ws_tasks".to_owned(),
                    limit: Some(100),
                    ..Default::default()
                })
                .await
                .expect("tasks should list")
                .is_empty(),
            "invalid composer work must not create an ordinary Task fallback"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn composer_work_accepts_scheduled_interval_and_cron_detached_tasks() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let cases = [
            (
                "scheduled",
                TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                },
            ),
            (
                "interval",
                TaskTriggerSpec::Interval {
                    interval_seconds: 600,
                    interval_anchor_at: Some(4_000_000_000),
                    catch_up_policy: None,
                },
            ),
            (
                "cron",
                TaskTriggerSpec::Cron {
                    cron_expr: "0 7 * * *".to_owned(),
                    timezone: "Europe/Moscow".to_owned(),
                    catch_up_policy: None,
                },
            ),
        ];

        for (name, trigger) in cases {
            let parent_thread_id = format!("thr_composer_{name}");
            let params = composer_work_create_params(
                trigger,
                parent_thread_id.as_str(),
                pioneer_protocol::TASK_COMPOSER_WORK_VERSION,
            );
            let response = runtime
                .service()
                .create_task(task_create_context_for(&params), params)
                .await
                .unwrap_or_else(|error| panic!("{name} composer work should create: {error:#}"));

            assert_eq!(response.task.status, TaskStatus::Scheduled);
            assert_eq!(
                response
                    .task
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.composer_work.as_ref())
                    .map(|work| work.launch.thread_id.as_str()),
                Some(parent_thread_id.as_str())
            );
            assert!(
                response.run.is_none(),
                "{name} Task should wait for its trigger"
            );
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn composer_work_rejects_attached_subagent_lifecycle() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = composer_work_create_params(
            TaskTriggerSpec::Immediate,
            "thr_composer_attached",
            pioneer_protocol::TASK_COMPOSER_WORK_VERSION,
        );
        params.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Attached,
            on_parent_cancel: TaskParentTerminalAction::Cancel,
            on_parent_failure: TaskParentTerminalAction::Cancel,
            completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
        });

        let error = runtime
            .service()
            .create_task(TaskCreateContext::default(), params)
            .await
            .expect_err("attached subagent work must keep the existing Task prompt path");
        assert!(
            format!("{error:#}").contains("requires detached task lifecycle"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_event_advisory_keeps_candidate_pending() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let reviewer_spec = TaskResultReviewerSpec {
            reviewer_kind: TaskResultReviewerKind::ReviewAgent,
            agent_nickname: Some("reviewer".to_owned()),
            agent_role: Some("review".to_owned()),
            required: true,
            weight: None,
        };
        let policy = TaskAgentReviewPolicy {
            mode: TaskAgentReviewMode::ParentAgentWithReviewers,
            max_revision_rounds: 2,
            unlimited_revision_rounds: false,
            run_revision_budget: None,
            require_explicit_acceptance: true,
            disable_timeout_acceptance: false,
            reviewers: vec![reviewer_spec.clone()],
            resolution_strategy:
                TaskResultReviewResolutionStrategy::RequireAllRequiredReviewersThenParent,
        };
        let (_task_id, run_id, candidate_id) = create_waiting_review_agent_task_with_policy(
            &runtime,
            policy,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        persist_test_agent_turn(
            &runtime,
            TEST_REVIEWER_EXECUTION_ID,
            TEST_REVIEWER_THREAD_ID,
            TEST_REVIEWER_EXECUTION_ID,
            Some(TEST_PARENT_EXECUTION_ID),
        )
        .await;
        let reviewer_context = runtime
            .service()
            .create_task_result_reviewer_context(CreateTaskResultReviewerContextParams {
                candidate_id: candidate_id.clone(),
                reviewer_index: 0,
                reviewer_spec: reviewer_spec.clone(),
                reviewer_thread_id: TEST_REVIEWER_THREAD_ID.to_owned(),
                reviewer_turn_id: TEST_REVIEWER_EXECUTION_ID.to_owned(),
                created_at: Some(10_000),
            })
            .await
            .expect("reviewer context should create");

        let recorded = runtime
            .service()
            .record_task_result_review_event(RecordTaskResultReviewEventParams {
                candidate_id: candidate_id.clone(),
                review_event_id: Some("review_advisory_pending".to_owned()),
                actor: TaskResultReviewActor {
                    reviewer_kind: TaskResultReviewerKind::ReviewAgent,
                    reviewer: pioneer_protocol::TaskResultReviewerRef::AgentExecution(
                        pioneer_protocol::AgentExecutionId::new(
                            TEST_REVIEWER_EXECUTION_ID.to_owned(),
                        )
                        .unwrap(),
                    ),
                    reviewer_thread_id: Some(reviewer_context.task_run_turn.thread_id),
                    reviewer_turn_id: Some(reviewer_context.task_run_turn.turn_id),
                    reviewer_user_id: None,
                    reviewer_agent_spec_id: Some(crate::task_result_reviewer_spec_key(
                        0,
                        &reviewer_spec,
                    )),
                },
                event_kind: TaskResultReviewEventKind::Advisory,
                decision: TaskResultReviewDecision::RequestChanges,
                feedback_text: Some("needs edits".to_owned()),
                feedback: None,
                confidence: Some(0.75),
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: Some(10_000),
            })
            .await
            .expect("advisory review event should record");

        assert_eq!(
            recorded.candidate.status,
            TaskResultCandidateStatus::PendingReview
        );
        assert!(recorded.candidate.final_review_event_id.is_none());
        assert!(recorded.resolution.is_none());
        let events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].decision, TaskResultReviewDecision::RequestChanges);
        assert!(
            runtime
                .service()
                .store()
                .get_pending_task_result_candidate(run_id.as_str())
                .await
                .expect("pending candidate should query")
                .is_some()
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_event_decision_accept_resolves_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let actor =
            parent_review_actor_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        let recorded = runtime
            .service()
            .record_task_result_review_event(RecordTaskResultReviewEventParams {
                candidate_id: candidate_id.clone(),
                review_event_id: Some("review_parent_accept".to_owned()),
                actor,
                event_kind: TaskResultReviewEventKind::Decision,
                decision: TaskResultReviewDecision::Accept,
                feedback_text: None,
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: Some(10_001),
            })
            .await
            .expect("parent accept should record");

        assert_eq!(
            recorded.candidate.status,
            TaskResultCandidateStatus::Accepted
        );
        assert_eq!(
            recorded.candidate.final_review_event_id.as_deref(),
            Some("review_parent_accept")
        );
        assert!(recorded.candidate.resolved_at.is_some());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_event_decision_request_changes_rejects_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let actor =
            parent_review_actor_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        let recorded = runtime
            .service()
            .record_task_result_review_event(RecordTaskResultReviewEventParams {
                candidate_id,
                review_event_id: Some("review_parent_request_changes".to_owned()),
                actor,
                event_kind: TaskResultReviewEventKind::Decision,
                decision: TaskResultReviewDecision::RequestChanges,
                feedback_text: Some("redo this".to_owned()),
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: Some(10_002),
            })
            .await
            .expect("parent request changes should record");

        assert_eq!(
            recorded.candidate.status,
            TaskResultCandidateStatus::Rejected
        );
        assert_eq!(
            recorded.candidate.final_review_event_id.as_deref(),
            Some("review_parent_request_changes")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_event_cancel_resolves_candidate_cancelled() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (_task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let recorded = runtime
            .service()
            .record_task_result_review_event(RecordTaskResultReviewEventParams {
                candidate_id,
                review_event_id: Some("review_system_cancel".to_owned()),
                actor: TaskResultReviewActor::system(),
                event_kind: TaskResultReviewEventKind::Decision,
                decision: TaskResultReviewDecision::Cancel,
                feedback_text: Some("cancelled by test".to_owned()),
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: Some(10_003),
            })
            .await
            .expect("system cancel should record");

        assert_eq!(
            recorded.candidate.status,
            TaskResultCandidateStatus::Cancelled
        );
        assert_eq!(
            recorded.candidate.final_review_event_id.as_deref(),
            Some("review_system_cancel")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn review_event_override_updates_final_pointer_without_losing_history() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let actor =
            parent_review_actor_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        runtime
            .service()
            .record_task_result_review_event(RecordTaskResultReviewEventParams {
                candidate_id: candidate_id.clone(),
                review_event_id: Some("review_parent_reject_before_override".to_owned()),
                actor: actor.clone(),
                event_kind: TaskResultReviewEventKind::Decision,
                decision: TaskResultReviewDecision::Reject,
                feedback_text: Some("reject first".to_owned()),
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: Some(10_004),
            })
            .await
            .expect("initial reject should record");

        let overridden = runtime
            .service()
            .record_task_result_review_event(RecordTaskResultReviewEventParams {
                candidate_id: candidate_id.clone(),
                review_event_id: Some("review_parent_override_accept".to_owned()),
                actor,
                event_kind: TaskResultReviewEventKind::Override,
                decision: TaskResultReviewDecision::Accept,
                feedback_text: Some("accept after dispute".to_owned()),
                feedback: None,
                confidence: None,
                supersedes_review_event_id: None,
                next_task_run_turn_id: None,
                created_at: Some(10_005),
            })
            .await
            .expect("override accept should record");

        assert_eq!(
            overridden.candidate.status,
            TaskResultCandidateStatus::Accepted
        );
        assert_eq!(
            overridden.candidate.final_review_event_id.as_deref(),
            Some("review_parent_override_accept")
        );
        let events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert_eq!(events.len(), 2);
        assert_eq!(
            events[1].supersedes_review_event_id.as_deref(),
            Some("review_parent_reject_before_override")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reviewer_contexts_allow_multiple_review_turns_for_one_candidate_round() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (_task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let reviewer_spec = TaskResultReviewerSpec {
            reviewer_kind: TaskResultReviewerKind::ReviewAgent,
            agent_nickname: Some("reviewer".to_owned()),
            agent_role: Some("review".to_owned()),
            required: true,
            weight: None,
        };

        let store = runtime.service().store();
        seed_task_turn(
            &store,
            "reviewer_thread_one",
            "reviewer_turn_one",
            "in_progress",
        )
        .await;
        seed_task_turn(
            &store,
            "reviewer_thread_two",
            "reviewer_turn_two",
            "in_progress",
        )
        .await;
        let first = runtime
            .service()
            .create_task_result_reviewer_context(CreateTaskResultReviewerContextParams {
                candidate_id: candidate_id.clone(),
                reviewer_index: 0,
                reviewer_spec: reviewer_spec.clone(),
                reviewer_thread_id: "reviewer_thread_one".to_owned(),
                reviewer_turn_id: "reviewer_turn_one".to_owned(),
                created_at: Some(20_000),
            })
            .await
            .expect("first reviewer context should create");
        let second = runtime
            .service()
            .create_task_result_reviewer_context(CreateTaskResultReviewerContextParams {
                candidate_id: candidate_id.clone(),
                reviewer_index: 1,
                reviewer_spec,
                reviewer_thread_id: "reviewer_thread_two".to_owned(),
                reviewer_turn_id: "reviewer_turn_two".to_owned(),
                created_at: Some(20_001),
            })
            .await
            .expect("second reviewer context should create");

        assert!(first.created);
        assert!(second.created);
        assert_eq!(
            first.binding.binding_kind,
            TaskRunThreadBindingKind::Reviewer
        );
        assert_eq!(
            second.binding.binding_kind,
            TaskRunThreadBindingKind::Reviewer
        );
        assert_eq!(first.task_run_turn.kind, TaskRunTurnKind::Review);
        assert_eq!(second.task_run_turn.kind, TaskRunTurnKind::Review);
        assert_eq!(first.task_run_turn.round, 0);
        assert_eq!(second.task_run_turn.round, 0);
        assert_eq!(
            first.task_run_turn.reviews_candidate_id.as_deref(),
            Some(candidate_id.as_str())
        );
        assert_eq!(
            second.task_run_turn.reviews_candidate_id.as_deref(),
            Some(candidate_id.as_str())
        );
        assert!(second.task_run_turn.sequence > first.task_run_turn.sequence);

        let turns = runtime
            .service()
            .store()
            .list_task_run_turns(run_id.as_str())
            .await
            .expect("turns should list");
        assert_eq!(
            turns
                .iter()
                .filter(|turn| turn.kind == TaskRunTurnKind::Review)
                .count(),
            2
        );
        assert!(
            runtime
                .service()
                .store()
                .get_task_result_candidate_by_turn(first.task_run_turn.id.as_str())
                .await
                .expect("candidate lookup should succeed")
                .is_none(),
            "review turns must not produce task result candidates"
        );

        let first_again = runtime
            .service()
            .create_task_result_reviewer_context(CreateTaskResultReviewerContextParams {
                candidate_id,
                reviewer_index: 0,
                reviewer_spec: TaskResultReviewerSpec {
                    reviewer_kind: TaskResultReviewerKind::ReviewAgent,
                    agent_nickname: Some("reviewer".to_owned()),
                    agent_role: Some("review".to_owned()),
                    required: true,
                    weight: None,
                },
                reviewer_thread_id: "reviewer_thread_one".to_owned(),
                reviewer_turn_id: "reviewer_turn_one".to_owned(),
                created_at: Some(20_010),
            })
            .await
            .expect("existing reviewer context should reload");
        assert!(!first_again.created);
        assert_eq!(first_again.task_run_turn.id, first.task_run_turn.id);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn user_review_event_resolves_when_policy_is_user_final() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let policy = TaskAgentReviewPolicy {
            mode: TaskAgentReviewMode::UserApproval,
            max_revision_rounds: 1,
            unlimited_revision_rounds: false,
            run_revision_budget: None,
            require_explicit_acceptance: true,
            disable_timeout_acceptance: false,
            reviewers: Vec::new(),
            resolution_strategy: TaskResultReviewResolutionStrategy::UserFinal,
        };
        let (_task_id, _run_id, candidate_id) = create_waiting_review_agent_task_with_policy(
            &runtime,
            policy,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let recorded = runtime
            .service()
            .record_user_task_result_review_event(
                TaskMutationContext::user(TEST_PRINCIPAL_ID),
                RecordUserTaskResultReviewEventParams {
                    candidate_id,
                    review_event_id: Some("review_user_accept".to_owned()),
                    decision: TaskResultReviewDecision::Accept,
                    feedback_text: Some("approved".to_owned()),
                    feedback: None,
                    confidence: None,
                    next_task_run_turn_id: None,
                    created_at: Some(30_000),
                },
            )
            .await
            .expect("user final review should record");

        assert_eq!(
            recorded.review_event.reviewer_kind,
            TaskResultReviewerKind::User
        );
        assert_eq!(
            recorded.review_event.reviewer_user_id.as_deref(),
            Some(TEST_PRINCIPAL_ID)
        );
        assert_eq!(
            recorded.candidate.status,
            TaskResultCandidateStatus::Accepted
        );
        assert_eq!(
            recorded.candidate.final_review_event_id.as_deref(),
            Some("review_user_accept")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn user_review_event_is_blocked_when_policy_is_parent_final() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (_task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let error = runtime
            .service()
            .record_user_task_result_review_event(
                TaskMutationContext::user(TEST_PRINCIPAL_ID),
                RecordUserTaskResultReviewEventParams {
                    candidate_id,
                    review_event_id: Some("review_user_blocked".to_owned()),
                    decision: TaskResultReviewDecision::Accept,
                    feedback_text: None,
                    feedback: None,
                    confidence: None,
                    next_task_run_turn_id: None,
                    created_at: Some(30_001),
                },
            )
            .await
            .expect_err("user final review should be blocked by parent-final policy");
        assert!(
            format!("{error:#}").contains("immutable reviewer intent"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn task_create_rejects_advanced_policy_without_advanced_admission() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let runtime = TaskRuntime::new_with_config(
            runtime.service().store(),
            TaskRuntimeConfig {
                review: TaskReviewRuntimeConfig {
                    enabled: true,
                    ..Default::default()
                },
            },
        );
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        let mut policy = TaskAgentReviewPolicy::parent_agent_default(5);
        policy.disable_timeout_acceptance = true;
        // Merely carrying the mandatory-timeout marker cannot unlock a custom final reviewer policy.
        policy.resolution_strategy = TaskResultReviewResolutionStrategy::UserFinal;
        let mut spec = agent_spec(3);
        spec.review_policy = Some(policy);
        params.agent_spec = Some(spec);
        let error = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect_err("advanced review policy must still require its gate");
        assert!(format!("{error:#}").contains("not enabled for task_create"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn result_read_by_later_capsule_execution_does_not_require_final_review_policy() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let mut policy = TaskAgentReviewPolicy::parent_agent_default(5);
        policy.resolution_strategy = TaskResultReviewResolutionStrategy::UserFinal;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task_with_policy(
            &runtime,
            policy,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let execution = "B".repeat(21);
        let turn = "later_review_turn";
        let reviewer_thread = "L".repeat(21);
        persist_test_agent_turn(&runtime, &execution, &reviewer_thread, turn, None).await;
        // A later independent execution has its own thread in the same capsule;
        // the original thread's persisted creator remains unchanged.
        let at = chrono::Utc::now().timestamp();
        runtime
            .service()
            .store()
            .append_task_event(
                TaskEventPayload::TaskThreadLineageCreated {
                    task_id: task_id.clone(),
                    run_id: run_id.clone(),
                    lineage: TaskThreadLineage {
                        child_thread_id: reviewer_thread.clone(),
                        parent_thread_id: TEST_PARENT_THREAD_ID.into(),
                        root_thread_id: TEST_PARENT_THREAD_ID.into(),
                        depth: 1,
                        origin_kind: Some("task_run".into()),
                        created_by_thread_id: Some(TEST_PARENT_THREAD_ID.into()),
                        created_by_turn_id: Some(TEST_PARENT_TURN_ID.into()),
                        created_at: at,
                    },
                },
                at,
            )
            .await
            .unwrap();
        let mut context = TaskMutationContext::parent_agent(reviewer_thread, turn);
        context.actor_id = Some(execution);
        let denied = runtime
            .service()
            .accept_task_result_candidate(
                context.clone(),
                accept_params(task_id, run_id, candidate_id.clone()),
            )
            .await
            .unwrap_err();
        assert!(format!("{denied:#}").contains("not allowed"));
        let candidate = runtime
            .service()
            .get_task_result_candidate_for_reviewer(context, candidate_id.as_str())
            .await
            .expect("later capsule execution should read the immutable candidate");

        assert_eq!(candidate.id, candidate_id);
        assert_eq!(candidate.round, 0);
        assert!(candidate.result.is_some());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn result_read_rejects_forged_execution_for_real_reviewer_turn() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let mut context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        context.actor_id = Some("Z".repeat(21));

        let error = runtime
            .service()
            .get_task_result_candidate_for_reviewer(context, candidate_id.as_str())
            .await
            .expect_err("a forged execution must not read a real turn's candidate");

        assert!(
            format!("{error:#}").contains("different AgentExecution"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_validation_rejects_missing_actor_without_state_change() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let error = runtime
            .service()
            .validate_task_result_candidate_accept_for_test(
                TaskMutationContext::default(),
                accept_params(task_id.clone(), run_id, candidate_id.clone()),
            )
            .await
            .expect_err("accept without parent/user actor should fail");
        assert!(
            format!("{error:#}").contains("requires parent-agent thread/turn"),
            "unexpected error: {error:#}"
        );
        let candidate = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("candidate lookup should succeed")
            .expect("candidate should still exist");
        assert_eq!(candidate.status, TaskResultCandidateStatus::PendingReview);
        assert!(candidate.final_review_event_id.is_none());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_validation_rejects_wrong_run_id() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        let error = runtime
            .service()
            .validate_task_result_candidate_accept_for_test(
                context,
                accept_params(task_id, "wrong_run_for_accept".to_owned(), candidate_id),
            )
            .await
            .expect_err("wrong run id should fail");
        assert!(
            format!("{error:#}").contains("not found for task"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_validation_rejects_terminal_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let handle = TaskExecutionHandle::new(
            runtime.service().store(),
            runtime.event_bus(),
            task_id.clone(),
            run_id.clone(),
        );
        handle
            .complete_run(
                Some(TaskResult {
                    summary: Some("already completed".to_owned()),
                    data: None,
                    artifacts: Vec::new(),
                    completed_by_run_id: Some(run_id.clone()),
                }),
                40_000,
            )
            .await
            .expect("test run should complete");

        let error = runtime
            .service()
            .validate_task_result_candidate_accept_for_test(
                context,
                accept_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("terminal run should fail accept validation");
        assert!(
            format!("{error:#}").contains("not waiting for review"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_validation_rejects_extraction_failed_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::ExtractionFailed,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        let error = runtime
            .service()
            .validate_task_result_candidate_accept_for_test(
                context,
                accept_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("extraction_failed candidate cannot be accepted");
        assert!(
            format!("{error:#}").contains("extraction_failed"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_validation_rejects_active_child_turn() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let response = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: task_id.clone(),
            })
            .await
            .expect("task should read");
        let candidate = response
            .result_candidates
            .iter()
            .find(|candidate| candidate.id == candidate_id)
            .expect("candidate should exist");
        let active_turn = TaskRunTurn {
            id: "active_accept_validation_turn".to_owned(),
            task_id: task_id.clone(),
            run_id: run_id.clone(),
            execution_id: None,
            thread_id: candidate.thread_id.clone(),
            turn_id: "active_accept_validation_child_turn".to_owned(),
            kind: TaskRunTurnKind::Revision,
            round: candidate.round.saturating_add(1),
            sequence: 99,
            status: TaskRunTurnStatus::InProgress,
            reviews_candidate_id: None,
            requested_by_candidate_id: Some(candidate.id.clone()),
            requested_by_review_event_id: None,
            created_at: 50_000,
            started_at: Some(50_000),
            completed_at: None,
        };
        let appended = runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRunTurnStarted {
                    task_run_turn: active_turn,
                },
                50_000,
            )
            .await
            .expect("active turn should append");
        runtime.service().publish_and_wake(vec![appended]).await;

        let error = runtime
            .service()
            .validate_task_result_candidate_accept_for_test(
                context,
                accept_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("active child turn should block accept");
        assert!(
            format!("{error:#}").contains("in-progress child turn"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revise_validation_rejects_missing_actor() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let error = runtime
            .service()
            .validate_task_result_candidate_revise_for_test(
                TaskMutationContext::default(),
                revise_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("revise without actor should fail");
        assert!(
            format!("{error:#}").contains("requires parent-agent thread/turn"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revise_validation_rejects_max_revision_rounds() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            2,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        let error = runtime
            .service()
            .validate_task_result_candidate_revise_for_test(
                context,
                revise_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("max revision rounds should fail");
        assert!(
            format!("{error:#}").contains("max_revision_rounds"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn clearing_legacy_run_budget_preserves_candidate_and_admits_round_six() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            5,
            5,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let service = runtime.service();
        let store = service.store();
        let context = parent_accept_context_for_candidate(&runtime, &task_id, &candidate_id).await;
        let before = store.get_task(&task_id).await?.unwrap();
        let base = before
            .agent_specs
            .iter()
            .find(|spec| spec.run_id.is_none())
            .unwrap();
        let spec = before.agent_spec_for_run(&run_id).unwrap();
        let candidate = store
            .get_task_result_candidate(&candidate_id)
            .await?
            .unwrap();
        let mut sibling = before
            .runs
            .iter()
            .find(|run| run.id == run_id)
            .unwrap()
            .clone();
        sibling.id = pioneer_protocol::generate_id(21);
        sibling.run_group_id = sibling.id.clone();
        sibling.run_number += 1;
        sibling.status = TaskRunStatus::Queued;
        let mut sibling_spec = spec.clone();
        sibling_spec.id = pioneer_protocol::generate_id(21);
        sibling_spec.run_id = Some(sibling.id.clone());
        service
            .append_event(
                TaskEventPayload::RunCreated {
                    run: sibling.clone(),
                    agent_spec: Some(sibling_spec.clone()),
                },
                sibling.created_at,
            )
            .await?;

        let update = |max_revision_rounds| TaskUpdateParams {
            task_id: task_id.clone(),
            revision_budget: Some(pioneer_protocol::TaskRunRevisionBudgetPatch {
                run_id: run_id.clone(),
                budget: pioneer_protocol::TaskRevisionBudget {
                    max_revision_rounds,
                },
            }),
            ..Default::default()
        };
        let request = revise_params(task_id.clone(), run_id.clone(), candidate_id.clone());

        assert!(
            service
                .update_task(TaskMutationContext::default(), update(None))
                .await
                .is_err()
        );
        let child = TaskMutationContext::parent_agent(&candidate.thread_id, &candidate.turn_id);
        let denied = service.update_task(child, update(None)).await.unwrap_err();
        assert!(matches!(
            denied.downcast_ref::<crate::TaskOperationError>(),
            Some(crate::TaskOperationError::AccessDenied)
        ));
        assert!(
            service
                .revise_task_result_candidate(context.clone(), request.clone())
                .await
                .is_err()
        );

        service.update_task(context.clone(), update(None)).await?;
        let after = store.get_task(&task_id).await?.unwrap();
        let changed = after.agent_spec_for_run(&run_id).unwrap();
        assert_eq!(changed.id, spec.id);
        assert_eq!(changed.prompt, spec.prompt);
        assert_eq!(after.agent_spec_for_run(&sibling.id), Some(&sibling_spec));
        assert_eq!(
            after.agent_specs.iter().find(|spec| spec.run_id.is_none()),
            Some(base)
        );
        assert_eq!(
            store.get_task_result_candidate(&candidate_id).await?,
            Some(candidate.clone())
        );
        assert!(
            store
                .list_task_result_review_events(&candidate_id)
                .await?
                .is_empty()
        );
        let policy = after.review_policy_for_run(&run_id).unwrap();
        assert_eq!(policy.effective_max_revision_rounds(), None);
        assert!(policy.require_explicit_acceptance);

        let revised = service
            .revise_task_result_candidate(context.clone(), request.clone())
            .await?;
        assert_eq!(revised.task_run_turn.round, 6);
        assert_eq!(revised.child_thread_id, candidate.thread_id);

        service
            .update_task(context.clone(), update(Some(5)))
            .await?;
        let replay = service
            .revise_task_result_candidate(context, request)
            .await?;
        assert!(replay.already_requested);
        assert_eq!(replay.task_run_turn.id, revised.task_run_turn.id);

        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn extraction_outcomes_revalidate_revision_budget_before_publishing() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            1,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let service = runtime.service();
        let store = service.store();
        let actor = parent_accept_context_for_candidate(&runtime, &task_id, &candidate_id).await;
        let revised = service
            .revise_task_result_candidate(
                actor.clone(),
                revise_params(task_id.clone(), run_id.clone(), candidate_id),
            )
            .await?;
        let turn = revised.task_run_turn;
        seed_task_turn(&store, &turn.thread_id, &turn.turn_id, "completed").await;
        let at = crate::service::now_timestamp_secs();
        let error = TaskError {
            recovery_diagnostic: None,
            code: "task_agent_result_missing".to_owned(),
            message: "No extracted result".to_owned(),
            class: TaskErrorClass::Validation,
            details: None,
            failed_run_id: Some(run_id.clone()),
        };
        let update = |max_revision_rounds| TaskUpdateParams {
            task_id: task_id.clone(),
            revision_budget: Some(pioneer_protocol::TaskRunRevisionBudgetPatch {
                run_id: run_id.clone(),
                budget: pioneer_protocol::TaskRevisionBudget {
                    max_revision_rounds,
                },
            }),
            ..Default::default()
        };
        let terminal = store
            .prepare_task_terminal_transition(TaskEventPayload::RunFailed {
                task_id: task_id.clone(),
                run_id: run_id.clone(),
                error: Some(error.clone()),
                completed_at: at,
            })
            .await?;
        let terminal = store
            .prepare_task_terminal_with_extraction_failure(terminal, turn.clone())
            .await?;

        // The batch was prepared against an exhausted budget. A clear commits first.
        service.update_task(actor.clone(), update(None)).await?;
        let conflict = store
            .commit_task_terminal_transition(terminal)
            .await
            .unwrap_err();
        assert!(conflict.is::<pioneer_crud::TaskRevisionBudgetConflict>());
        assert_eq!(
            store.get_task_run(&run_id).await?.unwrap().status,
            TaskRunStatus::Running
        );
        assert_eq!(
            store
                .get_task_run_turn_by_turn(&turn.thread_id, &turn.turn_id)
                .await?,
            Some(turn.clone())
        );

        let mut completed = turn.clone();
        completed.status = TaskRunTurnStatus::CandidateCreated;
        completed.completed_at = Some(at);
        let candidate = TaskResultCandidate {
            id: format!("trc_{}_{}", run_id, turn.turn_id),
            task_id: task_id.clone(),
            run_id: run_id.clone(),
            task_run_turn_id: turn.id.clone(),
            turn_id: turn.turn_id.clone(),
            thread_id: turn.thread_id.clone(),
            round: turn.round,
            status: TaskResultCandidateStatus::ExtractionFailed,
            result: None,
            extraction_error: Some(error),
            summary: None,
            diagnostics: Vec::new(),
            final_review_event_id: None,
            created_at: at,
            updated_at: at,
            resolved_at: None,
        };
        let handle = TaskExecutionHandle::new(
            store.clone(),
            runtime.event_bus(),
            task_id.clone(),
            run_id.clone(),
        );
        // The candidate was chosen while uncapped. A tightening commits first.
        service.update_task(actor.clone(), update(Some(1))).await?;
        let conflict = handle
            .record_pending_review_result_candidate(completed.clone(), candidate.clone(), at)
            .await
            .unwrap_err();
        assert!(conflict.is::<pioneer_crud::TaskRevisionBudgetConflict>());
        assert!(
            store
                .get_task_result_candidate(&candidate.id)
                .await?
                .is_none()
        );
        assert_eq!(
            store
                .get_task_run_turn_by_turn(&turn.thread_id, &turn.turn_id)
                .await?,
            Some(turn)
        );
        assert_eq!(
            store.get_task_run(&run_id).await?.unwrap().status,
            TaskRunStatus::Running
        );

        service.update_task(actor, update(None)).await?;
        handle
            .record_pending_review_result_candidate(completed, candidate.clone(), at)
            .await?;
        assert_eq!(
            store.get_task_result_candidate(&candidate.id).await?,
            Some(candidate)
        );
        assert_eq!(
            store.get_task_run(&run_id).await?.unwrap().status,
            TaskRunStatus::WaitingReview
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revise_validation_rejects_empty_feedback() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let mut params = revise_params(task_id, run_id, candidate_id);
        params.feedback = "   ".to_owned();

        let error = runtime
            .service()
            .validate_task_result_candidate_revise_for_test(context, params)
            .await
            .expect_err("empty feedback should fail");
        assert!(
            format!("{error:#}").contains("feedback must be non-empty"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revise_validation_rejects_active_child_turn() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let response = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: task_id.clone(),
            })
            .await
            .expect("task should read");
        let candidate = response
            .result_candidates
            .iter()
            .find(|candidate| candidate.id == candidate_id)
            .expect("candidate should exist");
        let active_turn = TaskRunTurn {
            id: "active_revise_validation_turn".to_owned(),
            task_id: task_id.clone(),
            run_id: run_id.clone(),
            execution_id: None,
            thread_id: candidate.thread_id.clone(),
            turn_id: "active_revise_validation_child_turn".to_owned(),
            kind: TaskRunTurnKind::Revision,
            round: candidate.round.saturating_add(1),
            sequence: 99,
            status: TaskRunTurnStatus::InProgress,
            reviews_candidate_id: None,
            requested_by_candidate_id: Some(candidate.id.clone()),
            requested_by_review_event_id: None,
            created_at: 50_000,
            started_at: Some(50_000),
            completed_at: None,
        };
        let appended = runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRunTurnStarted {
                    task_run_turn: active_turn,
                },
                50_000,
            )
            .await
            .expect("active turn should append");
        runtime.service().publish_and_wake(vec![appended]).await;

        let error = runtime
            .service()
            .validate_task_result_candidate_revise_for_test(
                context,
                revise_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("active child turn should block revise");
        assert!(
            format!("{error:#}").contains("in-progress child turn"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revise_validation_rejects_terminal_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let handle = TaskExecutionHandle::new(
            runtime.service().store(),
            runtime.event_bus(),
            task_id.clone(),
            run_id.clone(),
        );
        handle
            .complete_run(
                Some(TaskResult {
                    summary: Some("already completed".to_owned()),
                    data: None,
                    artifacts: Vec::new(),
                    completed_by_run_id: Some(run_id.clone()),
                }),
                40_000,
            )
            .await
            .expect("test run should complete");

        let error = runtime
            .service()
            .validate_task_result_candidate_revise_for_test(
                context,
                revise_params(task_id, run_id, candidate_id),
            )
            .await
            .expect_err("terminal run should fail revise validation");
        assert!(
            format!("{error:#}").contains("not waiting for review"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revise_task_result_candidate_records_rejection_and_revision_turn_idempotently() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let params = revise_params(task_id.clone(), run_id.clone(), candidate_id.clone());

        let revised = runtime
            .service()
            .revise_task_result_candidate(context.clone(), params.clone())
            .await
            .expect("parent revise should reject candidate and reserve revision turn");

        assert!(revised.requested);
        assert!(!revised.already_requested);
        assert_eq!(revised.task.status, TaskStatus::Running);
        assert_eq!(revised.run.status, TaskRunStatus::Running);
        assert_eq!(
            revised.candidate.status,
            TaskResultCandidateStatus::Rejected
        );
        assert_eq!(
            revised.review_event.decision,
            TaskResultReviewDecision::RequestChanges
        );
        assert_eq!(
            revised.review_event.next_task_run_turn_id.as_deref(),
            Some(revised.task_run_turn.id.as_str())
        );
        assert_eq!(revised.task_run_turn.kind, TaskRunTurnKind::Revision);
        assert_eq!(revised.task_run_turn.round, 1);
        assert_eq!(
            revised.task_run_turn.requested_by_candidate_id.as_deref(),
            Some(candidate_id.as_str())
        );
        assert_eq!(
            revised
                .task_run_turn
                .requested_by_review_event_id
                .as_deref(),
            Some(revised.review_event.id.as_str())
        );
        assert_eq!(revised.child_thread_id, revised.candidate.thread_id);

        let review_events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert_eq!(review_events.len(), 1);
        let revision_turns = runtime
            .service()
            .store()
            .list_task_run_turns(run_id.as_str())
            .await
            .expect("turns should list")
            .into_iter()
            .filter(|turn| turn.kind == TaskRunTurnKind::Revision)
            .collect::<Vec<_>>();
        assert_eq!(revision_turns, vec![revised.task_run_turn.clone()]);
        let task_events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: task_id.clone(),
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should list");
        assert!(task_events.events.iter().any(|event| matches!(
            event.payload,
            TaskEventPayload::TaskRevisionRequested { .. }
        )));

        let duplicate = runtime
            .service()
            .revise_task_result_candidate(context, params)
            .await
            .expect("duplicate parent revise should be idempotent");
        assert!(duplicate.already_requested);
        assert_eq!(duplicate.review_event.id, revised.review_event.id);
        assert_eq!(duplicate.task_run_turn.id, revised.task_run_turn.id);
        let review_events_after_duplicate = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list after duplicate");
        assert_eq!(review_events_after_duplicate.len(), 1);
        let revision_turns_after_duplicate = runtime
            .service()
            .store()
            .list_task_run_turns(run_id.as_str())
            .await
            .expect("turns should list after duplicate")
            .into_iter()
            .filter(|turn| turn.kind == TaskRunTurnKind::Revision)
            .count();
        assert_eq!(revision_turns_after_duplicate, 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn revision_completion_creates_next_round_pending_review_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;

        let revised = runtime
            .service()
            .revise_task_result_candidate(
                context,
                revise_params(task_id.clone(), run_id.clone(), candidate_id.clone()),
            )
            .await
            .expect("parent revise should reserve revision turn");
        let completed_at = revised.task_run_turn.created_at.saturating_add(10);
        let mut completed_turn = revised.task_run_turn.clone();
        completed_turn.status = TaskRunTurnStatus::CandidateCreated;
        completed_turn.completed_at = Some(completed_at);
        let next_candidate = TaskResultCandidate {
            id: format!("candidate_revision_{}", run_id),
            task_id: task_id.clone(),
            run_id: run_id.clone(),
            task_run_turn_id: completed_turn.id.clone(),
            thread_id: completed_turn.thread_id.clone(),
            turn_id: completed_turn.turn_id.clone(),
            round: completed_turn.round,
            status: TaskResultCandidateStatus::PendingReview,
            result: Some(TaskResult {
                summary: Some("revised candidate summary".to_owned()),
                data: Some(TaskValue::String("revised candidate result".to_owned())),
                artifacts: Vec::new(),
                completed_by_run_id: Some(run_id.clone()),
            }),
            extraction_error: None,
            summary: Some("revised candidate summary".to_owned()),
            diagnostics: Vec::new(),
            final_review_event_id: None,
            created_at: completed_at,
            updated_at: completed_at,
            resolved_at: None,
        };
        let handle = TaskExecutionHandle::new(
            runtime.service().store(),
            runtime.event_bus(),
            task_id.clone(),
            run_id.clone(),
        );
        handle
            .record_pending_review_result_candidate(
                completed_turn,
                next_candidate.clone(),
                completed_at,
            )
            .await
            .expect("revision candidate should enter review");

        let response = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: task_id.clone(),
            })
            .await
            .expect("task should read");
        assert_eq!(response.task.status, TaskStatus::WaitingReview);
        assert_eq!(
            response
                .runs
                .iter()
                .find(|run| run.id == run_id)
                .expect("run should exist")
                .status,
            TaskRunStatus::WaitingReview
        );
        let previous = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("previous candidate lookup should succeed")
            .expect("previous candidate should exist");
        assert_eq!(previous.status, TaskResultCandidateStatus::Rejected);
        let pending = runtime
            .service()
            .store()
            .get_pending_task_result_candidate(run_id.as_str())
            .await
            .expect("pending candidate lookup should succeed")
            .expect("revision candidate should be pending review");
        assert_eq!(pending.id, next_candidate.id);
        assert_eq!(pending.round, 1);
        assert_eq!(
            pending.task_run_turn_id, revised.task_run_turn.id,
            "new candidate must stay linked to the revision turn"
        );
        assert!(
            runtime
                .service()
                .store()
                .get_accepted_task_result_candidate(run_id.as_str())
                .await
                .expect("accepted candidate lookup should succeed")
                .is_none(),
            "review-enabled revision result must not auto-accept"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_task_result_candidate_parent_records_accept_and_finalizes_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let params = accept_params(task_id.clone(), run_id.clone(), candidate_id.clone());

        let accepted = runtime
            .service()
            .accept_task_result_candidate(context.clone(), params.clone())
            .await
            .expect("parent accept should finalize candidate");

        assert!(accepted.accepted);
        assert!(!accepted.already_accepted);
        assert_eq!(accepted.status, TaskStatus::Completed);
        assert_eq!(accepted.task.status, TaskStatus::Completed);
        assert_eq!(accepted.run.status, TaskRunStatus::Succeeded);
        assert_eq!(
            accepted.candidate.status,
            TaskResultCandidateStatus::Accepted
        );
        assert_eq!(
            accepted.review_event.reviewer_kind,
            TaskResultReviewerKind::ParentAgent
        );
        assert_eq!(
            accepted.review_event.decision,
            TaskResultReviewDecision::Accept
        );
        assert_eq!(
            accepted.result.summary.as_deref(),
            Some("candidate summary")
        );
        assert_eq!(
            accepted
                .run
                .result
                .as_ref()
                .and_then(|result| result.summary.as_deref()),
            Some("candidate summary")
        );
        assert_eq!(
            accepted
                .task
                .result
                .as_ref()
                .and_then(|result| result.summary.as_deref()),
            Some("candidate summary")
        );

        let events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id, accepted.review_event.id);
        assert!(
            runtime
                .service()
                .store()
                .get_pending_task_result_candidate(run_id.as_str())
                .await
                .expect("pending candidate lookup should succeed")
                .is_none()
        );

        let duplicate = runtime
            .service()
            .accept_task_result_candidate(context, params)
            .await
            .expect("duplicate parent accept should be idempotent");
        assert!(duplicate.already_accepted);
        assert_eq!(duplicate.review_event.id, accepted.review_event.id);
        let events_after_duplicate = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list after duplicate");
        assert_eq!(events_after_duplicate.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn auto_accept_expired_review_candidates_accepts_pending_candidate_after_timeout() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let candidate = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("candidate lookup should succeed")
            .expect("candidate should exist");

        let before_timeout = runtime
            .service()
            .auto_accept_expired_review_candidates(candidate.created_at.saturating_add(299), 1024)
            .await
            .expect("before-timeout scan should succeed");
        assert_eq!(before_timeout, 0);

        let accepted = runtime
            .service()
            .auto_accept_expired_review_candidates(candidate.created_at.saturating_add(300), 1024)
            .await
            .expect("timeout scan should accept candidate");
        assert_eq!(accepted, 1);

        let response = runtime
            .service()
            .store()
            .get_task(task_id.as_str())
            .await
            .expect("task lookup should succeed")
            .expect("task should exist");
        assert_eq!(response.task.status, TaskStatus::Completed);
        let run = response
            .runs
            .iter()
            .find(|run| run.id == run_id)
            .expect("run should exist");
        assert_eq!(run.status, TaskRunStatus::Succeeded);
        assert_eq!(
            run.result
                .as_ref()
                .and_then(|result| result.summary.as_deref()),
            Some("candidate summary")
        );
        let accepted_candidate = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("candidate lookup should succeed after accept")
            .expect("candidate should exist after accept");
        assert_eq!(
            accepted_candidate.status,
            TaskResultCandidateStatus::Accepted
        );
        assert!(accepted_candidate.final_review_event_id.is_some());

        let events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_kind, TaskResultReviewEventKind::SystemAuto);
        assert_eq!(events[0].reviewer_kind, TaskResultReviewerKind::RuntimeAuto);
        assert_eq!(events[0].decision, TaskResultReviewDecision::Accept);
        assert_eq!(
            accepted_candidate.final_review_event_id.as_deref(),
            Some(events[0].id.as_str())
        );
        assert_eq!(
            events[0].created_at,
            candidate.created_at.saturating_add(300)
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn explicit_review_stays_pending_after_timeout_and_runtime_reconstruction() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let mut policy = TaskAgentReviewPolicy::parent_agent_default(5);
        policy.disable_timeout_acceptance = true;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task_with_policy(
            &runtime,
            policy,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let store = runtime.service().store();
        let before = store
            .get_task_result_candidate(&candidate_id)
            .await
            .unwrap()
            .unwrap();
        // The legacy exact run snapshot has no policy of its own.
        let exact = store
            .get_task(&task_id)
            .await?
            .unwrap()
            .agent_spec_for_run(&run_id)
            .unwrap()
            .id
            .clone();
        pioneer_entity::task_agent_spec::Entity::update(
            pioneer_entity::task_agent_spec::ActiveModel {
                id: Set(exact),
                review_policy_json: Set(None),
                ..Default::default()
            },
        )
        .exec(fixture.connection())
        .await?;
        let restored = TaskRuntime::new_with_config(
            store.clone(),
            TaskRuntimeConfig {
                review: TaskReviewRuntimeConfig {
                    enabled: true,
                    allow_task_create_review_policy: true,
                    default_max_revision_rounds: Some(2),
                    auto_accept_after_seconds: 300,
                },
            },
        );
        assert_eq!(
            restored
                .service()
                .auto_accept_expired_review_candidates(before.created_at.saturating_add(3600), 1024)
                .await
                .unwrap(),
            0
        );
        let response = restored
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: task_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(response.task.status, TaskStatus::WaitingReview);
        assert_eq!(
            response
                .runs
                .iter()
                .find(|run| run.id == run_id)
                .unwrap()
                .status,
            TaskRunStatus::WaitingReview
        );
        assert_eq!(
            response
                .review_policy_for_run(&run_id)
                .unwrap()
                .max_revision_rounds,
            5
        );
        let after = store
            .get_task_result_candidate(&candidate_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after, before);
        assert!(
            store
                .list_task_result_review_events(&candidate_id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            response
                .agent_spec_for_run(&run_id)
                .unwrap()
                .review_policy
                .is_none()
        );
        let context = parent_accept_context_for_candidate(&restored, &task_id, &candidate_id).await;
        let updated = restored
            .service()
            .update_task(
                context.clone(),
                TaskUpdateParams {
                    task_id: task_id.clone(),
                    revision_budget: Some(pioneer_protocol::TaskRunRevisionBudgetPatch {
                        run_id: run_id.clone(),
                        budget: pioneer_protocol::TaskRevisionBudget {
                            max_revision_rounds: None,
                        },
                    }),
                    ..Default::default()
                },
            )
            .await?;
        let effective = updated.agent_spec.unwrap().review_policy.unwrap();
        assert!(effective.disable_timeout_acceptance);
        assert!(effective.require_explicit_acceptance);
        restored
            .service()
            .revise_task_result_candidate(context, revise_params(task_id, run_id, candidate_id))
            .await?;
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn auto_accept_expired_review_candidates_skips_extraction_failed_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::ExtractionFailed,
        )
        .await;
        let candidate = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("candidate lookup should succeed")
            .expect("candidate should exist");

        let accepted = runtime
            .service()
            .auto_accept_expired_review_candidates(candidate.created_at.saturating_add(300), 1024)
            .await
            .expect("timeout scan should succeed");
        assert_eq!(accepted, 0);

        let response = runtime
            .service()
            .store()
            .get_task(task_id.as_str())
            .await
            .expect("task lookup should succeed")
            .expect("task should exist");
        assert_eq!(response.task.status, TaskStatus::WaitingReview);
        let candidate_after = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("candidate lookup should succeed after scan")
            .expect("candidate should exist after scan");
        assert_eq!(
            candidate_after.status,
            TaskResultCandidateStatus::ExtractionFailed
        );
        let events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert!(events.is_empty());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_task_result_candidate_duplicate_still_requires_authorized_actor() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let params = accept_params(task_id, run_id, candidate_id.clone());

        runtime
            .service()
            .accept_task_result_candidate(context, params.clone())
            .await
            .expect("initial parent accept should finalize candidate");

        let error = runtime
            .service()
            .accept_task_result_candidate(TaskMutationContext::default(), params)
            .await
            .expect_err("duplicate accept without actor must stay unauthorized");
        assert!(
            format!("{error:#}").contains("requires parent-agent thread/turn"),
            "unexpected error: {error:#}"
        );
        let events = runtime
            .service()
            .store()
            .list_task_result_review_events(candidate_id.as_str())
            .await
            .expect("review events should list");
        assert_eq!(events.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_task_result_candidate_promotes_candidate_artifact_binding_to_final_result() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let context =
            parent_accept_context_for_candidate(&runtime, task_id.as_str(), candidate_id.as_str())
                .await;
        let mut candidate = runtime
            .service()
            .store()
            .get_task_result_candidate(candidate_id.as_str())
            .await
            .expect("candidate should load")
            .expect("candidate should exist");
        let artifact = runtime
            .service()
            .store()
            .ingest_artifact_metadata(
                NewArtifactBlobRecord {
                    workspace_id: "ws_tasks".to_owned(),
                    sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        .to_owned(),
                    size_bytes: 17,
                    mime_type: Some("text/plain".to_owned()),
                    storage_backend: "test".to_owned(),
                    storage_key: "accept-candidate-artifact.txt".to_owned(),
                    metadata: BTreeMap::new(),
                },
                IngestArtifactMetadataRecord {
                    workspace_id: "ws_tasks".to_owned(),
                    primary_thread_id: Some(candidate.thread_id.clone()),
                    display_name: "accept-candidate-artifact.txt".to_owned(),
                    kind: ArtifactKind::Text,
                    mime_type: Some("text/plain".to_owned()),
                    created_by_kind: ArtifactCreatedByKind::Task,
                    created_by_actor_id: Some(task_id.clone()),
                    metadata: BTreeMap::new(),
                },
                None,
                BTreeMap::new(),
            )
            .await
            .expect("artifact should ingest");
        let artifact_id = artifact.artifact.id.clone();
        let version_id = artifact.version.id.clone();
        candidate
            .result
            .as_mut()
            .expect("candidate should have result")
            .artifacts
            .push(TaskArtifact {
                artifact_id: Some(artifact_id.clone()),
                version_id: Some(version_id.clone()),
                path: None,
                url: None,
                mime_type: Some("text/plain".to_owned()),
                metadata: None,
            });
        runtime
            .service()
            .store()
            .upsert_task_result_candidate(candidate.clone())
            .await
            .expect("candidate artifact result should update");
        runtime
            .service()
            .store()
            .bind_artifact(
                "ws_tasks",
                artifact_id.as_str(),
                Some(version_id.as_str()),
                ArtifactBindingTargetRecord {
                    thread_id: Some(candidate.thread_id.clone()),
                    turn_id: Some(candidate.turn_id.clone()),
                    message_id: None,
                    turn_item_id: None,
                    tool_call_id: None,
                    task_id: Some(task_id.clone()),
                    task_run_id: Some(run_id.clone()),
                    binding_kind: ArtifactBindingKind::TaskResultCandidate,
                    direction: ArtifactBindingDirection::Output,
                    role: Some(ArtifactRole::Task),
                    item_index: Some(0),
                },
                BTreeMap::new(),
            )
            .await
            .expect("candidate artifact binding should insert");

        let accepted = runtime
            .service()
            .accept_task_result_candidate(
                context.clone(),
                accept_params(task_id.clone(), run_id.clone(), candidate_id.clone()),
            )
            .await
            .expect("artifact candidate accept should finalize");
        assert_eq!(accepted.run.status, TaskRunStatus::Succeeded);

        let summary = runtime
            .service()
            .store()
            .get_artifact_summary("ws_tasks", artifact_id.as_str(), Some(version_id.as_str()))
            .await
            .expect("artifact summary should load");
        assert!(summary.bindings.iter().any(|binding| {
            binding.binding_kind == ArtifactBindingKind::TaskResultCandidate
                && binding.task_id.as_deref() == Some(task_id.as_str())
                && binding.task_run_id.as_deref() == Some(run_id.as_str())
                && binding.item_index == Some(0)
        }));
        let final_bindings = summary
            .bindings
            .iter()
            .filter(|binding| {
                binding.binding_kind == ArtifactBindingKind::TaskResult
                    && binding.task_id.as_deref() == Some(task_id.as_str())
                    && binding.task_run_id.as_deref() == Some(run_id.as_str())
                    && binding.item_index == Some(0)
            })
            .collect::<Vec<_>>();
        assert_eq!(final_bindings.len(), 1);

        runtime
            .service()
            .accept_task_result_candidate(
                context,
                accept_params(task_id.clone(), run_id.clone(), candidate_id),
            )
            .await
            .expect("duplicate artifact accept should stay idempotent");
        let summary_after_duplicate = runtime
            .service()
            .store()
            .get_artifact_summary("ws_tasks", artifact_id.as_str(), Some(version_id.as_str()))
            .await
            .expect("artifact summary should load after duplicate accept");
        let final_binding_count = summary_after_duplicate
            .bindings
            .iter()
            .filter(|binding| {
                binding.binding_kind == ArtifactBindingKind::TaskResult
                    && binding.task_id.as_deref() == Some(task_id.as_str())
                    && binding.task_run_id.as_deref() == Some(run_id.as_str())
                    && binding.item_index == Some(0)
            })
            .count();
        assert_eq!(final_binding_count, 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn accept_task_result_candidate_user_records_user_review_when_policy_allows() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let policy = TaskAgentReviewPolicy {
            mode: TaskAgentReviewMode::UserApproval,
            max_revision_rounds: 1,
            unlimited_revision_rounds: false,
            run_revision_budget: None,
            require_explicit_acceptance: true,
            disable_timeout_acceptance: false,
            reviewers: Vec::new(),
            resolution_strategy: TaskResultReviewResolutionStrategy::UserFinal,
        };
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task_with_policy(
            &runtime,
            policy,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let accepted = runtime
            .service()
            .accept_task_result_candidate(
                TaskMutationContext::user(TEST_PRINCIPAL_ID),
                accept_params(task_id, run_id, candidate_id),
            )
            .await
            .expect("user accept should finalize candidate for user-final policy");

        assert_eq!(
            accepted.review_event.reviewer_kind,
            TaskResultReviewerKind::User
        );
        assert_eq!(
            accepted.review_event.reviewer_user_id.as_deref(),
            Some(TEST_PRINCIPAL_ID)
        );
        assert_eq!(
            accepted.candidate.status,
            TaskResultCandidateStatus::Accepted
        );
        assert_eq!(accepted.run.status, TaskRunStatus::Succeeded);
        assert_eq!(accepted.task.status, TaskStatus::Completed);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn immediate_create_uses_scheduler_and_creates_one_queued_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");

        assert_eq!(response.task.status, TaskStatus::Queued);
        let run = response.run.expect("immediate task should have a run");
        assert_eq!(run.status, TaskRunStatus::Queued);

        let created_again = runtime
            .process_due_once(i64::MAX / 4)
            .await
            .expect("scheduler should be idempotent");
        assert_eq!(created_again, 0);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn duplicate_scheduler_wakeups_do_not_create_duplicate_one_shot_runs() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 10,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");

        let (left, right) =
            tokio::join!(runtime.process_due_once(10), runtime.process_due_once(10));
        let created = left.expect("left scheduler pass should succeed")
            + right.expect("right scheduler pass should succeed");
        assert_eq!(created, 1);

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn agent_run_is_atomically_claimed_before_spawn() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let starts = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());
        runtime
            .register_executor(Arc::new(SlowAgentExecutor {
                store: runtime.service().store(),
                starts: starts.clone(),
                release: release.clone(),
            }))
            .await;

        let mut params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 10,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        configure_agent_task(&mut params);
        let mut spec = agent_spec(2);
        spec.prompt.instructions = vec!["Execute the scheduled test run once.".to_owned()];
        spec.prompt.output_instructions = Some("Return a concise test result.".to_owned());
        params.agent_spec = Some(spec);
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("scheduled agent task should create");

        assert_eq!(
            runtime
                .process_due_once(10)
                .await
                .expect("first scheduler pass should dispatch"),
            1
        );
        tokio::task::yield_now().await;
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        assert_eq!(
            runtime
                .process_due_once(10)
                .await
                .expect("second scheduler pass should not redispatch claimed run"),
            0
        );
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 1);
        assert_eq!(task.runs[0].status, TaskRunStatus::Starting);
        let execution = runtime
            .service()
            .store()
            .load_execution_for_run(task.runs[0].id.as_str())
            .await
            .expect("execution should load")
            .expect("execution should exist");
        assert_eq!(execution.status, TaskRunExecutionStatus::Starting);

        release.notify_waiters();
        timeout(Duration::from_secs(2), async {
            loop {
                let task = runtime
                    .service()
                    .get_task(pioneer_protocol::TaskGetParams {
                        task_id: response.task.id.clone(),
                    })
                    .await
                    .expect("task should read");
                if task.runs[0].status == TaskRunStatus::Succeeded {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("agent task should complete");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn running_agent_recovery_reuses_one_execution_and_one_child_lineage() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let starts = Arc::new(AtomicUsize::new(0));
        let recoveries = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());
        runtime
            .register_executor(Arc::new(LineageRecordingAgentExecutor {
                store: runtime.service().store(),
                starts: starts.clone(),
                recoveries: recoveries.clone(),
                release: release.clone(),
            }))
            .await;

        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        params.agent_spec = Some(agent_spec(2));
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("agent task should create");
        let run = response.run.expect("immediate run");

        timeout(Duration::from_secs(2), async {
            loop {
                if starts.load(Ordering::SeqCst) == 1
                    && !runtime
                        .service()
                        .store()
                        .list_task_run_turns(run.id.as_str())
                        .await
                        .expect("task run turns should load")
                        .is_empty()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("agent run should link one child");
        let initial_execution = runtime
            .service()
            .store()
            .load_execution_for_run(run.id.as_str())
            .await
            .expect("execution should load")
            .expect("execution should exist");
        runtime
            .service()
            .store()
            .heartbeat_execution(
                initial_execution.id.as_str(),
                run.created_at,
                Some(run.created_at.saturating_sub(1)),
            )
            .await
            .expect("execution lease should be made recoverable");

        runtime
            .start()
            .await
            .expect("runtime recovery should start");
        timeout(Duration::from_secs(2), async {
            loop {
                if recoveries.load(Ordering::SeqCst) >= 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("running run should be recovered once");

        let store = runtime.service().store();
        let execution = store
            .load_execution_for_run(run.id.as_str())
            .await
            .expect("execution should load")
            .expect("execution should exist");
        let binding = store
            .get_task_run_primary_thread_binding(run.id.as_str())
            .await
            .expect("binding should load")
            .expect("primary binding should exist");
        let turns = store
            .list_task_run_turns(run.id.as_str())
            .await
            .expect("task run turns should load");
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(binding.execution_id.as_deref(), Some(execution.id.as_str()));
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0].thread_id, binding.thread_id);
        let execution_count = store
            .count_task_run_executions_for_run(run.id.as_str())
            .await
            .expect("execution count query should work");
        assert_eq!(execution_count, 1);

        release.notify_waiters();
        timeout(Duration::from_secs(2), async {
            loop {
                let task = runtime
                    .service()
                    .get_task(pioneer_protocol::TaskGetParams {
                        task_id: response.task.id.clone(),
                    })
                    .await
                    .expect("task should read");
                if task.runs[0].status == TaskRunStatus::Succeeded {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("agent run should complete after release");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn starting_agent_recovery_reuses_reserved_execution_identity() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let recoveries = Arc::new(AtomicUsize::new(0));

        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        params.agent_spec = Some(agent_spec(2));
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("agent task should create");
        let run = response.run.expect("immediate run");
        let store = runtime.service().store();
        let claimed = store
            .claim_task_run_for_dispatch(run.id.as_str(), run.created_at)
            .await
            .expect("run claim should work")
            .expect("run should claim");
        assert_eq!(claimed.status, TaskRunStatus::Starting);
        let reserved = store
            .reserve_execution_for_run(run.id.as_str(), TaskExecutorKind::Agent, run.created_at)
            .await
            .expect("execution should reserve");
        runtime
            .register_executor(Arc::new(LineageRecordingAgentExecutor {
                store: runtime.service().store(),
                starts: Arc::new(AtomicUsize::new(0)),
                recoveries: recoveries.clone(),
                release: Arc::new(Notify::new()),
            }))
            .await;

        runtime
            .start()
            .await
            .expect("runtime recovery should start");
        timeout(Duration::from_secs(2), async {
            loop {
                if recoveries.load(Ordering::SeqCst) >= 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("starting run should be recovered once");

        let recovered = store
            .load_execution_for_run(run.id.as_str())
            .await
            .expect("execution should load")
            .expect("execution should exist");
        assert_eq!(recovered.id, reserved.id);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mark_started_is_idempotent_and_emits_one_started_event() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run = response.run.expect("immediate run");
        let claimed = runtime
            .service()
            .store()
            .claim_task_run_for_dispatch(run.id.as_str(), run.created_at)
            .await
            .expect("run should claim")
            .expect("claim should apply");
        assert_eq!(claimed.status, TaskRunStatus::Starting);

        let handle = TaskExecutionHandle::new(
            runtime.service().store(),
            runtime.event_bus(),
            run.task_id.clone(),
            run.id.clone(),
        );
        handle
            .mark_started(run.created_at)
            .await
            .expect("first mark_started should work");
        handle
            .mark_started(run.created_at)
            .await
            .expect("second mark_started should no-op");

        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: run.task_id.clone(),
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should read");
        let started_count = events
            .events
            .iter()
            .filter(|event| matches!(event.payload, TaskEventPayload::RunStarted { .. }))
            .count();
        assert_eq!(started_count, 1);
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| matches!(event.payload, TaskEventPayload::RunStarting { .. }))
                .count(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn concurrent_execution_reservations_reuse_one_child_identity() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        params.agent_spec = Some(agent_spec(2));
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("agent task should create");
        let run = response.run.expect("immediate run");
        let store = runtime.service().store();

        let (left, right) = tokio::join!(
            store.reserve_execution_for_run(
                run.id.as_str(),
                TaskExecutorKind::Agent,
                run.created_at
            ),
            store.reserve_execution_for_run(
                run.id.as_str(),
                TaskExecutorKind::Agent,
                run.created_at
            ),
        );
        let left = left.expect("left reservation should succeed");
        let right = right.expect("right reservation should succeed");

        assert_eq!(left.id, right.id);
        assert_eq!(left.task_run_id, run.id);
        assert_eq!(right.task_run_id, run.id);
        assert_eq!(left.status, TaskRunExecutionStatus::Reserved);

        let loaded = store
            .load_execution_for_run(run.id.as_str())
            .await
            .expect("execution should load")
            .expect("execution should exist");
        assert_eq!(loaded.id, left.id);

        let count = store
            .count_task_run_executions_for_run(run.id.as_str())
            .await
            .expect("count query should work");
        assert_eq!(count, 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn execution_repository_tracks_claim_running_heartbeat_and_terminal_state() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run = response.run.expect("immediate run");
        let store = runtime.service().store();
        let execution = store
            .reserve_execution_for_run(run.id.as_str(), TaskExecutorKind::System, run.created_at)
            .await
            .expect("execution should reserve");

        assert_eq!(execution.status, TaskRunExecutionStatus::Reserved);

        let claimed = store
            .claim_execution(execution.id.as_str(), "worker_1", run.created_at + 60)
            .await
            .expect("execution should claim")
            .expect("execution should still exist");
        assert_eq!(claimed.status, TaskRunExecutionStatus::Starting);
        assert_eq!(claimed.worker_id.as_deref(), Some("worker_1"));
        assert_eq!(claimed.lease_until, Some(run.created_at + 60));

        let running = store
            .mark_execution_running(
                execution.id.as_str(),
                run.created_at + 1,
                Some(run.created_at + 90),
            )
            .await
            .expect("execution should mark running")
            .expect("execution should still exist");
        assert_eq!(running.status, TaskRunExecutionStatus::Running);
        assert_eq!(running.started_at, Some(run.created_at + 1));
        assert_eq!(running.heartbeat_at, Some(run.created_at + 1));
        assert_eq!(running.lease_until, Some(run.created_at + 90));

        let heartbeat = store
            .heartbeat_execution(
                execution.id.as_str(),
                run.created_at + 2,
                Some(run.created_at + 120),
            )
            .await
            .expect("execution should heartbeat")
            .expect("execution should still exist");
        assert_eq!(heartbeat.heartbeat_at, Some(run.created_at + 2));
        assert_eq!(heartbeat.lease_until, Some(run.created_at + 120));

        let result = TaskResult {
            summary: Some("done".to_owned()),
            data: Some(TaskValue::String("ok".to_owned())),
            artifacts: Vec::new(),
            completed_by_run_id: Some(run.id.clone()),
        };
        let terminal = store
            .mark_execution_terminal(
                execution.id.as_str(),
                TaskRunExecutionStatus::Succeeded,
                run.created_at + 3,
                Some(&result),
                None,
            )
            .await
            .expect("execution should mark terminal")
            .expect("execution should still exist");
        assert_eq!(terminal.status, TaskRunExecutionStatus::Succeeded);
        assert_eq!(terminal.completed_at, Some(run.created_at + 3));
        assert_eq!(terminal.lease_until, None);
        assert_eq!(terminal.result, Some(result));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn recovery_with_a_live_lease_leaves_occurrence_running() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run = response.run.expect("immediate run");
        let store = runtime.service().store();
        store
            .claim_task_run_for_dispatch(run.id.as_str(), run.created_at)
            .await
            .expect("run claim should work")
            .expect("run should be claimable");
        let live_execution = store
            .claim_task_run_execution_for_dispatch(
                run.id.as_str(),
                TaskExecutorKind::System,
                "live-worker",
                run.created_at,
                run.created_at + 60,
            )
            .await
            .expect("dispatch execution claim should work")
            .expect("dispatch execution should claim");

        assert!(
            store
                .claim_task_run_execution_for_recovery(
                    run.id.as_str(),
                    TaskExecutorKind::System,
                    "recovery-worker",
                    run.created_at + 1,
                    run.created_at + 61,
                )
                .await
                .expect("recovery claim should be evaluated")
                .is_none(),
            "a live lease must reject recovery ownership"
        );

        let occurrence = store
            .get_task_occurrence_contract_by_run(run.id.as_str())
            .await
            .expect("occurrence should load")
            .expect("occurrence should exist");
        assert_eq!(occurrence.status, TaskOccurrenceStatus::Running);
        let execution = store
            .load_execution_for_run(run.id.as_str())
            .await
            .expect("execution should load")
            .expect("execution should exist");
        assert_eq!(execution.id, live_execution.id);
        assert_eq!(execution.worker_id.as_deref(), Some("live-worker"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn terminal_occurrence_rejects_a_stale_recovery_writer() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run = response.run.expect("immediate run");
        let store = runtime.service().store();
        store
            .claim_task_run_for_dispatch(run.id.as_str(), run.created_at)
            .await
            .expect("run claim should work")
            .expect("run should be claimable");
        let execution = store
            .claim_task_run_execution_for_dispatch(
                run.id.as_str(),
                TaskExecutorKind::System,
                "terminal-worker",
                run.created_at,
                run.created_at + 60,
            )
            .await
            .expect("execution claim should work")
            .expect("execution should claim");

        let stale_reader_ready = Arc::new(Barrier::new(2));
        let terminal_committed = Arc::new(Barrier::new(2));
        let stale_store = store.clone();
        let stale_run_id = run.id.clone();
        let stale_write_at = run.created_at + 1;
        let stale_reader_ready_task = stale_reader_ready.clone();
        let terminal_committed_task = terminal_committed.clone();
        let stale_writer = tokio::spawn(async move {
            let mut stale_occurrence = stale_store
                .get_task_occurrence_contract_by_run(stale_run_id.as_str())
                .await?
                .expect("occurrence should exist before terminalization");
            stale_occurrence.status = TaskOccurrenceStatus::Recovering;
            stale_reader_ready_task.wait().await;
            terminal_committed_task.wait().await;
            stale_store
                .upsert_task_occurrence_contract(&stale_occurrence, stale_write_at)
                .await
        });

        stale_reader_ready.wait().await;
        let result = TaskResult {
            summary: Some("terminal result".to_owned()),
            data: None,
            artifacts: Vec::new(),
            completed_by_run_id: Some(run.id.clone()),
        };
        store
            .mark_execution_terminal(
                execution.id.as_str(),
                TaskRunExecutionStatus::Succeeded,
                run.created_at + 2,
                Some(&result),
                None,
            )
            .await
            .expect("terminal transition should commit")
            .expect("execution should become terminal");
        terminal_committed.wait().await;

        let error = stale_writer
            .await
            .expect("stale writer task should join")
            .expect_err("stale recovery write must be rejected");
        assert!(format!("{error:#}").contains("leave terminal status"));
        let occurrence = store
            .get_task_occurrence_contract_by_run(run.id.as_str())
            .await
            .expect("occurrence should load")
            .expect("occurrence should exist");
        assert_eq!(occurrence.status, TaskOccurrenceStatus::Delivered);
        let database = store.database_connection();
        let terminal_row = pioneer_entity::task_occurrence_contract::Entity::find_by_id(
            occurrence.occurrence_id.clone(),
        )
        .one(&database)
        .await
        .expect("terminal occurrence row should load")
        .expect("terminal occurrence row should exist");
        store
            .upsert_task_occurrence_contract(&occurrence, run.created_at.saturating_sub(100))
            .await
            .expect("idempotent terminal replay should succeed");
        let replayed_row = pioneer_entity::task_occurrence_contract::Entity::find_by_id(
            occurrence.occurrence_id.clone(),
        )
        .one(&database)
        .await
        .expect("replayed occurrence row should load")
        .expect("replayed occurrence row should exist");
        assert_eq!(replayed_row.updated_at, terminal_row.updated_at);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconciliation_repairs_only_an_exact_terminal_occurrence_mismatch() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 1,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");
        assert_eq!(
            runtime
                .process_due_once(1)
                .await
                .expect("scheduled run should execute"),
            1
        );
        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should load");
        let run = task.runs.first().expect("terminal run should exist");
        assert_eq!(run.status, TaskRunStatus::Succeeded);
        let store = runtime.service().store();
        store
            .database_connection()
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE task_occurrence_contract SET status = 'recovering' WHERE run_id = $1",
                [run.id.clone().into()],
            ))
            .await
            .expect("test fixture should inject the historical mismatch");
        let mismatches = store
            .list_terminal_task_occurrence_mismatches(10)
            .await
            .expect("mismatches should list");
        assert_eq!(mismatches.len(), 1);
        assert_eq!(mismatches[0].run_id, run.id);
        assert_eq!(mismatches[0].expected_occurrence_status, "delivered");

        runtime
            .start()
            .await
            .expect("startup reconciliation should repair the occurrence");
        let occurrence = store
            .get_task_occurrence_contract_by_run(run.id.as_str())
            .await
            .expect("occurrence should load")
            .expect("occurrence should exist");
        assert_eq!(occurrence.status, TaskOccurrenceStatus::Delivered);
        assert!(
            store
                .list_terminal_task_occurrence_mismatches(10)
                .await
                .expect("repaired mismatch should list")
                .is_empty()
        );

        store
            .database_connection()
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE task_occurrence_contract SET status = 'recovering' WHERE run_id = $1",
                [run.id.clone().into()],
            ))
            .await
            .expect("test fixture should restore a projection mismatch");
        store
            .database_connection()
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE task_run_execution SET status = 'failed' WHERE task_run_id = $1",
                [run.id.clone().into()],
            ))
            .await
            .expect("test fixture should make terminal authorities ambiguous");
        assert!(
            store
                .list_terminal_task_occurrence_mismatches(10)
                .await
                .expect("ambiguous mismatch scan should succeed")
                .is_empty(),
            "automatic repair must exclude disagreeing terminal authorities"
        );
        assert_eq!(
            store
                .compare_and_repair_terminal_task_occurrence(
                    run.id.as_str(),
                    run.completed_at.unwrap()
                )
                .await
                .expect("ambiguous repair should fail closed"),
            TaskOccurrenceTerminalRepairOutcome::NotRepairable
        );
        let occurrence = store
            .get_task_occurrence_contract_by_run(run.id.as_str())
            .await
            .expect("ambiguous occurrence should load")
            .expect("ambiguous occurrence should exist");
        assert_eq!(occurrence.status, TaskOccurrenceStatus::Recovering);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn diagnostic_terminal_occurrence_pages_advance_past_unrepairable_rows() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let store = runtime.service().store();
        store
            .database_connection()
            .execute_raw(Statement::from_string(
                DatabaseBackend::Postgres,
                r#"WITH RECURSIVE sequence(value) AS (
                   SELECT 0
                   UNION ALL
                   SELECT value + 1 FROM sequence WHERE value < 128
               )
               INSERT INTO task_occurrence_contract (
                   occurrence_id,
                   task_id,
                   run_id,
                   occurrence_key,
                   execution_generation,
                   status,
                   retry_attempt,
                   action_idempotency_key
               )
               SELECT 'A' || lpad(value::text,20,'0'),
                      'B' || lpad(value::text,20,'0'),
                      'C' || lpad(value::text,20,'0'),
                      'unrepairable-' || value::text,
                      1,
                      'recovering',
                      0,
                      'unrepairable-action-' || value::text
               FROM sequence"#
                    .to_owned(),
            ))
            .await
            .expect("test fixture should insert unrepairable occurrence rows");

        let first_page = store
            .scan_terminal_task_occurrence_mismatches(None, 128)
            .await
            .expect("first bounded occurrence page should scan");
        assert_eq!(first_page.scanned_occurrences, 128);
        assert!(first_page.mismatches.is_empty());
        let cursor = first_page
            .next_cursor
            .expect("a remaining occurrence should retain the scan cursor");

        let second_page = store
            .scan_terminal_task_occurrence_mismatches(Some(cursor.as_str()), 128)
            .await
            .expect("second bounded occurrence page should scan");
        assert_eq!(second_page.scanned_occurrences, 1);
        assert!(second_page.mismatches.is_empty());
        assert_eq!(second_page.next_cursor, None);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn one_task_run_can_link_only_one_child_thread() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        params.agent_spec = Some(agent_spec(2));
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("task should create");
        let run = response.run.expect("immediate run");
        let execution = runtime
            .service()
            .store()
            .reserve_execution_for_run(run.id.as_str(), TaskExecutorKind::Agent, run.created_at)
            .await
            .expect("execution should reserve");
        let handle = TaskExecutionHandle::new(
            runtime.service().store(),
            runtime.event_bus(),
            run.task_id.clone(),
            run.id.clone(),
        );
        let parent_thread_id = pioneer_protocol::generate_id(21);
        let parent_turn_id = pioneer_protocol::generate_id(21);
        let root_thread_id = parent_thread_id.clone();
        let child_thread_id = pioneer_protocol::generate_id(21);
        let child_turn_id = pioneer_protocol::generate_id(21);
        seed_task_turn(
            &runtime.service().store(),
            &parent_thread_id,
            &parent_turn_id,
            "completed",
        )
        .await;
        seed_task_turn(
            &runtime.service().store(),
            &child_thread_id,
            &child_turn_id,
            "in_progress",
        )
        .await;
        let first_lineage = TaskThreadLineage {
            child_thread_id: child_thread_id.clone(),
            parent_thread_id: parent_thread_id.clone(),
            root_thread_id: root_thread_id.clone(),
            depth: 1,
            origin_kind: Some("task_run".to_owned()),
            created_by_thread_id: Some(parent_thread_id.clone()),
            created_by_turn_id: Some(parent_turn_id.clone()),
            created_at: run.created_at,
        };
        let first_binding = TaskRunThreadBinding {
            id: "binding_first".to_owned(),
            task_id: run.task_id.clone(),
            run_id: run.id.clone(),
            execution_id: Some(execution.id.clone()),
            thread_id: child_thread_id.clone(),
            binding_kind: TaskRunThreadBindingKind::PrimaryExecutor,
            created_at: run.created_at,
        };
        let first_turn = TaskRunTurn {
            id: "turn_first".to_owned(),
            task_id: run.task_id.clone(),
            run_id: run.id.clone(),
            execution_id: Some(execution.id.clone()),
            thread_id: child_thread_id,
            turn_id: child_turn_id,
            kind: TaskRunTurnKind::Initial,
            round: 0,
            sequence: 0,
            status: TaskRunTurnStatus::InProgress,
            reviews_candidate_id: None,
            requested_by_candidate_id: None,
            requested_by_review_event_id: None,
            created_at: run.created_at,
            started_at: Some(run.created_at),
            completed_at: None,
        };
        handle
            .link_child_thread_with_runtime(
                first_lineage,
                first_binding,
                first_turn,
                run.created_at,
            )
            .await
            .expect("first lineage should link");

        let duplicate_child_thread_id = pioneer_protocol::generate_id(21);
        let duplicate_child_turn_id = pioneer_protocol::generate_id(21);
        seed_task_turn(
            &runtime.service().store(),
            &duplicate_child_thread_id,
            &duplicate_child_turn_id,
            "in_progress",
        )
        .await;
        let duplicate_lineage = TaskThreadLineage {
            child_thread_id: duplicate_child_thread_id.clone(),
            parent_thread_id: parent_thread_id.clone(),
            root_thread_id,
            depth: 1,
            origin_kind: Some("task_run".to_owned()),
            created_by_thread_id: Some(parent_thread_id),
            created_by_turn_id: Some(parent_turn_id),
            created_at: run.created_at,
        };
        let duplicate_binding = TaskRunThreadBinding {
            id: "binding_duplicate".to_owned(),
            task_id: run.task_id.clone(),
            run_id: run.id.clone(),
            execution_id: Some(execution.id.clone()),
            thread_id: duplicate_child_thread_id.clone(),
            binding_kind: TaskRunThreadBindingKind::PrimaryExecutor,
            created_at: run.created_at,
        };
        let duplicate_turn = TaskRunTurn {
            id: "turn_duplicate".to_owned(),
            task_id: run.task_id.clone(),
            run_id: run.id.clone(),
            execution_id: Some(execution.id),
            thread_id: duplicate_child_thread_id,
            turn_id: duplicate_child_turn_id,
            kind: TaskRunTurnKind::Initial,
            round: 0,
            sequence: 0,
            status: TaskRunTurnStatus::InProgress,
            reviews_candidate_id: None,
            requested_by_candidate_id: None,
            requested_by_review_event_id: None,
            created_at: run.created_at,
            started_at: Some(run.created_at),
            completed_at: None,
        };
        let error = handle
            .link_child_thread_with_runtime(
                duplicate_lineage,
                duplicate_binding,
                duplicate_turn,
                run.created_at,
            )
            .await
            .expect_err("second lineage for same run must fail");
        let message = format!("{error:#}");
        assert!(
            message.contains("thread lineage")
                || message.contains("unique constraint")
                || message.contains("already exists")
                || message.contains("reserved task run execution")
                || message.contains("idempotency"),
            "{message}"
        );
        let aggregate = runtime
            .service()
            .store()
            .get_task(&run.task_id)
            .await?
            .unwrap();
        assert_eq!(aggregate.task_run_thread_bindings.len(), 1);
        assert_eq!(aggregate.task_run_thread_bindings[0].id, "binding_first");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduled_create_does_not_fire_before_due_time() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");

        assert_eq!(
            response.task.lifecycle_policy.as_ref().unwrap().attachment,
            TaskAttachmentMode::Detached
        );
        assert_eq!(response.task.status, TaskStatus::Scheduled);
        assert!(response.run.is_none());
        let created = runtime
            .process_due_once(3_999_999_999)
            .await
            .expect("scheduler should process");
        assert_eq!(created, 0);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn due_trigger_materialization_rolls_back_run_when_occurrence_contract_is_invalid() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 10,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");
        let task_id = response.task.id.clone();
        let trigger = response.trigger;
        let run = TaskRun {
            trigger_input: None,
            id: pioneer_protocol::generate_id(21),
            task_id: task_id.clone(),
            trigger_id: Some(trigger.id.clone()),
            parent_run_id: None,
            run_group_id: pioneer_protocol::generate_id(21),
            attempt_number: 1,
            retry_of_run_id: None,
            ready_at: Some(10),
            run_number: 1,
            status: TaskRunStatus::Queued,
            executor_kind: response.task.executor_kind,
            started_at: None,
            completed_at: None,
            heartbeat_at: None,
            locked_by: None,
            lock_expires_at: None,
            result: None,
            error: None,
            created_at: 10,
            updated_at: 10,
        };
        let invalid_occurrence = TaskOccurrenceContract {
            occurrence_id: String::new(),
            task_id: task_id.clone(),
            run_id: run.id.clone(),
            trigger_id: Some(trigger.id.clone()),
            occurrence_key: format!("{}:1", trigger.id),
            execution_generation: 1,
            agent_execution_id: None,
            work_graph_root_execution_id: None,
            root_resource_scope_id: None,
            status: TaskOccurrenceStatus::Queued,
            queue_position: None,
            retry_attempt: 0,
            action_idempotency_key: format!("task:{task_id}:{}", run.id),
            route_id: None,
            result_return_route_id: None,
            delivery_plan: None,
            terminal_reason: None,
        };

        let error = runtime
            .service()
            .store()
            .append_due_trigger_task_events(
                &trigger,
                10,
                vec![
                    TaskEventPayload::TaskQueued {
                        task_id: task_id.clone(),
                        run_id: Some(run.id.clone()),
                    },
                    TaskEventPayload::RunCreated {
                        run: run.clone(),
                        agent_spec: None,
                    },
                ],
                vec![invalid_occurrence],
                vec![(run.id, run.executor_kind)],
            )
            .await
            .expect_err("invalid occurrence must abort the due-trigger transaction");
        assert!(format!("{error:#}").contains("invalid task occurrence contract"));

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams { task_id })
            .await
            .expect("task should remain readable after rollback");
        assert!(task.runs.is_empty());
        assert_eq!(task.triggers[0].next_fire_at, Some(10));
        assert_eq!(task.triggers[0].status, TaskTriggerStatus::Active);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn interval_task_fires_repeatedly_after_terminal_runs_and_stays_active() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Interval {
                    interval_seconds: 10,
                    interval_anchor_at: Some(4_000_000_000),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("interval task should create");

        assert_eq!(
            runtime
                .process_due_once(4_000_000_000)
                .await
                .expect("first interval fire should succeed"),
            1
        );
        assert_eq!(
            runtime
                .process_due_once(4_000_000_010)
                .await
                .expect("second interval fire should succeed"),
            1
        );

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 2);
        assert_eq!(task.task.status, TaskStatus::Scheduled);
        assert_eq!(task.triggers[0].status, TaskTriggerStatus::Active);
        assert!(
            task.triggers[0]
                .next_fire_at
                .is_some_and(|next| next > 4_000_000_010)
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn recurring_due_trigger_with_active_serial_run_skips_fire_and_moves_next_fire_forward() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Interval {
            interval_seconds: 10,
            interval_anchor_at: Some(4_000_000_000),
            catch_up_policy: None,
        });
        params.concurrency_policy = Some(TaskConcurrencyPolicy {
            key: None,
            max_parallel_runs: 1,
            on_conflict: TaskConcurrencyConflictPolicy::Queue,
        });
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("interval task should create");

        assert_eq!(
            runtime
                .process_due_once(4_000_000_000)
                .await
                .expect("first interval fire should create one run"),
            1
        );
        let after_first = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read after first fire");
        assert_eq!(after_first.runs.len(), 1);
        assert_eq!(after_first.task.status, TaskStatus::Queued);
        assert_eq!(after_first.triggers[0].next_fire_at, Some(4_000_000_010));

        assert_eq!(
            runtime
                .process_due_once(4_000_000_010)
                .await
                .expect("overlapped interval fire should be skipped"),
            0
        );
        let after_overlap = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read after overlap skip");
        assert_eq!(after_overlap.runs.len(), 1);
        assert_eq!(after_overlap.task.status, TaskStatus::Queued);
        assert_eq!(after_overlap.triggers[0].status, TaskTriggerStatus::Active);
        assert_eq!(after_overlap.triggers[0].next_fire_at, Some(4_000_000_020));

        assert_eq!(
            runtime
                .process_due_once(4_000_000_010)
                .await
                .expect("repeated scheduler pass before next fire should stay idle"),
            0
        );
        let after_repeat = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read after repeated pass");
        assert_eq!(after_repeat.runs.len(), 1);
        assert_eq!(after_repeat.triggers[0].next_fire_at, Some(4_000_000_020));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn long_missed_cron_recovers_latest_and_skip_without_duplicate_runs() {
    for policy in [None, Some(TaskTriggerCatchUpPolicy::skip_missed())] {
        pioneer_postgres_test::with_database(async |fixture| {
            let runtime = postgres_runtime(fixture).await;
            runtime
                .register_executor(Arc::new(CompletingSystemExecutor))
                .await;
            let response = runtime
                .service()
                .create_task(
                    TaskCreateContext::default(),
                    create_params(TaskTriggerSpec::Cron {
                        cron_expr: "* * * * *".to_owned(),
                        timezone: "UTC".to_owned(),
                        catch_up_policy: policy,
                    }),
                )
                .await
                .expect("cron task should create");
            let first = response.trigger.next_fire_at.unwrap();
            let healthy = runtime
                .service()
                .create_task(
                    TaskCreateContext::default(),
                    create_params(TaskTriggerSpec::ScheduledAt {
                        scheduled_at: first + 1,
                        timezone: Some("UTC".to_owned()),
                        catch_up_policy: None,
                    }),
                )
                .await
                .unwrap();
            let latest = first + 20_000 * 60;
            let expected_runs = usize::from(policy.is_none());
            assert_eq!(
                runtime.process_due_once(latest + 5).await.unwrap(),
                expected_runs + 1
            );
            assert_eq!(runtime.process_due_once(latest + 5).await.unwrap(), 0);
            let task = runtime
                .service()
                .get_task(pioneer_protocol::TaskGetParams {
                    task_id: response.task.id,
                })
                .await
                .unwrap();
            assert_eq!(task.runs.len(), expected_runs);
            if let Some(run) = task.runs.first() {
                assert_eq!(run.status, TaskRunStatus::Succeeded);
            }
            assert_eq!(task.triggers[0].last_fire_at, Some(latest));
            assert_eq!(task.triggers[0].next_fire_at, Some(latest + 60));
            assert_eq!(task.triggers[0].status, TaskTriggerStatus::Active);
            let healthy = runtime
                .service()
                .get_task(pioneer_protocol::TaskGetParams {
                    task_id: healthy.task.id,
                })
                .await
                .unwrap();
            assert_eq!(healthy.runs.len(), 1);
            assert_eq!(healthy.runs[0].status, TaskRunStatus::Succeeded);
            Ok(())
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn invalid_cron_is_isolated_without_blocking_scheduled_or_retry_work() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(FailingSystemExecutor))
            .await;
        let mut retry_params = create_params(TaskTriggerSpec::Immediate);
        retry_params.retry_policy = Some(TaskRetryPolicy {
            max_attempts: 2,
            backoff: TaskRetryBackoffKind::Fixed,
            initial_delay_seconds: Some(5),
            max_delay_seconds: None,
            retry_on: vec![TaskErrorClass::Internal],
        });
        let retry = runtime
            .service()
            .create_task(TaskCreateContext::default(), retry_params)
            .await
            .unwrap();
        let before_retry = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: retry.task.id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(before_retry.runs.len(), 2);
        assert_eq!(before_retry.runs[1].status, TaskRunStatus::Queued);

        let invalid = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "UTC".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        // Model an invalid historical schedule through the existing event seam.
        // The malformed expression still decodes, so the scheduler can isolate
        // its owning Task without changing normal creation validation.
        let mut trigger = invalid.trigger;
        trigger.spec = TaskTriggerSpec::Cron {
            cron_expr: "invalid".to_owned(),
            timezone: "UTC".to_owned(),
            catch_up_policy: None,
        };
        trigger.next_fire_at = Some(1);
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRescheduled {
                    task_id: invalid.task.id.clone(),
                    trigger,
                    rescheduled_at: 1,
                    reason: TaskRescheduleReason::UserRequested,
                },
                1,
            )
            .await
            .unwrap();
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let scheduled = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 2,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        let now = 4_000_000_000;
        assert_eq!(runtime.process_due_once(now).await.unwrap(), 2);
        let blocked = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: invalid.task.id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(blocked.task.status, TaskStatus::Blocked);
        assert!(blocked.runs.is_empty());
        assert_eq!(blocked.triggers[0].status, TaskTriggerStatus::Paused);
        assert_eq!(blocked.triggers[0].next_fire_at, None);
        assert_eq!(
            blocked.task.error.as_ref().unwrap().code,
            "task_trigger_schedule_invalid"
        );
        let scheduled = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: scheduled.task.id,
            })
            .await
            .unwrap();
        assert_eq!(scheduled.runs[0].status, TaskRunStatus::Succeeded);
        let retried = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: retry.task.id,
            })
            .await
            .unwrap();
        assert_eq!(retried.runs.len(), 2);
        assert_eq!(retried.runs[1].status, TaskRunStatus::Succeeded);
        assert_eq!(runtime.process_due_once(now).await.unwrap(), 0);
        let restarted = TaskRuntime::new(runtime.service().store());
        assert_eq!(restarted.process_due_once(now).await.unwrap(), 0);
        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: invalid.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .unwrap();
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| matches!(event.payload, TaskEventPayload::TaskBlocked { .. }))
                .count(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stale_cron_failure_does_not_block_a_repaired_spec_with_the_same_fire_time() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "UTC".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        let mut stale = response.trigger.clone();
        stale.spec = TaskTriggerSpec::Cron {
            cron_expr: "invalid".to_owned(),
            timezone: "UTC".to_owned(),
            catch_up_policy: None,
        };
        let now = stale.next_fire_at.unwrap();
        stale.updated_at = now - 1;
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRescheduled {
                    task_id: response.task.id.clone(),
                    trigger: stale.clone(),
                    rescheduled_at: now - 1,
                    reason: TaskRescheduleReason::UserRequested,
                },
                now - 1,
            )
            .await
            .unwrap();
        let mut repaired = stale.clone();
        repaired.updated_at = now;
        repaired.spec = TaskTriggerSpec::Cron {
            cron_expr: "*/2 * * * *".to_owned(),
            timezone: "UTC".to_owned(),
            catch_up_policy: None,
        };
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRescheduled {
                    task_id: response.task.id.clone(),
                    trigger: repaired,
                    rescheduled_at: now,
                    reason: TaskRescheduleReason::UserRequested,
                },
                now,
            )
            .await
            .unwrap();
        let error = TaskError {
            recovery_diagnostic: None,
            code: "task_trigger_schedule_invalid".to_owned(),
            message: "stale calculation failure".to_owned(),
            class: TaskErrorClass::Validation,
            details: None,
            failed_run_id: None,
        };
        let appended = runtime
            .service()
            .store()
            .block_task_for_due_trigger_failure(&stale, error, now)
            .await
            .unwrap();
        assert!(appended.is_empty());
        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .unwrap();
        assert_ne!(task.task.status, TaskStatus::Blocked);
        assert_eq!(task.triggers[0].status, TaskTriggerStatus::Active);
        assert_eq!(task.triggers[0].next_fire_at, stale.next_fire_at);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cron_failure_quarantine_rolls_back_and_can_be_retried_atomically() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "UTC".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        let store = runtime.service().store().with_maintenance_access();
        let database = store.database_connection();
        let now = response.trigger.next_fire_at.unwrap();
        let error = TaskError {
            recovery_diagnostic: None,
            code: "task_trigger_schedule_invalid".to_owned(),
            message: "test schedule failure".to_owned(),
            class: TaskErrorClass::Validation,
            details: None,
            failed_run_id: None,
        };
        // Fail the trigger pause after the TaskBlocked event has started being
        // projected. Both the canonical event and every projection must roll back.
        database
            .execute_unprepared(
                "CREATE FUNCTION reject_trigger_pause() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test pause failure'; END; $$;
                 CREATE TRIGGER reject_trigger_pause BEFORE UPDATE OF status ON task_trigger
                 FOR EACH ROW WHEN (NEW.status = 'paused') EXECUTE FUNCTION reject_trigger_pause()",
            )
            .await
            .unwrap();
        assert!(
            store
                .block_task_for_due_trigger_failure(&response.trigger, error.clone(), now)
                .await
                .is_err()
        );
        let after_failure = store.get_task(&response.task.id).await.unwrap().unwrap();
        assert_ne!(after_failure.task.status, TaskStatus::Blocked);
        assert_eq!(after_failure.triggers[0].status, TaskTriggerStatus::Active);
        assert_eq!(after_failure.triggers[0].next_fire_at, Some(now));
        assert!(
            !store
                .get_task_events(&response.task.id, None)
                .await
                .unwrap()
                .events
                .iter()
                .any(|event| matches!(event.payload, TaskEventPayload::TaskBlocked { .. }))
        );
        // Acquiring the writer again also proves the failed transaction released it.
        database
            .execute_unprepared("DROP TRIGGER reject_trigger_pause ON task_trigger")
            .await
            .unwrap();
        assert!(
            !store
                .block_task_for_due_trigger_failure(&response.trigger, error.clone(), now)
                .await
                .unwrap()
                .is_empty()
        );
        let blocked = store.get_task(&response.task.id).await.unwrap().unwrap();
        assert_eq!(blocked.task.status, TaskStatus::Blocked);
        assert_eq!(blocked.triggers[0].status, TaskTriggerStatus::Paused);
        assert!(
            store
                .block_task_for_due_trigger_failure(&response.trigger, error, now)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .get_task_events(&response.task.id, None)
                .await
                .unwrap()
                .events
                .iter()
                .filter(|event| matches!(event.payload, TaskEventPayload::TaskBlocked { .. }))
                .count(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn daily_cron_catches_up_latest_missed_once_and_advances_to_next_day() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "0 7 * * *".to_owned(),
                    timezone: "Europe/Moscow".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("cron task should create");
        let first_fire = response
            .trigger
            .next_fire_at
            .expect("cron should have initial fire");
        let missed_by_two_hours = first_fire + 2 * 60 * 60;

        assert_eq!(
            runtime
                .process_due_once(missed_by_two_hours)
                .await
                .expect("missed daily cron should catch up once"),
            1
        );

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 1);
        assert_eq!(task.triggers[0].last_fire_at, Some(first_fire));
        assert_eq!(
            task.triggers[0].next_fire_at,
            Some(first_fire + 24 * 60 * 60)
        );

        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: response.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should read");
        assert!(events.events.iter().any(|event| {
            matches!(
                &event.payload,
                TaskEventPayload::TaskRescheduled {
                    reason: TaskRescheduleReason::TriggerFired,
                    trigger,
                    ..
                } if trigger.last_fire_at == Some(first_fire)
            )
        }));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn skip_missed_cron_advances_trigger_without_creating_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "0 7 * * *".to_owned(),
                    timezone: "Europe/Moscow".to_owned(),
                    catch_up_policy: Some(TaskTriggerCatchUpPolicy::skip_missed()),
                }),
            )
            .await
            .expect("cron task should create");
        let first_fire = response
            .trigger
            .next_fire_at
            .expect("cron should have initial fire");
        let missed_by_two_hours = first_fire + 2 * 60 * 60;

        assert_eq!(
            runtime
                .process_due_once(missed_by_two_hours)
                .await
                .expect("missed cron should skip without creating a run"),
            0
        );

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read");
        assert!(task.runs.is_empty());
        assert_eq!(task.triggers[0].last_fire_at, Some(first_fire));
        assert_eq!(
            task.triggers[0].next_fire_at,
            Some(first_fire + 24 * 60 * 60)
        );

        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: response.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should read");
        assert!(events.events.iter().any(|event| {
            matches!(
                &event.payload,
                TaskEventPayload::TaskRescheduled {
                    reason: TaskRescheduleReason::MissedFireSkipped,
                    trigger,
                    ..
                } if trigger.last_fire_at == Some(first_fire)
            )
        }));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn default_interval_catch_up_computes_latest_missed_without_scan_limit_failure() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let anchor = 4_000_000_000;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Interval {
                    interval_seconds: 15,
                    interval_anchor_at: Some(anchor),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("interval task should create");
        let latest_missed = anchor + 15 * 20_000;

        assert_eq!(
            runtime
                .process_due_once(latest_missed + 5)
                .await
                .expect("long-missed interval should catch up arithmetically"),
            1
        );

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 1);
        assert_eq!(task.triggers[0].last_fire_at, Some(latest_missed));
        assert_eq!(task.triggers[0].next_fire_at, Some(latest_missed + 15));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn run_all_missed_interval_respects_batch_limit_and_active_run_slots() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Interval {
            interval_seconds: 10,
            interval_anchor_at: Some(4_000_000_000),
            catch_up_policy: Some(TaskTriggerCatchUpPolicy::run_all_missed(4)),
        });
        params.concurrency_policy = Some(TaskConcurrencyPolicy {
            key: None,
            max_parallel_runs: 2,
            on_conflict: TaskConcurrencyConflictPolicy::Queue,
        });
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("interval task should create");

        assert_eq!(
            runtime
                .process_due_once(4_000_000_035)
                .await
                .expect("scheduler should create only available run slots"),
            2
        );
        let after_first_batch = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read");
        assert_eq!(after_first_batch.runs.len(), 2);
        assert_eq!(
            after_first_batch.triggers[0].last_fire_at,
            Some(4_000_000_010)
        );
        assert_eq!(
            after_first_batch.triggers[0].next_fire_at,
            Some(4_000_000_020)
        );

        assert_eq!(
            runtime
                .process_due_once(4_000_000_035)
                .await
                .expect("active runs should prevent another parallel batch"),
            0
        );
        let after_overlap = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read after overlap");
        assert_eq!(after_overlap.runs.len(), 2);
        assert_eq!(after_overlap.triggers[0].next_fire_at, Some(4_000_000_040));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_run_schedules_retry_and_defers_terminal_delivery_until_exhausted() {
    for delivery_mode in [TaskDeliveryMode::Thread, TaskDeliveryMode::None] {
        pioneer_postgres_test::with_database(async |fixture| {
            let runtime = postgres_runtime(fixture).await;
            runtime
                .register_executor(Arc::new(FailingSystemExecutor))
                .await;
            let mut params = create_params(TaskTriggerSpec::Immediate);
            params.owner_kind = TaskOwnerKind::Thread;
            params.owner_id = Some("thr_retry_owner".to_owned());
            params.created_by_thread_id = Some("thr_retry_owner".to_owned());
            params.retry_policy = Some(TaskRetryPolicy {
                max_attempts: 2,
                backoff: TaskRetryBackoffKind::Fixed,
                initial_delay_seconds: Some(5),
                max_delay_seconds: None,
                retry_on: vec![TaskErrorClass::Internal],
            });
            params.delivery_policy = Some(TaskDeliveryPolicy {
                mode: delivery_mode,
                thread_target: (delivery_mode == TaskDeliveryMode::Thread)
                    .then_some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread),
                thread_id: (delivery_mode == TaskDeliveryMode::Thread)
                    .then(|| "thr_retry_owner".to_owned()),
                webhook_url: None,
                include_result: true,
                format: pioneer_protocol::TaskDeliveryFormat::Summary,
            });

            let response = runtime
                .service()
                .create_task(task_create_context_for(&params), params)
                .await
                .expect("retry task should create");

            let after_first = runtime
                .service()
                .get_task(pioneer_protocol::TaskGetParams {
                    task_id: response.task.id.clone(),
                })
                .await
                .expect("task should read after first failure");
            assert_eq!(after_first.task.status, TaskStatus::Queued);
            assert_eq!(after_first.runs.len(), 2);
            let first_run = after_first
                .runs
                .iter()
                .find(|run| run.attempt_number == 1)
                .expect("first run should exist");
            let retry_run = after_first
                .runs
                .iter()
                .find(|run| run.attempt_number == 2)
                .expect("retry run should exist");
            assert_eq!(retry_run.status, TaskRunStatus::Queued);
            assert_eq!(
                retry_run.retry_of_run_id.as_deref(),
                Some(first_run.id.as_str())
            );
            let retry_ready_at = retry_run.ready_at.expect("retry should have ready time");
            assert_eq!(retry_ready_at, first_run.created_at.saturating_add(5));

            let deliveries = runtime
                .service()
                .list_deliveries(TaskDeliveriesParams {
                    workspace_id: "ws_tasks".to_owned(),
                    task_id: Some(response.task.id.clone()),
                    run_id: None,
                    statuses: Vec::new(),
                    limit: Some(10),
                })
                .await
                .expect("deliveries should read after first failure");
            assert!(deliveries.deliveries.is_empty());

            assert_eq!(
                runtime
                    .process_due_once(retry_ready_at - 1)
                    .await
                    .expect("ordinary retry must still wait for its scheduled time"),
                0
            );
            let before_ready = runtime
                .service()
                .get_task(pioneer_protocol::TaskGetParams {
                    task_id: response.task.id.clone(),
                })
                .await
                .expect("task should read before retry becomes due");
            assert_eq!(before_ready.runs.len(), 2);
            assert_eq!(
                before_ready
                    .runs
                    .iter()
                    .find(|run| run.id == retry_run.id)
                    .unwrap()
                    .status,
                TaskRunStatus::Queued
            );
            assert!(before_ready.task.finish_request().is_none());

            assert_eq!(
                runtime
                    .process_due_once(retry_ready_at)
                    .await
                    .expect("retry attempt should dispatch"),
                1
            );
            let after_second = runtime
                .service()
                .get_task(pioneer_protocol::TaskGetParams {
                    task_id: response.task.id.clone(),
                })
                .await
                .expect("task should read after retry exhaustion");
            assert_eq!(after_second.task.status, TaskStatus::Failed);
            let events = runtime
                .service()
                .get_task_events(TaskEventsParams {
                    task_id: response.task.id.clone(),
                    after_sequence: None,
                    limit: None,
                })
                .await
                .expect("task events should read");
            assert!(
                events.events.iter().any(|event| matches!(
                    event.payload,
                    TaskEventPayload::RunRetryExhausted { .. }
                ))
            );

            let deliveries = runtime
                .service()
                .list_deliveries(TaskDeliveriesParams {
                    workspace_id: "ws_tasks".to_owned(),
                    task_id: Some(response.task.id),
                    run_id: None,
                    statuses: Vec::new(),
                    limit: Some(10),
                })
                .await
                .expect("deliveries should read after exhaustion");
            assert_eq!(
                deliveries.deliveries.len(),
                if delivery_mode == TaskDeliveryMode::None {
                    0
                } else {
                    1
                }
            );
            if let Some(delivery) = deliveries.deliveries.first() {
                assert!(delivery.error_snapshot.is_some());
            }
            Ok(())
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn write_locks_block_conflicting_agent_runs_and_recover_release_terminal_locks() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;

        let mut first = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut first);
        let mut first_spec = agent_spec(3);
        first_spec.tool_policy = Some(TaskAgentToolPolicy {
            allowed_tools: Vec::new(),
            denied_tools: Vec::new(),
            write_mode: TaskAgentWriteMode::ScopedWrite,
            allowed_paths: vec!["src".to_owned()],
            network_access: false,
        });
        first.agent_spec = Some(first_spec);
        first.concurrency_policy = Some(TaskConcurrencyPolicy {
            key: None,
            max_parallel_runs: 1,
            on_conflict: TaskConcurrencyConflictPolicy::Queue,
        });
        let first = runtime
            .service()
            .create_task(task_create_context_for(&first), first)
            .await
            .expect("first agent task should create");
        let first_run_id = first.run.expect("first run should exist").id;

        let mut second = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut second);
        let mut second_spec = agent_spec(3);
        second_spec.tool_policy = Some(TaskAgentToolPolicy {
            allowed_tools: Vec::new(),
            denied_tools: Vec::new(),
            write_mode: TaskAgentWriteMode::ScopedWrite,
            allowed_paths: vec!["src/lib.rs".to_owned()],
            network_access: false,
        });
        second.agent_spec = Some(second_spec);
        second.concurrency_policy = Some(TaskConcurrencyPolicy {
            key: None,
            max_parallel_runs: 1,
            on_conflict: TaskConcurrencyConflictPolicy::Queue,
        });
        let second = runtime
            .service()
            .create_task(task_create_context_for(&second), second)
            .await
            .expect("second agent task should create");
        let second_run_id = second.run.expect("second run should exist").id;

        let first_decision = runtime
            .service()
            .acquire_write_locks_for_run(first_run_id.as_str(), 100)
            .await
            .expect("first run should acquire lock");
        assert!(matches!(first_decision, WriteLockDecision::Acquired(_)));

        let second_decision = runtime
            .service()
            .acquire_write_locks_for_run(second_run_id.as_str(), 101)
            .await
            .expect("second run should queue on conflict");
        assert!(matches!(second_decision, WriteLockDecision::Queued));

        let second_events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: second.task.id.clone(),
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("second task events should read");
        assert!(second_events.events.iter().any(|event| {
            matches!(
                event.payload,
                TaskEventPayload::WriteLockBlocked { ref conflicts, .. } if conflicts.len() == 1
            )
        }));

        let completed = runtime
            .service()
            .append_event(
                TaskEventPayload::RunCompleted {
                    task_id: first.task.id.clone(),
                    run_id: first_run_id.clone(),
                    result: None,
                    completed_at: 200,
                },
                200,
            )
            .await
            .expect("first run completion should append");
        runtime.service().publish_and_wake(vec![completed]).await;
        runtime
            .service()
            .recover_retry_and_lock_state(201)
            .await
            .expect("lock recovery should release terminal run lock");

        let second_decision = runtime
            .service()
            .acquire_write_locks_for_run(second_run_id.as_str(), 202)
            .await
            .expect("second run should acquire after release");
        assert!(matches!(second_decision, WriteLockDecision::Acquired(_)));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn waiting_review_recovery_preserves_stale_write_lock() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;

        let mut first = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut first);
        let mut first_spec = agent_spec(3);
        first_spec.tool_policy = Some(TaskAgentToolPolicy {
            allowed_tools: Vec::new(),
            denied_tools: Vec::new(),
            write_mode: TaskAgentWriteMode::ScopedWrite,
            allowed_paths: vec!["src".to_owned()],
            network_access: false,
        });
        first.agent_spec = Some(first_spec);
        first.concurrency_policy = Some(TaskConcurrencyPolicy {
            key: None,
            max_parallel_runs: 1,
            on_conflict: TaskConcurrencyConflictPolicy::Queue,
        });
        let first = runtime
            .service()
            .create_task(task_create_context_for(&first), first)
            .await
            .expect("first agent task should create");
        let first_run_id = first.run.expect("first run should exist").id;

        let mut second = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut second);
        let mut second_spec = agent_spec(3);
        second_spec.tool_policy = Some(TaskAgentToolPolicy {
            allowed_tools: Vec::new(),
            denied_tools: Vec::new(),
            write_mode: TaskAgentWriteMode::ScopedWrite,
            allowed_paths: vec!["src/lib.rs".to_owned()],
            network_access: false,
        });
        second.agent_spec = Some(second_spec);
        second.concurrency_policy = Some(TaskConcurrencyPolicy {
            key: None,
            max_parallel_runs: 1,
            on_conflict: TaskConcurrencyConflictPolicy::Queue,
        });
        let second = runtime
            .service()
            .create_task(task_create_context_for(&second), second)
            .await
            .expect("second agent task should create");
        let second_run_id = second.run.expect("second run should exist").id;

        let first_decision = runtime
            .service()
            .acquire_write_locks_for_run(first_run_id.as_str(), 100)
            .await
            .expect("first run should acquire lock");
        assert!(matches!(first_decision, WriteLockDecision::Acquired(_)));

        let entered_review = runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRunEnteredReview {
                    task_id: first.task.id.clone(),
                    run_id: first_run_id.clone(),
                    candidate_id: "candidate_waiting_review_lock".to_owned(),
                    entered_at: 200,
                },
                200,
            )
            .await
            .expect("waiting review event should append");
        runtime
            .service()
            .publish_and_wake(vec![entered_review])
            .await;

        let recovered = runtime
            .service()
            .recover_retry_and_lock_state(3_701)
            .await
            .expect("lock recovery should preserve waiting review lock");
        assert_eq!(recovered, 1);

        let locks = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: first.task.id.clone(),
            })
            .await
            .expect("task should read")
            .write_locks;
        assert_eq!(locks.len(), 1);
        assert_eq!(
            locks[0].status,
            pioneer_protocol::TaskWriteLockStatus::Acquired
        );
        assert_eq!(locks[0].expires_at, None);

        let second_decision = runtime
            .service()
            .acquire_write_locks_for_run(second_run_id.as_str(), 3_702)
            .await
            .expect("second run should still queue while first waits for review");
        assert!(matches!(second_decision, WriteLockDecision::Queued));

        let first_events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: first.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("first task events should read");
        assert!(first_events.events.iter().any(|event| {
            matches!(
                event.payload,
                TaskEventPayload::WriteLockExtended { ref lock, .. }
                    if lock.run_id == first_run_id
            )
        }));
        assert!(!first_events.events.iter().any(|event| {
            matches!(
                event.payload,
                TaskEventPayload::WriteLockExpired { ref lock, .. }
                    if lock.run_id == first_run_id
            )
        }));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pause_excludes_due_trigger_and_resume_restores_future_fire() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");

        let paused = runtime
            .service()
            .pause_task(
                TaskMutationContext::default(),
                TaskPauseParams {
                    task_id: response.task.id.clone(),
                    reason: Some("hold".to_owned()),
                },
            )
            .await
            .expect("pause should succeed");
        assert_eq!(paused.triggers[0].status, TaskTriggerStatus::Paused);
        assert_eq!(
            runtime
                .process_due_once(4_000_000_000)
                .await
                .expect("paused due scan should succeed"),
            0
        );

        let resumed = runtime
            .service()
            .resume_task(
                TaskMutationContext::default(),
                TaskResumeParams {
                    retry_revision_turn_id: None,
                    task_id: response.task.id.clone(),
                    reason: Some("continue".to_owned()),
                },
            )
            .await
            .expect("resume should succeed");
        assert_eq!(resumed.triggers[0].status, TaskTriggerStatus::Active);
        assert_eq!(resumed.triggers[0].next_fire_at, Some(4_000_000_000));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduler_reads_version_one_child_launch_grant_without_rewriting_its_snapshot() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let starts = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());
        runtime
            .register_executor(Arc::new(SlowAgentExecutor {
                store: runtime.service().store(),
                starts: starts.clone(),
                release: release.clone(),
            }))
            .await;

        let mut params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 1,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        configure_agent_task(&mut params);
        let mut spec = agent_spec(2);
        spec.prompt.instructions = vec!["Execute the scheduled test run once.".to_owned()];
        spec.prompt.output_instructions = Some("Return a concise test result.".to_owned());
        params.agent_spec = Some(spec);
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("scheduled Agent Task should create");
        let database = runtime.service().store().database_connection();
        let row = pioneer_entity::task_actor_contract::Entity::find_by_id(response.task.id.clone())
            .one(&database)
            .await
            .expect("Task actor query should succeed")
            .expect("Task actor contract should exist");
        let mut derived: serde_json::Value = serde_json::from_str(
            row.derived_child_launch_grant_json
                .as_deref()
                .expect("Agent Task should have a child launch grant"),
        )
        .expect("current child launch grant should decode");
        assert_eq!(
            derived["child_launch_grant"]["version"],
            serde_json::json!(2)
        );
        derived["child_launch_grant"] = version_one_test_agent_child_launch_grant();
        database
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE task_actor_contract \
             SET derived_child_launch_grant_json = $1 \
             WHERE task_id = $2",
                [derived.to_string().into(), response.task.id.clone().into()],
            ))
            .await
            .expect("test should install a historical V1 child launch grant");

        assert_eq!(
            runtime
                .process_due_once(4_000_000_000)
                .await
                .expect("scheduler should upcast the V1 Task at its read boundary"),
            1
        );
        timeout(Duration::from_secs(2), async {
            while starts.load(Ordering::SeqCst) != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("V1 Task should reach its executor");
        release.notify_waiters();
        timeout(Duration::from_secs(2), async {
            loop {
                let task = runtime
                    .service()
                    .get_task(pioneer_protocol::TaskGetParams {
                        task_id: response.task.id.clone(),
                    })
                    .await
                    .expect("Task should remain readable");
                if task.runs[0].status == TaskRunStatus::Succeeded {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("V1 Task should complete");

        let projected = runtime
            .service()
            .store()
            .get_task_actor_contract(response.task.id.as_str())
            .await
            .expect("Task actor read should succeed")
            .expect("Task actor contract should remain");
        let projected: serde_json::Value = serde_json::from_str(
            projected
                .derived_child_launch_grant_json
                .as_deref()
                .expect("Task child launch grant should remain"),
        )
        .expect("upcast Task child launch grant should decode");
        assert_eq!(
            projected["child_launch_grant"]["version"],
            serde_json::json!(1)
        );

        let stored = pioneer_entity::task_actor_contract::Entity::find_by_id(response.task.id)
            .one(&database)
            .await
            .expect("raw Task actor query should succeed")
            .expect("raw Task actor contract should remain");
        let stored: serde_json::Value = serde_json::from_str(
            stored
                .derived_child_launch_grant_json
                .as_deref()
                .expect("raw Task child launch grant should remain"),
        )
        .expect("raw Task child launch grant should decode");
        assert_eq!(
            stored["child_launch_grant"]["version"],
            serde_json::json!(1),
            "ordinary reads must not turn Task execution into a hidden write"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_due_task_is_isolated_from_new_immediate_task() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let invalid = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 1,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");
        runtime
            .service()
            .store()
            .database_connection()
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                "UPDATE task_actor_contract \
             SET derived_child_launch_grant_json = '{}' \
             WHERE task_id = $1",
                [invalid.task.id.clone().into()],
            ))
            .await
            .expect("test should corrupt the old actor contract");
        let scheduled = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 2,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("unrelated scheduled task should create");

        let immediate = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("an unrelated due Task must not fail immediate creation");
        assert_eq!(
            immediate.run.expect("immediate run should exist").status,
            TaskRunStatus::Succeeded
        );

        assert_eq!(
            runtime
                .process_due_once(4_000_000_000)
                .await
                .expect("scheduler should isolate the invalid due Task"),
            1
        );
        let scheduled = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: scheduled.task.id,
            })
            .await
            .expect("unrelated scheduled Task should remain executable");
        assert_eq!(scheduled.runs[0].status, TaskRunStatus::Succeeded);
        let invalid = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: invalid.task.id,
            })
            .await
            .expect("invalid Task should remain observable");
        assert_eq!(invalid.task.status, TaskStatus::Blocked);
        assert_eq!(invalid.triggers[0].status, TaskTriggerStatus::Paused);
        assert_eq!(
            invalid.task.error.as_ref().map(|error| error.code.as_str()),
            Some("task_actor_contract_invalid")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduler_reconciles_legacy_due_trigger_for_blocked_task_once() {
    pioneer_postgres_test::with_database(async |fixture| {
        let store = postgres_task_store(fixture).await;
        let runtime = TaskRuntime::new(store.clone());
        let fire_at = 4_000_000_000;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: fire_at,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskBlocked {
                    task_id: response.task.id.clone(),
                    error: None,
                    blocked_at: fire_at - 2,
                },
                fire_at - 2,
            )
            .await
            .expect("task should block");

        // Recreate the pre-fix production state: terminal Task with an overdue,
        // still-active trigger. The terminal guard keeps the Task blocked while
        // the trigger projection becomes schedulable again.
        let mut stale_trigger = response.trigger;
        stale_trigger.status = TaskTriggerStatus::Active;
        stale_trigger.next_fire_at = Some(fire_at);
        stale_trigger.updated_at = fire_at - 1;
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRescheduled {
                    task_id: response.task.id.clone(),
                    trigger: stale_trigger,
                    rescheduled_at: fire_at - 1,
                    reason: TaskRescheduleReason::UserRequested,
                },
                fire_at - 1,
            )
            .await
            .expect("legacy inconsistent trigger should materialize");
        assert_eq!(
            store
                .list_due_active_task_triggers(fire_at)
                .await
                .expect("due triggers should list")
                .len(),
            1
        );

        assert_eq!(
            runtime
                .process_due_once(fire_at)
                .await
                .expect("scheduler reconciliation should succeed"),
            0
        );
        let reconciled = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("reconciled task should read");
        assert_eq!(reconciled.task.status, TaskStatus::Blocked);
        assert!(reconciled.runs.is_empty());
        assert_eq!(reconciled.triggers[0].status, TaskTriggerStatus::Paused);
        assert_eq!(reconciled.triggers[0].next_fire_at, None);
        assert!(
            store
                .list_due_active_task_triggers(fire_at)
                .await
                .expect("due triggers should list after reconciliation")
                .is_empty()
        );
        assert_eq!(
            runtime
                .process_due_once(fire_at)
                .await
                .expect("second scheduler pass should remain idle"),
            0
        );
        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: response.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("task events should read");
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| matches!(
                    event.payload,
                    TaskEventPayload::TaskRescheduled {
                        reason: TaskRescheduleReason::RunTerminalStatusRefresh,
                        ..
                    }
                ))
                .count(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn blocked_task_can_be_cancelled_and_closes_paused_trigger() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskBlocked {
                    task_id: response.task.id.clone(),
                    error: None,
                    blocked_at: 1_700_000_001,
                },
                1_700_000_001,
            )
            .await
            .expect("task should block");

        let cancelled = runtime
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: response.task.id.clone(),
                    reason: Some("close blocked work".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::TaskOnly,
                },
            )
            .await
            .expect("blocked task should cancel");
        assert_eq!(cancelled.task.status, TaskStatus::Cancelled);
        let persisted = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("cancelled task should read");
        assert_eq!(persisted.task.status, TaskStatus::Cancelled);
        assert_eq!(persisted.triggers[0].status, TaskTriggerStatus::Cancelled);
        assert_eq!(persisted.triggers[0].next_fire_at, None);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn blocked_agent_task_requires_readmission_and_resumes_atomically() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Cron {
            cron_expr: "0 5 * * *".to_owned(),
            timezone: "Europe/Moscow".to_owned(),
            catch_up_policy: None,
        });
        configure_agent_task(&mut params);
        let mut spec = agent_spec(3);
        spec.prompt.instructions = vec![
            "Use currently available runtime capabilities by capability.".to_owned(),
            "Fail clearly when required data is unavailable.".to_owned(),
        ];
        spec.prompt.output_instructions =
            Some("Return concise markdown or a clear failure reason.".to_owned());
        params.agent_spec = Some(spec);
        let create_context = task_create_context_for(&params);
        let execution_admission = create_context
            .execution_admission
            .clone()
            .expect("agent task should have admission");
        let response = runtime
            .service()
            .create_task(create_context, params)
            .await
            .expect("scheduled Agent task should create");
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskBlocked {
                    task_id: response.task.id.clone(),
                    error: Some(TaskError {
                        recovery_diagnostic: None,
                        code: "authorization_missing".to_owned(),
                        message: "execution admission is missing".to_owned(),
                        class: TaskErrorClass::Policy,
                        details: None,
                        failed_run_id: None,
                    }),
                    blocked_at: 1_700_000_001,
                },
                1_700_000_001,
            )
            .await
            .expect("task should block");

        let error = runtime
            .service()
            .resume_task(
                TaskMutationContext::default(),
                TaskResumeParams {
                    retry_revision_turn_id: None,
                    task_id: response.task.id.clone(),
                    reason: Some("retry without authority".to_owned()),
                },
            )
            .await
            .expect_err("blocked Agent task must fail closed without readmission");
        assert!(error.to_string().contains("authorization readmission"));

        let mut context = TaskMutationContext::default();
        context.execution_admission = Some(execution_admission);
        let resumed = runtime
            .service()
            .resume_task(
                context,
                TaskResumeParams {
                    retry_revision_turn_id: None,
                    task_id: response.task.id,
                    reason: Some("permissions confirmed".to_owned()),
                },
            )
            .await
            .expect("blocked Agent task should resume with readmission");
        assert_eq!(resumed.task.status, TaskStatus::Scheduled);
        assert_eq!(resumed.task.error, None);
        assert_eq!(resumed.triggers[0].status, TaskTriggerStatus::Active);
        assert!(resumed.triggers[0].next_fire_at.is_some());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cron_trigger_can_fire_repeatedly_with_timezone() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "0 9 * * *".to_owned(),
                    timezone: "UTC".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("cron task should create");
        let first_fire = response
            .trigger
            .next_fire_at
            .expect("cron should have initial fire");
        assert_eq!(
            runtime
                .process_due_once(first_fire)
                .await
                .expect("first cron fire should succeed"),
            1
        );
        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read");
        let second_fire = task.triggers[0]
            .next_fire_at
            .expect("cron should advance after terminal run");
        assert!(second_fire > first_fire);
        assert_eq!(
            runtime
                .process_due_once(second_fire)
                .await
                .expect("second cron fire should succeed"),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn terminal_run_enqueues_origin_thread_delivery_from_normalized_result() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let mut params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        params.owner_kind = TaskOwnerKind::Thread;
        params.owner_id = Some("thr_owner".to_owned());
        params.created_by_thread_id = Some("thr_owner".to_owned());

        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("scheduled task should create");
        let policy = response
            .task
            .delivery_policy
            .as_ref()
            .expect("scheduled task should persist delivery policy");
        assert_eq!(policy.mode, TaskDeliveryMode::Thread);
        assert_eq!(
            policy.thread_target,
            Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread)
        );
        assert_eq!(policy.thread_id.as_deref(), Some("thr_owner"));
        runtime
            .process_due_once(4_000_000_000)
            .await
            .expect("scheduled task should fire");

        let deliveries = runtime
            .service()
            .list_deliveries(TaskDeliveriesParams {
                workspace_id: "ws_tasks".to_owned(),
                task_id: Some(response.task.id),
                run_id: None,
                statuses: Vec::new(),
                limit: Some(10),
            })
            .await
            .expect("deliveries should read");
        assert_eq!(deliveries.deliveries.len(), 1);
        let delivery = &deliveries.deliveries[0];
        assert_eq!(delivery.mode, TaskDeliveryMode::Thread);
        assert_eq!(
            delivery.thread_target,
            Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread)
        );
        assert_eq!(delivery.status, TaskDeliveryStatus::Pending);
        assert_eq!(delivery.target_thread_id.as_deref(), Some("thr_owner"));
        assert_eq!(
            delivery
                .result_snapshot
                .as_ref()
                .and_then(|result| result.summary.as_deref()),
            Some("completed run 1")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn immediate_detached_thread_task_defaults_to_origin_thread_delivery() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        params.owner_kind = TaskOwnerKind::Thread;
        params.owner_id = Some("thr_background_owner".to_owned());
        params.created_by_thread_id = Some("thr_background_owner".to_owned());
        params.created_by_turn_id = Some("turn_background_creator".to_owned());
        params.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Detached,
            on_parent_cancel: TaskParentTerminalAction::KeepRunning,
            on_parent_failure: TaskParentTerminalAction::KeepRunning,
            completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
        });

        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("immediate detached task should create and run");

        assert_eq!(
            response
                .task
                .delivery_policy
                .as_ref()
                .map(|policy| policy.mode),
            Some(TaskDeliveryMode::Thread)
        );
        assert_eq!(
            response
                .task
                .delivery_policy
                .as_ref()
                .and_then(|policy| policy.thread_target),
            Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread)
        );
        assert_eq!(
            response
                .task
                .delivery_policy
                .as_ref()
                .and_then(|policy| policy.thread_id.as_deref()),
            Some("thr_background_owner")
        );
        assert_eq!(
            response
                .task
                .lifecycle_policy
                .as_ref()
                .map(|policy| policy.attachment),
            Some(TaskAttachmentMode::Detached)
        );
        assert!(
            response.run.is_some(),
            "immediate background task should create a run during admission"
        );

        let deliveries = runtime
            .service()
            .list_deliveries(TaskDeliveriesParams {
                workspace_id: "ws_tasks".to_owned(),
                task_id: Some(response.task.id),
                run_id: None,
                statuses: Vec::new(),
                limit: Some(10),
            })
            .await
            .expect("deliveries should read");
        assert_eq!(deliveries.deliveries.len(), 1);
        let delivery = &deliveries.deliveries[0];
        assert_eq!(delivery.mode, TaskDeliveryMode::Thread);
        assert_eq!(
            delivery.thread_target,
            Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread)
        );
        assert_eq!(delivery.status, TaskDeliveryStatus::Pending);
        assert_eq!(
            delivery.target_thread_id.as_deref(),
            Some("thr_background_owner")
        );
        assert_eq!(
            delivery
                .result_snapshot
                .as_ref()
                .and_then(|result| result.summary.as_deref()),
            Some("completed run 1")
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn immediate_attached_thread_task_keeps_no_delivery_default() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        params.owner_kind = TaskOwnerKind::Thread;
        params.owner_id = Some("thr_attached_owner".to_owned());
        params.created_by_thread_id = Some("thr_attached_owner".to_owned());
        params.created_by_turn_id = Some("turn_attached_creator".to_owned());

        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("immediate attached task should create and run");

        assert_eq!(
            response
                .task
                .lifecycle_policy
                .as_ref()
                .map(|policy| policy.attachment),
            Some(TaskAttachmentMode::Attached)
        );
        assert_eq!(
            response
                .task
                .delivery_policy
                .as_ref()
                .map(|policy| policy.mode),
            Some(TaskDeliveryMode::None),
            "attached subagent result remains owned by the joining parent turn"
        );
        let deliveries = runtime
            .service()
            .list_deliveries(TaskDeliveriesParams {
                workspace_id: "ws_tasks".to_owned(),
                task_id: Some(response.task.id),
                run_id: None,
                statuses: Vec::new(),
                limit: Some(10),
            })
            .await
            .expect("deliveries should read");
        assert!(deliveries.deliveries.is_empty());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancel_task_cancels_pending_deliveries() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let mut params = create_params(TaskTriggerSpec::Interval {
            interval_seconds: 10,
            interval_anchor_at: Some(4_000_000_000),
            catch_up_policy: None,
        });
        params.owner_kind = TaskOwnerKind::Thread;
        params.owner_id = Some("thr_owner".to_owned());
        params.created_by_thread_id = Some("thr_owner".to_owned());
        params.delivery_policy = Some(TaskDeliveryPolicy {
            mode: TaskDeliveryMode::Thread,
            thread_target: Some(pioneer_protocol::TaskDeliveryThreadTarget::OriginThread),
            thread_id: Some("thr_owner".to_owned()),
            webhook_url: None,
            include_result: true,
            format: pioneer_protocol::TaskDeliveryFormat::Summary,
        });
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("interval task should create");
        runtime
            .process_due_once(4_000_000_000)
            .await
            .expect("interval task should fire");

        runtime
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: response.task.id.clone(),
                    reason: Some("stop scheduled work".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("cancel should succeed");

        let deliveries = runtime
            .service()
            .list_deliveries(TaskDeliveriesParams {
                workspace_id: "ws_tasks".to_owned(),
                task_id: Some(response.task.id),
                run_id: None,
                statuses: Vec::new(),
                limit: Some(10),
            })
            .await
            .expect("deliveries should read");
        assert_eq!(
            deliveries.deliveries[0].status,
            TaskDeliveryStatus::Cancelled
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_cron_timezone_is_rejected() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let error = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "0 8 * * *".to_owned(),
                    timezone: "Not/AZone".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect_err("invalid timezone should fail");
        assert!(format!("{error:#}").contains("invalid timezone"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_interval_is_rejected() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let error = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Interval {
                    interval_seconds: 0,
                    interval_anchor_at: None,
                    catch_up_policy: None,
                }),
            )
            .await
            .expect_err("invalid interval should fail");
        assert!(format!("{error:#}").contains("must be at least 10 seconds"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cron_trigger_computes_next_fire_in_timezone() {
    let next = crate::TaskTriggerCalculator::initial_next_fire_at(
        &TaskTriggerSpec::Cron {
            cron_expr: "0 9 * * *".to_owned(),
            timezone: "UTC".to_owned(),
            catch_up_policy: None,
        },
        1_700_000_000,
    )
    .expect("cron should compute")
    .expect("cron should have next fire");
    assert!(next > 1_700_000_000);
}

#[tokio::test]
async fn cron_trigger_computes_moscow_morning_fire_in_utc() {
    let next = crate::TaskTriggerCalculator::initial_next_fire_at(
        &TaskTriggerSpec::Cron {
            cron_expr: "0 7 * * *".to_owned(),
            timezone: "Europe/Moscow".to_owned(),
            catch_up_policy: None,
        },
        1_778_752_618,
    )
    .expect("cron should compute")
    .expect("cron should have next fire");
    assert_eq!(next, 1_778_817_600);
}

#[tokio::test]
async fn agent_task_create_requires_permission_cap() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        let mut spec = agent_spec(3);
        spec.permission_cap = None;
        params.agent_spec = Some(spec);

        let error = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect_err("agent task should reject missing permission cap");

        assert!(format!("{error:#}").contains("agent_spec.permission_cap"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn agent_task_create_requires_explicit_execution_admission() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        params.agent_spec = Some(agent_spec(3));

        let error = runtime
            .service()
            .create_task(TaskCreateContext::default(), params)
            .await
            .expect_err("agent task without execution authority must fail closed");

        assert!(
            format!("{error:#}").contains("explicit execution authorization admission"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn task_security_cap_persists_on_agent_spec() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        let mut spec = agent_spec(3);
        let security_cap = test_security_cap();
        spec.security_cap = Some(security_cap.clone());
        params.agent_spec = Some(spec);

        let created = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("agent task should create");
        assert_eq!(
            created
                .agent_spec
                .as_ref()
                .and_then(|spec| spec.security_cap.as_ref()),
            Some(&security_cap)
        );

        let fetched = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: created.task.id,
            })
            .await
            .expect("created task should read");
        assert_eq!(
            fetched
                .agent_specs
                .last()
                .and_then(|spec| spec.security_cap.as_ref()),
            Some(&security_cap)
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn security_intersection_missing_security_cap_is_rejected_for_agent_task() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        let mut spec = agent_spec(3);
        spec.security_cap = None;
        params.agent_spec = Some(spec);

        let error = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect_err("agent task should reject missing security cap");
        assert!(
            format!("{error:#}").contains("agent_spec.security_cap"),
            "unexpected error: {error:#}"
        );
        let message = format!("{error:#}");
        assert!(!message.contains("FullAccess"));
        assert!(!message.contains("full_access"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduled_agent_task_requires_self_contained_prompt_contract() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;

        let mut missing_prompt = create_params(TaskTriggerSpec::Cron {
            cron_expr: "0 7 * * *".to_owned(),
            timezone: "Europe/Moscow".to_owned(),
            catch_up_policy: None,
        });
        configure_agent_task(&mut missing_prompt);
        missing_prompt.agent_spec = Some(agent_spec(3));
        let error = runtime
            .service()
            .create_task(task_create_context_for(&missing_prompt), missing_prompt)
            .await
            .expect_err("scheduled agent task should reject empty prompt");
        assert!(format!("{error:#}").contains("self-contained executor instructions"));

        let mut missing_output = create_params(TaskTriggerSpec::Cron {
            cron_expr: "0 7 * * *".to_owned(),
            timezone: "Europe/Moscow".to_owned(),
            catch_up_policy: None,
        });
        configure_agent_task(&mut missing_output);
        let mut spec = agent_spec(3);
        spec.prompt.instructions = vec![
            "Use currently available runtime capabilities by capability, not stale tool names."
                .to_owned(),
            "If required data is unavailable, report a clear failure.".to_owned(),
        ];
        missing_output.agent_spec = Some(spec);
        let error = runtime
            .service()
            .create_task(task_create_context_for(&missing_output), missing_output)
            .await
            .expect_err("scheduled agent task should reject missing output contract");
        assert!(format!("{error:#}").contains("output instructions"));

        let mut valid = create_params(TaskTriggerSpec::Cron {
            cron_expr: "0 7 * * *".to_owned(),
            timezone: "Europe/Moscow".to_owned(),
            catch_up_policy: None,
        });
        configure_agent_task(&mut valid);
        let mut spec = agent_spec(3);
        spec.prompt.instructions = vec![
            "Use currently available runtime capabilities by capability, not stale tool names."
                .to_owned(),
            "If required data is unavailable, report a clear failure.".to_owned(),
        ];
        spec.prompt.output_instructions = Some(
            "Return concise markdown with result fields or explicit failure reason.".to_owned(),
        );
        valid.agent_spec = Some(spec);
        runtime
            .service()
            .create_task(task_create_context_for(&valid), valid)
            .await
            .expect("scheduled agent task should accept a durable prompt contract");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn update_task_patches_task_trigger_and_base_agent_spec_atomically() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Cron {
            cron_expr: "0 7 * * *".to_owned(),
            timezone: "Europe/Moscow".to_owned(),
            catch_up_policy: None,
        });
        configure_agent_task(&mut params);
        let mut spec = agent_spec(3);
        spec.prompt.instructions = vec![
            "Use currently available runtime capabilities by capability.".to_owned(),
            "Fail clearly when required data is unavailable.".to_owned(),
        ];
        spec.prompt.output_instructions =
            Some("Return markdown with result fields or a clear failure reason.".to_owned());
        params.agent_spec = Some(spec);
        let created = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("scheduled agent task should create");

        let updated = runtime
            .service()
            .update_task(
                TaskMutationContext::default(),
                TaskUpdateParams {
                    task_id: created.task.id.clone(),
                    expected_revision: Some(created.task.revision),
                    title: Some("Updated task".to_owned()),
                    goal: Some("Run the updated task".to_owned()),
                    trigger: Some(TaskTriggerInput {
                        spec: TaskTriggerSpec::Cron {
                            cron_expr: "15 8 * * *".to_owned(),
                            timezone: "Europe/Moscow".to_owned(),
                            catch_up_policy: None,
                        },
                    }),
                    instructions: Some(vec![
                        "Use currently available runtime capabilities by capability.".to_owned(),
                        "Report unavailable required data as an explicit failure.".to_owned(),
                    ]),
                    input_text: Some("city=Moscow".to_owned()),
                    input: Some(TaskAgentInput {
                        text: None,
                        variables: vec![TaskAgentInputVariable {
                            name: "units".to_owned(),
                            value: TaskValue::String("metric".to_owned()),
                        }],
                        attachments: Vec::new(),
                        references: Vec::new(),
                    }),
                    output_instructions: Some("Return concise markdown.".to_owned()),
                    ..Default::default()
                },
            )
            .await
            .expect("task update should succeed");

        assert_eq!(updated.task.title, "Updated task");
        assert_eq!(updated.task.goal, "Run the updated task");
        assert_eq!(updated.task.revision, created.task.revision + 1);
        assert!(updated.changed_fields.contains(&"trigger".to_owned()));
        assert!(updated.changed_fields.contains(&"instructions".to_owned()));
        let updated_trigger = updated.trigger.expect("trigger should be updated");
        assert_eq!(
            updated_trigger.spec,
            TaskTriggerSpec::Cron {
                cron_expr: "15 8 * * *".to_owned(),
                timezone: "Europe/Moscow".to_owned(),
                catch_up_policy: None,
            }
        );
        let updated_agent_spec = updated.agent_spec.expect("agent spec should be updated");
        assert_eq!(updated_agent_spec.prompt.goal, "Run the updated task");
        assert_eq!(
            updated_agent_spec
                .prompt
                .input
                .as_ref()
                .and_then(|input| input.text.as_deref()),
            Some("city=Moscow")
        );
        assert_eq!(
            updated_agent_spec
                .prompt
                .input
                .as_ref()
                .map(|input| input.variables.len()),
            Some(1)
        );

        let fetched = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: created.task.id,
            })
            .await
            .expect("updated task should read");
        assert_eq!(fetched.task.title, "Updated task");
        assert_eq!(
            fetched
                .agent_specs
                .iter()
                .rev()
                .find(|spec| spec.run_id.is_none())
                .expect("base spec should exist")
                .prompt
                .output_instructions
                .as_deref(),
            Some("Return concise markdown.")
        );
        assert!(
            fetched
                .triggers
                .last()
                .expect("trigger should exist")
                .next_fire_at
                .is_some()
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn update_task_rejects_scheduled_agent_without_prompt_contract() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut params);
        params.agent_spec = Some(agent_spec(3));
        let created = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("immediate agent task should create");

        let error = runtime
            .service()
            .update_task(
                TaskMutationContext::default(),
                TaskUpdateParams {
                    task_id: created.task.id,
                    trigger: Some(TaskTriggerInput {
                        spec: TaskTriggerSpec::Cron {
                            cron_expr: "0 7 * * *".to_owned(),
                            timezone: "Europe/Moscow".to_owned(),
                            catch_up_policy: None,
                        },
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect_err("scheduled update should validate final prompt");
        assert!(
            format!("{error:#}").contains("self-contained executor instructions"),
            "unexpected error: {error:#}"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn max_depth_is_enforced_before_child_events_are_appended() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut root = create_params(TaskTriggerSpec::Manual {
            allowed_actor: None,
        });
        root.created_by_thread_id = Some("thread_depth_root".to_owned());
        configure_agent_task(&mut root);
        root.agent_spec = Some(agent_spec(1));
        let root = runtime
            .service()
            .create_task(task_create_context_for(&root), root)
            .await
            .expect("root task should create");

        let mut child = create_params(TaskTriggerSpec::Manual {
            allowed_actor: None,
        });
        configure_agent_task(&mut child);
        child.created_by_thread_id = Some("thread_depth_root".to_owned());
        child.parent_task_id = Some(root.task.id.clone());
        child.agent_spec = Some(agent_spec(1));
        let error = runtime
            .service()
            .create_task(task_create_context_for(&child), child)
            .await
            .expect_err("child beyond max depth should fail");
        assert!(format!("{error:#}").contains("exceeds max depth"));

        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: root.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should read");
        assert!(
            events
                .events
                .iter()
                .all(|event| !matches!(event.payload, TaskEventPayload::DepthLimitExceeded { .. }))
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduled_parent_task_can_create_child_when_depth_allows() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut root = create_params(TaskTriggerSpec::Cron {
            cron_expr: "0 7 * * *".to_owned(),
            timezone: "UTC".to_owned(),
            catch_up_policy: None,
        });
        root.created_by_thread_id = Some("thread_scheduled_parent".to_owned());
        configure_agent_task(&mut root);
        let mut root_spec = agent_spec(3);
        root_spec.prompt.instructions = vec!["Run the scheduled parent task.".to_owned()];
        root_spec.prompt.output_instructions = Some("Return the scheduled result.".to_owned());
        root.agent_spec = Some(root_spec);
        let root = runtime
            .service()
            .create_task(task_create_context_for(&root), root)
            .await
            .expect("scheduled root task should create");

        let mut child = create_params(TaskTriggerSpec::Immediate);
        configure_agent_task(&mut child);
        child.created_by_thread_id = Some("thread_scheduled_parent".to_owned());
        child.parent_task_id = Some(root.task.id.clone());
        child.agent_spec = Some(agent_spec(3));
        let child = runtime
            .service()
            .create_task(task_create_context_for(&child), child)
            .await
            .expect("child task should be allowed while depth remains within max_depth");
        let child_spec = child.agent_spec.expect("child agent spec");
        assert!(child_spec.depth > 0);
        assert!(child_spec.depth <= child_spec.max_depth);
        assert_eq!(child_spec.max_depth, 3);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reschedule_updates_trigger_and_wakes_scheduler() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");

        let rescheduled = runtime
            .service()
            .reschedule_task(
                TaskMutationContext::default(),
                TaskRescheduleParams {
                    task_id: response.task.id.clone(),
                    trigger: TaskTriggerInput {
                        spec: TaskTriggerSpec::ScheduledAt {
                            scheduled_at: 10,
                            timezone: Some("UTC".to_owned()),
                            catch_up_policy: None,
                        },
                    },
                },
            )
            .await
            .expect("task should reschedule");
        assert_eq!(rescheduled.trigger.next_fire_at, Some(10));

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reschedule_cannot_bypass_minimum_interval() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("scheduled task should create");

        let error = runtime
            .service()
            .reschedule_task(
                TaskMutationContext::default(),
                TaskRescheduleParams {
                    task_id: response.task.id,
                    trigger: TaskTriggerInput {
                        spec: TaskTriggerSpec::Interval {
                            interval_seconds: 1,
                            interval_anchor_at: None,
                            catch_up_policy: None,
                        },
                    },
                },
            )
            .await
            .expect_err("reschedule must enforce the shared minimum interval");

        assert!(error.to_string().contains("at least 10 seconds"));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancel_task_is_idempotent_and_cancels_trigger_and_runs() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run_id = response.run.expect("run should exist").id;

        let first = runtime
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: response.task.id.clone(),
                    reason: Some("stop".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("cancel should succeed");
        let second = runtime
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: response.task.id.clone(),
                    reason: Some("stop again".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("second cancel should be idempotent");
        assert_eq!(first.task.status, TaskStatus::Cancelled);
        assert_eq!(second.task.status, TaskStatus::Cancelled);

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read");
        assert!(task.triggers.iter().all(|trigger| {
            matches!(
                trigger.status,
                TaskTriggerStatus::Cancelled | TaskTriggerStatus::Exhausted
            )
        }));
        assert_eq!(
            task.runs
                .iter()
                .find(|run| run.id == run_id)
                .expect("run should exist")
                .status,
            TaskRunStatus::Cancelled
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn executing_task_cannot_cancel_itself() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run = response.run.expect("immediate task should have a run");
        let (thread_id, turn_id) =
            record_active_task_execution_turn(&runtime, response.task.id.as_str(), run.id.as_str())
                .await;

        let error = runtime
            .service()
            .cancel_task(
                TaskMutationContext::parent_agent(thread_id, turn_id),
                TaskCancelParams {
                    task_id: response.task.id.clone(),
                    reason: Some("mistaken self cleanup".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect_err("an executing task must not cancel itself");
        assert!(
            format!("{error:#}").contains("cannot_cancel_current_execution_task"),
            "unexpected error: {error:#}"
        );

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should remain readable");
        assert_ne!(task.task.status, TaskStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn executing_task_cannot_cancel_an_ancestor() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut root_params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        root_params.created_by_thread_id = Some("thread_ancestor_root".to_owned());
        let root = runtime
            .service()
            .create_task(task_create_context_for(&root_params), root_params)
            .await
            .expect("root task should create");
        let mut child_params = create_params(TaskTriggerSpec::Immediate);
        child_params.created_by_thread_id = Some("thread_ancestor_root".to_owned());
        child_params.parent_task_id = Some(root.task.id.clone());
        let child = runtime
            .service()
            .create_task(task_create_context_for(&child_params), child_params)
            .await
            .expect("child task should create");
        let child_run = child.run.expect("immediate child should have a run");
        let (thread_id, turn_id) = record_active_task_execution_turn(
            &runtime,
            child.task.id.as_str(),
            child_run.id.as_str(),
        )
        .await;

        let error = runtime
            .service()
            .cancel_task(
                TaskMutationContext::parent_agent(thread_id, turn_id),
                TaskCancelParams {
                    task_id: root.task.id.clone(),
                    reason: Some("mistaken ancestor cleanup".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect_err("an executing task must not cancel an ancestor");
        assert!(
            format!("{error:#}").contains("cannot_cancel_current_execution_ancestor"),
            "unexpected error: {error:#}"
        );

        let root_after = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: root.task.id,
            })
            .await
            .expect("root task should remain readable");
        assert_ne!(root_after.task.status, TaskStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn authenticated_user_can_cancel_an_executing_task() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run = response.run.expect("immediate task should have a run");
        let _ =
            record_active_task_execution_turn(&runtime, response.task.id.as_str(), run.id.as_str())
                .await;

        let cancelled = runtime
            .service()
            .cancel_task(
                TaskMutationContext::user("user_1"),
                TaskCancelParams {
                    task_id: response.task.id,
                    reason: Some("user requested stop".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("authenticated user cancellation should remain allowed");
        assert_eq!(cancelled.task.status, TaskStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn executing_task_can_cancel_an_unrelated_task() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let execution_task = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("execution task should create");
        let execution_run = execution_task
            .run
            .expect("immediate execution task should have a run");
        let (thread_id, turn_id) = record_active_task_execution_turn(
            &runtime,
            execution_task.task.id.as_str(),
            execution_run.id.as_str(),
        )
        .await;
        let unrelated = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("unrelated task should create");

        let cancelled = runtime
            .service()
            .cancel_task(
                TaskMutationContext::parent_agent(thread_id, turn_id),
                TaskCancelParams {
                    task_id: unrelated.task.id,
                    reason: Some("remove unrelated task".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("an execution should retain permission to cancel unrelated tasks");
        assert_eq!(cancelled.task.status, TaskStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancel_attached_subtree_cancels_detaches_and_keeps_by_policy() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut root_params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        root_params.created_by_thread_id = Some("thread_cancel_root".to_owned());
        let root = runtime
            .service()
            .create_task(task_create_context_for(&root_params), root_params)
            .await
            .expect("root task should create");

        let mut attached_cancel = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        attached_cancel.created_by_thread_id = Some("thread_cancel_root".to_owned());
        attached_cancel.parent_task_id = Some(root.task.id.clone());
        attached_cancel.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Attached,
            on_parent_cancel: TaskParentTerminalAction::Cancel,
            on_parent_failure: TaskParentTerminalAction::Cancel,
            completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
        });
        let attached_cancel = runtime
            .service()
            .create_task(task_create_context_for(&attached_cancel), attached_cancel)
            .await
            .expect("attached cancel child should create");

        let mut attached_detach = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        attached_detach.created_by_thread_id = Some("thread_cancel_root".to_owned());
        attached_detach.parent_task_id = Some(root.task.id.clone());
        attached_detach.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Attached,
            on_parent_cancel: TaskParentTerminalAction::Detach,
            on_parent_failure: TaskParentTerminalAction::Detach,
            completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
        });
        let attached_detach = runtime
            .service()
            .create_task(task_create_context_for(&attached_detach), attached_detach)
            .await
            .expect("attached detach child should create");

        let mut detached_keep = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        detached_keep.created_by_thread_id = Some("thread_cancel_root".to_owned());
        detached_keep.parent_task_id = Some(root.task.id.clone());
        detached_keep.lifecycle_policy = Some(TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Detached,
            on_parent_cancel: TaskParentTerminalAction::Cancel,
            on_parent_failure: TaskParentTerminalAction::Cancel,
            completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
        });
        let detached_keep = runtime
            .service()
            .create_task(task_create_context_for(&detached_keep), detached_keep)
            .await
            .expect("detached child should create");

        let cancelled = runtime
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: root.task.id.clone(),
                    reason: Some("parent stopped".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("subtree cancel should succeed");

        assert!(
            cancelled
                .cancelled_tasks
                .iter()
                .any(|task| task.id.as_str() == root.task.id.as_str())
        );
        assert!(
            cancelled
                .cancelled_tasks
                .iter()
                .any(|task| task.id.as_str() == attached_cancel.task.id.as_str())
        );
        assert!(
            cancelled
                .detached_tasks
                .iter()
                .any(|task| task.id.as_str() == attached_detach.task.id.as_str())
        );
        assert!(
            cancelled
                .kept_tasks
                .iter()
                .any(|task| task.id.as_str() == detached_keep.task.id.as_str())
        );

        let attached_cancel_state = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: attached_cancel.task.id,
            })
            .await
            .expect("cancel child should read")
            .task;
        let attached_detach_state = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: attached_detach.task.id,
            })
            .await
            .expect("detach child should read")
            .task;
        let detached_keep_state = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: detached_keep.task.id,
            })
            .await
            .expect("kept child should read")
            .task;

        assert_eq!(attached_cancel_state.status, TaskStatus::Cancelled);
        assert_eq!(attached_detach_state.status, TaskStatus::Scheduled);
        assert_eq!(
            attached_detach_state.lifecycle_policy.unwrap().attachment,
            TaskAttachmentMode::Detached
        );
        assert_eq!(detached_keep_state.status, TaskStatus::Scheduled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn detach_task_updates_attachment_without_cancelling() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 4_000_000_000,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        params.lifecycle_policy = Some(pioneer_protocol::TaskLifecyclePolicy {
            attachment: TaskAttachmentMode::Attached,
            on_parent_cancel: pioneer_protocol::TaskParentTerminalAction::Cancel,
            on_parent_failure: pioneer_protocol::TaskParentTerminalAction::Cancel,
            completion: pioneer_protocol::TaskCompletionBehavior::CompleteOnTerminalRun,
        });
        let response = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .expect("task should create");
        let detached = runtime
            .service()
            .detach_task(
                TaskMutationContext::default(),
                TaskDetachParams {
                    task_id: response.task.id,
                },
            )
            .await
            .expect("detach should succeed");

        assert_eq!(detached.task.status, TaskStatus::Scheduled);
        let again = runtime
            .service()
            .detach_task(
                TaskMutationContext::default(),
                TaskDetachParams {
                    task_id: detached.task.id.clone(),
                },
            )
            .await
            .unwrap();
        assert_eq!(again.task.revision, detached.task.revision);
        let lifecycle = again.task.lifecycle_policy.unwrap();
        assert_eq!(
            lifecycle.on_parent_cancel,
            pioneer_protocol::TaskParentTerminalAction::KeepRunning
        );
        assert_eq!(
            lifecycle.on_parent_failure,
            pioneer_protocol::TaskParentTerminalAction::KeepRunning
        );
        assert_eq!(
            detached.task.lifecycle_policy.unwrap().attachment,
            TaskAttachmentMode::Detached
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_wakes_from_event_bus_on_terminal_event() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("scheduled task should create");

        let service = runtime.service();
        let task_id = response.task.id.clone();
        let waiter = tokio::spawn({
            let service = service.clone();
            let task_id = task_id.clone();
            async move {
                service
                    .wait_tasks(
                        TaskWaitContext::default(),
                        TaskWaitParams {
                            task_ids: vec![task_id],
                            run_ids: Vec::new(),
                            timeout_ms: Some(5_000),
                            return_completed: true,
                            return_pending: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("wait should complete")
            }
        });

        service
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id,
                    reason: Some("test cancellation".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("task should cancel");

        let waited = waiter.await.expect("waiter should join");
        assert_eq!(waited.cancelled.len(), 1);
        assert!(!waited.timed_out);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_detects_terminal_state_without_in_memory_wake_delivery() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let run_id = response.run.expect("run should exist").id;
        let task_id = response.task.id;

        let waiter = tokio::spawn({
            let service = runtime.service();
            let run_id = run_id.clone();
            async move {
                service
                    .wait_tasks(
                        TaskWaitContext::default(),
                        TaskWaitParams {
                            task_ids: Vec::new(),
                            run_ids: vec![run_id],
                            timeout_ms: Some(5_000),
                            return_completed: true,
                            return_pending: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("wait should complete from durable state")
            }
        });

        runtime
            .service()
            .append_event(
                TaskEventPayload::RunCompleted {
                    task_id,
                    run_id,
                    result: None,
                    completed_at: 42,
                },
                42,
            )
            .await
            .expect("run completion event should append");

        let waited = waiter.await.expect("waiter should join");
        assert_eq!(waited.completed.len(), 1);
        assert!(waited.pending.is_empty());
        assert!(!waited.timed_out);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_timeout_returns_partial_pending_state() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("task should create");

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![response.task.id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(5),
                    return_completed: true,
                    return_pending: true,
                    ..Default::default()
                },
            )
            .await
            .expect("wait should return timeout");
        assert!(waited.timed_out);
        assert_eq!(waited.pending.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_with_requested_timeout_uses_the_observation_deadline() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("task should create");
        let budget = TaskResourceBudget {
            max_wait_duration_ms: 5,
            ..TaskResourceBudget::default()
        };

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext {
                    task_resource_budget: Some(budget),
                    ..TaskWaitContext::default()
                },
                TaskWaitParams {
                    task_ids: vec![response.task.id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(50),
                    return_completed: true,
                    return_pending: true,
                    ..Default::default()
                },
            )
            .await
            .expect("wait should return control at the observation deadline");

        assert!(waited.timed_out);
        assert_eq!(waited.pending.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_return_pending_false_still_waits_on_internal_pending_state() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("task should create");

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![response.task.id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(5),
                    return_completed: true,
                    return_pending: false,
                    ..Default::default()
                },
            )
            .await
            .expect("wait should return timeout");
        assert!(waited.timed_out);
        assert_eq!(waited.total_count, 1);
        assert_eq!(waited.pending_count, 1);
        assert!(waited.pending.is_empty());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_all_terminal_keeps_waiting_for_review_required_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![task_id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(5),
                    mode: TaskWaitMode::AllTerminal,
                    return_completed: true,
                    return_pending: true,
                },
            )
            .await
            .expect("wait should return timeout");

        assert!(waited.timed_out);
        assert_eq!(waited.terminal_count, 0);
        assert_eq!(waited.pending_count, 0);
        assert_eq!(waited.review_required_count, 1);
        assert_eq!(waited.review_required.len(), 1);
        assert_eq!(waited.review_required[0].candidate.id, candidate_id);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_all_terminal_or_review_required_returns_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![task_id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(5_000),
                    mode: TaskWaitMode::AllTerminalOrReviewRequired,
                    return_completed: true,
                    return_pending: true,
                },
            )
            .await
            .expect("wait should return review-required candidate");

        assert!(!waited.timed_out);
        assert_eq!(waited.terminal_count, 0);
        assert_eq!(waited.pending_count, 0);
        assert_eq!(waited.review_required_count, 1);
        assert!(waited.completed.is_empty());
        assert!(waited.pending.is_empty());
        let review = &waited.review_required[0];
        assert_eq!(review.candidate.id, candidate_id);
        assert_eq!(review.item.task.status, TaskStatus::WaitingReview);
        assert_eq!(
            review.item.run.as_ref().map(|run| run.status),
            Some(TaskRunStatus::WaitingReview)
        );
        assert!(review.item.child_thread_id.is_some());
        assert!(review.item.child_turn_id.is_some());
        assert_eq!(review.max_revision_rounds, 2);
        assert_eq!(review.remaining_revision_rounds, 2);
        assert_eq!(
            review.allowed_actions,
            vec![
                TaskWaitReviewAction::TaskAccept,
                TaskWaitReviewAction::TaskRevise,
                TaskWaitReviewAction::TaskCancel,
            ]
        );
        assert_eq!(review.revision_blocked_reason, None);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_any_terminal_or_review_required_returns_on_review_candidate() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![task_id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(5_000),
                    mode: TaskWaitMode::AnyTerminalOrReviewRequired,
                    return_completed: true,
                    return_pending: true,
                },
            )
            .await
            .expect("wait should return review-required candidate");

        assert!(!waited.timed_out);
        assert_eq!(waited.review_required_count, 1);
        assert_eq!(waited.review_required[0].candidate.id, candidate_id);
        assert!(waited.completed.is_empty());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_review_required_removes_revise_when_revision_limit_reached() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, _run_id, _candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            2,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![task_id],
                    run_ids: Vec::new(),
                    timeout_ms: Some(5_000),
                    mode: TaskWaitMode::AllTerminalOrReviewRequired,
                    return_completed: true,
                    return_pending: true,
                },
            )
            .await
            .expect("wait should return review-required candidate");

        let review = &waited.review_required[0];
        assert_eq!(review.remaining_revision_rounds, 0);
        assert_eq!(
            review.allowed_actions,
            vec![
                TaskWaitReviewAction::TaskAccept,
                TaskWaitReviewAction::TaskCancel,
            ]
        );
        assert_eq!(
            review.revision_blocked_reason,
            Some(TaskWaitRevisionBlockedReason::MaxRevisionRoundsReached)
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_returns_non_waitable_snapshot_for_future_scheduled_task_without_active_run() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("task should create");

        let waited = runtime
            .service()
            .wait_tasks(
                TaskWaitContext::default(),
                TaskWaitParams {
                    task_ids: vec![response.task.id],
                    run_ids: Vec::new(),
                    timeout_ms: None,
                    return_completed: true,
                    return_pending: true,
                    ..Default::default()
                },
            )
            .await
            .expect("wait should return non-waitable snapshot immediately");

        assert!(!waited.timed_out);
        assert_eq!(waited.pending_count, 0);
        assert_eq!(waited.non_waitable_count, 1);
        assert_eq!(waited.non_waitable.len(), 1);
        assert_eq!(
            waited.non_waitable[0].reason,
            pioneer_protocol::TaskWaitNonWaitableReason::FutureScheduledTaskWithoutActiveRun
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn wait_any_terminal_returns_after_first_target_finishes() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let first = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("first task should create");
        let second = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("second task should create");

        let waiter = tokio::spawn({
            let service = runtime.service();
            let task_ids = vec![first.task.id.clone(), second.task.id.clone()];
            async move {
                service
                    .wait_tasks(
                        TaskWaitContext::default(),
                        TaskWaitParams {
                            task_ids,
                            run_ids: Vec::new(),
                            timeout_ms: Some(5_000),
                            mode: TaskWaitMode::AnyTerminal,
                            return_completed: true,
                            return_pending: true,
                        },
                    )
                    .await
                    .expect("wait should complete")
            }
        });

        runtime
            .service()
            .cancel_task(
                TaskMutationContext::default(),
                TaskCancelParams {
                    task_id: first.task.id,
                    reason: Some("test cancellation".to_owned()),
                    scope: pioneer_protocol::TaskCancelScope::AttachedSubtree,
                },
            )
            .await
            .expect("first task should cancel");

        let waited = waiter.await.expect("waiter should join");
        assert!(!waited.timed_out);
        assert_eq!(waited.total_count, 2);
        assert_eq!(waited.terminal_count, 1);
        assert_eq!(waited.pending_count, 1);
        assert_eq!(waited.cancelled.len(), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn cancellation_class_failure_projects_as_cancelled_without_task_failed() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CancellationFailingSystemExecutor))
            .await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");

        runtime
            .process_due_once(i64::MAX / 4)
            .await
            .expect("scheduler should run");

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id.clone(),
            })
            .await
            .expect("task should read");
        assert_eq!(task.task.status, TaskStatus::Cancelled);
        assert_eq!(task.runs.last().unwrap().status, TaskRunStatus::Cancelled);

        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: response.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should read");
        assert!(
            events
                .events
                .iter()
                .all(|event| event.event_type != pioneer_protocol::constants::events::TASK_FAILED)
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn projector_does_not_regress_cancelled_task_after_late_failure_events() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let task_id = response.task.id.clone();
        let run_id = response.run.expect("run should exist").id;

        for event in [
            TaskEventPayload::RunCancelled {
                task_id: task_id.clone(),
                run_id: run_id.clone(),
                reason: Some("parent cancelled".to_owned()),
                cancelled_at: 10,
            },
            TaskEventPayload::TaskCancelled {
                task_id: task_id.clone(),
                reason: Some("parent cancelled".to_owned()),
                completed_at: 10,
            },
            TaskEventPayload::RunFailed {
                task_id: task_id.clone(),
                run_id: run_id.clone(),
                error: Some(TaskError {
                    recovery_diagnostic: None,
                    code: "child_turn_cancelled".to_owned(),
                    message: "task cancelled".to_owned(),
                    class: TaskErrorClass::Cancelled,
                    details: None,
                    failed_run_id: Some(run_id.clone()),
                }),
                completed_at: 11,
            },
            TaskEventPayload::TaskFailed {
                task_id: task_id.clone(),
                error: Some(TaskError {
                    recovery_diagnostic: None,
                    code: "child_turn_cancelled".to_owned(),
                    message: "task cancelled".to_owned(),
                    class: TaskErrorClass::Cancelled,
                    details: None,
                    failed_run_id: Some(run_id),
                }),
                completed_at: 11,
            },
        ] {
            runtime
                .service()
                .append_event(event, 11)
                .await
                .expect("event should append");
        }

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams { task_id })
            .await
            .expect("task should read");
        assert_eq!(task.task.status, TaskStatus::Cancelled);
        assert_eq!(task.runs.last().unwrap().status, TaskRunStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn projector_replay_run_started_after_terminal_run_is_noop() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let task_id = response.task.id.clone();
        let run_id = response.run.expect("run should exist").id;

        runtime
            .service()
            .append_event(
                TaskEventPayload::RunCompleted {
                    task_id: task_id.clone(),
                    run_id: run_id.clone(),
                    result: Some(TaskResult {
                        summary: Some("done".to_owned()),
                        data: None,
                        artifacts: Vec::new(),
                        completed_by_run_id: Some(run_id.clone()),
                    }),
                    completed_at: 10,
                },
                10,
            )
            .await
            .expect("run completed should append");
        runtime
            .service()
            .append_event(
                TaskEventPayload::RunStarted {
                    task_id: task_id.clone(),
                    run_id: run_id.clone(),
                    started_at: 11,
                },
                11,
            )
            .await
            .expect("late run started should append");
        let late_failure = runtime
            .service()
            .append_event(
                TaskEventPayload::RunFailed {
                    task_id: task_id.clone(),
                    run_id: run_id.clone(),
                    error: Some(TaskError {
                        recovery_diagnostic: None,
                        code: "late_failure".to_owned(),
                        message: "late failure".to_owned(),
                        class: TaskErrorClass::Internal,
                        details: None,
                        failed_run_id: Some(run_id.clone()),
                    }),
                    completed_at: 12,
                },
                12,
            )
            .await;
        assert!(
            late_failure.is_err(),
            "contradictory terminal run event should be rejected"
        );

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams { task_id })
            .await
            .expect("task should read");
        assert_eq!(task.runs.last().unwrap().status, TaskRunStatus::Succeeded);
        assert_eq!(task.task.status, TaskStatus::Queued);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn duplicate_keyed_run_started_append_is_noop_without_new_sequence() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let task_id = response.task.id.clone();
        let run_id = response.run.expect("run should exist").id;
        let event = TaskEventPayload::RunStarted {
            task_id: task_id.clone(),
            run_id: run_id.clone(),
            started_at: 11,
        };

        let first = runtime
            .service()
            .append_event(event.clone(), 11)
            .await
            .expect("first run started should append");
        let duplicate = runtime
            .service()
            .append_event(event, 11)
            .await
            .expect("duplicate run started should be a no-op");

        assert_eq!(first.append_status, TaskEventAppendStatus::Inserted);
        assert_eq!(
            duplicate.append_status,
            TaskEventAppendStatus::AlreadyExists
        );
        assert_eq!(duplicate.id, first.id);
        assert_eq!(duplicate.sequence, first.sequence);
        let expected_key = format!("run:{run_id}:started");
        assert_eq!(
            duplicate.idempotency_key.as_deref(),
            Some(expected_key.as_str())
        );

        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("task events should read");
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.idempotency_key.as_deref() == Some(expected_key.as_str()))
                .count(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn duplicate_child_thread_link_append_is_noop_without_new_sequence() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let task_id = response.task.id.clone();
        let run_id = response.run.expect("run should exist").id;
        let lineage = ThreadLineage {
            child_thread_id: "child_thread_0000001".to_owned(),
            child_turn_id: "child_turn_00000001".to_owned(),
            parent_thread_id: "parent_thread_000000".to_owned(),
            parent_turn_id: Some("parent_turn_0000001".to_owned()),
            task_id: task_id.clone(),
            task_run_id: run_id.clone(),
            root_thread_id: "parent_thread_000000".to_owned(),
            depth: 1,
            created_at: 12,
        };
        let store = runtime.service().store();
        seed_task_turn(
            &store,
            &lineage.parent_thread_id,
            lineage.parent_turn_id.as_deref().unwrap(),
            "completed",
        )
        .await;
        seed_task_turn(
            &store,
            &lineage.child_thread_id,
            &lineage.child_turn_id,
            "in_progress",
        )
        .await;
        let event = TaskEventPayload::ChildThreadLinked { lineage };

        let first = runtime
            .service()
            .append_event(event.clone(), 12)
            .await
            .expect("first child link should append");
        let duplicate = runtime
            .service()
            .append_event(event, 12)
            .await
            .expect("duplicate child link should be a no-op");

        assert_eq!(first.append_status, TaskEventAppendStatus::Inserted);
        assert_eq!(
            duplicate.append_status,
            TaskEventAppendStatus::AlreadyExists
        );
        assert_eq!(duplicate.id, first.id);
        assert_eq!(duplicate.sequence, first.sequence);

        let expected_key = format!("run:{run_id}:child_thread_linked");
        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("task events should read");
        assert_eq!(
            events
                .events
                .iter()
                .filter(|event| event.idempotency_key.as_deref() == Some(expected_key.as_str()))
                .count(),
            1
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn projector_replay_task_queued_after_task_cancelled_is_noop() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Immediate),
            )
            .await
            .expect("task should create");
        let task_id = response.task.id.clone();
        let run_id = response.run.expect("run should exist").id;

        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskCancelled {
                    task_id: task_id.clone(),
                    reason: Some("stop".to_owned()),
                    completed_at: 20,
                },
                20,
            )
            .await
            .expect("task cancelled should append");
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskQueued {
                    task_id: task_id.clone(),
                    run_id: Some(run_id),
                },
                21,
            )
            .await
            .expect("late queued should append");

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams { task_id })
            .await
            .expect("task should read");
        assert_eq!(task.task.status, TaskStatus::Cancelled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn event_bus_filters_committed_events_by_workspace_and_root() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let mut subscription = runtime.event_bus().subscribe(crate::TaskEventFilter {
            workspace_id: Some("ws_tasks".to_owned()),
            task_ids: Vec::new(),
            run_ids: Vec::new(),
            root_task_id: None,
            parent_task_id: None,
        });
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("task should create");

        let delivery = timeout(Duration::from_secs(1), subscription.recv())
            .await
            .expect("subscription should receive");
        let crate::TaskEventWakeDelivery::Wake(wake) = delivery else {
            panic!("event bus should deliver a wake");
        };
        assert_eq!(wake.workspace_id.as_deref(), Some("ws_tasks"));
        assert_eq!(wake.task_id, response.task.id);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn event_bus_ignores_non_inserted_duplicate_events() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("task should create");
        let task_id = response.task.id.clone();
        let event = TaskEventPayload::TaskCompleted {
            task_id: task_id.clone(),
            result: None,
            completed_at: 15,
        };

        runtime
            .service()
            .append_event(event.clone(), 15)
            .await
            .expect("first terminal event should insert");
        let duplicate = runtime
            .service()
            .append_event(event, 15)
            .await
            .expect("duplicate terminal event should be idempotent");
        assert_eq!(
            duplicate.append_status,
            TaskEventAppendStatus::AlreadyExists
        );

        let mut subscription = runtime.event_bus().subscribe(crate::TaskEventFilter {
            task_ids: vec![task_id],
            ..Default::default()
        });
        runtime.event_bus().publish(duplicate).await;

        timeout(Duration::from_millis(50), subscription.recv())
            .await
            .expect_err("duplicate event should not wake subscribers");
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn task_event_cursor_reads_committed_history_after_runtime_restart() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("task should create");
        let store = runtime.service().store();
        let task_id = response.task.id.clone();

        let initial_events = runtime
            .service()
            .list_task_events_after(task_id.as_str(), 0)
            .await
            .expect("cursor should read committed events");
        assert!(!initial_events.is_empty());
        let last_sequence = initial_events
            .last()
            .expect("events checked as non-empty")
            .sequence;

        let restarted_runtime = TaskRuntime::new(store);
        let replayed_events = restarted_runtime
            .service()
            .list_task_events_after(task_id.as_str(), 0)
            .await
            .expect("cursor should replay committed events after runtime restart");
        assert_eq!(replayed_events.len(), initial_events.len());

        let no_new_events = restarted_runtime
            .service()
            .list_task_events_after(task_id.as_str(), last_sequence)
            .await
            .expect("cursor should honor after_sequence");
        assert!(no_new_events.is_empty());

        let task_ids = restarted_runtime
            .service()
            .list_task_event_task_ids()
            .await
            .expect("task event task ids should be discoverable after restart");
        assert!(task_ids.iter().any(|id| id == &task_id));
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn runtime_start_processes_overdue_scheduled_triggers_before_returning() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 1,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .expect("overdue scheduled task should create");

        runtime.start().await.expect("runtime should start");

        let task = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: response.task.id,
            })
            .await
            .expect("task should read");
        assert_eq!(task.runs.len(), 1);
        assert_eq!(task.runs[0].status, TaskRunStatus::Succeeded);
        assert_eq!(task.triggers[0].status, TaskTriggerStatus::Exhausted);
        assert_eq!(task.triggers[0].next_fire_at, None);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn startup_reconciliation_is_idempotent() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let response = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("manual task should create");

        runtime.start().await.expect("runtime should start");
        let events_after_first_start = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: response.task.id.clone(),
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events after first start should read");
        assert_eq!(
            events_after_first_start
                .events
                .iter()
                .filter(|event| matches!(
                    event.payload,
                    pioneer_protocol::TaskEventPayload::TaskRecovered { .. }
                ))
                .count(),
            1
        );
        runtime.start().await.expect("runtime should start twice");
        let events = runtime
            .service()
            .get_task_events(TaskEventsParams {
                task_id: response.task.id,
                after_sequence: None,
                limit: None,
            })
            .await
            .expect("events should read");

        let recovered_count = events
            .events
            .iter()
            .filter(|event| {
                matches!(
                    event.payload,
                    pioneer_protocol::TaskEventPayload::TaskRecovered { .. }
                )
            })
            .count();
        assert_eq!(recovered_count, 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn role_owned_task_observation_budget_clamps_list_and_event_pages() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let first = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("first task should create");
        runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Manual {
                    allowed_actor: None,
                }),
            )
            .await
            .expect("second task should create");
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskPaused {
                    task: first.task.clone(),
                    triggers: vec![first.trigger.clone()],
                    reason: Some("budget fixture".to_owned()),
                    paused_at: 20,
                },
                20,
            )
            .await
            .expect("second task event should append");

        let budget = TaskResourceBudget {
            max_page_items: 1,
            max_event_page_items: 1,
            ..TaskResourceBudget::default()
        };
        let page = runtime
            .service()
            .list_tasks_with_budget(
                pioneer_protocol::TaskListParams {
                    workspace_id: "ws_tasks".to_owned(),
                    limit: None,
                    ..Default::default()
                },
                budget,
            )
            .await
            .expect("bounded task list should succeed");
        assert_eq!(page.tasks.len(), 1);
        assert!(page.next_cursor.is_some());

        let events = runtime
            .service()
            .get_task_events_with_budget(
                TaskEventsParams {
                    task_id: first.task.id,
                    after_sequence: None,
                    limit: None,
                },
                budget,
            )
            .await
            .expect("bounded task events should succeed");
        assert_eq!(events.events.len(), 1);
        assert!(events.has_more);
        Ok(())
    })
    .await
    .unwrap();
}

#[derive(Default)]
struct DispatchDatabaseObserver {
    reads: std::sync::Mutex<Vec<pioneer_postgres_pools::PostgresReadClass>>,
    writes: std::sync::Mutex<Vec<pioneer_postgres_pools::PostgresWriteClass>>,
}

impl pioneer_postgres_pools::PostgresReadObserver for DispatchDatabaseObserver {
    fn observe(&self, event: pioneer_postgres_pools::PostgresReadEvent) {
        if let pioneer_postgres_pools::PostgresReadEvent::OperationFinished { class, .. } = event {
            self.reads.lock().unwrap().push(class);
        }
    }
}
impl pioneer_postgres_pools::PostgresWriteObserver for DispatchDatabaseObserver {
    fn observe(&self, event: pioneer_postgres_pools::PostgresWriteEvent) {
        if let pioneer_postgres_pools::PostgresWriteEvent::Acquired { class, .. } = event {
            self.writes.lock().unwrap().push(class);
        }
    }
}
impl DispatchDatabaseObserver {
    fn assert_scope(
        &self,
        read: pioneer_postgres_pools::PostgresReadClass,
        write: pioneer_postgres_pools::PostgresWriteClass,
    ) {
        let reads = std::mem::take(&mut *self.reads.lock().unwrap());
        let writes = std::mem::take(&mut *self.writes.lock().unwrap());
        assert!(
            !reads.is_empty() && reads.iter().all(|class| *class == read),
            "unexpected read classes: {reads:?}"
        );
        assert!(
            !writes.is_empty() && writes.iter().all(|class| *class == write),
            "unexpected write classes: {writes:?}"
        );
    }
}

#[tokio::test]
async fn immediate_dispatch_inherits_request_scope_and_scheduler_keeps_maintenance_scope() {
    pioneer_postgres_test::with_database(async |fixture| {
        use pioneer_postgres_pools::{
            PostgresDatabase, PostgresReadClass, PostgresWriteClass, PostgresWriteExecutor,
        };
        let writer = fixture.connect().await?;
        let reader = fixture.connect_read_only().await?;
        seed_postgres_task_fixture(&writer).await;
        let observer = Arc::new(DispatchDatabaseObserver::default());
        let database = PostgresDatabase::from_executor_with_read_observer(
            reader,
            PostgresWriteExecutor::with_observer(writer, observer.clone()),
            observer.clone(),
        );
        let runtime = TaskRuntime::new(Arc::new(CrudStore::new(database)));
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        for (service, read, write) in [
            (
                runtime.service(),
                PostgresReadClass::Interactive,
                PostgresWriteClass::Interactive,
            ),
            (
                runtime.maintenance_service(),
                PostgresReadClass::Maintenance,
                PostgresWriteClass::Maintenance,
            ),
            (
                runtime.background_control_service(),
                PostgresReadClass::Maintenance,
                PostgresWriteClass::Critical,
            ),
        ] {
            let result = service
                .create_task(
                    TaskCreateContext::default(),
                    create_params(TaskTriggerSpec::Immediate),
                )
                .await
                .unwrap();
            assert_eq!(result.run.unwrap().status, TaskRunStatus::Succeeded);
            observer.assert_scope(read, write);
        }
        runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::ScheduledAt {
                    scheduled_at: 4_000_000_000,
                    timezone: Some("UTC".to_owned()),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        observer.assert_scope(
            PostgresReadClass::Interactive,
            PostgresWriteClass::Interactive,
        );
        assert_eq!(runtime.process_due_once(4_000_000_000).await.unwrap(), 1);
        observer.assert_scope(
            PostgresReadClass::Maintenance,
            PostgresWriteClass::Maintenance,
        );

        let invalid = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Cron {
                    cron_expr: "* * * * *".to_owned(),
                    timezone: "UTC".to_owned(),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        let mut trigger = invalid.trigger;
        let now = trigger.next_fire_at.unwrap();
        trigger.spec = TaskTriggerSpec::Cron {
            cron_expr: "invalid".to_owned(),
            timezone: "UTC".to_owned(),
            catch_up_policy: None,
        };
        runtime
            .service()
            .append_event(
                TaskEventPayload::TaskRescheduled {
                    task_id: invalid.task.id.clone(),
                    trigger,
                    rescheduled_at: now,
                    reason: TaskRescheduleReason::UserRequested,
                },
                now,
            )
            .await
            .unwrap();
        observer.assert_scope(
            PostgresReadClass::Interactive,
            PostgresWriteClass::Interactive,
        );
        assert_eq!(runtime.process_due_once(now).await.unwrap(), 0);
        observer.assert_scope(
            PostgresReadClass::Maintenance,
            PostgresWriteClass::Maintenance,
        );
        let invalid = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: invalid.task.id,
            })
            .await
            .unwrap();
        assert_eq!(invalid.task.status, TaskStatus::Blocked);
        Ok(())
    })
    .await
    .unwrap();
}

/// Exercises the real scheduler dispatch and fail_run transition, including the
/// existing retry_on selection. A start error must never invoke start_run twice.
struct StartFailureSystemExecutor {
    failure: std::sync::Mutex<Option<anyhow::Error>>,
    starts: AtomicUsize,
}

#[async_trait]
impl TaskExecutor for StartFailureSystemExecutor {
    fn kind(&self) -> TaskExecutorKind {
        TaskExecutorKind::System
    }

    async fn start_run(
        &self,
        _context: TaskExecutionContext,
        _run: TaskRun,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorStartOutcome> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        Err(self.failure.lock().unwrap().take().expect("only one start"))
    }

    async fn cancel_run(
        &self,
        _context: TaskExecutionContext,
        _run_id: &str,
        _reason: &str,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<()> {
        Ok(())
    }

    async fn recover_run(
        &self,
        _context: TaskExecutionContext,
        _run: TaskRun,
        _handle: TaskExecutionHandle,
    ) -> TaskRuntimeResult<TaskExecutorRecoveryOutcome> {
        Ok(TaskExecutorRecoveryOutcome::LeftUnchanged)
    }
}

#[tokio::test]
async fn scheduler_start_failure_preserves_safe_error_and_existing_retry_selection() {
    use crate::{TaskStartCause, TaskStartFailure, TaskStartStage};
    for (cause, class, retry) in [
        (TaskStartCause::Policy, TaskErrorClass::Policy, true),
        (
            TaskStartCause::Validation,
            TaskErrorClass::Validation,
            false,
        ),
        (
            TaskStartCause::Unclassified,
            TaskErrorClass::Internal,
            false,
        ),
        (TaskStartCause::Storage, TaskErrorClass::Internal, false),
    ] {
        pioneer_postgres_test::with_database(async |fixture| {
            let runtime = postgres_runtime(fixture).await;
            let failure = TaskStartFailure::new(TaskStartStage::CliAdmission, cause);
            let expected = failure.descriptor().clone();
            let executor = Arc::new(StartFailureSystemExecutor {
                failure: std::sync::Mutex::new(Some(
                    anyhow::Error::new(failure).context("secret start chain"),
                )),
                starts: AtomicUsize::new(0),
            });
            runtime.register_executor(executor.clone()).await;
            let mut params = create_params(TaskTriggerSpec::ScheduledAt {
                scheduled_at: 10,
                timezone: Some("UTC".to_owned()),
                catch_up_policy: None,
            });
            params.retry_policy = Some(TaskRetryPolicy {
                max_attempts: 2,
                backoff: TaskRetryBackoffKind::Fixed,
                initial_delay_seconds: Some(60),
                max_delay_seconds: Some(60),
                retry_on: vec![TaskErrorClass::Policy],
            });
            let created = runtime
                .service()
                .create_task(task_create_context_for(&params), params)
                .await
                .unwrap();
            runtime.process_due_once(10).await.unwrap();
            let saved = runtime
                .service()
                .get_task(pioneer_protocol::TaskGetParams {
                    task_id: created.task.id,
                })
                .await
                .unwrap();
            let run = &saved.runs[0];
            assert_eq!(run.status, TaskRunStatus::Failed);
            assert_eq!(
                run.error.as_ref(),
                Some(&expected.task_error(Some(run.id.clone())))
            );
            assert_eq!(run.error.as_ref().unwrap().class, class);
            assert_eq!(executor.starts.load(Ordering::SeqCst), 1);
            assert_eq!(saved.runs.len(), if retry { 2 } else { 1 });
            if retry {
                assert_eq!(saved.runs[1].attempt_number, 2);
                assert!(saved.runs[1].ready_at.unwrap() >= run.completed_at.unwrap() + 60);
            } else {
                assert_eq!(saved.task.error, run.error);
            }
            Ok(())
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn scheduler_unknown_executor_error_never_saves_json_or_raw_chain() {
    pioneer_postgres_test::with_database(async |fixture| {
    let runtime = postgres_runtime(fixture).await;
    let executor = Arc::new(StartFailureSystemExecutor {
        failure: std::sync::Mutex::new(Some(anyhow::anyhow!(
            "{}",
            r#"{"reported":true,"stage":"admission","code":"PolicyDenied","message":"/private SQL secret"}"#
        ))),
        starts: AtomicUsize::new(0),
    });
    runtime.register_executor(executor.clone()).await;
    let params = create_params(TaskTriggerSpec::ScheduledAt {
        scheduled_at: 10,
        timezone: Some("UTC".to_owned()),
        catch_up_policy: None,
    });
    let created = runtime
        .service()
        .create_task(task_create_context_for(&params), params)
        .await
        .unwrap();
    runtime.process_due_once(10).await.unwrap();
    let saved = runtime
        .service()
        .get_task(pioneer_protocol::TaskGetParams {
            task_id: created.task.id,
        })
        .await
        .unwrap();
    let error = saved.runs[0].error.as_ref().unwrap();
    assert_eq!(error.class, TaskErrorClass::Internal);
    assert_eq!(error.code, "task_executor_start_unclassified_failed");
    assert_eq!(error.message, "Task preparation or launch failed.");
    let encoded = serde_json::to_string(error).unwrap();
    assert!(!encoded.contains("/private"));
    assert!(!encoded.contains("PolicyDenied"));
    assert_eq!(executor.starts.load(Ordering::SeqCst), 1);
        Ok(())
    }).await.unwrap();
}

#[tokio::test]
async fn reported_start_failure_does_not_swallow_failed_state_persistence_error() {
    pioneer_postgres_test::with_database(async |fixture| {
        use crate::{TaskStartCause, TaskStartFailure, TaskStartStage};
        let runtime = postgres_runtime(fixture).await;
        runtime
            .service()
            .store()
            .database_connection()
            .execute_unprepared(
                "CREATE FUNCTION start_failed_state_failure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'failed state persistence fixture'; END; $$;
                 CREATE TRIGGER start_failed_state_failure BEFORE INSERT ON task_event
                 FOR EACH ROW WHEN (NEW.event_type = 'task/run/failed') EXECUTE FUNCTION start_failed_state_failure()",
            )
            .await
            .unwrap();
        let failure =
            TaskStartFailure::new(TaskStartStage::CliAdmission, TaskStartCause::Unclassified)
                .report();
        let executor = Arc::new(StartFailureSystemExecutor {
            failure: std::sync::Mutex::new(Some(anyhow::Error::new(failure))),
            starts: AtomicUsize::new(0),
        });
        runtime.register_executor(executor.clone()).await;
        let params = create_params(TaskTriggerSpec::ScheduledAt {
            scheduled_at: 10,
            timezone: Some("UTC".to_owned()),
            catch_up_policy: None,
        });
        let created = runtime
            .service()
            .create_task(task_create_context_for(&params), params)
            .await
            .unwrap();
        let error = runtime
            .process_due_once(10)
            .await
            .expect_err("new persistence failure must escape dispatch");
        assert!(error.downcast_ref::<TaskStartFailure>().is_none());
        let saved = runtime
            .service()
            .get_task(pioneer_protocol::TaskGetParams {
                task_id: created.task.id,
            })
            .await
            .unwrap();
        assert_eq!(saved.runs.len(), 1);
        assert_eq!(
            saved.runs[0].status,
            TaskRunStatus::Starting,
            "failed state did not commit"
        );
        assert_eq!(executor.starts.load(Ordering::SeqCst), 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[path = "tests_closing.rs"]
mod closing;
#[path = "tests_delivery_lifecycle.rs"]
mod delivery_lifecycle;
#[path = "tests_finish.rs"]
mod finish;
#[path = "tests/scheduler_catch_up.rs"]
mod scheduler_catch_up;
#[path = "tests/terminal_delivery.rs"]
mod terminal_delivery;

// Models the durable accepted Stop fact, retained independently of Gateway's
// live intent map. Gateway regressions exercise creation through turn/cancel.
#[tokio::test]
async fn cancelled_terminal_commit_uses_saved_stop_actor_and_rolls_back_receipt_failure() {
    pioneer_postgres_test::with_database(async |fixture| {
    let runtime = postgres_runtime(fixture).await;
    let created = runtime
        .service()
        .create_task(
            TaskCreateContext::default(),
            create_params(TaskTriggerSpec::Immediate),
        )
        .await
        .unwrap();
    let run = created.run.unwrap();
    let store = runtime.service().store();
    let db = store.database_connection();
    pioneer_entity::task_run_cancellation_actor::Entity::insert(
        pioneer_entity::task_run_cancellation_actor::ActiveModel {
            run_id: Set(run.id.clone()),
            task_id: Set(run.task_id.clone()),
            workspace_id: Set(TEST_WORKSPACE_ID.into()),
            principal_id: Set(TEST_PRINCIPAL_ID.into()),
            origin_turn_id: Set(TEST_PARENT_TURN_ID.into()),
        },
    )
    .exec(&db)
    .await
    .unwrap();
    let handle = TaskExecutionHandle::new(
        store.clone(),
        runtime.event_bus(),
        run.task_id.clone(),
        run.id.clone(),
    );
    db.execute_unprepared("CREATE FUNCTION reject_stop_receipt() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'receipt fixture failure'; END; $$; CREATE TRIGGER reject_stop_receipt BEFORE INSERT ON task_run_read FOR EACH ROW EXECUTE FUNCTION reject_stop_receipt()").await.unwrap();
    assert!(
        handle
            .cancel_run(Some("saved Stop".into()), run.created_at + 1)
            .await
            .is_err()
    );
    let unchanged = pioneer_entity::task_run::Entity::find_by_id(run.id.clone())
        .one(&db)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        unchanged.status, "queued",
        "receipt failure rolls back terminal transition"
    );
    assert!(
        pioneer_entity::task_run_read::Entity::find()
            .all(&db)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        pioneer_entity::task_run_cancellation_actor::Entity::find_by_id(run.id.clone())
            .one(&db)
            .await
            .unwrap()
            .is_some(),
        "durable intent survives the failed commit"
    );
    let events = runtime
        .service()
        .get_task_events(TaskEventsParams {
            task_id: run.task_id.clone(),
            after_sequence: None,
            limit: None,
        })
        .await
        .unwrap();
    assert!(
        events
            .events
            .iter()
            .all(|event| !matches!(event.payload, TaskEventPayload::RunCancelled { .. })),
        "receipt failure also rolls back the cancellation event and fanout journal"
    );
    db.execute_unprepared("DROP TRIGGER reject_stop_receipt ON task_run_read")
        .await
        .unwrap();
    handle
        .cancel_run(Some("saved Stop".into()), run.created_at + 1)
        .await
        .unwrap();
    handle
        .cancel_run(Some("saved Stop".into()), run.created_at + 1)
        .await
        .unwrap();
    let committed_events = runtime
        .service()
        .get_task_events(TaskEventsParams {
            task_id: run.task_id.clone(),
            after_sequence: None,
            limit: None,
        })
        .await
        .unwrap();
    assert_eq!(
        committed_events
            .events
            .iter()
            .filter(|event| matches!(event.payload, TaskEventPayload::RunCancelled { .. }))
            .count(),
        1,
        "an exact replay must not append another cancellation"
    );
    // A different reason is a conflicting outcome, not an idempotent replay.
    // Keep the production terminal fence, and require this rejected attempt
    // to leave the original actor's receipt and canonical journal intact.
    let conflict = handle
        .cancel_run(Some("replay".into()), run.created_at + 2)
        .await
        .unwrap_err();
    assert!(
        conflict
            .downcast_ref::<pioneer_crud::TaskTerminalConflict>()
            .is_some()
    );
    let after_conflict = runtime
        .service()
        .get_task_events(TaskEventsParams {
            task_id: run.task_id.clone(),
            after_sequence: None,
            limit: None,
        })
        .await
        .unwrap();
    assert_eq!(after_conflict.events, committed_events.events);
    let receipts = pioneer_entity::task_run_read::Entity::find()
        .all(&db)
        .await
        .unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].principal_id, TEST_PRINCIPAL_ID);
    assert_eq!(receipts[0].run_id, run.id);
        Ok(())
    }).await.unwrap();
}

#[path = "tests_webhook.rs"]
mod webhook;

#[path = "tests/agent_spec_snapshots.rs"]
mod agent_spec_snapshots;

#[path = "tests_scheduler_live.rs"]
mod scheduler_live;

#[tokio::test]
async fn one_shot_replacement_after_prior_runs_is_consumed_once_via_both_inputs() {
    for via_update in [false, true] {
        pioneer_postgres_test::with_database(async |fixture| {
            let runtime = postgres_runtime(fixture).await;
            let future = 4_000_000_000;
            let created = runtime
                .service()
                .create_task(
                    TaskCreateContext::default(),
                    create_params(TaskTriggerSpec::ScheduledAt {
                        scheduled_at: future,
                        timezone: None,
                        catch_up_policy: None,
                    }),
                )
                .await
                .unwrap();
            let task_id = created.task.id;
            for (assignment, scheduled_at) in [10, 10].into_iter().enumerate() {
                let trigger = TaskTriggerInput {
                    spec: TaskTriggerSpec::ScheduledAt {
                        scheduled_at,
                        timezone: None,
                        catch_up_policy: None,
                    },
                };
                if via_update {
                    runtime
                        .service()
                        .update_task(
                            TaskMutationContext::default(),
                            TaskUpdateParams {
                                task_id: task_id.clone(),
                                trigger: Some(trigger),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                } else {
                    runtime
                        .service()
                        .reschedule_task(
                            TaskMutationContext::default(),
                            TaskRescheduleParams {
                                task_id: task_id.clone(),
                                trigger,
                            },
                        )
                        .await
                        .unwrap();
                }
                runtime.process_due_once(100).await.unwrap();
                let state = runtime
                    .service()
                    .store()
                    .get_task(&task_id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(state.runs.len(), assignment + 1);
                assert_eq!(state.triggers[0].status, TaskTriggerStatus::Exhausted);
                runtime.process_due_once(100).await.unwrap();
                assert_eq!(
                    runtime
                        .service()
                        .store()
                        .get_task(&task_id)
                        .await
                        .unwrap()
                        .unwrap()
                        .runs,
                    state.runs
                );
            }
            let paused = runtime
                .service()
                .pause_task(
                    TaskMutationContext::default(),
                    TaskPauseParams {
                        task_id,
                        reason: None,
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                paused.schedule_outcome,
                Some(pioneer_protocol::TaskPauseScheduleOutcome::NoFutureFirings)
            );
            assert_eq!(paused.triggers[0].status, TaskTriggerStatus::Exhausted);
            Ok(())
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn pause_running_recurring_task_preserves_run_and_resume_preserves_repetition() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let spec = TaskTriggerSpec::Interval {
            interval_seconds: 1800,
            interval_anchor_at: Some(4_000_000_000),
            catch_up_policy: None,
        };
        let created = runtime
            .service()
            .create_task(TaskCreateContext::default(), create_params(spec.clone()))
            .await
            .unwrap();
        runtime.process_due_once(4_000_000_000).await.unwrap();
        let state = runtime
            .service()
            .store()
            .get_task(&created.task.id)
            .await
            .unwrap()
            .unwrap();
        let run = &state.runs[0];
        let handle = TaskExecutionHandle::new(
            runtime.service().store(),
            runtime.event_bus(),
            created.task.id.clone(),
            run.id.clone(),
        );
        handle.mark_started(4_000_000_000).await.unwrap();
        let paused = runtime
            .service()
            .pause_task(
                TaskMutationContext::default(),
                TaskPauseParams {
                    task_id: created.task.id.clone(),
                    reason: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(
            paused.schedule_outcome,
            Some(pioneer_protocol::TaskPauseScheduleOutcome::Paused)
        );
        assert_eq!(
            runtime
                .service()
                .store()
                .get_task_run(&run.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskRunStatus::Running
        );
        handle.complete_run(None, 4_000_000_001).await.unwrap();
        let resumed = runtime
            .service()
            .resume_task(
                TaskMutationContext::default(),
                TaskResumeParams {
                    retry_revision_turn_id: None,
                    task_id: created.task.id.clone(),
                    reason: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(resumed.triggers[0].spec, spec);
        assert_eq!(resumed.triggers[0].status, TaskTriggerStatus::Active);
        assert!(resumed.triggers[0].next_fire_at.is_some());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn manual_queue_waits_for_scheduled_run_and_completion_keeps_next_fire() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime(fixture).await;
        let created = runtime
            .service()
            .create_task(
                TaskCreateContext::default(),
                create_params(TaskTriggerSpec::Interval {
                    interval_seconds: 1800,
                    interval_anchor_at: Some(4_000_000_000),
                    catch_up_policy: None,
                }),
            )
            .await
            .unwrap();
        runtime.process_due_once(4_000_000_000).await.unwrap();
        let store = runtime.service().store();
        let before = store.get_task(&created.task.id).await.unwrap().unwrap();
        let scheduled = &before.runs[0];
        let scheduled_handle = TaskExecutionHandle::new(
            store.clone(),
            runtime.event_bus(),
            created.task.id.clone(),
            scheduled.id.clone(),
        );
        scheduled_handle.mark_started(1).await.unwrap();
        // Seed an ordinary manual queue occurrence. API admission and action replay
        // are owned by the CLI regression; this fixture owns dispatch/terminal policy.
        let mut manual = scheduled.clone();
        manual.id = "M12345678901234567890".to_owned();
        manual.trigger_id = None;
        manual.run_group_id = "G12345678901234567890".to_owned();
        manual.run_number = 2;
        manual.ready_at = Some(1);
        manual.created_at = 1;
        let actor = store
            .get_task_actor_contract(&created.task.id)
            .await
            .unwrap()
            .unwrap();
        let occurrence = crate::actor_contract::build_occurrence_contract(
            &before.task,
            &actor,
            &manual.id,
            None,
            "manual:fixture".to_owned(),
            2,
            1,
        )
        .unwrap();
        store
            .append_task_events(
                vec![
                    TaskEventPayload::RunCreated {
                        run: manual.clone(),
                        agent_spec: None,
                    },
                    TaskEventPayload::TaskQueued {
                        task_id: created.task.id.clone(),
                        run_id: Some(manual.id.clone()),
                    },
                ],
                1,
            )
            .await
            .unwrap();
        store
            .upsert_task_occurrence_contract(&occurrence, 1)
            .await
            .unwrap();
        // A scheduler plan prepared before manual admission must not reuse its
        // run number/generation or consume the scheduled fire on a stale write.
        let mut stale = manual.clone();
        stale.id = "S12345678901234567890".to_owned();
        stale.trigger_id = Some(before.triggers[0].id.clone());
        let stale_contract = crate::actor_contract::build_occurrence_contract(
            &before.task,
            &actor,
            &stale.id,
            stale.trigger_id.as_deref(),
            "scheduled:stale".to_owned(),
            2,
            4_000_001_800,
        )
        .unwrap();
        let mut advanced = before.triggers[0].clone();
        advanced.last_fire_at = Some(4_000_001_800);
        advanced.next_fire_at = Some(4_000_003_600);
        let appended = store
            .append_due_trigger_task_events(
                &before.triggers[0],
                4_000_001_800,
                vec![
                    TaskEventPayload::RunCreated {
                        run: stale.clone(),
                        agent_spec: None,
                    },
                    TaskEventPayload::TaskQueued {
                        task_id: created.task.id.clone(),
                        run_id: Some(stale.id.clone()),
                    },
                    TaskEventPayload::TaskRescheduled {
                        task_id: created.task.id.clone(),
                        trigger: advanced,
                        rescheduled_at: 4_000_001_800,
                        reason: TaskRescheduleReason::TriggerFired,
                    },
                ],
                vec![stale_contract],
                Vec::new(),
            )
            .await
            .unwrap();
        assert!(appended.is_empty());
        assert!(store.get_task_run(&stale.id).await.unwrap().is_none());
        assert_eq!(
            store
                .get_task(&created.task.id)
                .await
                .unwrap()
                .unwrap()
                .triggers,
            before.triggers
        );
        runtime
            .register_executor(Arc::new(CompletingSystemExecutor))
            .await;
        runtime.process_due_once(4_000_000_000).await.unwrap();
        assert_eq!(
            store
                .get_task_run(&manual.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskRunStatus::Queued
        );
        assert_eq!(
            store
                .get_task_run(&scheduled.id)
                .await
                .unwrap()
                .unwrap()
                .status,
            TaskRunStatus::Running
        );
        scheduled_handle.complete_run(None, 2).await.unwrap();
        runtime.process_due_once(4_000_000_000).await.unwrap();
        let after = store.get_task(&created.task.id).await.unwrap().unwrap();
        assert_eq!(after.runs.last().unwrap().status, TaskRunStatus::Succeeded);
        assert_eq!(after.triggers[0].spec, before.triggers[0].spec);
        assert_eq!(
            after.triggers[0].next_fire_at,
            before.triggers[0].next_fire_at
        );
        assert_eq!(after.task.status, TaskStatus::Scheduled);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn changing_trigger_preserves_explicit_review_and_the_current_run_snapshot() {
    pioneer_postgres_test::with_database(async |fixture| {
        let runtime = postgres_runtime_with_review(fixture).await;
        let (task_id, run_id, candidate_id) = create_waiting_review_agent_task(
            &runtime,
            2,
            0,
            TaskResultCandidateStatus::PendingReview,
        )
        .await;
        let original = runtime
            .service()
            .store()
            .get_task(&task_id)
            .await
            .unwrap()
            .unwrap();
        let original_spec = original
            .agent_specs
            .iter()
            .find(|spec| spec.run_id.as_deref() == Some(run_id.as_str()))
            .unwrap();
        let original_candidate = runtime
            .service()
            .store()
            .get_task_result_candidate(&candidate_id)
            .await
            .unwrap()
            .unwrap();
        for trigger in [
            TaskTriggerSpec::ScheduledAt {
                scheduled_at: 4_000_000_000,
                timezone: None,
                catch_up_policy: None,
            },
            TaskTriggerSpec::Interval {
                interval_seconds: 10,
                interval_anchor_at: Some(4_000_000_000),
                catch_up_policy: None,
            },
            TaskTriggerSpec::Cron {
                cron_expr: "0 7 * * *".into(),
                timezone: "UTC".into(),
                catch_up_policy: None,
            },
        ] {
            runtime
                .service()
                .update_task(
                    TaskMutationContext::default(),
                    TaskUpdateParams {
                        task_id: task_id.clone(),
                        trigger: Some(TaskTriggerInput {
                            spec: trigger.clone(),
                        }),
                        instructions: Some(vec![
                            "Inspect current state and report evidence.".into(),
                        ]),
                        output_instructions: Some("Return evidence.".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            runtime
                .service()
                .reschedule_task(
                    TaskMutationContext::default(),
                    TaskRescheduleParams {
                        task_id: task_id.clone(),
                        trigger: TaskTriggerInput {
                            spec: trigger.clone(),
                        },
                    },
                )
                .await
                .unwrap();
            let state = runtime
                .service()
                .store()
                .get_task(&task_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(state.triggers.last().unwrap().spec, trigger);
            assert_eq!(
                state
                    .agent_specs
                    .iter()
                    .find(|spec| spec.run_id.as_deref() == Some(run_id.as_str()))
                    .unwrap(),
                original_spec
            );
            assert!(
                state
                    .agent_specs
                    .iter()
                    .rev()
                    .find(|spec| spec.run_id.is_none())
                    .unwrap()
                    .review_policy
                    .as_ref()
                    .unwrap()
                    .is_enabled()
            );
            assert_eq!(
                runtime
                    .service()
                    .store()
                    .get_task_result_candidate(&candidate_id)
                    .await
                    .unwrap()
                    .unwrap(),
                original_candidate
            );
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[path = "tests_subscriptions.rs"]
mod subscriptions;

#[test]
fn linked_attachment_requires_an_immediate_agent_and_parent_cleanup() {
    let mut params = create_params(TaskTriggerSpec::Immediate);
    params.lifecycle_policy = Some(crate::default_lifecycle_policy_for_trigger(
        &params.trigger.spec,
        true,
    ));
    assert!(!crate::valid_linked_lifecycle(&params));
    params.executor_kind = TaskExecutorKind::Agent;
    assert!(crate::valid_linked_lifecycle(&params));
    params.lifecycle_policy.as_mut().unwrap().on_parent_cancel =
        pioneer_protocol::TaskParentTerminalAction::KeepRunning;
    assert!(!crate::valid_linked_lifecycle(&params));
    params.lifecycle_policy = Some(crate::default_lifecycle_policy_for_trigger(
        &params.trigger.spec,
        true,
    ));
    params.trigger.spec = TaskTriggerSpec::ScheduledAt {
        scheduled_at: 4_000_000_000,
        timezone: None,
        catch_up_policy: None,
    };
    assert!(!crate::valid_linked_lifecycle(&params));
    params.lifecycle_policy = Some(crate::default_lifecycle_policy_for_trigger(
        &params.trigger.spec,
        true,
    ));
    assert!(crate::valid_linked_lifecycle(&params));
}
