//! Exercise the real projection triggers, snapshot, fanout and live lease together.
use super::*;
use crate::message::tests::task_launch_continuity::historical_task_fixture;
use pioneer_crud::{CrudStore, push::Work};
use pioneer_entity::{
    cli_runtime_pending_request as request, task_execution_admission, turn, workflow_record,
};
use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};

const ORIGIN: &str = "https://push.example";
const TURN: &str = "continuity-parent";

pub(in crate::message) async fn bind_phone(db: &CrudStore, target: &str) {
    let origin = Some(ORIGIN);
    use pioneer_crud::push::{Change, Subject};
    use pioneer_protocol::{
        AuthSessionId, ClientInstallationDescriptor, ClientKind, DeviceId, GatewayId, PrincipalId,
        TokenFamilyId,
    };
    let conn = db.database_connection();
    let principal = pioneer_entity::gateway_principal::Entity::find_by_id(target.to_owned())
        .one(&conn)
        .await
        .unwrap()
        .unwrap();
    let now = chrono::Utc::now().fixed_offset();
    let (device, session) = pioneer_crud::insert_active_device_session(
        &conn,
        pioneer_crud::NewActiveDeviceSessionRow {
            gateway_id: GatewayId::new(principal.gateway_id.clone()).unwrap(),
            principal_id: PrincipalId::new(target.to_owned()).unwrap(),
            device_id: DeviceId::new("D00000000000000000401").unwrap(),
            session_id: AuthSessionId::new("S00000000000000000401").unwrap(),
            token_family_id: TokenFamilyId::new("F00000000000000000401").unwrap(),
            installation: ClientInstallationDescriptor {
                installation_id: "push-task".into(),
                display_name: "Phone".into(),
                client_kind: ClientKind::Mobile,
                platform: None,
                client_version: None,
            },
            activation_token_hash: [41; 32],
            activation_locator_hash: [42; 32],
            refresh_expires_at: now + chrono::Duration::days(1),
            now,
        },
    )
    .await
    .unwrap();
    let who = Subject {
        gateway: &principal.gateway_id,
        principal: target,
        device: &device.id,
        session: &session.id,
    };
    assert_eq!(
        db.push_transition(who, origin, Change::Bind("phone", 0, "key"))
            .await
            .unwrap()
            .revision,
        1
    );
}

// Drive the durable deadline without sleeping. An early wake must neither
// issue a lease nor move the deadline, even across worker passes.
pub(super) async fn initial_deadline(db: &CrudStore) -> i64 {
    let origin = Some(ORIGIN);
    let due = db
        .push_deadline(origin)
        .await
        .unwrap()
        .expect("queued push");
    // A session expiry or cleanup deadline is not a pending notification.
    assert!(due <= now_timestamp_secs() + 6);
    db.push_page(origin, due - 1).await.unwrap();
    assert!(db.push_claim(due - 1, false).await.unwrap().is_none());
    assert_eq!(db.push_deadline(origin).await.unwrap(), Some(due));
    due
}

// Each test binds before publication. Two passes expose duplicate events even
// when they occupy different pages. No HTTP, live phone or provider is needed.
async fn claim(processor: &MessageProcessor, principal: &str, kind: &str) -> String {
    let job = claim_for_thread(&processor.crud_store, principal, kind, "continuity-root").await;
    let body = processor
        .prepare_push_for_test(&job, ORIGIN)
        .await
        .expect("live and authorized");
    assert_eq!(body["type"], kind);
    assert_eq!(body["data"]["threadId"], "continuity-root");
    job.claim
}

async fn claim_for_thread(
    db: &CrudStore,
    principal: &str,
    kind: &str,
    thread: &str,
) -> pioneer_crud::push::Claim {
    let n = initial_deadline(db).await;
    if matches!(
        kind,
        "approval.requested" | "input.requested" | "task.review_requested"
    ) {
        assert!(n <= now_timestamp_secs(), "{kind} must be immediate");
    }
    db.push_page(Some(ORIGIN), n).await.unwrap();
    let job = db
        .push_claim(n, false)
        .await
        .unwrap()
        .expect("missing push");
    assert_eq!(job.subscription_id, "phone");
    let Work::Deliver {
        event_id,
        principal_id,
        task_id: None,
        run_id: None,
        ..
    } = &job.kind
    else {
        panic!("unexpected task receipt")
    };
    assert_eq!(principal_id, principal);
    let source = db
        .push_live_source(&job.claim, ORIGIN)
        .await
        .unwrap()
        .expect("source is not live");
    assert_eq!(source.source["type"], kind);
    assert_eq!(source.source["threadId"], thread);
    let actor = pioneer_entity::gateway_principal::Entity::find_by_id(principal.to_owned())
        .one(&db.database_connection())
        .await
        .unwrap()
        .unwrap();
    let who = |session| pioneer_crud::push::Subject {
        gateway: &actor.gateway_id,
        principal,
        device: "D00000000000000000401",
        session,
    };
    let session = "S00000000000000000401";
    let target = db
        .push_target(who(session), ORIGIN, "phone", event_id)
        .await
        .unwrap()
        .expect("live target");
    assert_eq!(target.source["type"], kind);
    assert_eq!(target.source["threadId"], thread);
    for (identity, subscription, event) in [
        ("wrong-session", "phone", event_id.as_str()),
        (session, "wrong-subscription", event_id.as_str()),
        (session, "phone", "wrong-event"),
    ] {
        assert!(
            db.push_target(who(identity), ORIGIN, subscription, event)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert!(
        db.push_live_source(&job.claim, "https://other.example")
            .await
            .unwrap()
            .is_none()
    );
    db.push_page(Some(ORIGIN), n).await.unwrap();
    assert!(db.push_claim(n, false).await.unwrap().is_none());
    job
}

pub(in crate::message) async fn assert_no_launch_push(db: &CrudStore) {
    // Look past even the longest grace period, including second rounding.
    let n = now_timestamp_secs() + 6;
    db.push_page(Some(ORIGIN), n).await.unwrap();
    assert!(db.push_claim(n, false).await.unwrap().is_none());
}

pub(in crate::message) async fn assert_composer_answer(
    processor: &MessageProcessor,
    principal: &str,
    thread: &str,
    launch: &str,
    occurrence: &str,
) {
    let db = &processor.crud_store;
    let job = claim_for_thread(db, principal, "turn.completed", thread).await;
    let message = processor
        .prepare_push_for_test(&job, ORIGIN)
        .await
        .expect("answer must pass sender authorization");
    assert_eq!(message["type"], "turn.completed");
    assert_eq!(message["data"]["threadId"], thread);
    assert_eq!(message["data"]["turnId"], occurrence);
    assert!(
        message["body"]
            .as_str()
            .unwrap()
            .contains("detached result")
    );
    assert!(message["data"].get("composerDeliveryId").is_none());
    assert!(message["data"].get("launchTurnId").is_none());
    let lease = job.claim;
    let live = db.push_live_source(&lease, ORIGIN).await.unwrap().unwrap();
    assert_eq!(live.source["launchTurnId"], launch);
    assert_eq!(live.source["turnId"], occurrence);
    assert!(live.source["composerDeliveryId"].is_string());
    // Losing the original user message invalidates the lease before handoff.
    let conn = db.database_connection();
    let mut row = turn::Entity::find_by_id(launch.to_owned())
        .one(&conn)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.message_deleted_at = Set(Some(chrono::Utc::now().fixed_offset()));
    row.update(&conn).await.unwrap();
    obsolete(db, &lease).await;
}

// The workflow adapter records the child as the origin even after Composer
// has finished. Use its real lineage and the same authorization as HTTP handoff.
pub(in crate::message) async fn assert_child_workflow(
    processor: &MessageProcessor,
    principal: &str,
    workspace: &str,
    thread: &str,
    occurrence: &str,
    child_thread: &str,
    child_turn: &str,
) {
    let db = &processor.crud_store;
    let conn = db.database_connection();
    for (status, expected) in [
        ("cancelled", None),
        ("blocked", None),
        ("succeeded", Some("workflow.completed")),
        ("failed", Some("workflow.failed")),
    ] {
        let id = format!("child-run-{status}");
        let run = workflow_record::ActiveModel {
            id: Set(id.clone()),
            workspace_id: Set(workspace.to_owned()),
            thread_id: Set(thread.to_owned()),
            principal_id: Set(principal.to_owned()),
            kind: Set("run".into()),
            workflow_id: Set("child-flow".into()),
            version: Set(1),
            active: Set(false),
            pending_card: Set(false),
            body: Set(json!({"title":"Flow","origin":{"thread":child_thread,"turn":child_turn},"status":status}).to_string()),
            ..Default::default()
        }.insert(&conn).await.unwrap();
        let mut journal = run.into_active_model();
        journal.id = Set(format!("child-outcome-{status}"));
        journal.kind = Set("event".into());
        journal.workflow_id = Set(id.clone());
        journal.body = Set(
            json!({"outcome":{"runId":id,"workflowId":"child-flow","status":status}}).to_string(),
        );
        journal.insert(&conn).await.unwrap();
        let Some(kind) = expected else {
            assert_no_launch_push(db).await;
            continue;
        };
        let job = claim_for_thread(db, principal, kind, thread).await;
        let message = processor.prepare_push_for_test(&job, ORIGIN).await.unwrap();
        assert_eq!(message["data"]["threadId"], thread);
        assert_eq!(message["data"]["turnId"], occurrence);
        assert_eq!(message["data"]["runId"], id);
        assert_eq!(message["data"]["workflowId"], "child-flow");
        assert!(!message.to_string().contains(child_thread));
        assert!(!message.to_string().contains(child_turn));
        workflow_record::Entity::delete_by_id(id)
            .exec(&conn)
            .await
            .unwrap();
        obsolete(db, &job.claim).await;
    }
}

async fn obsolete(db: &CrudStore, lease: &str) {
    assert!(db.push_live_source(lease, ORIGIN).await.unwrap().is_none());
    assert!(
        db.push_finish(lease, now_timestamp_secs(), 0, "obsolete")
            .await
            .unwrap()
    );
}

// Move past the coalescing deadline without sleeping. A retry must keep
// the command ID, expiration, subscription and exact target set.
async fn expect_dismiss(processor: &MessageProcessor, ids: &[String]) {
    let db = &processor.crud_store;
    let n = now_timestamp_secs() + 4;
    assert!(
        db.push_deadline(Some(ORIGIN))
            .await
            .unwrap()
            .is_some_and(|due| due <= n)
    );
    db.push_page(Some(ORIGIN), n).await.unwrap();
    let job = db
        .push_claim(n, false)
        .await
        .unwrap()
        .expect("dismiss command");
    let body = processor.prepare_push_for_test(&job, ORIGIN).await.unwrap();
    let Work::Deliver { event_id, .. } = &job.kind else {
        panic!("expected delivery")
    };
    assert_eq!(
        body,
        json!({
            "subscriptionId":"phone", "eventId":event_id, "expiresAt":job.expires_at,
            "type":"notification.dismiss", "data":{"eventIds":ids}
        })
    );
    assert!(!ids.contains(event_id));
    assert!(
        processor
            .prepare_push_for_test(&job, "https://wrong.example")
            .await
            .is_none()
    );
    assert!(db.push_finish(&job.claim, n, n + 1, "retry").await.unwrap());
    db.push_page(Some(ORIGIN), n + 1).await.unwrap();
    let retry = db.push_claim(n + 1, false).await.unwrap().unwrap();
    assert_eq!(
        processor
            .prepare_push_for_test(&retry, ORIGIN)
            .await
            .unwrap(),
        body
    );
    assert!(
        db.push_finish(&retry.claim, n + 1, 0, "accepted")
            .await
            .unwrap()
    );
    assert!(db.push_claim(n + 1, false).await.unwrap().is_none());
}

async fn bind_owner(db: &CrudStore, task: &str) -> task_execution_admission::Model {
    let a = task_execution_admission::Entity::find_by_id(task.to_owned())
        .one(&db.database_connection())
        .await
        .unwrap()
        .unwrap();
    bind_phone(db, &a.initiating_principal_id).await;
    a
}

#[pioneer_postgres_test::postgres_test]
async fn push_notification_turn_replay_and_obsolete_status() {
    for status in ["completed", "failed"] {
        let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
        let db = &f.processor.crud_store;
        let a = bind_owner(db, &f.run.task_id).await;
        let conn = db.database_connection();
        let mut row = turn::Entity::find_by_id(TURN.to_owned())
            .one(&conn)
            .await
            .unwrap()
            .unwrap();
        for state in ["interrupted", status, "in_progress", status] {
            let mut update = row.into_active_model();
            update.status = Set(state.to_owned());
            update.send_mode = Set(Some("agent".to_owned()));
            if state == status {
                // A malformed presentation snapshot must not hide the terminal event.
                update.mentions_json = Set(json!("broken").to_string());
            }
            row = update.update(&conn).await.unwrap();
        }
        let key = claim(
            &f.processor,
            &a.initiating_principal_id,
            &format!("turn.{status}"),
        )
        .await;
        let mut update = row.into_active_model();
        update.status = Set("in_progress".into());
        update.update(&conn).await.unwrap();
        obsolete(db, &key).await;
    }
}

#[pioneer_postgres_test::postgres_test]
async fn push_answer_viewed_before_deadline_never_reaches_phone() {
    let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
    let db = &f.processor.crud_store;
    let a = bind_owner(db, &f.run.task_id).await;
    let conn = db.database_connection();
    let item_id = pioneer_protocol::task_delivery_result_item_id(TURN);
    db.materialize_item_completed(
        pioneer_protocol::ItemCompletedNotification {
            workspace_id: a.workspace_id.clone(),
            thread_id: a.root_thread_id.clone(),
            turn_id: TURN.into(),
            item: pioneer_protocol::TurnItem::AgentMessage {
                id: item_id.clone(),
                text: "Already visible on desktop".into(),
                phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
                markdown: None,
                markdown_version: None,
            },
        },
        now_timestamp_secs(),
    )
    .await
    .unwrap();
    let mut row = turn::Entity::find_by_id(TURN.to_owned())
        .one(&conn)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.send_mode = Set(Some("agent".into()));
    row.status = Set("completed".into());
    let published = now_timestamp_secs();
    row.update(&conn).await.unwrap();
    let worker = db.with_maintenance_access();
    let due = initial_deadline(&worker).await;
    assert!((published + 3..=now_timestamp_secs() + 4).contains(&due));

    // The read belongs to the principal, not to the phone's session.
    let block = pioneer_entity::thread_timeline_block::Entity::find_by_id(
        pioneer_crud::assistant_block_id(TURN, &item_id),
    )
    .one(&conn)
    .await
    .unwrap()
    .unwrap();
    db.mark_thread_read(pioneer_crud::MarkThreadReadRequest {
        workspace_id: a.workspace_id,
        thread_id: a.root_thread_id,
        principal_id: pioneer_protocol::PrincipalId::new(a.initiating_principal_id).unwrap(),
        through_turn_id: TURN.into(),
        through_block: Some(pioneer_protocol::ThreadReadPosition {
            block_id: block.block_id,
            sort_key: block.sort_key,
        }),
        read_at_unix: now_timestamp_secs(),
    })
    .await
    .unwrap();

    worker.push_page(Some(ORIGIN), due).await.unwrap();
    let job = worker.push_claim(due, false).await.unwrap().unwrap();
    assert!(
        f.processor
            .prepare_push_for_test(&job, ORIGIN)
            .await
            .is_none()
    );
    obsolete(&worker, &job.claim).await;
    // A push that never left Gateway needs neither a retry nor a dismiss.
    worker.push_page(Some(ORIGIN), due + 5).await.unwrap();
    assert!(worker.push_claim(due + 5, false).await.unwrap().is_none());
}

#[pioneer_postgres_test::postgres_test]
async fn push_notification_mention_is_personal_and_disappears_on_edit() {
    let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
    let db = &f.processor.crud_store;
    let a = bind_owner(db, &f.run.task_id).await;
    let conn = db.database_connection();
    let mut row = turn::Entity::find_by_id(TURN.to_owned())
        .one(&conn)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    let mention = json!({"nickname":"alice","principal_id":a.initiating_principal_id});
    row.mentions_json = Set(json!([mention]).to_string());
    let mut row = row.update(&conn).await.unwrap().into_active_model();
    assert_no_launch_push(db).await;
    row.initiated_by_actor_id = Set(Some("P00000000000000000402".into()));
    // The previous value may be a JSON object. It neither emits a mention
    // nor counts as a previous mention once the list is repaired.
    row.mentions_json = Set(mention.to_string());
    let mut row = row.update(&conn).await.unwrap().into_active_model();
    assert_no_launch_push(db).await;
    row.mentions_json = Set(json!([mention, mention]).to_string());
    let mut row = row.update(&conn).await.unwrap().into_active_model();
    let key = claim(
        &f.processor,
        &a.initiating_principal_id,
        "message.mentioned",
    )
    .await;
    row.mentions_json = Set("[]".into());
    row.update(&conn).await.unwrap();
    obsolete(db, &key).await;
}

#[pioneer_postgres_test::postgres_test]
async fn push_read_receipt_dismisses_only_the_bound_phones_mention() {
    use crate::message::tests::{semantic_block_sort_key, synthetic_user_timeline_block};

    let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
    let db = &f.processor.crud_store;
    let a = bind_owner(db, &f.run.task_id).await;
    let conn = db.database_connection();
    let actor =
        pioneer_entity::gateway_principal::Entity::find_by_id(a.initiating_principal_id.clone())
            .one(&conn)
            .await
            .unwrap()
            .unwrap();
    let mut row = turn::Entity::find_by_id(TURN.to_owned())
        .one(&conn)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.initiated_by_actor_id = Set(Some("P00000000000000000402".into()));
    row.mentions_json =
        Set(json!([{"nickname":"alice","principal_id":a.initiating_principal_id}]).to_string());
    let row = row.update(&conn).await.unwrap();
    // The historical fixture starts the parent turn with empty input, so it
    // has no user message for the read cursor to target.
    let sort_key = semantic_block_sort_key(row.created_at.timestamp_millis(), TURN, 0, "user");
    synthetic_user_timeline_block(
        &a.workspace_id,
        &a.root_thread_id,
        TURN,
        sort_key.clone(),
        row.created_at,
    )
    .insert(&conn)
    .await
    .unwrap();
    let job = claim_for_thread(
        db,
        &a.initiating_principal_id,
        "message.mentioned",
        &a.root_thread_id,
    )
    .await;
    let Work::Deliver { event_id, .. } = job.kind else {
        panic!("expected delivery")
    };
    assert!(
        db.push_finish(&job.claim, now_timestamp_secs(), 0, "accepted")
            .await
            .unwrap()
    );
    let who = |session| pioneer_crud::push::Subject {
        gateway: &actor.gateway_id,
        principal: &a.initiating_principal_id,
        device: "D00000000000000000401",
        session,
    };
    let session = "S00000000000000000401";
    let ids = vec![event_id.clone(), uuid::Uuid::new_v4().to_string()];
    assert!(
        db.reconcile_push(who(session), ORIGIN, "phone", &ids)
            .await
            .unwrap()
            .is_empty()
    );
    let read = pioneer_crud::MarkThreadReadRequest {
        workspace_id: a.workspace_id.clone(),
        thread_id: a.root_thread_id.clone(),
        principal_id: pioneer_protocol::PrincipalId::new(a.initiating_principal_id.clone())
            .unwrap(),
        through_turn_id: TURN.into(),
        through_block: None,
        read_at_unix: now_timestamp_secs(),
    };
    let receipt = db.mark_thread_read(read.clone()).await.unwrap();
    assert_eq!(receipt.cursor.sort_key, sort_key);
    assert!(
        db.reconcile_push(who("wrong-session"), ORIGIN, "phone", &ids)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        db.reconcile_push(who(session), ORIGIN, "other", &ids)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.reconcile_push(who(session), ORIGIN, "phone", &ids)
            .await
            .unwrap(),
        vec![event_id.clone()]
    );
    expect_dismiss(&f.processor, std::slice::from_ref(&event_id)).await;
    db.mark_thread_read(read).await.unwrap();
    let later = now_timestamp_secs() + 12;
    db.push_page(Some(ORIGIN), later).await.unwrap();
    assert!(db.push_claim(later, false).await.unwrap().is_none());
    assert_eq!(
        db.reconcile_push(who(session), ORIGIN, "phone", &ids)
            .await
            .unwrap(),
        vec![event_id]
    );
}

#[pioneer_postgres_test::postgres_test]
async fn push_notification_request_needs_authority_and_is_revoked_on_answer() {
    let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
    let db = &f.processor.crud_store;
    let a = bind_owner(db, &f.run.task_id).await;
    let conn = db.database_connection();
    let context = f
        .processor
        .load_turn_execution_authorization_context(TURN)
        .await
        .unwrap();
    let fingerprint = context.authorization_fingerprint().unwrap();
    for (kind, event) in [
        ("native_permission", "approval.requested"),
        ("command_approval", "approval.requested"),
        ("file_change_approval", "approval.requested"),
        ("permission_approval", "approval.requested"),
        ("user_input", "input.requested"),
        ("workflow_questionnaire", "input.requested"),
        ("workflow_message", "input.requested"),
    ] {
        let now = chrono::Utc::now().fixed_offset();
        let runtime_kind = match kind {
            "native_permission" => "native",
            "workflow_message" | "workflow_questionnaire" => "workflow",
            _ => "codex",
        };
        let row = request::ActiveModel {
            request_id: Set(format!("request-{kind}")),
            runtime_id: Set(if kind.starts_with("workflow") {
                "__workflow__".into()
            } else if kind == "native_permission" {
                pioneer_protocol::constants::runtime_ids::NATIVE_PERMISSION.into()
            } else {
                "runtime".into()
            }),
            workspace_id: Set(a.workspace_id.clone()),
            thread_id: Set(a.root_thread_id.clone()),
            turn_id: Set(Some(TURN.into())),
            request_kind: Set(kind.into()),
            runtime_kind: Set(runtime_kind.into()),
            status: Set("pending".into()),
            created_at: Set(now),
            updated_at: Set(now),
            payload_json: Set(json!({"message":"Only while pending"})),
            response_contains_secret: Set(false),
            delivery_attempts: Set(0),
            ..Default::default()
        }
        .insert(&conn)
        .await
        .unwrap();
        let n = now_timestamp_secs() + 1;
        db.push_page(Some(ORIGIN), n).await.unwrap();
        assert!(db.push_claim(n, false).await.unwrap().is_none());
        let mut row = row.into_active_model();
        row.initiating_principal_id = Set(Some(a.initiating_principal_id.clone()));
        row.initiating_session_id = Set(Some(context.initiating_session_id().to_string()));
        row.initiating_session_generation = Set(Some(0));
        row.authorization_context_fingerprint = Set(Some(fingerprint.clone()));
        let mut row = row.update(&conn).await.unwrap().into_active_model();
        row.status = Set("pending".into());
        let mut row = row.update(&conn).await.unwrap().into_active_model();
        let job = claim_for_thread(db, &a.initiating_principal_id, event, &a.root_thread_id).await;
        let live = db
            .push_live_source(&job.claim, ORIGIN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live.details["kind"], kind);
        assert_eq!(live.details["runtimeKind"], runtime_kind);
        let prepared = f.processor.prepare_push_for_test(&job, ORIGIN).await;
        if runtime_kind == "codex" {
            // The native fixture has no grant for the synthetic CLI instance.
            assert!(prepared.is_none());
        } else {
            let body = prepared.expect("valid native or workflow request");
            assert_eq!(body["type"], event);
            assert_eq!(body["body"], "Only while pending");
            assert_eq!(body["data"]["requestId"], format!("request-{kind}"));
            assert!(!body.to_string().contains(fingerprint.as_str()));
        }
        let key = job.claim;
        row.status = Set("answered".into());
        row.resolved_at = Set(Some(now));
        row.update(&conn).await.unwrap();
        let Work::Deliver { event_id, .. } = &job.kind else {
            panic!("expected delivery")
        };
        let actor = pioneer_entity::gateway_principal::Entity::find_by_id(
            a.initiating_principal_id.clone(),
        )
        .one(&conn)
        .await
        .unwrap()
        .unwrap();
        let target = db
            .push_target(
                pioneer_crud::push::Subject {
                    gateway: &actor.gateway_id,
                    principal: &a.initiating_principal_id,
                    device: "D00000000000000000401",
                    session: "S00000000000000000401",
                },
                ORIGIN,
                "phone",
                event_id,
            )
            .await
            .unwrap()
            .expect("answered request still opens the thread");
        assert_eq!(target.details["pending"], false);
        assert!(db.push_live_source(&key, ORIGIN).await.unwrap().is_none());
        assert!(
            !db.push_finish(&key, now_timestamp_secs(), 0, "accepted")
                .await
                .unwrap()
        );
        expect_dismiss(&f.processor, std::slice::from_ref(event_id)).await;
    }
}

#[pioneer_postgres_test::postgres_test]
async fn push_notification_workflow_is_scoped_to_exact_terminal_run() {
    let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
    let db = &f.processor.crud_store;
    let a = bind_owner(db, &f.run.task_id).await;
    let conn = db.database_connection();
    for (status, event) in [
        ("succeeded", "workflow.completed"),
        ("failed", "workflow.failed"),
        ("timed_out", "workflow.failed"),
        ("tripwire", "workflow.failed"),
    ] {
        let id = format!("run-{status}");
        let run=workflow_record::ActiveModel{
            id:Set(id.clone()),workspace_id:Set(a.workspace_id.clone()),thread_id:Set(a.root_thread_id.clone()),
            principal_id:Set(a.initiating_principal_id.clone()),kind:Set("run".into()),workflow_id:Set("wf".into()),
            version:Set(1),active:Set(false),pending_card:Set(false),
            body:Set(json!({"title":"Flow","origin":{"thread":a.root_thread_id,"turn":TURN},"status":status}).to_string()),
            ..Default::default()
        }.insert(&conn).await.unwrap();
        for i in 0..2 {
            let mut journal = run.clone().into_active_model();
            journal.id = Set(format!("event-{status}-{i}"));
            journal.kind = Set("event".into());
            journal.workflow_id = Set(id.clone());
            journal.version = Set(i + 1);
            journal.body =
                Set(json!({"outcome":{"runId":id,"workflowId":"wf","status":status}}).to_string());
            journal.insert(&conn).await.unwrap();
        }
        let key = claim(&f.processor, &a.initiating_principal_id, event).await;
        workflow_record::Entity::delete_by_id(id)
            .exec(&conn)
            .await
            .unwrap();
        obsolete(db, &key).await;
    }
}

#[pioneer_postgres_test::postgres_test]
async fn push_notification_review_uses_admission_round_and_human_policy() {
    use pioneer_entity::{task_agent_spec, task_result_candidate};
    use pioneer_protocol::{
        TaskAgentReviewMode, TaskAgentReviewPolicy, TaskEventPayload, TaskResultCandidate,
        TaskResultCandidateStatus, TaskResultReviewResolutionStrategy,
    };
    use sea_orm::{ColumnTrait, QueryFilter};
    let f = historical_task_fixture(TaskDeliveryMode::UserNotification).await;
    let db = &f.processor.crud_store;
    let a = bind_owner(db, &f.run.task_id).await;
    let conn = db.database_connection();
    let now = now_timestamp_secs();
    let set_policy = |policy: TaskAgentReviewPolicy| {
        task_agent_spec::Entity::update_many()
            .filter(task_agent_spec::Column::TaskId.eq(a.task_id.clone()))
            .set(task_agent_spec::ActiveModel {
                review_policy_json: Set(Some(json!(policy))),
                ..Default::default()
            })
    };
    let mut policy = TaskAgentReviewPolicy::parent_agent_default(1);
    set_policy(policy.clone()).exec(&conn).await.unwrap();
    assert!(!db.push_user_review(&a.task_id, &f.run.id).await.unwrap());
    policy.mode = TaskAgentReviewMode::UserApproval;
    policy.resolution_strategy = TaskResultReviewResolutionStrategy::UserFinal;
    set_policy(policy).exec(&conn).await.unwrap();
    assert!(db.push_user_review(&a.task_id, &f.run.id).await.unwrap());
    let candidate = TaskResultCandidate {
        id: "candidate-push".into(),
        task_id: a.task_id.clone(),
        run_id: f.run.id.clone(),
        task_run_turn_id: "review-turn".into(),
        thread_id: a.root_thread_id.clone(),
        turn_id: TURN.into(),
        round: 0,
        status: TaskResultCandidateStatus::PendingReview,
        result: None,
        extraction_error: None,
        summary: Some("Review this".into()),
        diagnostics: vec![],
        final_review_event_id: None,
        created_at: now,
        updated_at: now,
        resolved_at: None,
    };
    let enter = TaskEventPayload::TaskRunEnteredReview {
        task_id: a.task_id.clone(),
        run_id: f.run.id.clone(),
        candidate_id: candidate.id.clone(),
        entered_at: now,
    };
    db.append_task_events(
        vec![
            TaskEventPayload::TaskResultCandidateCreated { candidate },
            enter.clone(),
        ],
        now,
    )
    .await
    .unwrap();
    db.append_task_event(enter, now).await.unwrap();
    let mut job = claim_for_thread(
        db,
        &a.initiating_principal_id,
        "task.review_requested",
        &a.root_thread_id,
    )
    .await;
    let body = f
        .processor
        .prepare_push_for_test(&job, ORIGIN)
        .await
        .expect("the admitted user can review a thread-owned task");
    assert_eq!(body["type"], "task.review_requested");
    assert_eq!(body["data"]["threadId"], a.root_thread_id);
    assert_eq!(body["data"]["candidateId"], "candidate-push");
    assert_eq!(body["body"], "Review this");
    // Thread access alone does not make another principal the recipient.
    let Work::Deliver { principal_id, .. } = &mut job.kind else {
        panic!("expected delivery")
    };
    *principal_id = "P00000000000000000402".into();
    assert!(
        f.processor
            .prepare_push_for_test(&job, ORIGIN)
            .await
            .is_none()
    );
    let key = job.claim;
    let mut row = task_result_candidate::Entity::find_by_id("candidate-push".to_owned())
        .one(&conn)
        .await
        .unwrap()
        .unwrap()
        .into_active_model();
    row.status = Set("extraction_failed".into());
    let mut row = row.update(&conn).await.unwrap().into_active_model();
    let live = db.push_live_source(&key, ORIGIN).await.unwrap().unwrap();
    assert_eq!(live.details["candidateId"], "candidate-push");
    assert!(live.details.get("message").is_none());
    row.status = Set("rejected".into());
    row.resolved_at = Set(Some(chrono::Utc::now().fixed_offset()));
    row.update(&conn).await.unwrap();
    assert!(db.push_live_source(&key, ORIGIN).await.unwrap().is_none());
    assert!(
        !db.push_finish(&key, now_timestamp_secs(), 0, "accepted")
            .await
            .unwrap()
    );
    let Work::Deliver { event_id, .. } = job.kind else {
        panic!("expected delivery")
    };
    expect_dismiss(&f.processor, &[event_id]).await;
}
