//! Inline native credentials and permission decisions. Provider-specific free-form
//! interviews keep their own answer format and dialog.
use super::*;
use gpui_kit::component::questionnaire::*;
use pioneer_client::cli_runtime::approvals::{PendingRequestOrigin, save_secrets};

use serde_json::{Value, json};

// Only workflow questionnaire values survive navigation. Editors, observers,
// native permissions and credential requests remain owned by the mounted view.
struct SavedForm {
    client: std::sync::Weak<ClientCore>,
    auth: (u64, Option<u64>),
    current: Option<String>,
    fields: std::collections::BTreeMap<String, (Value, QuestionnaireAnswer, Option<String>)>,
}
type FormKey = (WindowId, String, String, String, String);
struct WindowForms {
    drafts: std::collections::HashMap<FormKey, SavedForm>,
    _closed: Subscription,
}
impl Global for WindowForms {}

fn form_key(window: &Window, thread: &str, request: &PendingRequest) -> Option<FormKey> {
    Some((
        window.window_handle().window_id(),
        request.workspace_id.clone(),
        thread.to_owned(),
        request.request_id.clone(),
        request.workflow_form()?["runId"].as_str()?.to_owned(),
    ))
}

#[derive(Default)]
pub(super) struct WorkflowDrafts {
    current: Option<String>,
    fields: std::collections::BTreeMap<String, ApprovalForm>,
}
impl WorkflowDrafts {
    fn select(
        &mut self,
        request: &PendingRequest,
        generation: u64,
        question: &Value,
        window: &mut Window,
        cx: &mut Context<PendingRequestView>,
    ) -> Option<&mut ApprovalForm> {
        let id = question["id"].as_str()?;
        self.current = Some(id.to_owned());
        Some(
            self.fields.entry(id.to_owned()).or_insert_with(|| {
                ApprovalForm::new(request, generation, Some(question), window, cx)
            }),
        )
    }
}

fn workflow_item(
    q: &Value,
    area: &mut Option<Entity<TextareaState>>,
    window: &mut Window,
    cx: &mut Context<PendingRequestView>,
) -> QuestionnaireItemDefinition {
    let question = q["question"].as_str().unwrap_or_default().to_owned();
    let mut item = QuestionnaireItemDefinition::new(
        q["id"].as_str().unwrap_or_default().to_owned(),
        question.clone(),
    );
    let mut description = q["description"].as_str().unwrap_or_default().to_owned();
    if let Some(action) = q.get("action") {
        if !description.is_empty() {
            description.push('\n');
        }
        description.push_str(action["toolId"].as_str().unwrap_or_default());
        description.push('\n');
        if action["toolId"] == "apply_patch"
            && let Some(patch) = action["arguments"]["patch"].as_str()
        {
            description.push_str(patch);
        } else {
            description
                .push_str(&serde_json::to_string_pretty(&action["arguments"]).unwrap_or_default());
        }
    }
    if !description.is_empty() {
        item = item.with_description(description);
    }
    match q["control"].as_str() {
        Some("textarea") => {
            *area = Some(cx.new(|cx| TextareaState::new(window, cx).auto_grow(4, 10)))
        }
        Some("approval") => {
            for (index, label) in [t!("approval.allow_once"), t!("approval.deny")]
                .iter()
                .enumerate()
            {
                item = item.with_choice(QuestionnaireChoiceDefinition::new(
                    index.to_string(),
                    label.to_string(),
                ));
            }
        }
        Some("select") => {
            for (index, option) in q["options"].as_array().into_iter().flatten().enumerate() {
                item = item.with_choice(QuestionnaireChoiceDefinition::new(
                    index.to_string(),
                    option["label"].as_str().unwrap_or_default().to_owned(),
                ));
            }
        }
        _ => {
            let field = cx.new(|cx| InputState::new(window, cx));
            item = item.with_input(QuestionnaireInputDefinition::new(field, question));
        }
    }
    item
}

const DECISION: &str = "decision";

pub(super) fn uses_questionnaire(request: &PendingRequest) -> bool {
    (request.workflow_form().is_some() && request.workflow_message().is_none())
        || matches!(request.origin, PendingRequestOrigin::NativePermissionGate)
        || matches!(
            request.kind,
            PendingRequestKind::CommandApproval
                | PendingRequestKind::FileChangeApproval
                | PendingRequestKind::PermissionApproval
        )
}

pub(super) struct ApprovalForm {
    generation: u64,
    state: Entity<QuestionnaireState>,
    choices: Vec<PendingRequestResolution>,
    textarea: Option<Entity<TextareaState>>,
    _textarea_changes: Option<Subscription>,
    _observe: Subscription,
    _events: Subscription,
    failure: Option<u64>,
}

fn choice_label(kind: PendingRequestActionKind) -> String {
    use PendingRequestActionKind::*;
    match kind {
        Allow => t!("approval.allow_once"),
        AllowForTurn => t!("approval.allow_turn"),
        AllowForSession => t!("approval.allow_session"),
        Deny => t!("approval.deny"),
        CancelTurn => t!("approval.cancel_turn"),
        Answer => unreachable!("free-form answers are not permission decisions"),
    }
    .to_string()
}

fn permission_item(
    p: PendingRequestPresentation,
    choices: &mut Vec<PendingRequestResolution>,
) -> QuestionnaireItemDefinition {
    let title = if p.title.ends_with(['?', '？']) {
        p.title
    } else {
        t!("approval.permission", action = p.title).to_string()
    };
    let mut item = QuestionnaireItemDefinition::new(DECISION, title).with_required(true);
    let description = p
        .message
        .into_iter()
        .chain(
            p.details
                .into_iter()
                .map(|d| format!("{}: {}", d.label, d.value)),
        )
        .collect::<Vec<_>>()
        .join("\n");
    if !description.is_empty() {
        item = item.with_description(description);
    }
    for action in p.actions.into_iter().rev() {
        if let Some(resolution) = action.resolution {
            item = item.with_choice(QuestionnaireChoiceDefinition::new(
                choices.len().to_string(),
                choice_label(action.kind),
            ));
            choices.push(resolution);
        }
    }
    item
}

impl ApprovalForm {
    pub(super) fn matches(&self, input: Option<&ApprovalActionPublication>) -> bool {
        input.is_some_and(|p| {
            p.request.is_some() && p.can_respond && p.request_generation == Some(self.generation)
        })
    }

    fn new(
        request: &PendingRequest,
        generation: u64,
        workflow: Option<&Value>,
        window: &mut Window,
        cx: &mut Context<PendingRequestView>,
    ) -> Self {
        let p = present_pending_request(request);
        let secrets = workflow.is_none() && request.kind == PendingRequestKind::UserInput;
        let mut choices = Vec::new();
        let mut textarea = None;
        let items = if let Some(q) = workflow {
            vec![workflow_item(q, &mut textarea, window, cx)]
        } else if secrets {
            p.user_input_questions
                .into_iter()
                .map(|q| {
                    let input = cx.new(|cx| {
                        InputState::new(window, cx)
                            .masked(true)
                            .placeholder(t!("approval.placeholder").to_string())
                    });
                    let mut item = QuestionnaireItemDefinition::new(q.id, q.question.clone())
                        .with_required(true)
                        .with_input(QuestionnaireInputDefinition::new(input, q.question));
                    if let Some(description) = q.description {
                        item = item.with_description(description);
                    }
                    item
                })
                .collect()
        } else {
            vec![permission_item(p, &mut choices)]
        };
        let state = cx.new(|cx| {
            QuestionnaireState::new(items, cx)
                .expect("unique validated secret names or indexed permission choices")
        });
        let observe = cx.observe(&state, |_, _, cx| cx.notify());
        let textarea_changes = textarea.as_ref().map(|area| {
            let state = state.clone();
            cx.subscribe(
                area,
                move |_, _, event: &gpui_kit::component::input::InputEvent, cx| {
                    if matches!(event, gpui_kit::component::input::InputEvent::Change) {
                        state.update(cx, |s, cx| {
                            if let Some(id) = s.current_item().cloned() {
                                let _ = s.clear_external_error(&id, cx);
                            }
                        });
                    }
                },
            )
        });
        let is_workflow = workflow.is_some();
        let events = cx.subscribe(
            &state,
            move |view, state, event: &QuestionnaireEvent, cx| {
                if !is_workflow && !view.form_active(generation) {
                    return;
                }
                match event {
                    QuestionnaireEvent::AnswerChanged(change) => {
                        if state
                            .read(cx)
                            .error(change.item())
                            .is_some_and(|e| e.message().is_some())
                        {
                            state.update(cx, |s, cx| {
                                let _ = s.clear_external_error(change.item(), cx);
                            });
                        }
                    }
                    // GPUI Kit also emits Submit when a radio is clicked. Only the
                    // explicit submit button below can authorize a permission.
                    QuestionnaireEvent::Submit(submission) if secrets => {
                        let fields = submission
                            .items()
                            .iter()
                            .map(|i| {
                                Some((i.name().to_string(), i.answer().freeform()?.to_string()))
                            })
                            .collect::<Option<std::collections::BTreeMap<_, _>>>();
                        if let Some(fields) = fields {
                            view.respond_resolution(save_secrets(fields), cx);
                        }
                    }
                    _ => {}
                }
            },
        );
        Self {
            generation,
            state,
            choices,
            textarea,
            _textarea_changes: textarea_changes,
            _observe: observe,
            _events: events,
            failure: None,
        }
    }
}

impl PendingRequestView {
    pub(crate) fn save_workflow_draft(&self, window: &Window, cx: &mut App) {
        if self.workflow.fields.is_empty() {
            return;
        }
        let input = self.binding.input.borrow();
        let Some(request) = input
            .as_ref()
            .filter(|p| p.can_respond)
            .and_then(|p| p.request.as_ref())
        else {
            return;
        };
        let Some(key) = form_key(window, &self.thread_id, request) else {
            return;
        };
        let Some(questions) = request
            .workflow_form()
            .and_then(|f| f["questions"].as_array())
        else {
            return;
        };
        let fields = self
            .workflow
            .fields
            .iter()
            .filter_map(|(id, field)| {
                let question = questions.iter().find(|q| q["id"] == id.as_str())?;
                let answer = field.state.read(cx).answer(id)?;
                let text = field
                    .textarea
                    .as_ref()
                    .map(|area| area.read(cx).value().to_string());
                Some((id.clone(), (question.clone(), answer, text)))
            })
            .collect();
        if !cx.has_global::<WindowForms>() {
            let closed = cx.on_window_closed(|cx, id| {
                cx.update_global::<WindowForms, _>(|store, _| {
                    store.drafts.retain(|key, _| key.0 != id);
                });
            });
            cx.set_global(WindowForms {
                drafts: Default::default(),
                _closed: closed,
            });
        }
        let saved = SavedForm {
            client: Arc::downgrade(&self.client),
            auth: self.client.current_auth_ticket(),
            current: self.workflow.current.clone(),
            fields,
        };
        let pending = self.client.pending_request_snapshot();
        cx.update_global::<WindowForms, _>(|store, _| {
            store.drafts.retain(|k, old| {
                k.0 != key.0
                    || (old.client.ptr_eq(&saved.client)
                        && old.auth == saved.auth
                        && pending
                            .iter()
                            .any(|r| r.workspace_id == k.1 && r.request_id == k.3))
            });
            store.drafts.insert(key, saved);
        });
    }

    fn restore_workflow_draft(
        &mut self,
        request: &PendingRequest,
        questions: &[Value],
        generation: u64,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.workflow.fields.is_empty() || !cx.has_global::<WindowForms>() {
            return;
        }
        let Some(key) = form_key(window, &self.thread_id, request) else {
            return;
        };
        let Some(saved) = cx.update_global::<WindowForms, _>(|store, _| store.drafts.remove(&key))
        else {
            return;
        };
        if !saved.client.ptr_eq(&Arc::downgrade(&self.client))
            || saved.auth != self.client.current_auth_ticket()
        {
            return;
        }
        for (id, (question, answer, text)) in saved.fields {
            if !questions.contains(&question) {
                continue;
            }
            let form = ApprovalForm::new(request, generation, Some(&question), window, cx);
            if let (Some(area), Some(text)) = (&form.textarea, text) {
                area.update(cx, |s, cx| s.set_value(text, window, cx));
            } else {
                form.state.update(cx, |state, cx| {
                    let _ = state.set_answer(&id, answer, window, cx);
                });
            }
            self.workflow.fields.insert(id, form);
        }
        self.workflow.current = saved.current;
    }

    fn form_active(&self, generation: u64) -> bool {
        self.binding.input.borrow().as_ref().is_some_and(|p| {
            p.can_respond
                && p.request_generation == Some(generation)
                && matches!(
                    p.state,
                    ApprovalActionState::Idle | ApprovalActionState::Failed { .. }
                )
        })
    }

    fn send_workflow_answer(
        &self,
        generation: u64,
        id: &str,
        decline: bool,
        cx: &mut Context<Self>,
    ) {
        if !self.form_active(generation) || self.workflow.current.as_deref() != Some(id) {
            return;
        }
        let input = self.binding.input.borrow().clone();
        let Some(q) = input
            .as_ref()
            .and_then(|p| p.request.as_ref())
            .and_then(PendingRequest::workflow_form)
            .and_then(|f| f["questions"].as_array())
            .and_then(|qs| qs.iter().find(|q| q["id"] == id))
        else {
            return;
        };
        let Some(field) = self.workflow.fields.get(id) else {
            return;
        };
        let state = field.state.read(cx);
        let mut response = if decline {
            json!({"decision":"decline"})
        } else if matches!(q["control"].as_str(), Some("select" | "approval")) {
            let Some(index) = state
                .answer(id)
                .and_then(|a| a.choices().first()?.parse::<usize>().ok())
            else {
                field.state.update(cx, |s, cx| {
                    let _ = s.set_external_error(id, t!("approval.select").to_string(), cx);
                });
                return;
            };
            if q["control"] == "approval" {
                if index == 0 {
                    json!({"decision":"approve","actionHash":q["actionHash"]})
                } else {
                    json!({"decision":"decline"})
                }
            } else {
                json!({"decision":"choose","optionIndex":index})
            }
        } else {
            let text = if let Some(area) = &field.textarea {
                area.read(cx).value().to_string()
            } else {
                state
                    .input_state(id)
                    .map(|i| i.read(cx).value().to_string())
                    .unwrap_or_default()
            };
            if text.trim().is_empty()
                && q["resumeSchema"]["minLength"].as_u64().unwrap_or_default() > 0
            {
                field.state.update(cx, |s, cx| {
                    let _ = s.set_external_error(id, t!("approval.required").to_string(), cx);
                });
                return;
            }
            json!({"decision":"answer","text":text})
        };
        response["suspensionId"] = json!(id);
        self.respond_resolution(
            PendingRequestResolution::Answered {
                response: Some(response),
            },
            cx,
        )
    }

    fn confirm_form(&self, generation: u64, window: &mut Window, cx: &mut Context<Self>) {
        if !self.form_active(generation) {
            return;
        }
        let Some(form) = &self.questionnaire else {
            return;
        };
        let decision = form.state.update(cx, |state, cx| {
            if let Some(item) = state.current_item().cloned() {
                let _ = state.clear_external_error(&item, cx);
            }
            if !state.confirm_current(window, cx) || form.choices.is_empty() {
                return None;
            }
            let index = state
                .answer(DECISION)?
                .choices()
                .first()?
                .parse::<usize>()
                .ok()?;
            form.choices.get(index).cloned()
        });
        if let Some(resolution) = decision {
            self.respond_resolution(resolution, cx);
        }
    }

    fn select_workflow_question(
        &mut self,
        generation: u64,
        target: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !self.form_active(generation) {
            return;
        }
        let input = self.binding.input.borrow().clone();
        if let Some(request) = input.as_ref().and_then(|p| p.request.as_ref())
            && let Some(question) = request
                .workflow_form()
                .and_then(|f| f["questions"].as_array())
                .and_then(|qs| qs.iter().find(|q| q["id"] == target))
            && self
                .workflow
                .select(request, generation, question, window, cx)
                .is_some()
        {
            cx.notify();
        }
    }

    pub(super) fn reconcile_questionnaire(
        &mut self,
        input: Option<&ApprovalActionPublication>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some((input, request, generation)) = input.and_then(|p| {
            let request = p.request.as_ref()?;
            (p.can_respond && uses_questionnaire(request)).then_some((
                p,
                request,
                p.request_generation?,
            ))
        }) else {
            self.questionnaire = None;
            self.workflow = WorkflowDrafts::default();
            return;
        };

        let form = if let Some(workflow) = request.workflow_form() {
            self.questionnaire = None;
            let questions = workflow["questions"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or_default();
            self.restore_workflow_draft(request, questions, generation, window, cx);
            // Independent waits can arrive or finish while the user is typing.
            // Keep editors by suspension ID and create one only when selected.
            self.workflow
                .fields
                .retain(|id, _| questions.iter().any(|q| q["id"] == id.as_str()));
            let Some(question) = questions
                .iter()
                .find(|q| q["id"].as_str() == self.workflow.current.as_deref())
                .or_else(|| questions.first())
            else {
                self.workflow.current = None;
                return;
            };
            let Some(form) = self
                .workflow
                .select(request, generation, question, window, cx)
            else {
                return;
            };
            form
        } else {
            self.workflow = WorkflowDrafts::default();
            if self
                .questionnaire
                .as_ref()
                .is_some_and(|form| !form.matches(Some(input)))
            {
                self.questionnaire = None;
            }
            self.questionnaire
                .get_or_insert_with(|| ApprovalForm::new(request, generation, None, window, cx))
        };

        if matches!(input.state, ApprovalActionState::Failed { .. })
            && form.failure != Some(input.generation)
            && let Some(item) = form.state.read(cx).current_item().cloned()
        {
            form.failure = Some(input.generation);
            let message = if request.workflow_form().is_none()
                && request.kind == PendingRequestKind::UserInput
            {
                t!("approval.save_error")
            } else {
                t!("approval.send_error")
            };
            form.state.update(cx, |s, cx| {
                let _ = s.set_external_error(&item, message.to_string(), cx);
            });
        }
    }

    pub(super) fn render_questionnaire(
        &self,
        input: &ApprovalActionPublication,
        request: &PendingRequest,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let Some(generation) = input.request_generation else {
            return div().into_any_element();
        };
        let questions = request
            .workflow_form()
            .and_then(|f| f["questions"].as_array());
        let secrets = questions.is_none() && request.kind == PendingRequestKind::UserInput;
        if !input.can_respond {
            return div()
                .text_color(cx.theme().muted_foreground)
                .child(if secrets {
                    t!("approval.origin.agent").to_string()
                } else {
                    request
                        .message
                        .clone()
                        .or_else(|| request.title.clone())
                        .unwrap_or_default()
                })
                .into_any_element();
        }
        let (form, current, position) = if let Some(qs) = questions {
            let Some(id) = self.workflow.current.as_deref() else {
                return div().into_any_element();
            };
            let Some((position, q)) = qs.iter().enumerate().find(|(_, q)| q["id"] == id) else {
                return div().into_any_element();
            };
            let Some(form) = self.workflow.fields.get(id) else {
                return div().into_any_element();
            };
            (form, Some(q), position)
        } else {
            let Some(form) = self
                .questionnaire
                .as_ref()
                .filter(|form| form.matches(Some(input)))
            else {
                return div().into_any_element();
            };
            (form, None, 0)
        };
        let state = &form.state;
        let Some(item) = state.read(cx).current_item().cloned() else {
            return div().into_any_element();
        };
        let progress = state.read(cx).progress();
        let number = if current.is_some() {
            position + 1
        } else {
            progress.current()
        };
        let total = questions.map_or(progress.total(), Vec::len);
        let first = progress.current() == 1;
        let last = progress.current() == progress.total();
        let busy = matches!(input.state, ApprovalActionState::Pending);
        let error = state.read(cx).error(&item);
        let retry = error.is_some_and(|e| e.message().is_some());
        let label = match (secrets, busy, retry, last) {
            (true, true, _, _) => t!("approval.saving"),
            (false, true, _, _) => t!("approval.sending"),
            (_, _, true, _) => t!("approval.retry"),
            (false, _, _, _) => t!("approval.submit"),
            (true, _, _, true) => t!("approval.save"),
            _ => t!("approval.next"),
        };
        let mut body = QuestionnaireItem::new(state, item.clone())
            .gap(px(16.))
            .child(
                QuestionnaireTitle::new(state, item.clone())
                    .mb_0()
                    .text_size(px(18.))
                    .line_height(px(28.)),
            );
        if state
            .read(cx)
            .item_definition(&item)
            .is_some_and(|d| d.description().is_some())
        {
            body = body.child(
                QuestionnaireDescription::new(state, item.clone())
                    .text_size(px(14.))
                    .line_height(px(20.)),
            );
        }
        if let Some(area) = &form.textarea {
            body = body.child(
                Textarea::new(area)
                    .disabled(busy)
                    .min_w_0()
                    .w_full()
                    .rounded(px(8.))
                    .text_size(px(14.))
                    .line_height(px(20.)),
            );
        } else if secrets || current.is_some_and(|q| q["control"] == "input") {
            if busy {
                if let Some(field) = state.read(cx).input_state(&item) {
                    body = body.child(
                        Input::new(&field)
                            .disabled(true)
                            .h(px(32.))
                            .pl(px(12.))
                            .rounded(px(8.)),
                    );
                }
            } else {
                body = body.child(
                    QuestionnaireInput::new(state, item.clone())
                        .h(px(32.))
                        .rounded(px(8.))
                        .text_size(px(14.))
                        .line_height(px(20.)),
                );
            }
        } else {
            body = body.child(
                QuestionnaireChoices::new(state, item.clone())
                    .gap(px(8.))
                    .children(
                        (0..current.map_or(form.choices.len(), |q| {
                            if q["control"] == "approval" {
                                2
                            } else {
                                q["options"].as_array().map_or(0, Vec::len)
                            }
                        }))
                            .map(|i| QuestionnaireChoice::new(state, item.clone(), i.to_string())),
                    ),
            );
        }
        if let Some(error) = error {
            let message = error.message().cloned().unwrap_or_else(|| {
                if secrets {
                    t!("approval.required").to_string().into()
                } else {
                    t!("approval.select").to_string().into()
                }
            });
            body = body.child(
                QuestionnaireError::new(state, item.clone())
                    .mt_0()
                    .text_size(px(14.))
                    .line_height(px(20.))
                    .child(message),
            );
        }
        let mut actions = QuestionnaireActions::new(state).gap(px(8.));
        if let Some(qs) = questions {
            for (name, index, label) in [
                ("back", position.checked_sub(1), t!("approval.back")),
                ("next", Some(position + 1), t!("approval.next")),
            ] {
                if let Some(target) = index
                    .and_then(|i| qs.get(i))
                    .and_then(|q| q["id"].as_str())
                    .map(str::to_owned)
                {
                    actions =
                        actions.child(form_button(name, label.to_string(), false, busy).on_click(
                            cx.listener(move |view, _, window, cx| {
                                view.select_workflow_question(generation, &target, window, cx);
                            }),
                        ));
                }
            }
            if current.is_some_and(|q| q["control"] != "approval") {
                let id = item.clone();
                actions = actions.child(
                    form_button("decline", t!("approval.deny").to_string(), false, busy).on_click(
                        cx.listener(move |view, _, _, cx| {
                            view.send_workflow_answer(generation, &id, true, cx)
                        }),
                    ),
                );
            }
        } else if secrets {
            if !first {
                actions = actions.child(
                    form_button("back", t!("approval.back").to_string(), false, busy).on_click(
                        cx.listener(move |view, _, window, cx| {
                            if view.form_active(generation)
                                && let Some(form) = &view.questionnaire
                            {
                                form.state.update(cx, |s, cx| {
                                    s.go_previous(window, cx);
                                });
                            }
                        }),
                    ),
                );
            }
            actions = actions.child(
                form_button("cancel", t!("approval.cancel").to_string(), false, busy).on_click(
                    cx.listener(move |view, _, _, cx| {
                        if view.form_active(generation) {
                            view.respond_resolution(
                                PendingRequestResolution::Deny { reason: None },
                                cx,
                            );
                        }
                    }),
                ),
            );
        }
        let workflow = current.is_some();
        actions = actions.child(div().flex_1()).child(
            form_button("submit", label.to_string(), true, busy).on_click(cx.listener(
                move |view, _, window, cx| {
                    if workflow {
                        view.send_workflow_answer(generation, &item, false, cx)
                    } else {
                        view.confirm_form(generation, window, cx)
                    }
                },
            )),
        );
        Questionnaire::new(state)
            .with_size(gpui_kit::component::Size::Medium)
            .relative()
            .p(px(16.))
            .gap(px(16.))
            .rounded(px(16.))
            .border_1()
            .border_color(cx.theme().border)
            .bg(cx.theme().background)
            .when((!secrets && !workflow) || total > 1, |root| {
                root.child(
                    QuestionnaireProgress::new(state)
                        .text_size(px(12.))
                        .line_height(px(16.))
                        .child(
                            t!("approval.progress", current = number, total = total).to_string(),
                        ),
                )
            })
            .child(body)
            .child(actions)
            .when(busy, |root| {
                root.child(div().absolute().inset_0().occlude())
            })
            .into_any_element()
    }
}

fn form_button(id: &'static str, label: String, primary: bool, busy: bool) -> Button {
    let button = Button::new(id).label(label).disabled(busy);
    let button = if primary {
        button.primary()
    } else {
        button.outline()
    };
    button
        .h(px(32.))
        .px(px(10.))
        .rounded(px(6.))
        .text_size(px(14.))
        .line_height(px(20.))
        .font_weight(FontWeight::NORMAL)
}

#[cfg(test)]
mod tests {
    use super::{
        ApprovalActionPublication, ApprovalActionState, DECISION, PendingRequest,
        PendingRequestResolution, PendingRequestView, QuestionnaireState,
    };
    use gpui_kit::{
        Context, Entity, IntoElement, ParentElement, Render, Styled, TestAppContext,
        VisualTestContext, Window, div, px,
    };
    use pioneer_client::core::ClientCore;
    use serde_json::json;
    use std::sync::Arc;

    struct Host(Entity<PendingRequestView>);
    impl Render for Host {
        fn render(&mut self, _: &mut Window, _: &mut Context<Self>) -> impl IntoElement {
            div().w(px(712.)).child(self.0.clone())
        }
    }

    fn harness(
        cx: &mut TestAppContext,
        fields: serde_json::Value,
    ) -> (
        &mut VisualTestContext,
        Entity<PendingRequestView>,
        Entity<QuestionnaireState>,
    ) {
        cx.update(gpui_kit::init);
        let core = Arc::new(ClientCore::new());
        let (registrar, _deliver) = crate::test_support::binding_router(core.clone());
        let request=PendingRequest::from_native_permission_request(serde_json::from_value(json!({
            "workspace_id":"ws", "thread_id":"child", "visible_thread_ids":["parent"], "turn_id":"t",
            "request_id":"request", "tool_name":"test", "action":"internal","scope_hash":"scope",
            "reason":"policy_requires_approval", "summary":"Short description", "secret_fields":fields
        })).unwrap());
        let (host, cx) = cx.add_window_view(move |window, cx| {
            let view = PendingRequestView::new(
                core,
                registrar,
                "parent".into(),
                "request".into(),
                window,
                cx,
            );
            *view.read(cx).binding.input.borrow_mut() = Some(Arc::new(ApprovalActionPublication {
                thread_id: "parent".into(),
                request_id: "request".into(),
                revision: 1,
                generation: 1,
                request_generation: Some(7),
                request: Some(request),
                can_respond: true,
                state: ApprovalActionState::Idle,
            }));
            view.update(cx, |view, cx| view.reconcile_publication(window, cx));
            Host(view)
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        let view = cx.update(|_, cx| host.read(cx).0.clone());
        let state = cx.update(|_, cx| view.read(cx).questionnaire.as_ref().unwrap().state.clone());
        (cx, view, state)
    }

    fn check_bounds(cx: &mut VisualTestContext, state: &Entity<QuestionnaireState>, height: f32) {
        let id = state.entity_id();
        let root = cx
            .debug_bounds(Box::leak(
                format!("questionnaire-{id}-root").into_boxed_str(),
            ))
            .unwrap();
        let actions = cx
            .debug_bounds(Box::leak(
                format!("questionnaire-{id}-actions").into_boxed_str(),
            ))
            .unwrap();
        assert_eq!(root.size.width, px(712.));
        assert_eq!(actions.size.width, px(678.));
        assert_eq!(actions.size.height, px(32.));
        assert_eq!(root.size.height, px(height));
    }

    #[gpui_kit::test]
    fn workflow_sibling_arrival_preserves_the_active_editor(cx: &mut TestAppContext) {
        let (cx, view, _) = harness(cx, json!([]));
        let show = |cx: &mut VisualTestContext, seq: u64, questions: serde_json::Value| {
            let request = json!({
                "workspace_id": "ws", "thread_id": "child", "visible_thread_ids": ["parent"],
                "turn_id": "t", "request_id": "request", "kind": "user_input",
                "origin": { "origin": "cli_runtime", "runtime_id": "__workflow__" },
                "payload": {
                    "source": "cli_runtime",
                    "request": {
                        "kind": "user_input",
                        "payload": { "runId": "run", "sequence": seq, "questions": questions }
                    }
                }
            });
            cx.update(|window, cx| {
                view.update(cx, |v, cx| {
                    let mut next = (**v.binding.input.borrow().as_ref().unwrap()).clone();
                    next.request_generation = Some(seq);
                    next.request = Some(serde_json::from_value(request).unwrap());
                    *v.binding.input.borrow_mut() = Some(Arc::new(next));
                    v.reconcile_publication(window, cx);
                    cx.notify();
                });
            });
            cx.update(|window, cx| window.draw(cx).clear(cx));
        };
        let notes = json!({"id":"notes","control":"textarea","question":"What should I check?"});
        let title = json!({"id":"title","control":"input","question":"Title?"});
        show(cx, 8, json!([notes]));
        let editor = cx.update(|window, cx| {
            let editor = view.read(cx).workflow.fields["notes"]
                .textarea
                .clone()
                .unwrap();
            editor.update(cx, |s, cx| s.set_value("First\nSecond", window, cx));
            editor
        });
        show(cx, 9, json!([notes, title]));
        cx.update(|_, cx| {
            let draft = &view.read(cx).workflow;
            assert_eq!(draft.current.as_deref(), Some("notes"));
            assert_eq!(
                draft.fields["notes"].textarea.as_ref().unwrap().entity_id(),
                editor.entity_id()
            );
            assert_eq!(editor.read(cx).value().to_string(), "First\nSecond");
        });
        cx.update(|window, cx| {
            view.update(cx, |v, cx| {
                v.select_workflow_question(8, "title", window, cx);
                assert_eq!(v.workflow.current.as_deref(), Some("notes"));
                v.select_workflow_question(9, "title", window, cx);
                assert_eq!(v.workflow.current.as_deref(), Some("title"));
                assert!(v.workflow.fields.contains_key("title"));
                v.select_workflow_question(9, "notes", window, cx);
                assert_eq!(v.workflow.current.as_deref(), Some("notes"));
                let retained = v.workflow.fields["notes"].textarea.as_ref().unwrap();
                assert_eq!(retained.entity_id(), editor.entity_id());
                assert_eq!(retained.read(cx).value().to_string(), "First\nSecond");
            });
        });
        // A thread switch drops the editors. A fresh mount restores the
        // live question and its value, even after a generation change.
        cx.update(|window, cx| {
            view.update(cx, |v, cx| {
                v.save_workflow_draft(window, cx);
                v.workflow = Default::default();
            })
        });
        show(cx, 10, json!([title, notes]));
        cx.update(|_, cx| {
            let draft = &view.read(cx).workflow;
            assert_eq!(draft.current.as_deref(), Some("notes"));
            let restored = draft.fields["notes"].textarea.as_ref().unwrap();
            assert_ne!(restored.entity_id(), editor.entity_id());
            assert_eq!(restored.read(cx).value().to_string(), "First\nSecond");
        });
        show(cx, 11, json!([title]));
        cx.update(|_, cx| {
            let draft = &view.read(cx).workflow;
            assert_eq!(draft.current.as_deref(), Some("title"));
            assert!(!draft.fields.contains_key("notes"));
            let field = draft.fields["title"]
                .state
                .read(cx)
                .input_state("title")
                .unwrap();
            assert!(!field.read(cx).presentation().is_masked());
        });
    }

    #[gpui_kit::test]
    fn secret_steps_are_masked_and_keep_the_same_error_gap(cx: &mut TestAppContext) {
        let (cx, view, state) = harness(
            cx,
            json!([
                {"name":"A","question":"First?","description":"Read issues"},
                {"name":"B","question":"Second?","description":"Write issues"}
            ]),
        );
        check_bounds(cx, &state, 226.);
        cx.update(|window, cx| {
            view.update(cx, |v, cx| v.confirm_form(7, window, cx));
            assert!(state.read(cx).error("A").is_some());
        });
        cx.update(|window, cx| window.draw(cx).clear(cx));
        check_bounds(cx, &state, 262.);
        cx.update(|window, cx| {
            state.update(cx, |s, cx| {
                assert!(
                    s.input_state("A")
                        .unwrap()
                        .read(cx)
                        .presentation()
                        .is_masked()
                );
                s.set_input_value("A", "synthetic", window, cx).unwrap();
                assert!(s.go_next(window, cx));
                assert_eq!(s.current_ix(), Some(1));
                assert!(s.go_previous(window, cx));
                assert_eq!(
                    s.answer("A").unwrap().freeform().unwrap().as_ref(),
                    "synthetic"
                );
            });
            view.update(cx, |view, cx| {
                let mut next = (**view.binding.input.borrow().as_ref().unwrap()).clone();
                next.request_generation = Some(8);
                *view.binding.input.borrow_mut() = Some(Arc::new(next));
                view.reconcile_publication(window, cx);
                let replacement = view.questionnaire.as_ref().unwrap();
                assert_ne!(replacement.state.entity_id(), state.entity_id());
                assert!(
                    replacement
                        .state
                        .read(cx)
                        .answer("A")
                        .unwrap()
                        .freeform()
                        .is_none_or(|value| value.is_empty())
                );
                assert!(!view.form_active(7));
            });
        });
    }

    #[gpui_kit::test]
    fn single_secret_retains_the_draft_and_shows_a_localized_save_error(cx: &mut TestAppContext) {
        let (cx, view, state) = harness(
            cx,
            json!([{"name":"A","question":"Which token?","description":"Read issues"}]),
        );
        check_bounds(cx, &state, 194.);
        cx.update(|window, cx| {
            state.update(cx, |s, cx| {
                s.set_input_value("A", "synthetic", window, cx).unwrap();
            });
        });
        for (status, height) in [
            (ApprovalActionState::Pending, 194.),
            (
                ApprovalActionState::Failed {
                    message: "private diagnostic".into(),
                },
                230.,
            ),
        ] {
            cx.update(|window, cx| {
                view.update(cx, |v, cx| {
                    let mut next = (**v.binding.input.borrow().as_ref().unwrap()).clone();
                    next.generation += 1;
                    next.state = status;
                    *v.binding.input.borrow_mut() = Some(Arc::new(next));
                    v.reconcile_publication(window, cx);
                    cx.notify();
                });
            });
            cx.update(|window, cx| window.draw(cx).clear(cx));
            check_bounds(cx, &state, height);
        }
        cx.update(|_, cx| {
            let state = state.read(cx);
            let message = state.error("A").unwrap().message().unwrap();
            assert!(!message.contains("private diagnostic"));
            assert_eq!(
                state.answer("A").unwrap().freeform().unwrap().as_ref(),
                "synthetic"
            );
        });
    }

    #[gpui_kit::test]
    fn permission_requires_explicit_submit_and_keeps_medium_choice_height(cx: &mut TestAppContext) {
        let (cx, view, state) = harness(cx, json!([]));
        check_bounds(cx, &state, 402.);
        cx.update(|window, cx| {
            let form = view.read(cx).questionnaire.as_ref().unwrap();
            assert_eq!(form.choices[0], PendingRequestResolution::Allow);
            assert_eq!(form.choices[3], PendingRequestResolution::Cancel);
            view.update(cx, |view, cx| view.confirm_form(7, window, cx));
            assert!(state.read(cx).error(DECISION).is_some());
            state.update(cx, |s, cx| {
                s.activate_choice(DECISION, "1", cx).unwrap();
                assert!(s.submit(window, cx));
            });
        });
        cx.update(|_, cx| {
            let view = view.read(cx);
            assert_eq!(
                view.binding.input.borrow().as_ref().unwrap().state,
                ApprovalActionState::Idle
            );
            assert!(
                state
                    .read(cx)
                    .choice_state(DECISION, "1")
                    .unwrap()
                    .is_selected()
            );
        });
    }
}
