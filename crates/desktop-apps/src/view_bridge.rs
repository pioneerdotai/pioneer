//! View-scoped presentation requests; never a Gateway or general native RPC bridge.
use super::AppPlacement;
use std::{
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc::{Receiver, channel};

/// Native issues a fresh challenge once the main document commits.
#[derive(Default)]
pub(super) struct DocumentBinding {
    epoch: u64,
    committed: bool,
    challenge: Option<String>,
}

impl DocumentBinding {
    pub(super) fn invalidate(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.committed = false;
        self.challenge = None;
    }

    pub(super) fn begin_document(&mut self) {
        self.invalidate();
        self.committed = true;
    }

    pub(super) fn challenge_script(&mut self) -> Option<String> {
        if !self.committed || self.challenge.is_some() {
            return None;
        }
        let challenge = format!("{:032x}", rand::random::<u128>());
        let encoded = serde_json::json!({"challenge": challenge, "epoch": self.epoch});
        self.challenge = Some(challenge);
        Some(format!(
            "(()=>{{const bind=document[Symbol.for('pioneer.view.bind')], key=Symbol.for('pioneer.view.pendingBinding'), value={encoded};if(bind)bind(value);else if(!document[key]||value.epoch>document[key].epoch)document[key]=value;}})()"
        ))
    }

    fn authenticate(&self, challenge: Option<&str>) -> Option<u64> {
        self.challenge
            .as_deref()
            .filter(|expected| Some(*expected) == challenge)
            .map(|_| self.epoch)
    }
}

pub(super) struct Request {
    id: String,
    document: String,
    epoch: u64,
    challenge: String,
    expires_at_ms: u64,
    command: Command,
}
pub(super) enum Command {
    OpenFloatingThread(Result<(Option<String>, Option<pioneer_client::apps::AppContextData>), ()>),
    SetPlacement(AppPlacement),
    Close,
}
impl Request {
    pub(super) fn command(&self) -> &Command {
        &self.command
    }
    pub(super) fn is_current(&self, binding: &DocumentBinding) -> bool {
        binding.authenticate(Some(&self.challenge)) == Some(self.epoch)
            && SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .is_ok_and(|now| now.as_millis() < u128::from(self.expires_at_ms))
    }

    pub(super) fn response(&self) -> Option<String> {
        let Command::SetPlacement(placement) = &self.command else {
            return None;
        };
        let placement = match placement {
            AppPlacement::Bottom => "bottom",
            AppPlacement::Right => "right",
            AppPlacement::Expanded => "fullscreen",
        };
        let message =
            serde_json::json!({"type":"pioneer.view.result", "id":self.id, "placement":placement});
        Some(self.reply_script(message))
    }

    fn reply_script(&self, message: serde_json::Value) -> String {
        let document = serde_json::to_string(&self.document).expect("document ID JSON");
        format!(
            "if(document[Symbol.for('pioneer.view.document')]==={document})window.postMessage({message}, location.origin)"
        )
    }

    pub(super) fn floating_thread_response(&self, result: Result<(), &'static str>) -> String {
        self.reply_script(serde_json::json!({
            "type": "pioneer.view.result", "id": self.id, "command": "openFloatingThread",
            "ok": result.is_ok(), "error": result.err(),
        }))
    }
}

fn floating_thread_options(
    value: &serde_json::Value,
) -> Option<(Option<String>, Option<pioneer_client::apps::AppContextData>)> {
    let options = value.as_object()?;
    if options
        .keys()
        .any(|key| key != "threadId" && key != "context")
    {
        return None;
    }
    let thread = match options.get("threadId") {
        Some(value) => {
            let id = value.as_str()?;
            if id.is_empty()
                || id.len() > 128
                || !id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
            {
                return None;
            }
            Some(id.to_owned())
        }
        None => None,
    };
    let context = match options.get("context") {
        Some(value) => {
            let context: pioneer_client::apps::AppContextData =
                serde_json::from_value(value.clone()).ok()?;
            if !context.is_valid() {
                return None;
            }
            Some(context)
        }
        None => None,
    };
    Some((thread, context))
}

pub(super) fn install<'a>(
    builder: wry::WebViewBuilder<'a>,
    url: &str,
    binding: Arc<Mutex<DocumentBinding>>,
) -> anyhow::Result<(wry::WebViewBuilder<'a>, Receiver<Request>)> {
    let token = format!("{:032x}", rand::random::<u128>());
    let entry = url::Url::parse(url)?;
    let managed = entry
        .path()
        .starts_with(pioneer_client::apps::APP_VIEW_BOOTSTRAP_PATH);
    let origin = entry.origin();
    let script_origin = serde_json::to_string(&origin.ascii_serialization())?;
    let script = include_str!("view_bridge.js")
        .replace("__PIONEER_ORIGIN__", &script_origin)
        .replace("__PIONEER_TOKEN__", &serde_json::to_string(&token)?);
    let (sender, receiver) = channel(32);
    let builder = builder
        .with_initialization_script(script)
        .with_ipc_handler(move |request| {
            let sender_allowed = url::Url::parse(&request.uri().to_string()).is_ok_and(|sender| {
                sender.origin() == origin
                    && (!managed
                        || !sender
                            .path()
                            .starts_with(pioneer_client::apps::APP_VIEW_BOOTSTRAP_PATH))
            });
            if sender_allowed && let Some(mut request) = parse(request.body(), &token) {
                let binding = binding.lock().unwrap();
                let Some(epoch) = binding.authenticate(Some(&request.challenge)) else {
                    return;
                };
                request.epoch = epoch;
                if request.is_current(&binding) {
                    // The native callback never blocks or mutates GPUI reentrantly.
                    let _ = sender.try_send(request);
                }
            }
        });
    Ok((builder, receiver))
}

fn parse(body: &str, token: &str) -> Option<Request> {
    if body.len() > 25600 {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    let value = value.as_object()?;
    if value.get("token")?.as_str()? != token {
        return None;
    }
    let id = value.get("id")?.as_str()?;
    if id.is_empty() || id.len() > 64 || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return None;
    }
    let document = value.get("document")?.as_str()?;
    let challenge = value.get("challenge")?.as_str()?;
    if [document, challenge]
        .iter()
        .any(|id| id.len() != 32 || !id.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return None;
    }
    let expires_at_ms = value.get("expiresAt")?.as_u64()?;
    let fields = value.len() - 3;
    let command = match value.get("type")?.as_str()? {
        "pioneer.view.openFloatingThread" => Command::OpenFloatingThread(
            value
                .get("options")
                .filter(|_| fields == 4)
                .and_then(serde_json::Value::as_str)
                .filter(|encoded| encoded.len() <= 12288)
                .and_then(|encoded| serde_json::from_str(encoded).ok())
                .as_ref()
                .and_then(floating_thread_options)
                .ok_or(()),
        ),
        "pioneer.view.close" if fields == 3 => Command::Close,
        "pioneer.view.setPlacement" if fields == 4 => {
            Command::SetPlacement(match value.get("placement")?.as_str()? {
                "bottom" => AppPlacement::Bottom,
                "right" => AppPlacement::Right,
                "fullscreen" => AppPlacement::Expanded,
                _ => return None,
            })
        }
        _ => return None,
    };
    Some(Request {
        id: id.to_owned(),
        document: document.to_owned(),
        epoch: 0,
        challenge: challenge.to_owned(),
        expires_at_ms,
        command,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delayed_commands_cannot_adopt_the_next_document_epoch() {
        let mut binding = DocumentBinding::default();
        assert!(binding.challenge_script().is_none());
        binding.begin_document();
        binding.challenge_script().unwrap();
        let old = binding.challenge.clone().unwrap();
        let mut command = parse(
            &serde_json::json!({
                "type": "pioneer.view.close", "id": "request-1", "token": "view",
                "document": "a".repeat(32), "challenge": old, "expiresAt": u64::MAX,
            })
            .to_string(),
            "view",
        )
        .unwrap();
        command.epoch = binding.authenticate(Some(&old)).unwrap();
        assert!(command.is_current(&binding));
        command.expires_at_ms = 0;
        assert!(!command.is_current(&binding));
        command.expires_at_ms = u64::MAX;
        binding.begin_document();
        assert!(!command.is_current(&binding));
        binding.challenge_script().unwrap();
        assert!(binding.authenticate(Some(&old)).is_none());
        assert!(!command.is_current(&binding));
    }

    #[test]
    fn authenticates_floating_open_and_rejects_invalid_context_with_a_correlated_response() {
        let options = serde_json::json!({
            "threadId": "existing-thread",
            "context": {"label": "January · B2:D12", "data": {"ranges": ["B2:D12"]}}
        });
        let body = |options: serde_json::Value| {
            serde_json::json!({
                "type": "pioneer.view.openFloatingThread", "token": "current-view",
                "id": "app-chat-1", "options": options.to_string(),
                "document": "a".repeat(32), "challenge": "b".repeat(32), "expiresAt": u64::MAX,
            })
            .to_string()
        };
        assert!(parse(&body(options.clone()), "expired-view").is_none());
        let request = parse(&body(options.clone()), "current-view").unwrap();
        assert!(matches!(
            request.command(),
            Command::OpenFloatingThread(Ok((Some(thread), Some(context))))
                if thread == "existing-thread" && context.label == "January · B2:D12"
        ));
        let mut malformed = options;
        malformed["context"]["type"] = "caller-defined".into();
        let request = parse(&body(malformed), "current-view").unwrap();
        assert!(matches!(
            request.command(),
            Command::OpenFloatingThread(Err(()))
        ));
        let response = request.floating_thread_response(Err("host.invalid_context"));
        assert!(response.contains("app-chat-1"));
        assert!(response.contains("host.invalid_context"));
    }

    #[test]
    fn native_requests_require_the_current_view_secret_and_only_allow_view_controls() {
        let valid = serde_json::json!({
            "type": "pioneer.view.setPlacement", "token": "current-view",
            "id": "request-1", "placement": "right",
            "document": "a".repeat(32), "challenge": "b".repeat(32), "expiresAt": u64::MAX,
        });
        let request = parse(&valid.to_string(), "current-view").unwrap();
        assert!(matches!(
            request.command(),
            Command::SetPlacement(AppPlacement::Right)
        ));
        assert!(parse(&valid.to_string(), "different-view").is_none());
        for (field, value) in [
            ("type", "host.pty.create"),
            ("token", "expired-view"),
            ("placement", "close"),
            ("id", "request');evil()"),
        ] {
            let mut invalid = valid.clone();
            invalid[field] = value.into();
            assert!(parse(&invalid.to_string(), "current-view").is_none());
        }
        let mut extra = valid.clone();
        extra["command"] = "shell".into();
        assert!(parse(&extra.to_string(), "current-view").is_none());
        assert!(parse(&"x".repeat(25601), "current-view").is_none());
        for (placement, expected) in [
            ("fullscreen", AppPlacement::Expanded),
            ("bottom", AppPlacement::Bottom),
        ] {
            let mut value = valid.clone();
            value["placement"] = placement.into();
            let request = parse(&value.to_string(), "current-view").unwrap();
            assert!(matches!(request.command(), Command::SetPlacement(p) if *p == expected));
        }
        let mut close = serde_json::json!({
            "type": "pioneer.view.close", "token": "current-view", "id": "close-1",
            "document": "a".repeat(32), "challenge": "b".repeat(32), "expiresAt": u64::MAX,
        });
        let request = parse(&close.to_string(), "current-view").unwrap();
        assert!(matches!(request.command(), Command::Close));
        assert!(request.response().is_none());
        assert!(parse(&close.to_string(), "different-view").is_none());
        close["placement"] = "right".into();
        assert!(parse(&close.to_string(), "current-view").is_none());
    }
}
