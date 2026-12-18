//! A single code step. No host paths are mounted. The guest reads a JSON envelope
//! on stdin and writes one result in its own disposable filesystem.
use anyhow::{Result, ensure};
use microsandbox::{Context as _, LocalContext, NetworkPolicy, Sandbox, sandbox::PullPolicy};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

const PYTHON: &str = r#"
import ast, json, sys
payload = json.load(sys.stdin)
def emit(value):
    print('\x1e' + json.dumps(value, allow_nan=False, ensure_ascii=False, separators=(',', ':')), flush=True)
scope = {'emit': emit, '__name__': '__main__', 'input_data': payload['input'], 'secret_urls': payload['urls']}
tree = ast.parse(payload['source'], 'step.py')
last = tree.body.pop() if tree.body and isinstance(tree.body[-1], ast.Expr) else None
exec(compile(tree, 'step.py', 'exec'), scope)
value = eval(compile(ast.Expression(last.value), 'step.py', 'eval'), scope) if last else None
with open('/tmp/result.json', 'w') as output:
    json.dump(value, output, allow_nan=False)
"#;

const NODE: &str = r#"
const fs = require('node:fs');
const {source, input, urls} = JSON.parse(fs.readFileSync(0, 'utf8'));
const AsyncFunction = (async () => {}).constructor;
const emit = value => { process.stdout.write('\x1e' + JSON.stringify(value) + '\n'); };
new AsyncFunction('input_data', 'secret_urls', 'require', 'emit', source)(input, urls, require, emit)
  .then(value => fs.writeFileSync('/tmp/result.json', JSON.stringify(value)))
  .catch(() => process.exit(1));
"#;

pub(super) async fn create(
    backend: &LocalContext,
    name: &str,
    image: &str,
    network: Option<NetworkPolicy>,
) -> Result<Sandbox> {
    let sandbox = backend
        .sandboxes()
        .builder(name)
        .image(image)
        .pull_policy(PullPolicy::Never)
        .cpus(1)
        .max_cpus(1)
        .memory(512u32)
        .max_memory(512u32)
        .ephemeral(true)
        .label("pioneer.workflow", "true")
        .user("65532:65532")
        .workdir("/tmp")
        .network(|n| match network {
            Some(policy) => n.enabled(true).policy(policy),
            None => n.enabled(false),
        })
        .create()
        .await?;
    Ok(sandbox)
}

// JSON text sequences are untrusted result data. Never retain console
// output, credentials, stderr or partial frames. Bound memory before decoding.
#[derive(Default)]
struct Frames {
    current: Option<Vec<u8>>,
}
impl Frames {
    fn feed(&mut self, bytes: &[u8], emit: &impl Fn(Value)) {
        for &byte in bytes {
            match byte {
                0x1e => self.current = Some(Vec::new()),
                b'\n' => {
                    if let Some(bytes) = self.current.take()
                        && let Ok(value) = serde_json::from_slice(&bytes)
                    {
                        emit(value)
                    }
                }
                _ => {
                    if let Some(buf) = &mut self.current {
                        if buf.len() < 4096 {
                            buf.push(byte)
                        } else {
                            self.current = None;
                        }
                    }
                }
            }
        }
    }
}

pub(super) async fn execute(
    sandbox: &Sandbox,
    language: &str,
    payload: Vec<u8>,
    iteration: u64,
    attempt_no: u64,
    cancel: &CancellationToken,
    emit: impl Fn(Value) + Sync + Send,
) -> Result<Value> {
    let (program, args) = match language {
        "python" => ("/usr/local/bin/python3", ["-c", PYTHON]),
        "node" => ("/nodejs/bin/node", ["-e", NODE]),
        _ => anyhow::bail!("code_unavailable"),
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => anyhow::bail!("cancelled"),
        result = async {
            let mut handle = sandbox.exec_stream_with(program, |e| {
                e.args(args).user("65532:65532").cwd("/tmp")
                    .env("PIONEER_WORKFLOW_ITERATION", iteration.to_string())
                    .env("PIONEER_WORKFLOW_ATTEMPT", attempt_no.to_string())
                    .stdin_bytes(payload)
            }).await?;
            // Drain arbitrary guest output without collecting it in Gateway memory or traces.
            let mut frames=Frames::default();
            while let Some(event)=handle.recv().await{
                match event{
                    microsandbox::ExecEvent::Stdout(chunk)=>frames.feed(&chunk,&emit),
                    microsandbox::ExecEvent::Exited{..}|microsandbox::ExecEvent::Failed(_)=>break,
                    _=>{}
                }
            }
            let status = handle.wait().await?;
            // EX_TEMPFAIL is an explicit signal from the script. Ordinary
            // exceptions and invalid result data remain permanent failures.
            ensure!(status.code != 75, "temporarily_unavailable");
            ensure!(status.success, "code_execution_failed");
            let bytes = sandbox.fs().read("/tmp/result.json").await?;
            Ok(serde_json::from_slice(&bytes)?)
        } => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fragmented_events_ignore_logs_bad_frames_and_oversize() {
        let values = std::cell::RefCell::new(Vec::new());
        let emit = |v: Value| values.borrow_mut().push(v);
        let mut f = Frames::default();
        f.feed(b"log\n\x1einvalid\n\x1e", &emit);
        f.feed(&[b'1'; 4097], &emit);
        f.feed(b"\n\x1e{\"ok\":", &emit);
        f.feed(b"true}\nordinary log\n\x1efalse\n", &emit);
        assert_eq!(
            *values.borrow(),
            vec![serde_json::json!({"ok":true}), Value::Bool(false)]
        );
    }
}
