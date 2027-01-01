use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use microsandbox::{ExecEvent, sandbox::exec::ExecSink};
use std::{collections::VecDeque, sync::Mutex as Sync};
const TAIL: usize = 1024 * 1024;
const PAGE: usize = 64 * 1024;
#[derive(Default)]
struct Log {
    chunks: VecDeque<(u64, &'static str, Vec<u8>)>,
    end: u64,
}
impl Log {
    fn push(&mut self, stream: &'static str, data: &[u8]) {
        for part in data.chunks(8192) {
            self.chunks.push_back((self.end, stream, part.to_vec()));
            self.end += part.len() as u64;
            while self.chunks.len() > 4096
                || self
                    .chunks
                    .front()
                    .is_some_and(|c| self.end - c.0 > TAIL as u64)
            {
                self.chunks.pop_front();
            }
        }
    }
    fn page(&self, from: u64, limit: usize) -> Value {
        let first = self.chunks.front().map_or(self.end, |c| c.0);
        let mut cur = from.clamp(first, self.end);
        let mut left = limit.clamp(1, PAGE);
        let mut rows = vec![];
        for (offset, stream, bytes) in &self.chunks {
            let n = cur.saturating_sub(*offset) as usize;
            if n >= bytes.len() {
                continue;
            }
            let data = &bytes[n..(n + left).min(bytes.len())];
            let mut row = json!({"stream":stream,"offset":cur});
            if let Ok(s) = std::str::from_utf8(data) {
                row["text"] = json!(s)
            } else {
                row["base64"] = json!(STANDARD.encode(data))
            }
            rows.push(row);
            cur += data.len() as u64;
            left -= data.len();
            if left == 0 || rows.len() == 128 {
                break;
            }
        }
        json!({"chunks":rows,"gap":from<first,"lost_bytes":first.saturating_sub(from),"first_cursor":first,"next_cursor":cur,"end":self.end})
    }
}
struct Input {
    pipe: Option<ExecSink>,
    offset: u64,
    last: Option<(String, String)>,
}
pub(super) struct Job {
    id: String,
    hash: String,
    pub(super) admin: bool,
    stop: CancellationToken,
    finished: CancellationToken,
    result: Sync<(&'static str, Option<i32>)>,
    log: Sync<Log>,
    input: Mutex<Input>,
}
impl Job {
    pub(super) fn done(&self) -> bool {
        self.finished.is_cancelled()
    }
    fn status(&self) -> Value {
        let (state, code) = *self.result.lock().unwrap_or_else(|e| e.into_inner());
        json!({"process_id":self.id,"state":state,"exit_code":code,"diagnostic":(state=="interrupted").then_some("The command was interrupted. If termination cannot be confirmed the VM stops, interrupting all processes in this boot.")})
    }
    fn output(&self, from: u64, limit: usize) -> Value {
        let done = self.done();
        let mut res = self
            .log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .page(from, limit);
        res["eof"] = json!(done && res["next_cursor"] == res["end"]);
        res
    }
    async fn input(&self, r: args::ProcessInput) -> Result<Value> {
        request(&r.request_id)?;
        let hash = digest(&r)?;
        let mut i = self.input.lock().await;
        if let Some((key, old)) = &i.last
            && key == &r.request_id
        {
            ensure!(old == &hash, "apps.request_conflict");
            return Ok(json!({"offset":i.offset,"closed":i.pipe.is_none()}));
        }
        ensure!(!self.done() && r.offset == i.offset, "apps.copy_changed");
        let data = match (r.text, r.base64, r.eof.unwrap_or(false)) {
            (Some(t), None, false) => Some(t.into_bytes()),
            (None, Some(b), false) => Some(STANDARD.decode(b)?),
            (None, None, true) => None,
            _ => bail!("apps.invalid_copy"),
        };
        ensure!(
            data.as_ref()
                .is_none_or(|v| !v.is_empty() && v.len() <= PAGE),
            "apps.project_limit"
        );
        // Taking the pipe before awaiting prevents replay after an ambiguous write.
        let pipe = i.pipe.take().context("apps.env_input_closed")?;
        tokio::time::timeout(Duration::from_secs(10), async {
            if let Some(bytes) = data {
                pipe.write(&bytes).await?;
                i.offset += bytes.len() as u64;
                i.pipe = Some(pipe);
            } else {
                pipe.close().await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        i.last = Some((r.request_id, hash));
        Ok(json!({"offset":i.offset,"closed":i.pipe.is_none()}))
    }
}
async fn drain(mut exec: microsandbox::ExecHandle, job: &Job, m: &Machine) -> Option<i32> {
    let mut pending = [Vec::new(), Vec::new()];
    let mut code = None;
    while let Some(event) = exec.recv().await {
        let (stream, data) = match event {
            ExecEvent::Stdout(b) => ("stdout", b),
            ExecEvent::Stderr(b) => ("stderr", b),
            ExecEvent::Exited { code: exit } => {
                code = Some(exit);
                break;
            }
            ExecEvent::Failed(_) => break,
            _ => continue,
        };
        let buf = &mut pending[usize::from(stream == "stderr")];
        buf.extend_from_slice(&data);
        let data = crate::message::apps::dev::redact(buf, &m.routes.secrets(), false);
        job.log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(stream, &data);
    }
    for (stream, buf) in ["stdout", "stderr"].into_iter().zip(&pending) {
        if !buf.is_empty() {
            job.log
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(stream, b"[redacted]");
        }
    }
    code
}
pub(super) async fn terminate(
    vm: &Sandbox,
    path: &str,
    control: &microsandbox::ExecControl,
) -> bool {
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        vm.exec_with("/bin/bash", |e| {
            e.args([
                "-c",
                r#"read -r group < "$1" || exit 1
[[ "$group" =~ ^[0-9]+$ && "$group" -gt 1 ]] || exit 1
kill -TERM -- "-$group" 2>/dev/null || exit 0
sleep 1
kill -KILL -- "-$group" 2>/dev/null || true
sleep .1
! kill -0 -- "-$group" 2>/dev/null"#,
                "stop",
                path,
            ])
            .user("0:0")
        }),
    )
    .await;
    if matches!(result,Ok(Ok(ref out)) if out.status().success) {
        true
    } else {
        let _ = control.kill().await;
        false
    }
}
pub(super) fn group(path: &str, program: &str, args: &[String]) -> Vec<String> {
    let mut argv = vec![
        "-w".into(),
        "/bin/bash".into(),
        "-c".into(),
        r#"umask 077; echo $$ > "$1" || exit 125; shift; exec "$@""#.into(),
        "run".into(),
        path.into(),
        program.into(),
    ];
    argv.extend_from_slice(args);
    argv
}
pub(super) fn cwd(value: Option<&str>) -> Result<String> {
    match value {
        None | Some(".") => Ok(ROOT.into()),
        Some(v) => {
            pioneer_apps::project::validate_path(v)?;
            Ok(format!("{ROOT}/{v}"))
        }
    }
}
async fn spawn(m: &Arc<Machine>, r: &args::Exec) -> Result<Arc<Job>> {
    request(&r.request_id)?;
    let id = digest(&(&m.boot, &r.request_id))?;
    let hash = digest(r)?;
    let admin = r.admin.unwrap_or(false);
    ensure!(!m.cancel.is_cancelled(), "apps.env_stopped");
    let mut jobs = m.jobs.lock().await;
    if let Some(job) = jobs.get(&id) {
        ensure!(job.hash == hash, "apps.request_conflict");
        return Ok(job.clone());
    }
    ensure!(
        jobs.len() < 128 && jobs.values().filter(|j| !j.done()).count() < 32,
        "apps.project_limit"
    );
    ensure!(
        !jobs.values().any(|j| !j.done() && (j.admin || admin)) && (!admin || !m.routes.active()),
        "apps.project_busy"
    );
    let dir = cwd(r.cwd.as_deref())?;
    let path = format!("/tmp/.pioneer-{}", nonce());
    ensure!(
        serde_json::to_vec(r)?.len() <= 65536
            && !r.program.is_empty()
            && !r.program.starts_with('-')
            && r.program.len() <= 4096
            && r.args.as_ref().is_none_or(|args| args.len() <= 1024),
        "apps.invalid_copy"
    );
    let argv = group(&path, &r.program, r.args.as_deref().unwrap_or_default());
    let env = r.env.as_deref().unwrap_or_default();
    ensure!(
        env.len() <= 128
            && env.iter().all(|v| !v.name.is_empty()
                && !v.name.contains('=')
                && !v.name.starts_with("PIONEER_")),
        "apps.dev_invalid_env"
    );
    let mut exec =
        m.vm.exec_stream_with("/usr/bin/setsid", |e| {
            let mut e = e
                .args(argv)
                .cwd(dir)
                .rlimit(microsandbox::sandbox::RlimitResource::Nofile, 65535)
                .rlimit(microsandbox::sandbox::RlimitResource::Nproc, 2048)
                .user(if admin { "0:0" } else { USER })
                .env("HOME", if admin { "/root" } else { "/home/dev" });
            for v in env {
                e = e.env(&v.name, &v.value);
            }
            if r.stdin == Some(true) {
                e.stdin_pipe()
            } else {
                e.stdin_null()
            }
        })
        .await?;
    let job = Arc::new(Job {
        id: id.clone(),
        hash,
        admin,
        input: Mutex::new(Input {
            pipe: exec.take_stdin(),
            offset: 0,
            last: None,
        }),
        stop: CancellationToken::new(),
        finished: CancellationToken::new(),
        log: Sync::default(),
        result: Sync::new(("running", None)),
    });
    jobs.insert(id, job.clone());
    drop(jobs);
    let keep = job.clone();
    let machine = m.clone();
    let timeout = Duration::from_millis(r.timeout_ms.unwrap_or(600000).clamp(1, 86400000));
    tokio::spawn(async move {
        let control = exec.control();
        let output = drain(exec, &keep, &machine);
        tokio::pin!(output);
        let (state, code) = tokio::select! {
        code=&mut output=>(if code.is_some(){"exited"}else{"interrupted"},code),
        _=machine.cancel.cancelled()=>("interrupted",None),
        _=keep.stop.cancelled()=>("cancelled",None),
        _=tokio::time::sleep(timeout)=>("timed_out",None),
        };
        if !machine.cancel.is_cancelled()
            && state != "exited"
            && !terminate(&machine.vm, &path, &control).await
        {
            machine.cancel.cancel();
        }
        *keep.result.lock().unwrap_or_else(|e| e.into_inner()) = if machine.cancel.is_cancelled() {
            ("interrupted", None)
        } else {
            (state, code)
        };
        keep.finished.cancel();
        *machine.touched.lock().await = Instant::now();
    });
    Ok(job)
}
pub(super) async fn run(
    h: &AppsHandler,
    name: &str,
    repo: &AppProjects,
    req: Request,
) -> Result<Value> {
    let (env, boot, pid) = match &req {
        Request::Exec(r) => (&r.env_id, &r.boot_id, None),
        Request::Processes(r) => (&r.env_id, &r.boot_id, None),
        Request::ProcessGet(r) => (&r.env_id, &r.boot_id, Some(&r.process_id)),
        Request::ProcessInput(r) => (&r.env_id, &r.boot_id, Some(&r.process_id)),
        Request::ProcessOutput(r) => (&r.env_id, &r.boot_id, Some(&r.process_id)),
        Request::ProcessStop(r) => (&r.env_id, &r.boot_id, Some(&r.process_id)),
        _ => bail!("apps.unavailable"),
    };
    let (row, _) = lookup(repo, env).await?;
    let guard = projects::project_guard(&row.project_id).await;
    let (_, s) = lookup(repo, env).await?;
    let m = machine(h, &s).await?;
    ensure!(&m.boot == boot, "apps.copy_changed");
    h.authorize(name).await?;
    if let Request::Exec(r) = &req {
        ensure!(
            r.admin != Some(true) || s.allow_admin,
            "apps.env_admin_disabled"
        );
        let c = repo
            .copy(&row.project_id, &row.copy_id)
            .await?
            .context("apps.copy_unavailable")?;
        ensure!(c.state == "open", "apps.copy_unavailable");
        let job = spawn(&m, r).await?;
        drop(guard);
        let background = r.background.unwrap_or(false);
        let cancel = (!background).then(|| job.stop.clone().drop_guard());
        let _ = tokio::time::timeout(
            Duration::from_millis(
                r.wait_ms
                    .unwrap_or(if background { 0 } else { 10000 })
                    .min(30000),
            ),
            job.finished.cancelled(),
        )
        .await;
        if let Some(guard) = cancel {
            guard.disarm();
        }
        let mut result = job.status();
        result["output"] = job.output(0, 8192);
        return Ok(result);
    }
    let Some(pid) = pid else {
        return Ok(
            json!({"processes":m.jobs.lock().await.values().map(|j|j.status()).collect::<Vec<_>>()}),
        );
    };
    let job = m
        .jobs
        .lock()
        .await
        .get(pid)
        .cloned()
        .context("apps.env_process_missing")?;
    drop(guard);
    match req {
        Request::ProcessGet(_) => Ok(job.status()),
        Request::ProcessOutput(r) => {
            Ok(job.output(r.cursor.unwrap_or(0), r.limit_bytes.unwrap_or(PAGE)))
        }
        Request::ProcessInput(r) => job.input(r).await,
        Request::ProcessStop(r) => {
            request(&r.request_id)?;
            job.stop.cancel();
            tokio::time::timeout(Duration::from_secs(10), job.finished.cancelled()).await?;
            Ok(job.status())
        }
        _ => bail!("apps.unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn output_resumes_across_streams_and_reports_gaps() {
        let mut l = Log::default();
        l.push("stdout", b"one");
        l.push("stderr", &[255]);
        assert_eq!(l.page(2, 2)["chunks"][1]["base64"], "/w==");
        l.push("stdout", &vec![1; TAIL]);
        let page = l.page(0, 5);
        assert_eq!(page["gap"], true);
        assert_eq!(page["next_cursor"], 9);
    }
    #[test]
    fn only_relative_cwd() {
        assert!(cwd(Some("../other")).is_err());
        assert_eq!(cwd(None).unwrap(), ROOT);
    }
}
