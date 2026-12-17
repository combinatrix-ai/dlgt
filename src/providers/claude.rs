//! Claude transport: one long-lived `claude -p` process per Session, driven
//! over stream-json on stdin and stdout.
//!
//! User turns are JSON lines written to stdin. Lifecycle comes from the
//! events Claude writes back: the replay of a user message is the proof the
//! model read it, and a `result` ends a provider turn. Approvals and
//! questions arrive as `can_use_tool` control requests on the same channel.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::os::unix::process::CommandExt as _;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};

use crate::messages::{Decider, Decision, MessageBody, one_line};
use crate::protocol::{ApprovalsMode, Auth, SessionState, TurnState};
use crate::provider::CommandSpec;
use crate::providers::{ProviderStdin, Written};
use crate::reaper::{Reaper, Registration};
use crate::requests::{DeliveryGate, ProviderRequest, RequestDraft, RequestKind};
use crate::state::{ExecLease, GenLease, SessionKey, State};

const STDERR_TAIL_LIMIT: usize = 4096;
const STDERR_DRAIN_TIMEOUT: Duration = Duration::from_millis(500);
/// Longest one-line outcome kept for a tool result.
const RESULT_SUMMARY_LIMIT: usize = 240;
const WRITER_QUEUE_CAPACITY: usize = 32;
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

pub type EventHandler = Arc<dyn Fn(Value) + Send + Sync>;
pub type ExitHandler = Arc<dyn Fn(Option<i32>) + Send + Sync>;

type ControlWaiters = Arc<Mutex<HashMap<String, Sender<Value>>>>;

pub struct ClaudeProcess {
    pid: u32,
    writer: SyncSender<WriteCommand>,
    controls: ControlWaiters,
    next_control: AtomicU64,
    stderr_tail: Arc<Mutex<String>>,
    /// Closes when the stderr reader has seen end of file.
    stderr_done: Mutex<mpsc::Receiver<()>>,
    _reaper_registration: Registration,
}

/// A line, the gate it waits behind if any, and where to report what
/// became of it.
struct WriteCommand {
    line: Vec<u8>,
    gate: Option<DeliveryGate>,
    written: Sender<std::result::Result<Written, String>>,
}

impl ClaudeProcess {
    #[allow(clippy::too_many_lines)]
    #[expect(
        clippy::disallowed_methods,
        reason = "the exit and event threads settle control waiters, transport state"
    )]
    pub fn spawn(
        spec: &CommandSpec,
        on_event: EventHandler,
        on_exit: ExitHandler,
        reaper: &Arc<Reaper>,
    ) -> Result<Arc<Self>> {
        let mut child = Command::new(&spec.program)
            .args(&spec.args)
            .current_dir(&spec.cwd)
            .env_clear()
            .envs(&spec.environment)
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("failed to start {}", spec.program.display()))?;
        let pid = child.id();
        let registration = reaper.watch(pid)?;
        let mut stdin =
            ProviderStdin::new(child.stdin.take().context("Claude process had no stdin")?)
                .context("failed to make the Claude process stdin non-blocking")?;
        let stdout = child
            .stdout
            .take()
            .context("Claude process had no stdout")?;
        let stderr = child
            .stderr
            .take()
            .context("Claude process had no stderr")?;
        let controls: ControlWaiters = Arc::new(Mutex::new(HashMap::new()));
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let closed = Arc::new(AtomicBool::new(false));

        let (writer, write_rx) = mpsc::sync_channel::<WriteCommand>(WRITER_QUEUE_CAPACITY);
        let writer_closed = Arc::clone(&closed);
        std::thread::Builder::new()
            .name("dlgt-claude-stdin".to_owned())
            .spawn(move || {
                for command in write_rx {
                    let result = stdin
                        .write_line(&command.line, command.gate.as_ref())
                        .map_err(|_| "failed to write to the Claude process".to_owned());
                    let failed = result.is_err();
                    let _ = command.written.send(result);
                    if failed {
                        writer_closed.store(true, Ordering::Release);
                        if let Ok(pid) = i32::try_from(pid) {
                            // SAFETY: the provider owns a process group led by this pid.
                            unsafe { libc::kill(-pid, libc::SIGKILL) };
                        }
                        break;
                    }
                }
            })
            .context("failed to start Claude stdin writer thread")?;

        let (drained, drained_signal) = mpsc::channel::<()>();
        let exit_waiters = Arc::clone(&controls);
        let exit_closed = Arc::clone(&closed);
        let exit_watch =
            crate::reaper::watch_exit(child, "dlgt-claude-exit", drained_signal, move |status| {
                if let Ok(mut waiters) = exit_waiters.lock() {
                    waiters.clear();
                }
                exit_closed.store(true, Ordering::Release);
                on_exit(status.and_then(|status| status.code()));
            })?;

        let tail = Arc::clone(&stderr_tail);
        let stderr_stop = Arc::clone(&exit_watch.stop_output);
        let (stderr_closed, stderr_done) = mpsc::channel::<()>();
        std::thread::Builder::new()
            .name("dlgt-claude-stderr".to_owned())
            .spawn(move || {
                retain_tail(
                    crate::reaper::StoppableOutput::new(stderr, stderr_stop),
                    &tail,
                );
                drop(stderr_closed);
            })
            .context("failed to start Claude stderr thread")?;

        let waiters = Arc::clone(&controls);
        std::thread::Builder::new()
            .name("dlgt-claude-events".to_owned())
            .spawn(move || {
                let stdout = crate::reaper::StoppableOutput::new(
                    stdout,
                    Arc::clone(&exit_watch.stop_output),
                );
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    let Ok(event) = serde_json::from_str::<Value>(&line) else {
                        continue;
                    };
                    if event.get("type").and_then(Value::as_str) == Some("control_response") {
                        let response = event.get("response").cloned().unwrap_or(Value::Null);
                        let waiter = response
                            .get("request_id")
                            .and_then(Value::as_str)
                            .and_then(|id| waiters.lock().ok()?.remove(id));
                        if let Some(waiter) = waiter {
                            let _ = waiter.send(response);
                        }
                        continue;
                    }
                    on_event(event);
                }
                drop(drained);
                crate::reaper::output_closed(pid, &exit_watch.exited);
            })
            .context("failed to start Claude event thread")?;

        Ok(Arc::new(Self {
            pid,
            writer,
            controls,
            next_control: AtomicU64::new(1),
            stderr_tail,
            stderr_done: Mutex::new(stderr_done),
            _reaper_registration: registration,
        }))
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the stderr tail is transport state"
    )]
    pub fn stderr_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|tail| tail.trim().to_owned())
            .unwrap_or_default()
    }

    /// The stderr tail of a process that has exited or is about to: waits
    /// briefly for the reader to drain what the process wrote last.
    #[expect(
        clippy::disallowed_methods,
        reason = "waits on the transport's stderr reader"
    )]
    pub fn final_stderr_tail(&self) -> String {
        if let Ok(done) = self.stderr_done.lock() {
            let _ = done.recv_timeout(STDERR_DRAIN_TIMEOUT);
        }
        self.stderr_tail()
    }

    /// Write one user message. `uuid` comes back on the replay, which is how
    /// the message is matched when the model reads it.
    pub fn send_user(&self, uuid: &str, text: &str) -> Result<()> {
        self.write_line(&json!({
            "type": "user",
            "uuid": uuid,
            "session_id": "",
            "parent_tool_use_id": null,
            "message": {"role": "user", "content": text},
        }))
    }

    /// Write one user message, waiting at most `window` for the write. Past
    /// the window the write continues in the background with the usual
    /// timeout, which stops the process if it expires, and `Ok(false)` says
    /// delivery is still in progress.
    pub fn send_user_within(
        self: &Arc<Self>,
        uuid: &str,
        text: &str,
        window: Duration,
    ) -> Result<bool> {
        let mut line = serde_json::to_vec(&json!({
            "type": "user",
            "uuid": uuid,
            "session_id": "",
            "parent_tool_use_id": null,
            "message": {"role": "user", "content": text},
        }))?;
        line.push(b'\n');
        let (written, result) = mpsc::channel();
        self.enqueue(WriteCommand {
            line,
            gate: None,
            written,
        })?;
        match result.recv_timeout(window) {
            Ok(Ok(_)) => Ok(true),
            Ok(Err(message)) => Err(anyhow!(message)),
            Err(_) => {
                let process = Arc::downgrade(self);
                let remaining = WRITE_TIMEOUT.saturating_sub(window);
                std::thread::Builder::new()
                    .name("dlgt-claude-write-watch".to_owned())
                    .spawn(move || {
                        if !matches!(result.recv_timeout(remaining), Ok(Ok(_)))
                            && let Some(process) = process.upgrade()
                        {
                            process.force_stop();
                        }
                    })
                    .context("failed to start Claude write watcher")?;
                Ok(false)
            }
        }
    }

    /// Send a control request and wait for Claude's response to it. Must not
    /// be called from the event thread, which is what delivers the response.
    #[expect(
        clippy::disallowed_methods,
        reason = "control waiters are transport state"
    )]
    pub fn control(&self, request: &Value, timeout: Duration) -> Result<Value> {
        let id = format!("dlgt_{}", self.next_control.fetch_add(1, Ordering::Relaxed));
        let (sender, receiver) = mpsc::channel();
        self.controls
            .lock()
            .map_err(|_| anyhow!("Claude control lock poisoned"))?
            .insert(id.clone(), sender);
        let subtype = request
            .get("subtype")
            .and_then(Value::as_str)
            .unwrap_or("control")
            .to_owned();
        let deadline = Instant::now() + timeout;
        if let Err(error) = self.write_line_until(
            &json!({"type": "control_request", "request_id": id, "request": request}),
            deadline,
        ) {
            if let Ok(mut controls) = self.controls.lock() {
                controls.remove(&id);
            }
            return Err(error);
        }
        let response = receiver
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| {
                if let Ok(mut controls) = self.controls.lock() {
                    controls.remove(&id);
                }
                anyhow!("Claude did not answer the {subtype} control request")
            })?;
        if response.get("subtype").and_then(Value::as_str) != Some("success") {
            bail!(
                "Claude rejected the {subtype} control request: {}",
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown error")
            );
        }
        Ok(response.get("response").cloned().unwrap_or(Value::Null))
    }

    /// Tell Claude a control request will not be answered.
    pub fn refuse(&self, request_id: &str, reason: &str) -> Result<()> {
        self.write_line_nowait(&json!({
            "type": "control_response",
            "response": {"subtype": "error", "request_id": request_id, "error": reason},
        }))
    }

    /// Queue `line` for stdin without waiting for its write, which the
    /// returned receiver reports; the writer withholds it if `gate` closed
    /// before it got to it. Refused, with nothing queued, while the writer
    /// is full or closed; stopping the process is left to the caller, since
    /// this runs inside the Hub.
    pub(crate) fn hand(
        &self,
        line: Vec<u8>,
        gate: DeliveryGate,
    ) -> std::result::Result<Receiver<std::result::Result<Written, String>>, String> {
        let (written, result) = mpsc::channel();
        let command = WriteCommand {
            line,
            gate: Some(gate),
            written,
        };
        match self.writer.try_send(command) {
            Ok(()) => Ok(result),
            Err(TrySendError::Full(_)) => Err("Claude stdin writer queue is full".to_owned()),
            Err(TrySendError::Disconnected(_)) => Err("Claude process stdin is closed".to_owned()),
        }
    }

    fn write_line(&self, value: &Value) -> Result<()> {
        self.write_line_until(value, Instant::now() + WRITE_TIMEOUT)
    }

    fn write_line_until(&self, value: &Value, deadline: Instant) -> Result<()> {
        let mut line = serde_json::to_vec(value)?;
        line.push(b'\n');
        let (written, result) = mpsc::channel();
        self.enqueue(WriteCommand {
            line,
            gate: None,
            written,
        })?;
        match result.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(message)) => Err(anyhow!(message)),
            Err(_) => {
                self.force_stop();
                Err(anyhow!("timed out writing to the Claude process"))
            }
        }
    }

    fn write_line_nowait(&self, value: &Value) -> Result<()> {
        let mut line = serde_json::to_vec(value)?;
        line.push(b'\n');
        let (written, _result) = mpsc::channel();
        self.enqueue(WriteCommand {
            line,
            gate: None,
            written,
        })
    }

    fn enqueue(&self, command: WriteCommand) -> Result<()> {
        match self.writer.try_send(command) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                self.force_stop();
                Err(anyhow!("Claude stdin writer queue is full"))
            }
            Err(TrySendError::Disconnected(_)) => {
                self.force_stop();
                Err(anyhow!("Claude process stdin is closed"))
            }
        }
    }

    pub fn stop(&self) {
        self.signal(libc::SIGTERM);
    }

    pub fn force_stop(&self) {
        self.signal(libc::SIGKILL);
    }

    fn signal(&self, signal: i32) {
        if let Ok(pid) = i32::try_from(self.pid) {
            // SAFETY: kill has no memory-safety preconditions. The process is
            // spawned as the leader of its own process group.
            unsafe {
                libc::kill(-pid, signal);
            }
        }
    }
}

impl Drop for ClaudeProcess {
    fn drop(&mut self) {
        self.force_stop();
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "the stderr tail is transport state"
)]
fn retain_tail(mut stream: impl Read, tail: &Mutex<String>) {
    let mut buffer = [0_u8; 4096];
    while let Ok(read) = stream.read(&mut buffer) {
        if read == 0 {
            break;
        }
        let Ok(mut tail) = tail.lock() else { break };
        tail.push_str(&String::from_utf8_lossy(&buffer[..read]));
        if tail.len() > STDERR_TAIL_LIMIT {
            let mut cut = tail.len() - STDERR_TAIL_LIMIT;
            while !tail.is_char_boundary(cut) {
                cut += 1;
            }
            tail.drain(..cut);
        }
    }
}

/// A user message written to stdin that the model has not read yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unread {
    pub uuid: String,
    /// The text of a steer; `None` for the execution's own prompt.
    pub steer: Option<String>,
    /// Claude dequeued the message to run it as a provider turn.
    started: bool,
}

/// What dlgt knows about the provider turns that make up one execution.
///
/// An execution is finished only when a `result` has arrived and every
/// message written for it has been replayed: a steer written during text
/// generation runs as a provider turn of its own after the current result,
/// and that turn still belongs to the execution that accepted the steer.
#[derive(Debug, Default)]
pub struct ClaudeTurns {
    /// Provider session ID observed in `system/init` before the launch was
    /// published, so initial publication binds what Claude actually reported.
    reported_session_id: Option<String>,
    /// What the provider turns of one execution accumulate. Each execution
    /// starts from a fresh one.
    run: ClaudeRun,
}

#[derive(Debug, Default)]
struct ClaudeRun {
    /// The execution these provider turns belong to, from its prompt's
    /// submission until it settles.
    execution: Option<ExecLease>,
    unread: Vec<Unread>,
    /// A provider turn is running and its `result` has not arrived.
    turn_open: bool,
    /// Claude has started this execution's own prompt. A `result` before
    /// that belongs to a turn dlgt did not start and cannot end this one.
    engaged: bool,
    result_texts: Vec<String>,
    last_assistant: Option<String>,
    failure: Option<String>,
    usage: Option<Value>,
    denials: u32,
    tools: HashMap<String, String>,
    /// The cancel that took its snapshot of the unread messages and has not
    /// been recorded yet.
    cancel_claim: Option<CancelClaim>,
}

/// One cancel attempt's hold on the steers of one execution. Only the
/// attempt that took it can release it: an attempt that wakes after its
/// execution ended must not release the claim of a cancel of the next one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CancelClaim {
    execution: ExecLease,
    attempt: u64,
}

/// Numbers cancel attempts process-wide: a counter in `ClaudeTurns` would
/// restart whenever the projection resets between executions.
static CANCEL_ATTEMPTS: AtomicU64 = AtomicU64::new(0);

/// Something only the process owner can do in response to an event.
#[derive(Debug, PartialEq, Eq)]
pub enum Action {
    /// The provider reports a different session ID than the one launched.
    Rekey(String),
    /// A canceled execution's leftover message started a provider turn.
    Interrupt { execution: ExecLease },
    /// A control request nobody can answer: an unsupported kind, or a
    /// permission request from a turn no execution owns. Left unanswered it
    /// would hold the provider forever.
    Refuse {
        request_id: String,
        reason: &'static str,
    },
}

impl ClaudeTurns {
    /// Track the execution whose prompt is written as message `uuid`.
    pub fn begin(&mut self, execution: ExecLease, uuid: &str) {
        self.run = ClaudeRun {
            execution: Some(execution),
            unread: vec![Unread {
                uuid: uuid.to_owned(),
                steer: None,
                started: false,
            }],
            turn_open: true,
            ..ClaudeRun::default()
        };
    }

    pub fn set_reported_session_id(&mut self, id: &str) {
        self.reported_session_id = Some(id.to_owned());
    }

    pub fn reported_session_id(&self) -> Option<&str> {
        self.reported_session_id.as_deref()
    }

    pub fn add_steer(&mut self, uuid: &str, text: &str) {
        self.run.unread.push(Unread {
            uuid: uuid.to_owned(),
            steer: Some(text.to_owned()),
            started: false,
        });
    }

    pub fn unread(&self) -> Vec<Unread> {
        self.run.unread.clone()
    }

    /// Snapshot the unread messages a cancel of `execution` must withdraw,
    /// and hold off steers to that execution until the cancel is recorded: a
    /// steer accepted in between would miss the snapshot and run after the
    /// interrupt. Only the execution these turns belong to can be claimed.
    pub fn claim_cancel(&mut self, execution: ExecLease) -> Option<(CancelClaim, Vec<Unread>)> {
        if self.run.execution != Some(execution) {
            return None;
        }
        let claim = CancelClaim {
            execution,
            attempt: CANCEL_ATTEMPTS.fetch_add(1, Ordering::Relaxed),
        };
        self.run.cancel_claim = Some(claim);
        Some((claim, self.unread()))
    }

    /// Release `claim`, unless a later cancel attempt has claimed since.
    pub fn release_cancel(&mut self, claim: CancelClaim) {
        if self.run.cancel_claim == Some(claim) {
            self.run.cancel_claim = None;
        }
    }

    /// Whether these turns belong to `execution` and no cancel of it holds
    /// off steers.
    pub fn accepts_steer(&self, execution: ExecLease) -> bool {
        self.run.execution == Some(execution) && !self.cancel_claimed(execution)
    }

    /// Whether a cancel of `execution` holds off steers to it.
    pub fn cancel_claimed(&self, execution: ExecLease) -> bool {
        self.run
            .cancel_claim
            .is_some_and(|claim| claim.execution == execution)
    }

    /// Drop a message written for `execution` that the provider confirmed
    /// it will never read. Messages of any other execution stay.
    pub fn discard(&mut self, state: &mut State, execution: ExecLease, uuid: &str) {
        if self.run.execution != Some(execution) {
            return;
        }
        let Some(unread) = self.take(uuid) else {
            return;
        };
        match unread.steer {
            Some(text) => {
                state.expire_steer_attempt(execution, uuid, &text);
            }
            // A prompt canceled while still queued never runs, so no result
            // will follow it.
            None if !unread.started => self.run.turn_open = false,
            None => {}
        }
    }

    pub fn discard_without_record(&mut self, uuid: &str) {
        let Some(unread) = self.take(uuid) else {
            return;
        };
        if unread.steer.is_none() && !unread.started {
            self.run.turn_open = false;
        }
    }

    fn take(&mut self, uuid: &str) -> Option<Unread> {
        let index = self
            .run
            .unread
            .iter()
            .position(|unread| unread.uuid == uuid)?;
        Some(self.run.unread.remove(index))
    }

    /// Terminalize the execution these turns belong to once nothing is left
    /// to wait for, while it still owns its Session.
    pub fn settle(&mut self, state: &mut State) -> Result<()> {
        if self.run.turn_open || !self.run.unread.is_empty() {
            return Ok(());
        }
        let Some(execution) = self
            .run
            .execution
            .filter(|&execution| state.execution_owns_session(execution))
        else {
            return Ok(());
        };
        let Some(view) = state.execution_of(execution) else {
            return Ok(());
        };
        let (turn_state, turn_id) = (view.state(), view.turn_id().to_owned());
        if state.cancel_controls_pending(execution) {
            return Ok(());
        }
        if let Some(usage) = self.run.usage.take() {
            state.set_turn_usage(execution, usage);
        }
        state.raise_denied_requests(execution, self.run.denials);
        let text = match <[String; 1]>::try_from(std::mem::take(&mut self.run.result_texts)) {
            Ok([text]) => text,
            Err(texts) => texts.join("\n\n"),
        };
        let recovered = text.is_empty() && self.run.last_assistant.is_some();
        let text = if recovered {
            self.run.last_assistant.take().unwrap_or_default()
        } else {
            text
        };
        // The lifecycle records the result event; only a report that matched
        // no execution is recorded here, as a diagnostic.
        let unmatched = if turn_state == TurnState::Canceled {
            state.settle_canceled_turn(execution, None);
            None
        } else if let Some(failure) = self.run.failure.take() {
            let error = json!({"code": "provider_error", "message": failure});
            (!state.finish_turn_if_matching(
                execution,
                None,
                TurnState::Failed,
                Some(text),
                Some(error),
            )?)
            .then_some("provider.failure_unmatched")
        } else {
            (!state.complete_turn_if_matching(execution, None, Some(text), recovered)?)
                .then_some("provider.stop_unmatched")
        };
        if let Some(kind) = unmatched {
            state.record_event(Some(execution.key()), Some(&turn_id), kind);
        }
        self.run = ClaudeRun::default();
        Ok(())
    }
}

/// Apply one Claude stream-json event to the Session. Text the execution's
/// result keeps is moved out of `event`, and the Request a permission
/// request opens is the draft `event` came with, never copied: this runs
/// inside the Hub, and the caller drops what is left once the lock is
/// released.
#[allow(clippy::too_many_lines)]
pub fn apply_event(
    state: &mut State,
    lease: GenLease,
    turns: &mut ClaudeTurns,
    event: &mut Event,
) -> Result<Vec<Action>> {
    let Event {
        value: event,
        draft,
    } = event;
    let key = lease.key();
    let Some(session) = state.session(key) else {
        return Ok(Vec::new());
    };
    state.touch_provider(key);
    let text = |name: &str| event.get(name).and_then(Value::as_str);
    let mut actions = Vec::new();
    match (text("type"), text("subtype")) {
        (Some("system"), Some("init")) => {
            if let Some(provider_id) = text("session_id") {
                if state.is_published(key) {
                    if session.id != format!("claude:{provider_id}") {
                        actions.push(Action::Rekey(provider_id.to_owned()));
                    }
                } else {
                    turns.set_reported_session_id(provider_id);
                }
            }
            if let Some(model) = text("model") {
                state.set_resolved_model(lease, model);
            }
            if let Some(source) = text("apiKeySource") {
                let auth = if source == "none" {
                    Auth::Subscription
                } else {
                    Auth::ApiKey
                };
                if state.set_auth(lease, auth) && auth == Auth::ApiKey {
                    state.append_message(
                        key,
                        MessageBody::notice(&format!(
                            "Claude authenticated with an API key ({source}), not the \
                             subscription login; this Session is billed to that key"
                        )),
                    );
                }
            }
            apply_permission_mode(state, lease, text("permissionMode"));
            if turns.run.engaged {
                confirm_started(state, turns);
            }
        }
        (Some("system"), Some("status")) => {
            apply_permission_mode(state, lease, text("permissionMode"));
        }
        (Some("system"), Some("permission_denied")) => {
            let by = if session.approvals.effective == ApprovalsMode::Auto {
                Decider::ProviderReviewer
            } else {
                Decider::ProviderPolicy
            };
            state.append_message(
                key,
                MessageBody::approval(
                    Decision::Denied,
                    by,
                    None,
                    None,
                    text("tool_name").unwrap_or("tool"),
                    text("message").unwrap_or_default(),
                ),
            );
        }
        (Some("system"), Some("api_retry")) => {
            let attempt = event.get("attempt").and_then(Value::as_u64).unwrap_or(1);
            state.record_provider_retry_event(
                Some(key),
                session.active_turn_id.as_deref(),
                attempt,
            );
        }
        (Some("assistant"), _) => apply_assistant(state, key, turns, event),
        (Some("user"), _) if event.get("isReplay").and_then(Value::as_bool) == Some(true) => {
            let Some(read) = text("uuid").and_then(|uuid| turns.take(uuid)) else {
                return Ok(actions);
            };
            turns.run.turn_open = true;
            turns.run.engaged = true;
            let Some(execution) = turns.run.execution else {
                return Ok(actions);
            };
            let canceled = state
                .execution_of(execution)
                .is_some_and(|execution| execution.state() == TurnState::Canceled);
            if canceled && state.reserve_cancel_control(execution) {
                actions.push(Action::Interrupt { execution });
            }
            match read.steer {
                Some(steer) => {
                    state.finish_steer_attempt(execution, &read.uuid, &steer, true);
                }
                None => confirm_started(state, turns),
            }
        }
        (Some("user"), _) => apply_tool_results(state, key, turns, event),
        (Some("command_lifecycle"), _) => {
            let Some(uuid) = text("command_uuid") else {
                return Ok(actions);
            };
            match text("state") {
                Some("started") => {
                    if let Some(unread) = turns.run.unread.iter_mut().find(|u| u.uuid == uuid) {
                        unread.started = true;
                        turns.run.turn_open = true;
                        turns.run.engaged = true;
                        // Claude dequeued the prompt and began the turn: that
                        // is its acceptance, ahead of the model reading it.
                        if unread.steer.is_none() {
                            confirm_started(state, turns);
                        }
                    }
                }
                Some("cancelled") => {
                    if let Some(execution) = turns.run.execution {
                        turns.discard(state, execution, uuid);
                    }
                    turns.settle(state)?;
                }
                _ => {}
            }
        }
        (Some("result"), _) if !turns.run.engaged => {
            state.record_event(
                Some(key),
                session.active_turn_id.as_deref(),
                "provider.stop_unmatched",
            );
        }
        (Some("result"), subtype) => {
            turns.run.turn_open = false;
            let failed = event.get("is_error").and_then(Value::as_bool) == Some(true)
                || subtype.is_some_and(|subtype| subtype != "success");
            if failed && turns.run.failure.is_none() {
                turns.run.failure = Some(format!(
                    "Claude turn ended with {}{}",
                    subtype.unwrap_or("an error"),
                    text("result")
                        .filter(|result| !result.is_empty())
                        .map(|result| format!(": {}", one_line(result).0))
                        .unwrap_or_default()
                ));
            }
            // Token counts only: the per-iteration breakdown is unbounded.
            if let Some(usage) = event.get("usage").and_then(Value::as_object) {
                turns.run.usage = Some(Value::Object(
                    usage
                        .iter()
                        .filter(|(_, value)| value.is_number())
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect(),
                ));
            }
            turns.run.denials += event
                .get("permission_denials")
                .and_then(Value::as_array)
                .map_or(0, |denials| {
                    u32::try_from(denials.len()).unwrap_or(u32::MAX)
                });
            if let Some(Value::String(result)) = event.get_mut("result").map(Value::take)
                && !result.is_empty()
            {
                turns.run.result_texts.push(result);
            }
            turns.settle(state)?;
        }
        (Some("control_request"), _) => {
            let Some(provider_key) = text("request_id") else {
                return Ok(actions);
            };
            let refuse = |reason| Action::Refuse {
                request_id: provider_key.to_owned(),
                reason,
            };
            if draft.is_none() {
                actions.push(refuse("dlgt does not handle this control request"));
                return Ok(actions);
            }
            let running = turns.run.execution.filter(|&execution| {
                matches!(session.state, SessionState::Busy | SessionState::Blocked)
                    && state
                        .execution_of(execution)
                        .is_some_and(|execution| execution.state() == TurnState::Running)
            });
            let opened = running.and_then(|execution| {
                let mut draft = draft.take()?;
                if draft.kind == RequestKind::Approval {
                    draft.cwd = Some(session.cwd.clone());
                }
                state.open_request(execution, draft)
            });
            if opened.is_none() {
                state.append_message(
                    key,
                    MessageBody::notice(
                        "Claude asked for permission outside any execution; the request was refused",
                    ),
                );
                actions.push(refuse("no caller is waiting on this turn"));
            }
        }
        (Some("control_cancel_request"), _) => {
            if let Some(provider_key) = text("request_id") {
                state.cancel_requests(lease, provider_key);
            }
        }
        _ => {}
    }
    Ok(actions)
}

/// Claude started the prompt of the execution these turns belong to.
fn confirm_started(state: &mut State, turns: &ClaudeTurns) {
    if let Some(execution) = turns.run.execution {
        state.mark_turn_started(execution, None);
    }
}

pub fn apply_permission_mode(state: &mut State, lease: GenLease, mode: Option<&str>) {
    let Some(mode) = mode else { return };
    let effective = match mode {
        "auto" => ApprovalsMode::Auto,
        "bypassPermissions" => ApprovalsMode::Bypass,
        _ => ApprovalsMode::Ask,
    };
    let reason = format!("provider reported permission mode {mode}");
    if state.set_effective_approvals(lease, effective, &reason)
        && state
            .session(lease.key())
            .is_some_and(|session| session.approvals.requested != effective)
    {
        state.append_message(
            lease.key(),
            MessageBody::notice(&format!(
                "approvals run as {}: {reason}",
                effective.as_str()
            )),
        );
    }
}

fn content_blocks(event: &Value) -> impl Iterator<Item = &Value> {
    event
        .pointer("/message/content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn apply_assistant(state: &mut State, key: SessionKey, turns: &mut ClaudeTurns, event: &mut Value) {
    let top_level = event.get("parent_tool_use_id").is_none_or(Value::is_null);
    let blocks = event
        .pointer_mut("/message/content")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten();
    for block in blocks {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => {
                let Some(Value::String(text)) = block.get_mut("text") else {
                    continue;
                };
                if text.trim().is_empty() {
                    continue;
                }
                state.append_message(key, MessageBody::assistant(text));
                if top_level && turns.run.engaged {
                    turns.run.last_assistant = Some(std::mem::take(text));
                }
            }
            Some("tool_use") => {
                let name = block.get("name").and_then(Value::as_str).unwrap_or("tool");
                if let Some(id) = block.get("id").and_then(Value::as_str) {
                    turns.run.tools.insert(id.to_owned(), name.to_owned());
                }
                let input = block.get("input").unwrap_or(&Value::Null);
                state.append_message(key, MessageBody::tool_call(name, &input_summary(input)));
            }
            _ => {}
        }
    }
}

fn apply_tool_results(state: &mut State, key: SessionKey, turns: &mut ClaudeTurns, event: &Value) {
    for block in content_blocks(event) {
        if block.get("type").and_then(Value::as_str) != Some("tool_result") {
            continue;
        }
        let tool = block
            .get("tool_use_id")
            .and_then(Value::as_str)
            .and_then(|id| turns.run.tools.remove(id))
            .unwrap_or_else(|| "tool".to_owned());
        let ok = block.get("is_error").and_then(Value::as_bool) != Some(true);
        let output = match block.get("content") {
            Some(Value::String(text)) => brief(text),
            Some(Value::Array(parts)) => brief(
                &parts
                    .iter()
                    .filter_map(|part| part.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => brief(""),
        };
        state.append_message(key, MessageBody::tool_result(&tool, ok, &output));
    }
}

/// The one field of a tool input that says what the call does.
pub fn input_summary(input: &Value) -> String {
    const KEYS: [&str; 8] = [
        "command",
        "file_path",
        "path",
        "pattern",
        "url",
        "query",
        "prompt",
        "description",
    ];
    KEYS.iter()
        .find_map(|key| input.get(key).and_then(Value::as_str))
        .or_else(|| {
            input
                .pointer("/questions/0/question")
                .and_then(Value::as_str)
        })
        .map_or_else(
            || {
                if input.is_null() {
                    String::new()
                } else {
                    input.to_string()
                }
            },
            str::to_owned,
        )
}

/// First line of a tool's output, short enough to scan.
pub fn brief(output: &str) -> String {
    let line = output
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default();
    let mut end = line.len().min(RESULT_SUMMARY_LIMIT);
    while !line.is_char_boundary(end) {
        end -= 1;
    }
    line[..end].to_owned()
}

/// A Claude stream-json event made ready for the Hub before its lock is
/// taken: a `can_use_tool` control request comes with the Request it asks
/// for, drafted from the event itself.
pub struct Event {
    value: Value,
    draft: Option<RequestDraft>,
}

impl Event {
    pub fn new(mut value: Value) -> Self {
        let draft = tool_request(&mut value);
        Self { value, draft }
    }
}

/// Draft the Request a `can_use_tool` control request asks for, moving its
/// tool input out of `event` rather than copying it: the input can be any
/// size, and the Hub only stores the draft. The Hub fills in an approval's
/// working directory, which is the Session's.
fn tool_request(event: &mut Value) -> Option<RequestDraft> {
    if event.get("type").and_then(Value::as_str) != Some("control_request") {
        return None;
    }
    let provider_key = event.get("request_id").and_then(Value::as_str)?.to_owned();
    let request = event.get_mut("request")?;
    if request.get("subtype").and_then(Value::as_str) != Some("can_use_tool") {
        return None;
    }
    let input = request.get_mut("input").map_or(Value::Null, Value::take);
    let tool = request
        .get("tool_name")
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_owned();
    let questions = input
        .get("questions")
        .and_then(Value::as_array)
        .filter(|questions| tool == "AskUserQuestion" && !questions.is_empty());
    if let Some(questions) = questions {
        let texts = questions
            .iter()
            .filter_map(|question| question.get("question").and_then(Value::as_str))
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let choices = if let [question] = questions.as_slice() {
            question
                .get("options")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|option| option.get("label").and_then(Value::as_str))
                .map(str::to_owned)
                .collect()
        } else {
            Vec::new()
        };
        return Some(RequestDraft {
            kind: RequestKind::Question,
            provider_key,
            tool,
            summary: String::new(),
            input,
            cwd: None,
            reason: None,
            text: Some(texts.join("\n")),
            provider: ProviderRequest::ClaudeQuestion { questions: texts },
            choices,
        });
    }
    Some(RequestDraft {
        kind: RequestKind::Approval,
        provider_key,
        provider: ProviderRequest::ClaudeTool,
        tool,
        summary: input_summary(&input),
        input,
        cwd: None,
        reason: ["decision_reason", "description"]
            .iter()
            .find_map(|key| request.get(key).and_then(Value::as_str))
            .map(str::to_owned),
        text: None,
        choices: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use std::sync::Arc;

    use super::{Action, ClaudeTurns, Event, apply_event};
    use crate::protocol::{ApprovalsMode, Auth, SessionState, TurnState};
    use crate::state::{ExecLease, ExecView, FrozenResult, NewSession, State};

    const SESSION: &str = "claude:s1";

    fn busy_session(approvals: ApprovalsMode) -> (State, ClaudeTurns) {
        let mut store = State::default();
        store
            .insert_session(&NewSession {
                id: SESSION,
                alias: "@worker",
                title: "worker",
                agent: "claude",
                cwd: "/work",
                model: None,
                effort: None,
                harness_options: &[],
                approvals,
            })
            .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
        assert!(store.set_session_running(store.key(SESSION)));
        assert!(store.set_session_state(store.key(SESSION), SessionState::Idle));
        let execution = store
            .insert_turn("turn_1", store.key(SESSION))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        assert!(store.set_session_state(store.key(SESSION), SessionState::Busy));
        let mut turns = ClaudeTurns::default();
        turns.begin(execution, "u-prompt");
        (store, turns)
    }

    fn apply(store: &mut State, turns: &mut ClaudeTurns, event: &Value) -> Vec<Action> {
        apply_in_place(store, turns, &mut event.clone())
    }

    /// Apply `event` as the runtime does, letting the Session take what it
    /// keeps out of it.
    fn apply_in_place(
        store: &mut State,
        turns: &mut ClaudeTurns,
        event: &mut Value,
    ) -> Vec<Action> {
        let lease = store.lease(store.key(SESSION));
        apply_event(store, lease, turns, &mut Event::new(std::mem::take(event)))
            .unwrap_or_else(|error| panic!("failed to apply an event: {error}"))
    }

    /// The execution the Session runs now.
    fn running(store: &State) -> ExecLease {
        store
            .active_execution(store.lease(store.key(SESSION)))
            .unwrap_or_else(|| panic!("no execution is running"))
    }

    fn queue_steer(store: &mut State, turns: &mut ClaudeTurns, uuid: &str, text: &str) {
        assert!(store.begin_steer_attempt(running(store), uuid, text));
        turns.add_steer(uuid, text);
    }

    fn replay(uuid: &str) -> Value {
        json!({"type": "user", "uuid": uuid, "isReplay": true,
               "message": {"role": "user", "content": "x"}})
    }

    fn lifecycle(uuid: &str, state: &str) -> Value {
        json!({"type": "command_lifecycle", "command_uuid": uuid, "state": state})
    }

    fn result(text: &str) -> Value {
        json!({"type": "result", "subtype": "success", "is_error": false, "result": text,
               "usage": {"input_tokens": 1}, "permission_denials": []})
    }

    fn interrupted() -> Value {
        json!({"type": "result", "subtype": "error_during_execution", "is_error": true,
               "result": null, "permission_denials": []})
    }

    fn assistant(text: &str) -> Value {
        json!({"type": "assistant", "parent_tool_use_id": null,
               "message": {"content": [{"type": "text", "text": text}]}})
    }

    fn state(store: &State) -> SessionState {
        store
            .get_session(SESSION)
            .unwrap_or_else(|| panic!("session missing"))
            .state
    }

    fn turn(store: &State) -> ExecView<'_> {
        store
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"))
    }

    fn turn_result(store: &State) -> Arc<FrozenResult> {
        turn(store)
            .result()
            .cloned()
            .unwrap_or_else(|| panic!("turn has no result"))
    }

    fn messages(store: &State) -> Vec<Value> {
        let uid = store.key(SESSION);
        store
            .messages_after(uid, 0, 64)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .collect()
    }

    #[test]
    fn a_turn_is_confirmed_when_claude_starts_it_and_ends_on_its_result() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &lifecycle("u-prompt", "queued"));
        assert!(turn(&store).started_at_ms().is_none());
        apply(&mut store, &mut turns, &lifecycle("u-prompt", "started"));
        assert_eq!(turn(&store).state(), TurnState::Running);
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "init", "session_id": "s1",
                    "apiKeySource": "none"}),
        );
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "assistant", "parent_tool_use_id": null, "message": {"content": [
                {"type": "thinking", "thinking": "hidden"},
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "cargo test"}},
            ]}}),
        );
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "42 passed\nfinished"},
            ]}}),
        );
        apply(&mut store, &mut turns, &assistant("Found one race."));
        assert_eq!(state(&store), SessionState::Busy);
        apply(&mut store, &mut turns, &result("Found one race."));

        let result = turn_result(&store);
        assert_eq!(result.status(), TurnState::Completed);
        assert_eq!(result.final_message(), Some("Found one race."));
        assert!(!result.final_text_recovered());
        assert_eq!(result.usage(), Some(&json!({"input_tokens": 1})));
        assert_eq!(state(&store), SessionState::Idle);
        let messages = messages(&store);
        assert_eq!(
            messages
                .iter()
                .map(|message| message["kind"].as_str().unwrap_or_default())
                .collect::<Vec<_>>(),
            ["tool_call", "tool_result", "assistant"],
            "reasoning is never a message"
        );
        assert_eq!(messages[0]["tool"], "Bash");
        assert_eq!(messages[0]["summary"], "cargo test");
        assert_eq!(messages[1]["tool"], "Bash");
        assert_eq!(messages[1]["ok"], true);
        assert_eq!(messages[1]["summary"], "42 passed");
    }

    #[test]
    fn a_steer_read_after_a_tool_call_stays_inside_the_same_provider_turn() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        queue_steer(&mut store, &mut turns, "u-steer", "also say BANANA");
        apply(&mut store, &mut turns, &lifecycle("u-steer", "queued"));
        apply(&mut store, &mut turns, &replay("u-steer"));
        assert_eq!(state(&store), SessionState::Busy);
        apply(&mut store, &mut turns, &result("DONE BANANA"));

        assert_eq!(turn(&store).state(), TurnState::Completed);
        assert_eq!(turn_result(&store).final_message(), Some("DONE BANANA"));
        let messages = messages(&store);
        assert_eq!(messages[0]["kind"], "steer");
        assert_eq!(messages[0]["delivered"], false);
        assert_eq!(messages[1]["delivered"], true);
        assert_eq!(messages[1]["text"], "also say BANANA");
    }

    #[test]
    fn an_execution_stays_busy_until_every_accepted_steer_has_run() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        queue_steer(&mut store, &mut turns, "u-steer", "then say PAPAYA");
        // The model was only generating text, so the steer is not read
        // before this turn's result.
        apply(&mut store, &mut turns, &result("STORY_END"));
        assert_eq!(
            state(&store),
            SessionState::Busy,
            "a result with an unread steer does not end the execution"
        );
        assert_eq!(turn(&store).state(), TurnState::Running);

        apply(&mut store, &mut turns, &lifecycle("u-steer", "started"));
        apply(&mut store, &mut turns, &replay("u-steer"));
        assert_eq!(state(&store), SessionState::Busy);
        apply(&mut store, &mut turns, &result("PAPAYA"));

        let result = turn_result(&store);
        assert_eq!(result.status(), TurnState::Completed);
        assert_eq!(
            result.final_message(),
            Some("STORY_END\n\nPAPAYA"),
            "the continuation belongs to the execution that accepted the steer"
        );
        assert_eq!(state(&store), SessionState::Idle);
        assert_eq!(result.execution_seq(), 1);
    }

    #[test]
    fn a_canceled_execution_discards_its_unread_steer_and_settles_on_the_result() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        queue_steer(&mut store, &mut turns, "u-steer", "extra");
        assert!(store.cancel_turn(store.exec("turn_1")));
        // Claude confirms it dropped the queued message, then the interrupted
        // turn reports its result.
        apply(&mut store, &mut turns, &lifecycle("u-steer", "cancelled"));
        assert_eq!(state(&store), SessionState::Quiescing);
        assert!(turns.unread().is_empty());
        apply(&mut store, &mut turns, &interrupted());

        assert_eq!(turn(&store).state(), TurnState::Canceled);
        assert_eq!(state(&store), SessionState::Idle);
        let messages = messages(&store);
        assert_eq!(messages[0]["kind"], "steer");
        assert_eq!(messages[0]["delivered"], false);
        assert_eq!(messages[1]["delivered"], false);
        assert_eq!(messages[1]["expired"], true);
    }

    #[test]
    fn a_cancel_that_wakes_after_its_execution_ended_keeps_the_next_cancels_claim() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        let first = running(&store);
        let Some((late, _)) = turns.claim_cancel(first) else {
            panic!("the running execution could not be claimed");
        };
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &result("done"));
        let second = store
            .insert_turn("turn_2", store.key(SESSION))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        turns.begin(second, "u-second");
        assert!(
            turns.claim_cancel(first).is_none(),
            "a cancel of execution 1 claimed the messages of execution 2"
        );
        let Some((current, _)) = turns.claim_cancel(second) else {
            panic!("the next execution could not be claimed");
        };

        turns.release_cancel(late);
        assert!(
            turns.cancel_claimed(second),
            "a cancel of execution 1 released the claim of execution 2"
        );
        assert!(!turns.cancel_claimed(first));
        turns.release_cancel(current);
        assert!(!turns.cancel_claimed(second));
    }

    #[test]
    fn a_leftover_message_that_starts_a_turn_after_a_cancel_is_interrupted_again() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        queue_steer(&mut store, &mut turns, "u-steer", "extra");
        let execution = running(&store);
        assert!(store.cancel_execution(execution, 1));
        apply(&mut store, &mut turns, &interrupted());
        assert_eq!(
            state(&store),
            SessionState::Quiescing,
            "the Session is not idle while a written message can still start a turn"
        );
        assert_eq!(
            apply(&mut store, &mut turns, &replay("u-steer")),
            [Action::Interrupt { execution }]
        );
        apply(&mut store, &mut turns, &interrupted());
        assert_eq!(state(&store), SessionState::Quiescing);
        assert!(!store.finish_cancel_control(store.exec("turn_1")));
        assert!(!store.finish_cancel_control(store.exec("turn_1")));
        turns
            .settle(&mut store)
            .unwrap_or_else(|error| panic!("failed to settle cancel: {error}"));
        assert_eq!(state(&store), SessionState::Idle);
        assert_eq!(turn(&store).state(), TurnState::Canceled);
    }

    #[test]
    fn a_prompt_canceled_while_still_queued_settles_without_a_result() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        assert!(store.cancel_turn(store.exec("turn_1")));
        apply(&mut store, &mut turns, &lifecycle("u-prompt", "cancelled"));
        assert_eq!(state(&store), SessionState::Idle);
        assert_eq!(turn(&store).state(), TurnState::Canceled);
    }

    #[test]
    fn a_result_from_a_turn_dlgt_did_not_start_cannot_end_a_new_execution() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &lifecycle("u-prompt", "queued"));
        // A provider turn that was already running reports its result while
        // this execution's prompt is still waiting to start.
        apply(&mut store, &mut turns, &result("someone else's answer"));
        assert_eq!(state(&store), SessionState::Busy);
        assert_eq!(turn(&store).state(), TurnState::Submitted);

        apply(&mut store, &mut turns, &lifecycle("u-prompt", "started"));
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &result("the real answer"));
        assert_eq!(turn_result(&store).final_message(), Some("the real answer"));
        assert_eq!(state(&store), SessionState::Idle);
    }

    #[test]
    fn text_from_a_turn_dlgt_did_not_start_is_never_recovered_as_the_answer() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &lifecycle("u-prompt", "queued"));
        apply(&mut store, &mut turns, &assistant("someone else's answer"));
        apply(&mut store, &mut turns, &result("someone else's answer"));

        apply(&mut store, &mut turns, &lifecycle("u-prompt", "started"));
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &result(""));
        let result = turn_result(&store);
        assert_eq!(result.status(), TurnState::Completed);
        assert_ne!(result.final_message(), Some("someone else's answer"));
        assert!(!result.final_text_recovered());
    }

    #[test]
    fn an_error_result_fails_the_execution_and_keeps_the_session_usable() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "result", "subtype": "success", "is_error": true,
                    "result": "API Error: overloaded"}),
        );
        let result = turn_result(&store);
        assert_eq!(result.status(), TurnState::Failed);
        assert!(result.error().is_some_and(|error| {
            error["message"]
                .as_str()
                .is_some_and(|message| message.contains("API Error: overloaded"))
        }));
        assert_eq!(state(&store), SessionState::Idle);
    }

    #[test]
    fn a_result_without_text_recovers_the_last_assistant_message() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &assistant("the streamed answer"));
        apply(&mut store, &mut turns, &result(""));
        let result = turn_result(&store);
        assert_eq!(result.status(), TurnState::Completed);
        assert_eq!(result.final_message(), Some("the streamed answer"));
        assert!(result.final_text_recovered());
    }

    #[test]
    fn a_result_keeps_the_text_claude_reported_without_copying_it() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        let mut reported = result("the reported answer");
        let reported_at = reported["result"].as_str().map(str::as_ptr);
        apply_in_place(&mut store, &mut turns, &mut reported);
        let settled = turn_result(&store);
        assert_eq!(settled.final_message(), Some("the reported answer"));
        assert_eq!(settled.final_message().map(str::as_ptr), reported_at);

        // A result an unread steer holds keeps the same text once it settles.
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        queue_steer(&mut store, &mut turns, "u-steer", "more");
        let mut reported = result("the held answer");
        let reported_at = reported["result"].as_str().map(str::as_ptr);
        apply_in_place(&mut store, &mut turns, &mut reported);
        assert_eq!(
            turn(&store).state(),
            TurnState::Running,
            "the unread steer did not hold the result"
        );
        apply(&mut store, &mut turns, &lifecycle("u-steer", "cancelled"));
        let settled = turn_result(&store);
        assert_eq!(settled.final_message(), Some("the held answer"));
        assert_eq!(settled.final_message().map(str::as_ptr), reported_at);
    }

    #[test]
    fn a_result_without_text_keeps_the_streamed_answer_without_copying_it() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        let mut streamed = assistant("the streamed answer");
        let streamed_at = streamed
            .pointer("/message/content/0/text")
            .and_then(Value::as_str)
            .map(str::as_ptr);
        apply_in_place(&mut store, &mut turns, &mut streamed);
        apply(&mut store, &mut turns, &result(""));
        let settled = turn_result(&store);
        assert_eq!(settled.final_message(), Some("the streamed answer"));
        assert!(settled.final_text_recovered());
        assert_eq!(settled.final_message().map(str::as_ptr), streamed_at);
        assert_eq!(
            messages(&store)
                .last()
                .and_then(|message| message["text"].as_str()),
            Some("the streamed answer"),
            "the streamed answer is still a message"
        );
    }

    #[test]
    fn the_session_id_claude_reported_outlives_each_execution() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        // What an unpublished launch's `system/init` records.
        turns.set_reported_session_id("reported-id");
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &result("first"));
        assert_eq!(state(&store), SessionState::Idle);
        assert_eq!(turns.reported_session_id(), Some("reported-id"));

        let second = store
            .insert_turn("turn_2", store.key(SESSION))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        turns.begin(second, "u-second");
        assert_eq!(turns.reported_session_id(), Some("reported-id"));
    }

    #[test]
    fn a_permission_request_blocks_until_answered_or_withdrawn() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "control_request", "request_id": "p1", "request": {
                "subtype": "can_use_tool", "tool_name": "Bash",
                "input": {"command": "touch probe.txt", "description": "Create a file"},
                "description": "Create a file"}}),
        );
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "control_request", "request_id": "p2", "request": {
                "subtype": "can_use_tool", "tool_name": "AskUserQuestion",
                "requires_user_interaction": true,
                "input": {"questions": [{"question": "Which color?", "header": "Color",
                    "options": [{"label": "Red"}, {"label": "Blue"}], "multiSelect": false}]}}}),
        );
        assert_eq!(state(&store), SessionState::Blocked);
        let uid = store.key(SESSION);
        let pending = store.open_requests(uid);
        let approval = pending[0].public();
        assert_eq!(approval["kind"], "approval");
        assert_eq!(approval["tool"], "Bash");
        assert_eq!(approval["summary"], "touch probe.txt");
        assert_eq!(approval["cwd"], "/work");
        assert_eq!(approval["reason"], "Create a file");
        let question = pending[1].public();
        assert_eq!(question["kind"], "question");
        assert_eq!(question["text"], "Which color?");
        assert_eq!(
            question["choices"],
            json!([
                {"index": 1, "label": "Red"},
                {"index": 2, "label": "Blue"},
            ])
        );

        for withdrawn in ["p1", "p2"] {
            apply(
                &mut store,
                &mut turns,
                &json!({"type": "control_cancel_request", "request_id": withdrawn}),
            );
        }
        assert!(store.open_requests(uid).is_empty());
        assert_eq!(state(&store), SessionState::Busy);
    }

    #[test]
    fn a_permissions_tool_input_is_kept_as_it_came_never_copied() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        let command = "x".repeat(2 * 1024 * 1024);
        let sent = command.as_ptr();
        let mut asked = json!({"type": "control_request", "request_id": "p1", "request": {
            "subtype": "can_use_tool", "tool_name": "Bash", "input": {}}});
        asked["request"]["input"]["command"] = Value::String(command);
        apply_in_place(&mut store, &mut turns, &mut asked);

        let pending = store.open_requests(store.key(SESSION));
        let kept = pending[0].draft.input["command"].as_str().map(str::as_ptr);
        assert_eq!(kept, Some(sent), "the tool input was copied");
    }

    #[test]
    fn a_control_request_nobody_can_answer_is_refused_instead_of_left_hanging() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        assert_eq!(
            apply(
                &mut store,
                &mut turns,
                &json!({"type": "control_request", "request_id": "h1",
                        "request": {"subtype": "hook_callback"}}),
            ),
            [Action::Refuse {
                request_id: "h1".to_owned(),
                reason: "dlgt does not handle this control request",
            }]
        );
        assert_eq!(state(&store), SessionState::Busy);

        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &result("done"));
        let orphan = apply(
            &mut store,
            &mut turns,
            &json!({"type": "control_request", "request_id": "p9", "request": {
                "subtype": "can_use_tool", "tool_name": "Bash", "input": {"command": "ls"}}}),
        );
        assert!(matches!(
            orphan.as_slice(),
            [Action::Refuse { request_id, .. }] if request_id == "p9"
        ));
        assert_eq!(
            state(&store),
            SessionState::Idle,
            "an idle Session is never blocked"
        );
    }

    #[test]
    fn the_mode_and_login_claude_reports_are_recorded_and_announced() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Auto);
        let actions = apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "init", "session_id": "s1",
                    "model": "claude-haiku-4-5", "permissionMode": "auto",
                    "apiKeySource": "ANTHROPIC_API_KEY"}),
        );
        assert!(actions.is_empty());
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "status", "permissionMode": "default"}),
        );
        let session = store
            .get_session(SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(session.auth, Some(Auth::ApiKey));
        assert_eq!(session.resolved_model.as_deref(), Some("claude-haiku-4-5"));
        assert_eq!(session.approvals.requested, ApprovalsMode::Auto);
        assert_eq!(session.approvals.effective, ApprovalsMode::Ask);
        assert_eq!(
            session.approvals.reason.as_deref(),
            Some("provider reported permission mode default")
        );
        let notices = messages(&store);
        assert_eq!(notices.len(), 2);
        assert!(notices.iter().all(|notice| notice["kind"] == "notice"));
        assert!(
            notices[0]["text"]
                .as_str()
                .is_some_and(|text| text.contains("API key"))
        );
    }

    #[test]
    fn api_key_auth_is_observed_without_stopping_the_session() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Auto);
        apply(&mut store, &mut turns, &lifecycle("u-prompt", "started"));
        let actions = apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "init", "session_id": "s1",
                    "apiKeySource": "apiKeyHelper"}),
        );
        assert!(actions.is_empty());
        assert_eq!(turn(&store).state(), TurnState::Running);
        let session = store
            .get_session(SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(session.state, SessionState::Busy);
        assert_eq!(session.auth, Some(Auth::ApiKey));
        assert!(
            messages(&store)
                .iter()
                .any(|message| message["kind"] == "notice")
        );
    }

    #[test]
    fn missing_auth_observation_does_not_block_a_session() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Auto);
        let actions = apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "init", "session_id": "s1",
                    "model": "claude-test", "permissionMode": "auto"}),
        );
        assert!(actions.is_empty());
        assert_eq!(turn(&store).state(), TurnState::Submitted);
        assert_eq!(
            store.get_session(SESSION).and_then(|session| session.auth),
            None
        );
    }

    #[test]
    fn process_auth_mode_and_model_survive_turn_settlement() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "init", "session_id": "s1",
                    "model": "claude-test", "permissionMode": "auto", "apiKeySource": "none"}),
        );
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(&mut store, &mut turns, &result("first"));
        let session = store
            .get_session(SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(session.auth, Some(Auth::Subscription));
        assert_eq!(session.resolved_model.as_deref(), Some("claude-test"));
        assert_eq!(session.approvals.effective, ApprovalsMode::Auto);

        let second = store
            .insert_turn("turn_2", store.key(SESSION))
            .unwrap_or_else(|error| panic!("failed to insert second turn: {error}"));
        assert!(store.set_session_state(store.key(SESSION), SessionState::Busy));
        turns.begin(second, "u-second");
        apply(&mut store, &mut turns, &replay("u-second"));
        apply(&mut store, &mut turns, &result("second"));
        let session = store
            .get_session(SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(session.auth, Some(Auth::Subscription));
        assert_eq!(session.resolved_model.as_deref(), Some("claude-test"));
        assert_eq!(session.approvals.effective, ApprovalsMode::Auto);
    }

    #[test]
    fn a_subscription_login_is_reported_without_a_notice() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "init", "session_id": "s1",
                    "permissionMode": "default", "apiKeySource": "none"}),
        );
        assert_eq!(
            store.get_session(SESSION).and_then(|session| session.auth),
            Some(Auth::Subscription)
        );
        assert!(messages(&store).is_empty());
    }

    #[test]
    fn a_provider_side_denial_is_an_approval_message_and_is_counted() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        apply(&mut store, &mut turns, &replay("u-prompt"));
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "system", "subtype": "permission_denied", "tool_name": "Bash",
                    "message": "touch needs approval"}),
        );
        apply(
            &mut store,
            &mut turns,
            &json!({"type": "result", "subtype": "success", "is_error": false, "result": "I could not.",
                    "permission_denials": [{"tool_name": "Bash"}]}),
        );
        let denial = &messages(&store)[0];
        assert_eq!(denial["kind"], "approval");
        assert_eq!(denial["decision"], "denied");
        assert_eq!(denial["by"], "provider_policy");
        let result = turn_result(&store);
        assert_eq!(result.status(), TurnState::Completed);
        assert_eq!(
            result.denied_requests(),
            1,
            "a completed result still says a needed tool was denied"
        );
    }

    #[test]
    fn a_rotated_provider_session_id_asks_for_a_rekey() {
        let (mut store, mut turns) = busy_session(ApprovalsMode::Ask);
        assert_eq!(
            apply(
                &mut store,
                &mut turns,
                &json!({"type": "system", "subtype": "init", "session_id": "s2"}),
            ),
            [Action::Rekey("s2".to_owned())]
        );
    }
}
