#![expect(
    clippy::disallowed_methods,
    reason = "transport internals: pending requests, terminal turns, and the write queue"
)]

//! Codex transport: one `codex app-server` process per Session, driven with
//! JSON-RPC over its stdio. There is no terminal and no remote TUI.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::process::CommandExt as _;
use std::path::Path;
use std::process::{ChildStdin, Command, Stdio};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Map, Value, json};

use crate::provider::codex_program;
use crate::providers::{ProviderStdin, Written};
use crate::reaper::{Reaper, Registration};
use crate::requests::DeliveryGate;

const REQUEST_TIMEOUT: Duration = Duration::from_mins(1);
const RESUME_TIMEOUT: Duration = Duration::from_secs(10);
const TURN_RECONCILE_INTERVAL: Duration = Duration::from_millis(250);
const TURN_RECONCILE_READ_TIMEOUT: Duration = Duration::from_secs(5);
const STDERR_TAIL_LIMIT: usize = 4096;
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Server requests that become Requests for the caller to answer. Anything
/// else is refused on the spot, because nobody would ever answer it.
const CALLER_REQUESTS: [&str; 5] = [
    "item/commandExecution/requestApproval",
    "item/fileChange/requestApproval",
    "item/permissions/requestApproval",
    "item/tool/requestUserInput",
    "mcpServer/elicitation/request",
];

/// Takes each message the app-server sent, with the bytes of the JSON line
/// it came as, and says whether dlgt took it: a server request it refuses
/// gets an error reply, and a turn's end it did not keep is not counted seen.
type NotificationHandler = Arc<dyn Fn(Value, usize) -> bool + Send + Sync>;

enum ReplyEvent<'a> {
    Ok(u64, &'a Value),
    Error,
    Abandoned(u64),
}

type OnReply = Box<dyn FnOnce(ReplyEvent<'_>) + Send>;

struct PendingRequest {
    reply: Sender<Result<Value, String>>,
    /// Runs on the reader thread before it reads the next message.
    on_reply: Option<OnReply>,
}

type Pending = Arc<Mutex<HashMap<u64, PendingRequest>>>;

/// The reply dlgt awaits to a request it rendered for the app-server.
pub(crate) struct AwaitedReply {
    id: u64,
    method: &'static str,
    timeout: Duration,
    reply: Receiver<Result<Value, String>>,
}

#[derive(Debug)]
enum WriteCommand {
    /// A line, the gate it waits behind if any, and where to report what
    /// became of it.
    Message {
        line: Vec<u8>,
        gate: Option<DeliveryGate>,
        written: Option<Sender<Result<Written, String>>>,
    },
    Close,
}

/// The provider turns a connection saw end, by thread and turn ID: an
/// app-server can report the turns of other threads than the Session's, and
/// a turn ID names a turn only within its thread.
type TerminalTurns = Arc<Mutex<HashSet<(String, String)>>>;

pub struct CodexConnection {
    pid: u32,
    writer: Sender<WriteCommand>,
    closed: Arc<AtomicBool>,
    pending: Pending,
    next_id: AtomicU64,
    handler: NotificationHandler,
    terminal_turns: TerminalTurns,
    unconfirmed_ends: UnconfirmedEnds,
    stderr_tail: Arc<Mutex<String>>,
    _reaper_registration: Registration,
}

impl CodexConnection {
    #[allow(clippy::too_many_lines)]
    pub fn connect(
        handler: NotificationHandler,
        environment: Option<&HashMap<String, String>>,
        cwd: Option<&Path>,
        args: &[String],
        startup_timeout: Duration,
        reaper: &Arc<Reaper>,
    ) -> Result<Arc<Self>> {
        let mut command = Command::new(codex_program());
        if let Some(environment) = environment {
            command.env_clear().envs(environment);
        }
        if let Some(cwd) = cwd {
            command.current_dir(cwd);
        }
        let mut child = command
            .args(args)
            .process_group(0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("failed to start the managed Codex app-server")?;
        let pid = child.id();
        let reaper_registration = reaper.watch(pid)?;
        let stdin = child
            .stdin
            .take()
            .context("Codex app-server stdin was unavailable")?;
        let stdout = child
            .stdout
            .take()
            .context("Codex app-server child was unavailable")?;
        let stderr = child
            .stderr
            .take()
            .context("Codex app-server child was unavailable")?;
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        let terminal_turns = Arc::new(Mutex::new(HashSet::new()));
        let unconfirmed_ends = UnconfirmedEnds::default();
        let stderr_tail = Arc::new(Mutex::new(String::new()));
        let closed = Arc::new(AtomicBool::new(false));
        let writer = spawn_writer(stdin, Arc::clone(&closed), pid)?;

        let (drained, drained_signal) = std::sync::mpsc::channel::<()>();
        let exit_handler = Arc::clone(&handler);
        let exit_pending = Arc::clone(&pending);
        let exit_closed = Arc::clone(&closed);
        let exit_watch =
            crate::reaper::watch_exit(child, "dlgt-codex-exit", drained_signal, move |status| {
                let reason = status.map_or_else(
                    || "Codex app-server closed the connection".to_owned(),
                    |status| format!("Codex app-server exited: {status}"),
                );
                fail_pending(&exit_pending, &reason);
                exit_closed.store(true, Ordering::Release);
                let closed = transport_closed(&reason);
                let bytes = wire_len(&closed);
                exit_handler(closed, bytes);
            })?;

        let tail = Arc::clone(&stderr_tail);
        let stderr_stop = Arc::clone(&exit_watch.stop_output);
        std::thread::Builder::new()
            .name("dlgt-codex-stderr".to_owned())
            .spawn(move || {
                retain_tail(
                    crate::reaper::StoppableOutput::new(stderr, stderr_stop),
                    &tail,
                );
            })
            .context("failed to start Codex stderr thread")?;

        let io_handler = Arc::clone(&handler);
        let io_pending = Arc::clone(&pending);
        let io_terminal_turns = Arc::clone(&terminal_turns);
        let io_writer = writer.clone();
        std::thread::Builder::new()
            .name("dlgt-codex-app-server".to_owned())
            .spawn(move || {
                let stdout = crate::reaper::StoppableOutput::new(
                    stdout,
                    Arc::clone(&exit_watch.stop_output),
                );
                for line in BufReader::new(stdout).lines() {
                    let Ok(line) = line else { break };
                    if line.trim().is_empty() {
                        continue;
                    }
                    match serde_json::from_str::<Value>(&line) {
                        Ok(message) => dispatch_message(
                            &io_writer,
                            &io_pending,
                            &io_handler,
                            &io_terminal_turns,
                            message,
                            line.len(),
                        ),
                        Err(error) => {
                            io_handler(
                                json!({
                                    "method": "dlgt/protocol/error",
                                    "params": {"message": error.to_string()},
                                }),
                                line.len(),
                            );
                        }
                    }
                }
                drop(drained);
                crate::reaper::output_closed(pid, &exit_watch.exited);
            })
            .context("failed to start Codex app-server I/O thread")?;

        let connection = Arc::new(Self {
            pid,
            writer,
            closed,
            pending,
            next_id: AtomicU64::new(1),
            handler,
            terminal_turns,
            unconfirmed_ends,
            stderr_tail,
            _reaper_registration: reaper_registration,
        });
        connection.initialize(startup_timeout)?;
        Ok(connection)
    }

    fn initialize(&self, startup_timeout: Duration) -> Result<()> {
        self.request_within(
            "initialize",
            json!({
                "clientInfo": {
                    "name": "dlgt",
                    "title": "dlgt",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "capabilities": {
                    "experimentalApi": true,
                    "requestAttestation": false,
                },
            }),
            startup_timeout,
        )?;
        self.notify("initialized", json!({}))
    }

    pub fn stderr_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .map(|tail| tail.trim().to_owned())
            .unwrap_or_default()
    }

    /// Start a new thread and return its ID together with what the provider
    /// resolved the launch selection to.
    pub fn start_thread(&self, params: Value, timeout: Duration) -> Result<(String, Value)> {
        let response = self.request_within("thread/start", params, timeout)?;
        let thread_id = response
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .context("Codex thread/start response had no thread id")?;
        Ok((thread_id, response))
    }

    /// Load a stored thread into this app-server.
    pub fn resume_thread(&self, params: &Value, timeout: Duration) -> Result<Value> {
        let deadline = std::time::Instant::now() + RESUME_TIMEOUT.min(timeout);
        loop {
            match self.request_within("thread/resume", params.clone(), timeout) {
                Ok(response) => return Ok(response),
                Err(error)
                    if is_rollout_not_ready(&error.to_string())
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// `on_started` receives the provider turn ID on the reader thread, so
    /// the turn is bound before any later message that names it is handled.
    pub fn start_turn(
        &self,
        thread_id: &str,
        prompt: &str,
        on_started: impl FnOnce(&str) + Send + 'static,
    ) -> Result<String> {
        let response = self.request_with(
            "turn/start",
            json!({"threadId": thread_id, "input": [text_input(prompt)]}),
            REQUEST_TIMEOUT,
            Some(Box::new(move |reply: ReplyEvent<'_>| {
                if let ReplyEvent::Ok(_, result) = reply
                    && let Some(turn_id) = started_turn_id(result)
                {
                    on_started(turn_id);
                }
            })),
        )?;
        started_turn_id(&response)
            .map(str::to_owned)
            .context("Codex turn/start response had no turn id")
    }

    /// Add input to the turn that is already running.
    pub fn steer_turn(&self, thread_id: &str, turn_id: &str, text: &str) -> Result<()> {
        self.request("turn/steer", steer_params(thread_id, turn_id, text))?;
        Ok(())
    }

    /// Render `turn/steer`, which adds `text` to the running turn `turn_id`,
    /// for a caller that hands its line to the writer itself, behind a gate.
    pub(crate) fn render_steer(
        &self,
        thread_id: &str,
        turn_id: &str,
        text: &str,
    ) -> Result<(Vec<u8>, AwaitedReply)> {
        self.render(
            "turn/steer",
            steer_params(thread_id, turn_id, text),
            REQUEST_TIMEOUT,
            None,
        )
    }

    /// Wait for `awaited`, the reply to a request whose line went to the
    /// writer, which `written` reports on: nothing when the writer withheld
    /// the line.
    pub(crate) fn reply(
        &self,
        awaited: AwaitedReply,
        written: &Receiver<Result<Written, String>>,
    ) -> Result<Option<Value>> {
        await_reply(&self.pending, awaited, written)
    }

    /// Stop awaiting the reply to a request whose line never went to the
    /// writer.
    pub(crate) fn forget(&self, awaited: &AwaitedReply) {
        forget_reply(&self.pending, awaited.id);
    }

    pub fn set_thread_name(&self, thread_id: &str, name: &str) -> Result<()> {
        self.request("thread/name/set", thread_name_set_params(thread_id, name))?;
        Ok(())
    }

    pub fn list_models(&self, include_hidden: bool) -> Result<Value> {
        let mut data = Vec::new();
        let mut cursor = Value::Null;
        loop {
            let response = self.request(
                "model/list",
                json!({"cursor":cursor,"limit":100,"includeHidden":include_hidden}),
            )?;
            data.extend(
                response
                    .get("data")
                    .and_then(Value::as_array)
                    .cloned()
                    .context("Codex model/list response had no data array")?,
            );
            cursor = response.get("nextCursor").cloned().unwrap_or(Value::Null);
            if cursor.is_null() {
                break;
            }
        }
        Ok(json!({"data":data,"nextCursor":null}))
    }

    pub fn interrupt_turn(&self, thread_id: &str, turn_id: &str) -> Result<()> {
        self.request(
            "turn/interrupt",
            json!({"threadId": thread_id, "turnId": turn_id}),
        )?;
        Ok(())
    }

    /// Queue `line` for the app-server without waiting for its write, which
    /// the returned receiver reports; the writer withholds it if `gate`
    /// closed before it got to it. Refused, with nothing queued, once the
    /// writer closed.
    pub(crate) fn hand(
        &self,
        line: Vec<u8>,
        gate: DeliveryGate,
    ) -> Result<Receiver<Result<Written, String>>, String> {
        let (sender, receiver) = mpsc::channel();
        self.writer
            .send(WriteCommand::Message {
                line,
                gate: Some(gate),
                written: Some(sender),
            })
            .map(|()| receiver)
            .map_err(|_| "Codex app-server writer is closed".to_owned())
    }

    pub fn watch_turn(self: &Arc<Self>, thread_id: &str, turn_id: &str) -> Result<()> {
        let connection = Arc::downgrade(self);
        let thread_id = thread_id.to_owned();
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-codex-turn-watch".to_owned())
            .spawn(move || {
                loop {
                    let Some(connection) = connection.upgrade() else {
                        return;
                    };
                    // The turn's own terminal notification already settled
                    // it; reconciling it again is only load.
                    if is_terminal(&connection.terminal_turns, &thread_id, &turn_id) {
                        connection.unconfirmed_ends.forget(&thread_id, &turn_id);
                        return;
                    }
                    if connection.read_turn_record(&thread_id, &turn_id).is_err()
                        && connection.closed()
                    {
                        return;
                    }
                    drop(connection);
                    std::thread::sleep(TURN_RECONCILE_INTERVAL);
                }
            })
            .context("failed to start Codex turn reconciliation thread")?;
        Ok(())
    }

    /// Settle a turn Codex refused to interrupt from its thread's record:
    /// the turn may have ended on its own with an end dlgt did not keep. As
    /// for any reconciled turn, a completed one settles on one read and a
    /// failed or interrupted one only once the next read shows the same,
    /// sharing that history with periodic watch reads on the connection.
    /// Returns whether dlgt counts the turn ended.
    pub fn reconcile_turn(&self, thread_id: &str, turn_id: &str) -> bool {
        for _ in 0..2 {
            if is_terminal(&self.terminal_turns, thread_id, turn_id) {
                break;
            }
            match self.read_turn_record(thread_id, turn_id) {
                Ok(response) if ended_turn(&response, turn_id).is_some() => {}
                _ => break,
            }
        }
        is_terminal(&self.terminal_turns, thread_id, turn_id)
    }

    /// Read the record of `turn_id`'s thread and end the turn when the
    /// record shows it over: at once when it completed, and when it failed
    /// or was interrupted only once the connection's shared read history
    /// holds the same status from the previous read. Bounded so a worker
    /// notices its turn settled soon after, even when a read goes unanswered.
    fn read_turn_record(&self, thread_id: &str, turn_id: &str) -> Result<Value> {
        self.request_with(
            "thread/read",
            json!({"threadId": thread_id, "includeTurns": true}),
            TURN_RECONCILE_READ_TIMEOUT,
            Some(settle_from_record(
                Arc::clone(&self.handler),
                Arc::clone(&self.terminal_turns),
                thread_id.to_owned(),
                turn_id.to_owned(),
                self.unconfirmed_ends.clone(),
            )),
        )
    }

    pub fn stop(&self) {
        self.close_writer();
        self.signal(libc::SIGTERM);
    }

    pub fn force_stop(&self) {
        self.close_writer();
        self.signal(libc::SIGKILL);
    }

    fn close_writer(&self) {
        let _ = self.writer.send(WriteCommand::Close);
        self.closed.store(true, Ordering::Release);
    }

    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn signal(&self, signal: i32) {
        if let Ok(pid) = i32::try_from(self.pid) {
            // SAFETY: kill has no memory-safety preconditions. The app-server
            // is spawned as the leader of its own process group.
            unsafe {
                libc::kill(-pid, signal);
            }
        }
    }

    fn request(&self, method: &'static str, params: Value) -> Result<Value> {
        self.request_within(method, params, REQUEST_TIMEOUT)
    }

    fn request_within(
        &self,
        method: &'static str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value> {
        self.request_with(method, params, timeout, None)
    }

    fn request_with(
        &self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        on_reply: Option<OnReply>,
    ) -> Result<Value> {
        let (line, awaited) = self.render(method, params, timeout, on_reply)?;
        let (sender, written) = mpsc::channel();
        let queued = self.writer.send(WriteCommand::Message {
            line,
            gate: None,
            written: Some(sender),
        });
        if queued.is_err() {
            self.forget(&awaited);
            bail!("Codex app-server writer closed");
        }
        self.reply(awaited, &written)?
            .with_context(|| format!("Codex {method} was withheld"))
    }

    /// Render a request for the app-server, and await its reply from now
    /// on, so the reply finds its waiter however soon it comes.
    fn render(
        &self,
        method: &'static str,
        params: Value,
        timeout: Duration,
        on_reply: Option<OnReply>,
    ) -> Result<(Vec<u8>, AwaitedReply)> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let line = serialize_message(&Value::Object(Map::from_iter([
            ("id".to_owned(), json!(id)),
            ("method".to_owned(), json!(method)),
            ("params".to_owned(), params),
        ])))?;
        let (reply, receiver) = mpsc::channel();
        self.pending
            .lock()
            .map_err(|_| anyhow!("Codex request lock poisoned"))?
            .insert(id, PendingRequest { reply, on_reply });
        let awaited = AwaitedReply {
            id,
            method,
            timeout,
            reply: receiver,
        };
        Ok((line, awaited))
    }

    fn notify(&self, method: &'static str, params: Value) -> Result<()> {
        write_message(
            &self.writer,
            &Value::Object(Map::from_iter([
                ("method".to_owned(), json!(method)),
                ("params".to_owned(), params),
            ])),
        )
    }
}

impl Drop for CodexConnection {
    fn drop(&mut self) {
        self.force_stop();
    }
}

fn text_input(text: &str) -> Value {
    json!({"type": "text", "text": text, "text_elements": []})
}

fn steer_params(thread_id: &str, turn_id: &str, text: &str) -> Value {
    json!({
        "threadId": thread_id,
        "expectedTurnId": turn_id,
        "input": [text_input(text)],
    })
}

/// Wait for `awaited`, the reply to a request whose line `written` reports
/// on: nothing when the writer withheld the line. A reply that cannot come
/// any more, or did not come in time, stops being awaited.
fn await_reply(
    pending: &Pending,
    awaited: AwaitedReply,
    written: &Receiver<Result<Written, String>>,
) -> Result<Option<Value>> {
    let AwaitedReply {
        id,
        method,
        timeout,
        reply,
    } = awaited;
    let outcome = match written.recv_timeout(WRITE_TIMEOUT) {
        Ok(Ok(Written::Sent)) => match reply.recv_timeout(timeout) {
            Ok(result) => {
                return result
                    .map(Some)
                    .map_err(|message| anyhow!("Codex {method} failed: {message}"));
            }
            Err(_) => Err(anyhow!("timed out waiting for Codex {method}")),
        },
        Ok(Ok(Written::Withheld)) => Ok(None),
        Ok(Err(message)) => Err(anyhow!(message)),
        Err(_) => Err(anyhow!("timed out writing to the Codex app-server")),
    };
    forget_reply(pending, id);
    outcome
}

fn forget_reply(pending: &Pending, id: u64) {
    let request = pending
        .lock()
        .ok()
        .and_then(|mut pending| pending.remove(&id));
    if let Some(request) = request
        && let Some(on_reply) = request.on_reply
    {
        on_reply(ReplyEvent::Abandoned(id));
    }
}

fn serialize_message(message: &Value) -> Result<Vec<u8>> {
    let mut line = serde_json::to_vec(message)?;
    line.push(b'\n');
    Ok(line)
}

fn queue_message(writer: &Sender<WriteCommand>, message: &Value) -> Result<()> {
    writer
        .send(WriteCommand::Message {
            line: serialize_message(message)?,
            gate: None,
            written: None,
        })
        .context("Codex app-server writer closed")
}

fn write_message(writer: &Sender<WriteCommand>, message: &Value) -> Result<()> {
    let line = serialize_message(message)?;
    let (sender, receiver) = mpsc::channel();
    writer
        .send(WriteCommand::Message {
            line,
            gate: None,
            written: Some(sender),
        })
        .context("Codex app-server writer closed")?;
    receiver
        .recv_timeout(WRITE_TIMEOUT)
        .context("timed out writing to the Codex app-server")?
        .map(|_| ())
        .map_err(|message| anyhow!(message))
}

fn spawn_writer(
    stdin: ChildStdin,
    closed: Arc<AtomicBool>,
    pid: u32,
) -> Result<Sender<WriteCommand>> {
    let stdin = ProviderStdin::new(stdin)
        .context("failed to make the Codex app-server stdin non-blocking")?;
    let (writer, receiver) = mpsc::channel();
    std::thread::Builder::new()
        .name("dlgt-codex-writer".to_owned())
        .spawn(move || writer_loop(stdin, receiver, &closed, pid))
        .context("failed to start Codex writer thread")?;
    Ok(writer)
}

fn writer_loop(
    mut stdin: ProviderStdin,
    receiver: Receiver<WriteCommand>,
    closed: &AtomicBool,
    pid: u32,
) {
    for command in receiver {
        match command {
            WriteCommand::Close => break,
            WriteCommand::Message {
                line,
                gate,
                written,
            } => {
                let result = stdin
                    .write_line(&line, gate.as_ref())
                    .map_err(|error| format!("Codex app-server connection closed: {error}"));
                let failed = result.is_err();
                if let Some(written) = written {
                    let _ = written.send(result);
                }
                if failed {
                    closed.store(true, Ordering::Release);
                    if let Ok(pid) = i32::try_from(pid) {
                        // SAFETY: kill has no memory-safety preconditions; the
                        // app-server owns a dedicated process group.
                        unsafe { libc::kill(-pid, libc::SIGKILL) };
                    }
                    return;
                }
            }
        }
    }
    closed.store(true, Ordering::Release);
}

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

pub(crate) fn thread_name_set_params(thread_id: &str, name: &str) -> Value {
    json!({"threadId": thread_id, "name": name})
}

fn is_rollout_not_ready(message: &str) -> bool {
    message.contains("no rollout found")
        || message.contains("rollout") && message.contains("is empty")
}

/// Route one message the app-server sent as a line of `wire_len` bytes.
fn dispatch_message(
    writer: &Sender<WriteCommand>,
    pending: &Pending,
    handler: &NotificationHandler,
    terminal_turns: &TerminalTurns,
    message: Value,
    wire_len: usize,
) {
    if let Some(method) = message.get("method").and_then(Value::as_str)
        && let Some(id) = message.get("id").cloned()
    {
        if CALLER_REQUESTS.contains(&method) {
            let accepted = handler(
                json!({
                    "method": "dlgt/server/request",
                    "params": {
                        "method": method,
                        "id": id.clone(),
                        "params": message.get("params"),
                    },
                }),
                wire_len,
            );
            if !accepted {
                let _ = queue_message(
                    writer,
                    &json!({
                        "id": id,
                        "error": {"code": -32000, "message": "dlgt refused the request"},
                    }),
                );
            }
        } else {
            let _ = queue_message(
                writer,
                &json!({
                    "id": id,
                    "error": {"code": -32601, "message": "dlgt does not handle this server request"},
                }),
            );
            handler(
                json!({
                    "method": "dlgt/server/unsupported",
                    "params": {"method": method},
                }),
                wire_len,
            );
        }
        return;
    }
    if let Some(id) = message.get("id").and_then(Value::as_u64) {
        let request = pending
            .lock()
            .ok()
            .and_then(|mut pending| pending.remove(&id));
        if let Some(request) = request {
            let result = if let Some(error) = message.get("error") {
                Err(error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown app-server error")
                    .to_owned())
            } else {
                Ok(message.get("result").cloned().unwrap_or(Value::Null))
            };
            if let Some(on_reply) = request.on_reply {
                match &result {
                    Ok(value) => on_reply(ReplyEvent::Ok(id, value)),
                    Err(_) => on_reply(ReplyEvent::Error),
                }
            }
            let _ = request.reply.send(result);
        }
        return;
    }
    if message.get("method").is_some() {
        dispatch_notification(handler, terminal_turns, message, wire_len);
    }
}

fn dispatch_notification(
    handler: &NotificationHandler,
    terminal_turns: &TerminalTurns,
    message: Value,
    wire_len: usize,
) {
    let method = message.get("method").and_then(Value::as_str);
    let thread_id = message
        .pointer("/params/threadId")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let turn_id = message.pointer("/params/turn/id").and_then(Value::as_str);
    if method == Some("turn/started")
        && let Some(turn_id) = turn_id
        && is_terminal(terminal_turns, thread_id, turn_id)
    {
        return;
    }
    if method == Some("turn/completed")
        && let Some(turn_id) = turn_id
    {
        // Claimed before the handler runs, so a reconciled copy racing this
        // one is dropped, and released when dlgt did not keep it, so a later
        // copy can still end the turn.
        if !mark_terminal_once(terminal_turns, thread_id, turn_id) {
            return;
        }
        let turn = (thread_id.to_owned(), turn_id.to_owned());
        if !handler(message, wire_len)
            && let Ok(mut turns) = terminal_turns.lock()
        {
            turns.remove(&turn);
        }
        return;
    }
    handler(message, wire_len);
}

/// The bytes `message` takes as one compact JSON line, for a message dlgt
/// built itself rather than read off the wire.
pub(crate) fn wire_len(message: &Value) -> usize {
    struct Counter(usize);
    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, message).map_or(0, |()| counter.0)
}

fn mark_terminal_once(terminal_turns: &TerminalTurns, thread_id: &str, turn_id: &str) -> bool {
    terminal_turns.lock().map_or(true, |mut turns| {
        turns.insert((thread_id.to_owned(), turn_id.to_owned()))
    })
}

fn is_terminal(terminal_turns: &TerminalTurns, thread_id: &str, turn_id: &str) -> bool {
    terminal_turns
        .lock()
        .is_ok_and(|turns| turns.contains(&(thread_id.to_owned(), turn_id.to_owned())))
}

/// The record of `turn_id` in a `thread/read` response, when it shows the
/// turn over: completed, or failed or interrupted with nothing left running
/// it, because the thread is idle or a later turn has started. A completed
/// turn is over even while the thread runs the next one.
fn ended_turn<'a>(response: &'a Value, turn_id: &str) -> Option<&'a Value> {
    let turns = response.pointer("/thread/turns")?.as_array()?;
    let position = turns
        .iter()
        .rposition(|turn| turn.get("id").and_then(Value::as_str) == Some(turn_id))?;
    let turn = turns.get(position)?;
    let thread_idle = matches!(
        response
            .pointer("/thread/status/type")
            .and_then(Value::as_str),
        Some("idle" | "systemError")
    );
    match turn.get("status").and_then(Value::as_str)? {
        "completed" => Some(turn),
        "failed" | "interrupted" if thread_idle || position + 1 < turns.len() => Some(turn),
        _ => None,
    }
}

type UnconfirmedEndMap = HashMap<(String, String), (u64, String)>;

/// The status a read of a thread's record showed each turn fail or be
/// interrupted with, paired with that read's request ID and shared across
/// every `thread/read` caller on the connection so interleaved replies and
/// timeouts observe one ordered history.
#[derive(Clone, Default)]
struct UnconfirmedEnds(Arc<Mutex<UnconfirmedEndMap>>);

impl UnconfirmedEnds {
    /// Whether the end `record` shows counts now: a completion at once, a
    /// failure or interruption once the previous read for the same turn
    /// showed the same status.
    fn confirms(&self, thread_id: &str, turn_id: &str, request_id: u64, record: &Value) -> bool {
        let Ok(mut pending) = self.0.lock() else {
            return false;
        };
        let key = (thread_id.to_owned(), turn_id.to_owned());
        let mut previous = pending.remove(&key).map(|(_, status)| status);
        let ready = terminal_reconciliation_ready(&mut previous, record);
        if !ready && let Some(status) = previous {
            pending.insert(key, (request_id, status));
        }
        ready
    }

    /// Forget the end a read showed for `(thread_id, turn_id)`: the next
    /// read is not consecutive with it.
    fn forget(&self, thread_id: &str, turn_id: &str) {
        if let Ok(mut pending) = self.0.lock() {
            pending.remove(&(thread_id.to_owned(), turn_id.to_owned()));
        }
    }

    /// Forget an unconfirmed sighting recorded by an earlier request than
    /// `abandoned_id`, without erasing a sighting from a newer request.
    fn forget_before(&self, thread_id: &str, turn_id: &str, abandoned_id: u64) {
        if let Ok(mut pending) = self.0.lock() {
            let key = (thread_id.to_owned(), turn_id.to_owned());
            if pending
                .get(&key)
                .is_some_and(|(seen_id, _)| *seen_id < abandoned_id)
            {
                pending.remove(&key);
            }
        }
    }
}

/// What the reader thread does with the response to a `thread/read` of
/// `turn_id`'s thread: dispatch the turn's end when the record shows it over
/// and `unconfirmed` confirms it. It runs before the next message is read,
/// so a turn Codex starts right after the response finds this one ended.
fn settle_from_record(
    handler: NotificationHandler,
    terminal_turns: TerminalTurns,
    thread_id: String,
    turn_id: String,
    unconfirmed: UnconfirmedEnds,
) -> OnReply {
    Box::new(move |reply: ReplyEvent<'_>| {
        if is_terminal(&terminal_turns, &thread_id, &turn_id) {
            unconfirmed.forget(&thread_id, &turn_id);
            return;
        }
        let (request_id, response) = match reply {
            ReplyEvent::Ok(request_id, response) => (request_id, response),
            ReplyEvent::Error => {
                unconfirmed.forget(&thread_id, &turn_id);
                return;
            }
            ReplyEvent::Abandoned(request_id) => {
                unconfirmed.forget_before(&thread_id, &turn_id, request_id);
                return;
            }
        };
        match ended_turn(response, &turn_id) {
            Some(record) if unconfirmed.confirms(&thread_id, &turn_id, request_id, record) => {
                dispatch_reconciled(&handler, &terminal_turns, &thread_id, record.clone());
            }
            Some(_) => {}
            None => unconfirmed.forget(&thread_id, &turn_id),
        }
    })
}

/// Dispatch the end of `turn`, which its thread's record shows over.
fn dispatch_reconciled(
    handler: &NotificationHandler,
    terminal_turns: &TerminalTurns,
    thread_id: &str,
    turn: Value,
) {
    let mut completed = json!({
        "method": "turn/completed",
        "params": {"threadId": thread_id, "source": "thread/read"},
    });
    completed["params"]["turn"] = turn;
    let bytes = wire_len(&completed);
    dispatch_notification(handler, terminal_turns, completed, bytes);
}

fn terminal_reconciliation_ready(pending_status: &mut Option<String>, turn: &Value) -> bool {
    let status = turn.get("status").and_then(Value::as_str).unwrap_or("");
    if status == "completed" {
        return true;
    }
    if pending_status.as_deref() == Some(status) {
        return true;
    }
    *pending_status = Some(status.to_owned());
    false
}

fn started_turn_id(response: &Value) -> Option<&str> {
    response.pointer("/turn/id").and_then(Value::as_str)
}

fn fail_pending(pending: &Pending, message: &str) {
    if let Ok(mut pending) = pending.lock() {
        for (_, request) in pending.drain() {
            let _ = request.reply.send(Err(message.to_owned()));
        }
    }
}

fn transport_closed(message: &str) -> Value {
    json!({"method": "dlgt/transport/closed", "params": {"message": message}})
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::io::Read;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use serde_json::json;

    use super::{
        AwaitedReply, NotificationHandler, Pending, PendingRequest, TerminalTurns, UnconfirmedEnds,
        WriteCommand, await_reply, dispatch_message, dispatch_notification, ended_turn,
        forget_reply, is_rollout_not_ready, settle_from_record, terminal_reconciliation_ready,
        thread_name_set_params, transport_closed, writer_loop,
    };
    use crate::providers::Written;
    use crate::providers::test_pipe::{fill, pipe};
    use crate::requests::DeliveryGate;

    #[test]
    fn an_answer_withdrawn_while_it_waits_behind_a_stalled_write_is_never_written() {
        let (mut reader, mut stdin) = pipe();
        let filled = fill(&mut stdin);
        let (writer, commands) = std::sync::mpsc::channel();
        // No process has this ID, so nothing is signaled even if a write
        // fails.
        let thread = std::thread::spawn(move || {
            writer_loop(stdin, commands, &AtomicBool::new(false), u32::MAX);
        });
        let message = |line: &[u8], gate: Option<DeliveryGate>| {
            let (written, outcome) = std::sync::mpsc::channel();
            let command = WriteCommand::Message {
                line: line.to_vec(),
                gate,
                written: Some(written),
            };
            assert!(writer.send(command).is_ok());
            outcome
        };
        let large = message(b"large\n", None);
        let gate = DeliveryGate::open();
        let answer = message(b"answer\n", Some(gate.clone()));

        // The Request is withdrawn while its answer waits behind the large
        // write, before the app-server reads any of it.
        gate.close();
        let mut drained = vec![0; filled];
        assert!(reader.read_exact(&mut drained).is_ok());

        assert_eq!(large.recv(), Ok(Ok(Written::Sent)));
        assert_eq!(answer.recv(), Ok(Ok(Written::Withheld)));
        drop(writer);
        assert!(thread.join().is_ok());
        let mut rest = Vec::new();
        assert!(reader.read_to_end(&mut rest).is_ok());
        assert_eq!(rest, b"large\n");
    }

    #[test]
    fn a_steer_withdrawn_while_it_waits_behind_a_stalled_write_is_neither_written_nor_awaited() {
        let (mut reader, mut stdin) = pipe();
        let filled = fill(&mut stdin);
        let (writer, commands) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            writer_loop(stdin, commands, &AtomicBool::new(false), u32::MAX);
        });
        let large = WriteCommand::Message {
            line: b"large\n".to_vec(),
            gate: None,
            written: None,
        };
        assert!(writer.send(large).is_ok());
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        let (reply, awaited) = std::sync::mpsc::channel();
        if let Ok(mut pending) = pending.lock() {
            pending.insert(
                7,
                PendingRequest {
                    reply,
                    on_reply: None,
                },
            );
        }
        let steer = AwaitedReply {
            id: 7,
            method: "turn/steer",
            timeout: Duration::from_secs(2),
            reply: awaited,
        };
        let gate = DeliveryGate::open();
        let (sent, written) = std::sync::mpsc::channel();
        let line = WriteCommand::Message {
            line: b"steer\n".to_vec(),
            gate: Some(gate.clone()),
            written: Some(sent),
        };
        assert!(writer.send(line).is_ok());

        gate.close();
        let mut drained = vec![0; filled];
        assert!(reader.read_exact(&mut drained).is_ok());

        assert!(
            matches!(await_reply(&pending, steer, &written), Ok(None)),
            "a withheld steer gets no reply to wait for"
        );
        assert_eq!(pending.lock().map(|pending| pending.len()).ok(), Some(0));
        drop(writer);
        assert!(thread.join().is_ok());
        let mut rest = Vec::new();
        assert!(reader.read_to_end(&mut rest).is_ok());
        assert_eq!(rest, b"large\n");
    }

    #[test]
    fn transport_failures_are_explicit_notifications() {
        assert_eq!(
            transport_closed("gone"),
            json!({"method": "dlgt/transport/closed", "params": {"message": "gone"}})
        );
    }

    #[test]
    fn a_thread_record_shows_a_turn_over_once_nothing_runs_it() {
        let status = |response: &serde_json::Value, turn: &str| {
            ended_turn(response, turn).and_then(|turn| turn.get("status").cloned())
        };
        let idle = json!({
            "thread": {
                "status": {"type": "idle"},
                "turns": [
                    {"id": "running", "status": "inProgress"},
                    {"id": "done", "status": "failed", "error": {"message": "bad"}},
                    {"id": "empty", "status": "completed", "items": []},
                ],
            },
        });
        assert_eq!(status(&idle, "running"), None);
        assert_eq!(status(&idle, "done"), Some(json!("failed")));
        assert_eq!(status(&idle, "empty"), Some(json!("completed")));
        assert_eq!(status(&idle, "missing"), None);

        // The thread runs a later turn: every turn before it is over.
        let running_next = json!({
            "thread": {
                "status": {"type": "active", "activeFlags": []},
                "turns": [
                    {"id": "completed", "status": "completed"},
                    {"id": "interrupted", "status": "interrupted"},
                    {"id": "next", "status": "inProgress"},
                ],
            },
        });
        assert_eq!(status(&running_next, "completed"), Some(json!("completed")));
        assert_eq!(
            status(&running_next, "interrupted"),
            Some(json!("interrupted"))
        );
        assert_eq!(status(&running_next, "next"), None);

        // The thread still runs and this turn is its last: only a completion
        // says it is over.
        for (last, over) in [
            ("completed", true),
            ("interrupted", false),
            ("failed", false),
        ] {
            let active = json!({
                "thread": {
                    "status": {"type": "active", "activeFlags": []},
                    "turns": [{"id": "last", "status": last}],
                },
            });
            assert_eq!(status(&active, "last").is_some(), over, "{last}");
        }
    }

    #[test]
    fn a_turn_its_thread_record_shows_over_ends_before_the_next_message_codex_sent() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let handler_seen = Arc::clone(&seen);
        let handler: NotificationHandler = Arc::new(move |message, _bytes| {
            let field = |pointer: &str| {
                message
                    .pointer(pointer)
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned()
            };
            if let Ok(mut seen) = handler_seen.lock() {
                seen.push((field("/method"), field("/params/turn/id")));
            }
            true
        });
        let terminal_turns: TerminalTurns = Arc::new(Mutex::new(HashSet::new()));
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        let (reply, replied) = std::sync::mpsc::channel();
        let on_reply = settle_from_record(
            Arc::clone(&handler),
            Arc::clone(&terminal_turns),
            "thread".to_owned(),
            "turn-a".to_owned(),
            UnconfirmedEnds::default(),
        );
        if let Ok(mut pending) = pending.lock() {
            pending.insert(
                7,
                PendingRequest {
                    reply,
                    on_reply: Some(on_reply),
                },
            );
        }
        let (writer, _commands) = std::sync::mpsc::channel();
        // Codex answers the read, then at once starts its next turn.
        let read = json!({
            "id": 7,
            "result": {"thread": {
                "status": {"type": "idle"},
                "turns": [{"id": "turn-a", "status": "completed", "items": []}],
            }},
        });
        let started = json!({
            "method": "turn/started",
            "params": {"threadId": "thread", "turn": {"id": "turn-c", "items": []}},
        });
        dispatch_message(&writer, &pending, &handler, &terminal_turns, read, 0);
        dispatch_message(&writer, &pending, &handler, &terminal_turns, started, 0);

        let seen = seen.lock().map(|seen| seen.clone()).ok();
        let ordered = |method: &str, turn: &str| (method.to_owned(), turn.to_owned());
        assert_eq!(
            seen,
            Some(vec![
                ordered("turn/completed", "turn-a"),
                ordered("turn/started", "turn-c"),
            ])
        );
        assert!(matches!(replied.try_recv(), Ok(Ok(_))));
    }

    /// The statuses of the turn ends dispatched while Codex answers
    /// consecutive reads of a thread's record with `statuses` for its turn,
    /// the thread active while the turn is in progress and idle otherwise.
    fn ends_after_reads(statuses: &[&str]) -> Vec<String> {
        let ended = Arc::new(Mutex::new(Vec::new()));
        let handler_ended = Arc::clone(&ended);
        let handler: NotificationHandler = Arc::new(move |message, _bytes| {
            if let Some(status) = message.pointer("/params/turn/status")
                && let Ok(mut ended) = handler_ended.lock()
            {
                ended.push(status.as_str().unwrap_or_default().to_owned());
            }
            true
        });
        let terminal_turns: TerminalTurns = Arc::new(Mutex::new(HashSet::new()));
        let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
        let (writer, _commands) = std::sync::mpsc::channel();
        let unconfirmed = UnconfirmedEnds::default();
        for (id, status) in (1_u64..).zip(statuses) {
            let (reply, _replied) = std::sync::mpsc::channel();
            let on_reply = settle_from_record(
                Arc::clone(&handler),
                Arc::clone(&terminal_turns),
                "thread".to_owned(),
                "turn".to_owned(),
                unconfirmed.clone(),
            );
            if let Ok(mut pending) = pending.lock() {
                pending.insert(
                    id,
                    PendingRequest {
                        reply,
                        on_reply: Some(on_reply),
                    },
                );
            }
            let thread = if *status == "inProgress" {
                "active"
            } else {
                "idle"
            };
            let read = json!({
                "id": id,
                "result": {"thread": {
                    "status": {"type": thread},
                    "turns": [{"id": "turn", "status": status, "items": []}],
                }},
            });
            dispatch_message(&writer, &pending, &handler, &terminal_turns, read, 0);
        }
        ended.lock().map(|ended| ended.clone()).unwrap_or_default()
    }

    #[test]
    fn a_failed_or_interrupted_turn_ends_only_once_two_reads_in_a_row_show_it() {
        let none: Vec<String> = Vec::new();
        assert_eq!(ends_after_reads(&["completed"]), ["completed"]);
        for status in ["failed", "interrupted"] {
            assert_eq!(ends_after_reads(&[status]), none, "{status}");
            assert_eq!(ends_after_reads(&[status, status]), [status], "{status}");
            assert_eq!(
                ends_after_reads(&[status, "inProgress", status]),
                none,
                "{status} shown again after the turn ran is a first sighting"
            );
        }
    }

    #[test]
    fn interleaved_thread_reads_share_unconfirmed_end_history_and_order_before_next_turn() {
        for status in ["failed", "interrupted"] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let handler_seen = Arc::clone(&seen);
            let handler: NotificationHandler = Arc::new(move |message, _bytes| {
                let field = |pointer: &str| {
                    message
                        .pointer(pointer)
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned()
                };
                if let Ok(mut seen) = handler_seen.lock() {
                    seen.push((field("/method"), field("/params/turn/id")));
                }
                true
            });
            let terminal_turns: TerminalTurns = Arc::new(Mutex::new(HashSet::new()));
            let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
            let (writer, _commands) = std::sync::mpsc::channel();
            let shared_unconfirmed = UnconfirmedEnds::default();

            let queue_read = |id: u64, turn_status: &str| {
                let (reply, _replied) = std::sync::mpsc::channel();
                let on_reply = settle_from_record(
                    Arc::clone(&handler),
                    Arc::clone(&terminal_turns),
                    "thread".to_owned(),
                    "turn-a".to_owned(),
                    shared_unconfirmed.clone(),
                );
                if let Ok(mut pending) = pending.lock() {
                    pending.insert(
                        id,
                        PendingRequest {
                            reply,
                            on_reply: Some(on_reply),
                        },
                    );
                }
                let thread_status = if turn_status == "inProgress" {
                    "active"
                } else {
                    "idle"
                };
                json!({
                    "id": id,
                    "result": {"thread": {
                        "status": {"type": thread_status},
                        "turns": [{"id": "turn-a", "status": turn_status, "items": []}],
                    }},
                })
            };

            // Watch sees status, reconcile sees inProgress (clears shared history),
            // then watch sees status again: not consecutive, must not settle.
            let r1 = queue_read(1, status);
            let r2 = queue_read(2, "inProgress");
            let r3 = queue_read(3, status);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, r1, 0);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, r2, 0);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, r3, 0);
            assert_eq!(seen.lock().map(|s| s.clone()).ok(), Some(Vec::new()));

            // A second consecutive sighting from the other reader settles turn-a
            // before an immediately following turn/started(turn-c).
            let r4 = queue_read(4, status);
            let started = json!({
                "method": "turn/started",
                "params": {"threadId": "thread", "turn": {"id": "turn-c", "items": []}},
            });
            dispatch_message(&writer, &pending, &handler, &terminal_turns, r4, 0);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, started, 0);

            let ordered = |method: &str, turn: &str| (method.to_owned(), turn.to_owned());
            assert_eq!(
                seen.lock().map(|s| s.clone()).ok(),
                Some(vec![
                    ordered("turn/completed", "turn-a"),
                    ordered("turn/started", "turn-c"),
                ]),
                "{status}"
            );
        }
    }

    #[test]
    fn thread_read_errors_reset_unconfirmed_end_synchronously_in_reply_order() {
        for status in ["failed", "interrupted"] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let handler_seen = Arc::clone(&seen);
            let handler: NotificationHandler = Arc::new(move |message, _bytes| {
                let field = |pointer: &str| {
                    message
                        .pointer(pointer)
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or_default()
                        .to_owned()
                };
                if let Ok(mut seen) = handler_seen.lock() {
                    seen.push((field("/method"), field("/params/turn/id")));
                }
                true
            });
            let terminal_turns: TerminalTurns = Arc::new(Mutex::new(HashSet::new()));
            let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
            let (writer, _commands) = std::sync::mpsc::channel();
            let shared_unconfirmed = UnconfirmedEnds::default();

            let register = |id: u64| {
                let (reply, _replied) = std::sync::mpsc::channel();
                let on_reply = settle_from_record(
                    Arc::clone(&handler),
                    Arc::clone(&terminal_turns),
                    "thread".to_owned(),
                    "turn-a".to_owned(),
                    shared_unconfirmed.clone(),
                );
                if let Ok(mut pending) = pending.lock() {
                    pending.insert(
                        id,
                        PendingRequest {
                            reply,
                            on_reply: Some(on_reply),
                        },
                    );
                }
            };
            let ok_reply = |id: u64| {
                json!({
                    "id": id,
                    "result": {"thread": {
                        "status": {"type": "idle"},
                        "turns": [{"id": "turn-a", "status": status, "items": []}],
                    }},
                })
            };
            let err_reply = |id: u64| {
                json!({
                    "id": id,
                    "error": {"code": -32000, "message": "temporary read error"},
                })
            };

            // X -> error -> X: error resets history synchronously on the reader
            // thread before the second X arrives, so turn-a must not settle.
            for id in 1..=3 {
                register(id);
            }
            dispatch_message(&writer, &pending, &handler, &terminal_turns, ok_reply(1), 0);
            dispatch_message(
                &writer,
                &pending,
                &handler,
                &terminal_turns,
                err_reply(2),
                0,
            );
            dispatch_message(&writer, &pending, &handler, &terminal_turns, ok_reply(3), 0);
            assert_eq!(seen.lock().map(|s| s.clone()).ok(), Some(Vec::new()));

            // Now error -> X -> X -> started(C): the error clears any earlier
            // state cleanly and the two consecutive Xs settle turn-a before C.
            for id in 4..=6 {
                register(id);
            }
            let started = json!({
                "method": "turn/started",
                "params": {"threadId": "thread", "turn": {"id": "turn-c", "items": []}},
            });
            dispatch_message(
                &writer,
                &pending,
                &handler,
                &terminal_turns,
                err_reply(4),
                0,
            );
            dispatch_message(&writer, &pending, &handler, &terminal_turns, ok_reply(5), 0);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, ok_reply(6), 0);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, started, 0);

            let ordered = |method: &str, turn: &str| (method.to_owned(), turn.to_owned());
            assert_eq!(
                seen.lock().map(|s| s.clone()).ok(),
                Some(vec![
                    ordered("turn/completed", "turn-a"),
                    ordered("turn/started", "turn-c"),
                ]),
                "{status}"
            );
        }
    }

    #[test]
    fn timed_out_thread_read_clears_earlier_unconfirmed_sighting() {
        for status in ["failed", "interrupted"] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let handler_seen = Arc::clone(&seen);
            let handler: NotificationHandler = Arc::new(move |message, _bytes| {
                let status = message
                    .pointer("/params/turn/status")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if let Ok(mut seen) = handler_seen.lock() {
                    seen.push(status);
                }
                true
            });
            let terminal_turns: TerminalTurns = Arc::new(Mutex::new(HashSet::new()));
            let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
            let (writer, _commands) = std::sync::mpsc::channel();
            let shared_unconfirmed = UnconfirmedEnds::default();

            for id in 1..=4 {
                let (reply, _replied) = std::sync::mpsc::channel();
                let callback = settle_from_record(
                    Arc::clone(&handler),
                    Arc::clone(&terminal_turns),
                    "thread".to_owned(),
                    "turn-a".to_owned(),
                    shared_unconfirmed.clone(),
                );
                if let Ok(mut pending) = pending.lock() {
                    pending.insert(
                        id,
                        PendingRequest {
                            reply,
                            on_reply: Some(callback),
                        },
                    );
                }
            }
            let record = |id: u64, turn_status: &str| {
                json!({
                    "id": id,
                    "result": {"thread": {
                        "status": {"type": "idle"},
                        "turns": [{"id": "turn-a", "status": turn_status, "items": []}],
                    }},
                })
            };
            let late_error = json!({
                "id": 2,
                "error": {"code": -32000, "message": "late error after timeout"},
            });

            // X (id=1) -> timeout (id=2) -> late error (id=2) -> X (id=3) -> completed (id=4):
            // id=2 timing out clears id=1's sighting, so id=3 does not falsely confirm
            // and completed (id=4) is what settles the turn.
            dispatch_message(
                &writer,
                &pending,
                &handler,
                &terminal_turns,
                record(1, status),
                0,
            );
            forget_reply(&pending, 2);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, late_error, 0);
            dispatch_message(
                &writer,
                &pending,
                &handler,
                &terminal_turns,
                record(3, status),
                0,
            );
            assert_eq!(seen.lock().map(|s| s.clone()).ok(), Some(Vec::new()));
            dispatch_message(
                &writer,
                &pending,
                &handler,
                &terminal_turns,
                record(4, "completed"),
                0,
            );
            assert_eq!(
                seen.lock().map(|s| s.clone()).ok(),
                Some(vec!["completed".to_owned()]),
                "{status}"
            );
        }
    }

    #[test]
    fn older_abandoned_thread_read_keeps_newer_unconfirmed_sighting() {
        for status in ["failed", "interrupted"] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let handler_seen = Arc::clone(&seen);
            let handler: NotificationHandler = Arc::new(move |message, _bytes| {
                let status = message
                    .pointer("/params/turn/status")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if let Ok(mut seen) = handler_seen.lock() {
                    seen.push(status);
                }
                true
            });
            let terminal_turns: TerminalTurns = Arc::new(Mutex::new(HashSet::new()));
            let pending: Pending = Arc::new(Mutex::new(HashMap::new()));
            let (writer, _commands) = std::sync::mpsc::channel();
            let shared_unconfirmed = UnconfirmedEnds::default();

            for id in 5..=7 {
                let (reply, _replied) = std::sync::mpsc::channel();
                let callback = settle_from_record(
                    Arc::clone(&handler),
                    Arc::clone(&terminal_turns),
                    "thread".to_owned(),
                    "turn-b".to_owned(),
                    shared_unconfirmed.clone(),
                );
                if let Ok(mut pending) = pending.lock() {
                    pending.insert(
                        id,
                        PendingRequest {
                            reply,
                            on_reply: Some(callback),
                        },
                    );
                }
            }
            let record = |id: u64| {
                json!({
                    "id": id,
                    "result": {"thread": {
                        "status": {"type": "idle"},
                        "turns": [{"id": "turn-b", "status": status, "items": []}],
                    }},
                })
            };

            dispatch_message(&writer, &pending, &handler, &terminal_turns, record(6), 0);
            forget_reply(&pending, 5);
            dispatch_message(&writer, &pending, &handler, &terminal_turns, record(7), 0);
            assert_eq!(
                seen.lock().map(|s| s.clone()).ok(),
                Some(vec![status.to_owned()]),
                "{status}"
            );
        }
    }

    #[test]
    fn thread_read_confirms_failure_states_before_reconciling() {
        let interrupted = json!({"id": "turn", "status": "interrupted"});
        let completed = json!({"id": "turn", "status": "completed"});
        let mut pending = None;

        assert!(!terminal_reconciliation_ready(&mut pending, &interrupted));
        assert!(terminal_reconciliation_ready(&mut pending, &interrupted));

        pending = None;
        assert!(terminal_reconciliation_ready(&mut pending, &completed));
    }

    #[test]
    fn duplicate_terminal_notifications_are_suppressed() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let handler: NotificationHandler = Arc::new(move |_message, _bytes| {
            handler_calls.fetch_add(1, Ordering::Relaxed);
            true
        });
        let terminal_turns = Arc::new(Mutex::new(HashSet::new()));
        let notification = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {
                    "id": "turn",
                    "status": "completed",
                    "items": [{"type": "agentMessage", "text": "done"}],
                },
            },
        });
        dispatch_notification(&handler, &terminal_turns, notification.clone(), 0);
        dispatch_notification(&handler, &terminal_turns, notification, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn a_turn_end_dlgt_did_not_keep_lets_a_later_copy_through() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        // dlgt has no room for the first copy of the end.
        let handler: NotificationHandler =
            Arc::new(move |_message, _bytes| handler_calls.fetch_add(1, Ordering::Relaxed) > 0);
        let terminal_turns = Arc::new(Mutex::new(HashSet::new()));
        let completed = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {"id": "turn", "status": "completed", "items": []},
            },
        });
        let started = json!({
            "method": "turn/started",
            "params": {"threadId": "thread", "turn": {"id": "turn", "items": []}},
        });
        dispatch_notification(&handler, &terminal_turns, completed.clone(), 0);
        dispatch_notification(&handler, &terminal_turns, started, 0);
        assert_eq!(
            calls.load(Ordering::Relaxed),
            2,
            "the turn is not counted ended"
        );
        dispatch_notification(&handler, &terminal_turns, completed.clone(), 0);
        dispatch_notification(&handler, &terminal_turns, completed, 0);
        assert_eq!(
            calls.load(Ordering::Relaxed),
            3,
            "the kept copy ends the turn"
        );
    }

    #[test]
    fn a_turn_another_thread_ended_never_hides_a_turn_with_its_id() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let handler: NotificationHandler = Arc::new(move |_message, _bytes| {
            handler_calls.fetch_add(1, Ordering::Relaxed);
            true
        });
        let terminal_turns = Arc::new(Mutex::new(HashSet::new()));
        let completed = |thread: &str| {
            json!({
                "method": "turn/completed",
                "params": {
                    "threadId": thread,
                    "turn": {"id": "turn", "status": "completed", "items": []},
                },
            })
        };
        let started = json!({
            "method": "turn/started",
            "params": {
                "threadId": "thread",
                "turn": {"id": "turn", "status": "inProgress", "items": []},
            },
        });
        dispatch_notification(&handler, &terminal_turns, completed("subagent"), 0);
        dispatch_notification(&handler, &terminal_turns, started, 0);
        dispatch_notification(&handler, &terminal_turns, completed("thread"), 0);
        dispatch_notification(&handler, &terminal_turns, completed("thread"), 0);
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn late_start_after_terminal_notification_is_suppressed() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let handler: NotificationHandler = Arc::new(move |_message, _bytes| {
            handler_calls.fetch_add(1, Ordering::Relaxed);
            true
        });
        let terminal_turns = Arc::new(Mutex::new(HashSet::new()));
        let completed = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {
                    "id": "turn",
                    "status": "completed",
                    "items": [{"type": "agentMessage", "text": "done"}],
                },
            },
        });
        let late_started = json!({
            "method": "turn/started",
            "params": {
                "threadId": "thread",
                "turn": {"id": "turn", "status": "inProgress", "items": []},
            },
        });
        dispatch_notification(&handler, &terminal_turns, completed, 0);
        dispatch_notification(&handler, &terminal_turns, late_started, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn completed_empty_turn_is_terminal() {
        let calls = Arc::new(AtomicUsize::new(0));
        let handler_calls = Arc::clone(&calls);
        let handler: NotificationHandler = Arc::new(move |_message, _bytes| {
            handler_calls.fetch_add(1, Ordering::Relaxed);
            true
        });
        let terminal_turns = Arc::new(Mutex::new(HashSet::new()));
        let incomplete = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {"id": "turn", "status": "completed", "items": []},
            },
        });
        dispatch_notification(&handler, &terminal_turns, incomplete, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let empty_message = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {
                    "id": "turn",
                    "status": "completed",
                    "items": [{"type": "agentMessage", "text": ""}],
                },
            },
        });
        dispatch_notification(&handler, &terminal_turns, empty_message, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let unfinished_final_message = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {
                    "id": "turn",
                    "status": "completed",
                    "items": [
                        {"type": "agentMessage", "text": "progress"},
                        {"type": "agentMessage", "text": ""},
                    ],
                },
            },
        });
        dispatch_notification(&handler, &terminal_turns, unfinished_final_message, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let reconciled = json!({
            "method": "turn/completed",
            "params": {
                "threadId": "thread",
                "turn": {
                    "id": "turn",
                    "status": "completed",
                    "items": [{"type": "agentMessage", "text": "done"}],
                },
            },
        });
        dispatch_notification(&handler, &terminal_turns, reconciled, 0);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn empty_or_missing_rollouts_are_treated_as_transient_during_join() {
        assert!(is_rollout_not_ready("no rollout found for thread id abc"));
        assert!(is_rollout_not_ready("rollout at /tmp/a.jsonl is empty"));
        assert!(!is_rollout_not_ready("permission denied"));
    }

    #[test]
    fn thread_name_set_uses_the_app_server_thread_name_protocol() {
        assert_eq!(
            thread_name_set_params("thread-1", "[dlgt] Review API boundaries"),
            json!({
                "threadId": "thread-1",
                "name": "[dlgt] Review API boundaries",
            })
        );
    }
}
